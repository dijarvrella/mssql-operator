/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package health

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"hash/fnv"
	"net"
	"net/url"
	"strconv"
	"sync"
	"time"

	mssql "github.com/microsoft/go-mssqldb"

	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

// readSession starts both reads: they lose every deadlock, wait at most 2 s for a lock, and a lost
// lock ends the whole batch, so a reading is complete or absent.
const readSession = `SET NOCOUNT ON; SET XACT_ABORT ON; SET DEADLOCK_PRIORITY LOW; SET LOCK_TIMEOUT 2000;
`

// CountersSQL reads a member's cumulative counters: when the instance started; per log file of a
// user database its write stall, writes and bytes, and whether the database's local copy is a
// secondary or a primary; the same summed for tempdb; and the two commit waits. Per file, not summed
// per role: a database that changes role would move its whole history from one sum to the other.
const CountersSQL = readSession + `SELECT CONVERT(nvarchar(30), sqlserver_start_time, 126) FROM sys.dm_os_sys_info;
SELECT f.database_id, f.file_id,
       CASE WHEN f.database_id = 2 THEN N'tempdb' WHEN rs.is_primary_replica = 1 THEN N'primary'
            WHEN rs.is_primary_replica = 0 THEN N'secondary' ELSE N'other' END,
       CAST(f.io_stall_write_ms AS bigint), CAST(f.num_of_writes AS bigint), CAST(f.num_of_bytes_written AS bigint)
FROM sys.dm_io_virtual_file_stats(NULL, NULL) f
JOIN sys.master_files mf ON mf.database_id = f.database_id AND mf.file_id = f.file_id
LEFT JOIN sys.dm_hadr_database_replica_states rs ON rs.database_id = f.database_id AND rs.is_local = 1
WHERE mf.type = 1 OR f.database_id = 2;
SELECT wait_type, CAST(wait_time_ms AS bigint), CAST(waiting_tasks_count AS bigint)
FROM sys.dm_os_wait_stats WHERE wait_type IN (N'HADR_SYNC_COMMIT', N'WRITELOG');`

// CopiesSQL reads, on a member, the other copies of its primaries: group, server, mode, connection,
// state. Once a minute.
const CopiesSQL = readSession + `SELECT ag.name, ar.replica_server_name, ISNULL(ar.availability_mode_desc, N''), ISNULL(ars.connected_state_desc, N''),
       ISNULL(drs.synchronization_state_desc, N''), CAST(ISNULL(drs.is_suspended, 0) AS bit)
FROM sys.dm_hadr_availability_replica_states l
JOIN sys.availability_groups ag ON ag.group_id = l.group_id
JOIN sys.availability_replicas ar ON ar.group_id = l.group_id AND ar.replica_id <> l.replica_id
LEFT JOIN sys.dm_hadr_availability_replica_states ars ON ars.replica_id = ar.replica_id
LEFT JOIN sys.dm_hadr_database_replica_states drs ON drs.replica_id = ar.replica_id
WHERE l.is_local = 1 AND l.role = 1;`

// File is one log (or tempdb) file's cumulative writes.
type File struct {
	Kind                   string
	StallMs, Writes, Bytes int64
}

// Wait is one wait type's cumulative time and count.
type Wait struct{ Ms, N int64 }

// Counters is one reading of CountersSQL.
type Counters struct {
	Started string
	Files   map[[2]int64]File
	// Commit is HADR_SYNC_COMMIT, LogWait WRITELOG.
	Commit, LogWait Wait
}

// Copy is another member's copy of one of a member's primaries.
type Copy struct {
	Group, Server, Mode, Connected, State string
	Suspended                             bool
}

// Reader reads a member. It has no way to send anything else.
type Reader interface {
	Counters(ctx context.Context, t instanceset.Target) (*Counters, error)
	Copies(ctx context.Context, t instanceset.Target) ([]Copy, error)
}

// readBound bounds one read (section 2.1). readCap ends a read of a member that accepted the
// connection and stopped answering: a context alone does not end the driver's login phase.
const (
	readBound = 3 * time.Second
	readCap   = 5 * time.Second
)

// Pool is the Reader over TDS: one connection per member, kept between reads, its own, so neither the
// member checks nor the capacity sampler wait for it.
type Pool struct {
	mu  sync.Mutex
	dbs map[string]*memberDB
}

type memberDB struct {
	db         *sql.DB
	host       string
	credential uint64
}

func (p *Pool) member(t instanceset.Target) (*sql.DB, error) {
	h := fnv.New64a()
	_, _ = h.Write([]byte(t.User + "\x00" + t.Password))
	key := net.JoinHostPort(t.Host, strconv.Itoa(t.Port))
	p.mu.Lock()
	defer p.mu.Unlock()
	if m, ok := p.dbs[key]; ok {
		if m.credential == h.Sum64() {
			return m.db, nil
		}
		_ = m.db.Close()
	}
	u := &url.URL{Scheme: "sqlserver", User: url.UserPassword(t.User, t.Password), Host: key}
	q := url.Values{}
	q.Set("database", "master")
	q.Set("encrypt", "true")
	q.Set("TrustServerCertificate", "true")
	q.Set("connection timeout", strconv.Itoa(int(readCap/time.Second)))
	q.Set("dial timeout", "3")
	q.Set("app name", "mssql-operator-health")
	u.RawQuery = q.Encode()
	db, err := sql.Open("sqlserver", u.String())
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	db.SetConnMaxIdleTime(10 * time.Minute)
	if p.dbs == nil {
		p.dbs = map[string]*memberDB{}
	}
	p.dbs[key] = &memberDB{db: db, host: t.Host, credential: h.Sum64()}
	return db, nil
}

// Forget closes the connections to hosts not in keep.
func (p *Pool) Forget(keep map[string]bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for k, m := range p.dbs {
		if !keep[m.host] {
			_ = m.db.Close()
			delete(p.dbs, k)
		}
	}
}

func (p *Pool) query(ctx context.Context, t instanceset.Target, batch string, read func(*sql.Rows) error) error {
	db, err := p.member(t)
	if err != nil {
		return sanitize(err)
	}
	ctx, cancel := context.WithTimeout(ctx, readBound)
	defer cancel()
	rows, err := db.QueryContext(ctx, batch)
	if err != nil {
		return sanitize(err)
	}
	defer func() { _ = rows.Close() }()
	if err := read(rows); err != nil {
		return sanitize(err)
	}
	return sanitize(rows.Err())
}

var errShape = errors.New("a result set is missing")

func nextSet(rows *sql.Rows) error {
	if rows.NextResultSet() {
		return nil
	}
	if err := rows.Err(); err != nil {
		return err
	}
	return errShape
}

// Counters implements Reader.
func (p *Pool) Counters(ctx context.Context, t instanceset.Target) (*Counters, error) {
	c := &Counters{Files: map[[2]int64]File{}}
	err := p.query(ctx, t, CountersSQL, func(rows *sql.Rows) error {
		for rows.Next() {
			if err := rows.Scan(&c.Started); err != nil {
				return err
			}
		}
		if err := nextSet(rows); err != nil {
			return err
		}
		for rows.Next() {
			var k [2]int64
			var f File
			if err := rows.Scan(&k[0], &k[1], &f.Kind, &f.StallMs, &f.Writes, &f.Bytes); err != nil {
				return err
			}
			c.Files[k] = f
		}
		if err := nextSet(rows); err != nil {
			return err
		}
		for rows.Next() {
			var name string
			var w Wait
			if err := rows.Scan(&name, &w.Ms, &w.N); err != nil {
				return err
			}
			if name == "WRITELOG" {
				c.LogWait = w
			} else {
				c.Commit = w
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return c, nil
}

// Copies implements Reader.
func (p *Pool) Copies(ctx context.Context, t instanceset.Target) ([]Copy, error) {
	out := []Copy{}
	err := p.query(ctx, t, CopiesSQL, func(rows *sql.Rows) error {
		for rows.Next() {
			var c Copy
			if err := rows.Scan(&c.Group, &c.Server, &c.Mode, &c.Connected, &c.State, &c.Suspended); err != nil {
				return err
			}
			out = append(out, c)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// sanitize keeps a server error's number and text and nothing of a connection string.
func sanitize(err error) error {
	if err == nil || errors.Is(err, errShape) {
		return err
	}
	var me mssql.Error
	if errors.As(err, &me) {
		return fmt.Errorf("sql error %d: %s", me.Number, me.Message)
	}
	var ne net.Error
	if errors.Is(err, context.DeadlineExceeded) || (errors.As(err, &ne) && ne.Timeout()) {
		return errors.New("no answer within the read bound")
	}
	return errors.New("connection failed")
}
