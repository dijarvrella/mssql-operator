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

// Package capacity measures each SQL member once a minute and decides whether the set should get
// another member (decision S6, docs/design/18-scale-out.md section 8, SQLOP-20). It only
// recommends: the result is the SQLInstanceSet condition ScaleOutRecommended, a Warning event when
// it turns True, and Prometheus metrics. Nothing is added or changed (that is
// --allow-automatic-scale-out, a later step).
package capacity

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"sync"
	"time"

	mssql "github.com/microsoft/go-mssqldb"

	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

// Raw is one reading of a member's DMVs.
type Raw struct {
	// ProcessCPUms is SQL Server's own process CPU time since it started (kernel + user,
	// sys.dm_os_sys_info), and Ticks the instance's millisecond clock read in the same row: the
	// CPU used between two readings is their difference, whatever the instance believes its CPU
	// count is (in a container it sees the node's CPUs, not its limit).
	ProcessCPUms int64
	Ticks        int64
	// MaxWorkers is max worker threads in effect; Workers the workers running a task now on the
	// online schedulers (active_workers_count). Not current_workers_count: that also counts idle
	// workers the pool keeps after a burst (77 of 256, 30%, on an idle dev member in run
	// 45476830497), so a member would look busy long after the work ended.
	MaxWorkers int64
	Workers    int64
	// HADRRequests are requests running availability group work now (HADR*, DB MIRROR*,
	// PARALLEL REDO*): reported with the workers, the rule uses all workers (HADR threads come from
	// the same pool, and the pool running out is what stalls synchronization).
	HADRRequests int64
	// PLE is Page Life Expectancy (s, Buffer Manager); GrantsPending is Memory Grants Pending.
	PLE           int64
	GrantsPending int64
	// Copies is the number of availability group replicas on this member.
	Copies int64
	// DataVolumePercent is the fullest volume holding a data file (sys.dm_os_volume_stats).
	DataVolumePercent float64
}

// SampleSQL is the one batch a sample costs. counter_name and object_name are nchar: '=' and LIKE
// ignore the padding. The data volume reading applies sys.dm_os_volume_stats only to the data
// files of ONLINE databases, listed in a statement of its own, and the batch runs LOW: it never
// waits on a database being restored while holding a sys.sysbrickfiles lock, the deadlock that
// made a member restore the victim on production 2026-12-04 (SQLOP-32).
const SampleSQL = `SET NOCOUNT ON; SET DEADLOCK_PRIORITY LOW; SET LOCK_TIMEOUT 5000;
DECLARE @f TABLE (database_id int NOT NULL, file_id int NOT NULL);
INSERT INTO @f (database_id, file_id) SELECT mf.database_id, mf.file_id FROM sys.master_files mf
WHERE mf.type = 0 AND mf.database_id IN (SELECT d.database_id FROM sys.databases d WHERE d.state = 0);
SELECT CAST(i.process_kernel_time_ms + i.process_user_time_ms AS bigint), CAST(i.ms_ticks AS bigint),
  CAST(i.max_workers_count AS bigint),
  ISNULL((SELECT SUM(CAST(s.active_workers_count AS bigint)) FROM sys.dm_os_schedulers s WHERE s.status = N'VISIBLE ONLINE'), 0),
  (SELECT COUNT_BIG(*) FROM sys.dm_exec_requests r WHERE r.command LIKE N'HADR%' OR r.command LIKE N'DB MIRROR%' OR r.command LIKE N'PARALLEL REDO%'),
  ISNULL((SELECT MAX(CAST(p.cntr_value AS bigint)) FROM sys.dm_os_performance_counters p
    WHERE p.object_name LIKE N'%Buffer Manager%' AND p.counter_name = N'Page life expectancy'), -1),
  ISNULL((SELECT MAX(CAST(p.cntr_value AS bigint)) FROM sys.dm_os_performance_counters p
    WHERE p.object_name LIKE N'%Memory Manager%' AND p.counter_name = N'Memory Grants Pending'), -1),
  (SELECT COUNT_BIG(*) FROM sys.dm_hadr_availability_replica_states rs WHERE rs.is_local = 1),
  ISNULL((SELECT MAX(CAST(100.0 * (v.total_bytes - v.available_bytes) / NULLIF(v.total_bytes, 0) AS float))
    FROM @f f CROSS APPLY sys.dm_os_volume_stats(f.database_id, f.file_id) v), -1)
FROM sys.dm_os_sys_info i;`

// Sampler reads one member.
type Sampler interface {
	Sample(ctx context.Context, t instanceset.Target) (*Raw, error)
}

// sampleTimeout bounds one sample; the per-read cap ends a member that accepted the connection and
// stopped answering (the context alone does not end go-mssqldb's login phase).
const (
	sampleTimeout = 10 * time.Second
	readCap       = 15 * time.Second
)

// Pool keeps ONE connection per member, logged in once and kept idle between samples (a new
// encrypted login cost ~0.12 CPU-s on a 1-CPU dev member, SQLOP-21): a new login happens only after
// a failure closed it. Logins counts them. It is not the group controller's member-check
// connection (#51, group.Pool.check): that one is a single connection per member, private to the
// group controller, and bounded at 10 s including the wait for it; a capacity sample queued on it
// would delay member checks into the false failures #51 removed. So the sampler keeps its own,
// with the same pattern: one more idle session per member, one login.
type Pool struct {
	mu  sync.Mutex
	dbs map[string]*memberDB
}

type memberDB struct {
	db     *sql.DB
	dialer *countingDialer
	// host and port are the member's address, compared as they are (an IPv6 address has colons).
	host string
	port int
}

// countingDialer counts the connections it opens (each one is a login).
type countingDialer struct {
	mu    sync.Mutex
	dials int64
}

func (d *countingDialer) DialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	c, err := (&net.Dialer{}).DialContext(ctx, network, addr)
	if err == nil {
		d.mu.Lock()
		d.dials++
		d.mu.Unlock()
	}
	return c, err
}

func (d *countingDialer) count() int64 {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.dials
}

func dsn(t instanceset.Target) string {
	u := &url.URL{Scheme: "sqlserver", User: url.UserPassword(t.User, t.Password), Host: net.JoinHostPort(t.Host, strconv.Itoa(t.Port))}
	q := url.Values{}
	q.Set("database", "master")
	q.Set("encrypt", "true")
	q.Set("TrustServerCertificate", "true")
	q.Set("connection timeout", strconv.Itoa(int(readCap/time.Second)))
	q.Set("dial timeout", "3")
	q.Set("app name", "mssql-operator-capacity")
	u.RawQuery = q.Encode()
	return u.String()
}

func credKey(t instanceset.Target) string {
	return fmt.Sprintf("%s:%d/%s/%s", t.Host, t.Port, t.User, shortHash(t.Password))
}

// shortHash keeps the password out of map keys and logs (FNV-1a, not a secret store).
func shortHash(s string) string {
	h := uint64(14695981039346656037)
	for i := 0; i < len(s); i++ {
		h ^= uint64(s[i])
		h *= 1099511628211
	}
	return strconv.FormatUint(h, 16)
}

func (p *Pool) member(t instanceset.Target) (*memberDB, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.dbs == nil {
		p.dbs = map[string]*memberDB{}
	}
	k := credKey(t)
	if m, ok := p.dbs[k]; ok {
		return m, nil
	}
	// New credentials for the same address: close the old connection.
	for old, m := range p.dbs {
		if m.host == t.Host && m.port == t.Port {
			_ = m.db.Close()
			delete(p.dbs, old)
		}
	}
	conn, err := mssql.NewConnector(dsn(t))
	if err != nil {
		return nil, err
	}
	d := &countingDialer{}
	conn.Dialer = d
	db := sql.OpenDB(conn)
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	db.SetConnMaxIdleTime(10 * time.Minute)
	m := &memberDB{db: db, dialer: d, host: t.Host, port: t.Port}
	p.dbs[k] = m
	return m, nil
}

// Logins returns how many connections (logins) the member's sampler opened.
func (p *Pool) Logins(t instanceset.Target) int64 {
	m, err := p.member(t)
	if err != nil {
		return 0
	}
	return m.dialer.count()
}

// Forget closes the connections of addresses not in keep (pods gone, IPs changed).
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

// Sample implements Sampler.
func (p *Pool) Sample(ctx context.Context, t instanceset.Target) (*Raw, error) {
	m, err := p.member(t)
	if err != nil {
		return nil, sanitize(err)
	}
	ctx, cancel := context.WithTimeout(ctx, sampleTimeout)
	defer cancel()
	r := &Raw{}
	if err := m.db.QueryRowContext(ctx, SampleSQL).Scan(&r.ProcessCPUms, &r.Ticks, &r.MaxWorkers, &r.Workers,
		&r.HADRRequests, &r.PLE, &r.GrantsPending, &r.Copies, &r.DataVolumePercent); err != nil {
		return nil, sanitize(err)
	}
	return r, nil
}

// sanitize keeps a server error's number and text and nothing of a connection string.
func sanitize(err error) error {
	if err == nil {
		return nil
	}
	var me mssql.Error
	if errors.As(err, &me) {
		return fmt.Errorf("sql error %d: %s", me.Number, me.Message)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return errors.New("no answer within the sample bound")
	}
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		return errors.New("i/o timeout")
	}
	return errors.New("connection failed")
}
