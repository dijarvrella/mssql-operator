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

package group

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	mssql "github.com/microsoft/go-mssqldb"

	"github.com/dijarvrella/mssql-operator/internal/instanceset"
	"github.com/dijarvrella/mssql-operator/internal/logins"
	"github.com/dijarvrella/mssql-operator/internal/rg"
)

// checkSessionSQL starts both batches of the member check: the check never wins a deadlock
// against a tenant (DEADLOCK_PRIORITY LOW) and waits at most 2 s for a lock (error 1222), well
// inside its 10 s bound (SQLOP-21 #49). A lock timeout ends only its statement, and the batch would
// go on with the next one, so a later result set could be missing while the readers accept an
// absent optional set: XACT_ABORT ON makes 1222 abort the whole batch, so a check that lost a lock
// is "contended", never a partial snapshot (review of #57; TestSQLServerTenantLoginCheckLaterStatementLocked).
const checkSessionSQL = `SET NOCOUNT ON; SET XACT_ABORT ON; SET DEADLOCK_PRIORITY LOW; SET LOCK_TIMEOUT 2000;
`

// SnapshotSQL is the member check: databases, groups, replicas, open seeding rows, sessions per
// login, the Resource Governor (two sets) and last the instance's SYSUTCDATETIME(). It reads no
// login rows and resolves no principal (no sys.sql_logins, no SUSER_SNAME): on dev 2026-11-25 the
// check was chosen as deadlock victim every 30-60 s because sys.sql_logins.password_hash
// (LOGINPROPERTY) held a key lock on master.sys.sysxlgns while it waited for the login's metadata
// lock, which a tenant login upgrading its password hash held (Sch-M, "upgrade Sphinx hash") while
// it waited for that key. Those reads are LoginsSQL, a second batch.
//
// The availability group views are read once each into table variables (snapshotHADRSQL) and the
// result sets join those (SQLOP-33, prod 2026-12-18). The views are built on internal table-valued
// functions (DM_HADR_INTERNAL_WSFC_AGS, _WSFC_AG_REPLICAS, ...) that the optimizer costs at fixed
// guesses (1 or 100 rows), and a join of the views put them on the inner side of nested loops: with
// 86 groups and 258 replicas each one was run once per outer row. The plan flipped with the text:
// adding ar.availability_mode_desc (#81) took the replica statement from 12.5 k to 1.58 M logical
// reads and 0.2 s to 7.8 s of CPU on a (dm_exec_query_stats), the main part of the 10 s bound.
// Read one at a time the views cannot be joined against each other, whatever the plan.
const SnapshotSQL = checkSessionSQL + snapshotHADRSQL + `SELECT d.name, d.state_desc, d.recovery_model_desc,
       CAST(CASE WHEN d.group_database_id IS NULL THEN 0 ELSE 1 END AS bit),
       ISNULL(CAST(DATABASEPROPERTYEX(d.name, 'Updateability') AS nvarchar(20)), N''),
       CAST(CASE WHEN rs.last_log_backup_lsn IS NULL THEN 0 ELSE 1 END AS bit),
       d.is_trustworthy_on, d.is_db_chaining_on,
       ISNULL((SELECT SUM(CAST(mf.size AS bigint)) * 8 / 1024 FROM sys.master_files mf WHERE mf.database_id = d.database_id), 0)
FROM sys.databases d
LEFT JOIN sys.database_recovery_status rs ON rs.database_id = d.database_id
WHERE d.database_id > 4;
SELECT ag.name, CAST(ag.sequence_number AS nvarchar(30)),
       CAST(ISNULL(ag.required_synchronized_secondaries_to_commit, 0) AS int),
       ISNULL(rs.role_desc, N''), CONVERT(nvarchar(40), ag.group_id)
FROM @ag ag
LEFT JOIN @ars rs ON rs.group_id = ag.group_id AND rs.is_local = 1;
SELECT ag.name, ar.replica_server_name, CAST(ISNULL(ars.is_local, 0) AS bit),
       ISNULL(ars.role_desc, N''), ISNULL(ars.connected_state_desc, N''),
       ISNULL(drs.synchronization_state_desc, N''), CAST(ISNULL(drs.is_suspended, 0) AS bit),
       ISNULL(CAST(drs.last_hardened_lsn AS nvarchar(40)), N''),
       ISNULL(CAST(drs.end_of_log_lsn AS nvarchar(40)), N''),
       ISNULL(drs.suspend_reason_desc, N''), ISNULL(drs.database_state_desc, N''),
       CAST(ISNULL(ar.session_timeout, 0) AS int), ISNULL(ar.availability_mode_desc, N'')
FROM @ag ag
JOIN @ar ar ON ar.group_id = ag.group_id
LEFT JOIN @ars ars ON ars.replica_id = ar.replica_id
LEFT JOIN @drs drs ON drs.replica_id = ar.replica_id;
SELECT ag.name, ar.replica_server_name, ISNULL(s.current_state, N''),
       CONVERT(nvarchar(30), DATEADD(minute, -DATEPART(TZOFFSET, SYSDATETIMEOFFSET()), s.start_time), 126)
FROM sys.dm_hadr_automatic_seeding s
JOIN @ag ag ON ag.group_id = s.ag_id
JOIN @ar ar ON ar.replica_id = s.ag_remote_replica_id
WHERE s.is_source = 1 AND s.completion_time IS NULL AND s.start_time > DATEADD(minute, -120, SYSDATETIME());
SELECT login_name, COUNT(*) FROM sys.dm_exec_sessions WHERE is_user_process = 1 GROUP BY login_name;
SELECT CONVERT(int, c.is_enabled),
       ISNULL(OBJECT_SCHEMA_NAME(d.classifier_function_id) + N'.' + OBJECT_NAME(d.classifier_function_id), N''),
       ISNULL(OBJECT_DEFINITION(d.classifier_function_id), N''),
       CONVERT(int, d.is_reconfiguration_pending)
FROM sys.resource_governor_configuration AS c CROSS JOIN sys.dm_resource_governor_configuration AS d;
SELECT g.name, p.name FROM sys.dm_resource_governor_workload_groups AS g
JOIN sys.dm_resource_governor_resource_pools AS p ON p.pool_id = g.pool_id WHERE g.group_id > 2;
SELECT CONVERT(nvarchar(30), SYSUTCDATETIME(), 126);`

// snapshotHADRSQL reads each availability group view once, on its own, into a table variable
// (no result set: NOCOUNT ON); SnapshotSQL joins the copies (SQLOP-33). Column names are the
// views' own, so the result sets read as before. No key or NOT NULL constraint (review of #86):
// a NULL or a repeated id in a view must not fail the whole check (msg 515 / 2627 under
// XACT_ABORT); every row is copied as the view shows it and the joins treat it as the old joins of
// the views did. The clustered indexes are not unique.
const snapshotHADRSQL = `DECLARE @ag TABLE (group_id uniqueidentifier NULL, name sysname NULL,
       sequence_number bigint NULL, required_synchronized_secondaries_to_commit int NULL, INDEX ix CLUSTERED (group_id));
DECLARE @ar TABLE (replica_id uniqueidentifier NULL, group_id uniqueidentifier NULL,
       replica_server_name nvarchar(256) NULL, session_timeout int NULL, availability_mode_desc nvarchar(60) NULL,
       INDEX ix CLUSTERED (replica_id));
DECLARE @ars TABLE (replica_id uniqueidentifier NULL, group_id uniqueidentifier NULL,
       is_local bit NULL, role_desc nvarchar(60) NULL, connected_state_desc nvarchar(60) NULL, INDEX ix CLUSTERED (replica_id));
DECLARE @drs TABLE (replica_id uniqueidentifier NULL, synchronization_state_desc nvarchar(60) NULL,
       is_suspended bit NULL, last_hardened_lsn numeric(25,0) NULL, end_of_log_lsn numeric(25,0) NULL,
       suspend_reason_desc nvarchar(60) NULL, database_state_desc nvarchar(60) NULL);
INSERT @ag SELECT ag.group_id, ag.name, ag.sequence_number, ag.required_synchronized_secondaries_to_commit
FROM sys.availability_groups ag;
INSERT @ar SELECT ar.replica_id, ar.group_id, ar.replica_server_name, ar.session_timeout, ar.availability_mode_desc
FROM sys.availability_replicas ar;
INSERT @ars SELECT rs.replica_id, rs.group_id, rs.is_local, rs.role_desc, rs.connected_state_desc
FROM sys.dm_hadr_availability_replica_states rs;
INSERT @drs SELECT drs.replica_id, drs.synchronization_state_desc, drs.is_suspended, drs.last_hardened_lsn,
       drs.end_of_log_lsn, drs.suspend_reason_desc, drs.database_state_desc
FROM sys.dm_hadr_database_replica_states drs;
`

// LoginsSQL reads the SQL logins (password hashes: held in memory only, never logged) and the
// database owners' names, after SnapshotSQL answered. Contended (1205, 1222), it leaves the
// snapshot's logins unknown for that pass (MemberSnapshot.LoginsUnknown); the check still answered.
const LoginsSQL = checkSessionSQL + `SELECT l.name, CONVERT(nvarchar(200), l.sid, 1), ISNULL(CONVERT(nvarchar(400), l.password_hash, 1), N''), CAST(l.is_disabled AS bit),
       CAST(CASE WHEN EXISTS (SELECT 1 FROM sys.server_permissions p WHERE p.grantee_principal_id = l.principal_id
            AND p.permission_name = N'VIEW ANY DATABASE' AND p.state = 'D') THEN 1 ELSE 0 END AS bit)
FROM sys.sql_logins l WHERE l.name NOT LIKE N'##%' AND l.name <> N'sa';
SELECT d.name, ISNULL(SUSER_SNAME(d.owner_sid), N'') FROM sys.databases d WHERE d.database_id > 4;`

// MaxSeedHold is the upper bound for treating an automatic seeding operation without a completion
// time as running (the 120 minutes in the fourth result set of SnapshotSQL). The DMV has no
// last-activity column; the cap is sized from the data instead: the largest group database today
// is 66.5 GB (placement plan, 2026-11-17), which seeds in about 56 min at 20 MB/s and in under
// 2 h down to ~10 MB/s. A row older than that no longer holds a seeding slot or the seed Lease, so
// log backups of that database are skipped for at most 2 h, not a day.
const MaxSeedHold = 2 * time.Hour

// Pool keeps one small connection pool per member (at most 2 open connections each), shared by
// the statements of every group, and one connection per member for the member check (Snapshot).
type Pool struct {
	// MaxConns bounds the connections per member, login and bound (0 = 2). With more than two
	// reconcile workers it is their number: a statement never waits for another group's slow one in
	// the pool, where it would use up its own bound (execTimeout) unsent (SQLOP-33).
	MaxConns int

	mu     sync.Mutex
	dbs    map[string]*sql.DB
	checks map[string]*checkDB
}

func poolKey(t instanceset.Target) string {
	sum := sha256.Sum256([]byte(t.User + "\x00" + t.Password))
	return fmt.Sprintf("%s:%d/%x", t.Host, t.Port, sum[:8])
}

// Every call is bounded twice: by its context, and by a per-read cap on the connection
// ("connection timeout", which go-mssqldb applies to EVERY read, not only to the login). The cap is
// what ends a call to an instance that accepts the connection and then never answers (frozen,
// SIGSTOP): the context alone does not end the login phase (SQLOP-8 regression test). With a cap
// of 5 s every statement silent for longer than 5 s failed with an i/o timeout on real SQL Server
// (JOIN takes 8-13 s; SQLOP-8 run 44219312407), so each cap is now the call's own context bound
// plus a margin.
const (
	execTimeout     = 60 * time.Second
	snapshotTimeout = 10 * time.Second
	queryTimeout    = 30 * time.Second
	readCapMargin   = 5 * time.Second
)

// poolDSN is the connection string of the group pool with the given per-read cap.
func poolDSN(t instanceset.Target, readCap time.Duration) string {
	u := &url.URL{Scheme: "sqlserver", User: url.UserPassword(t.User, t.Password), Host: net.JoinHostPort(t.Host, strconv.Itoa(t.Port))}
	q := url.Values{}
	q.Set("database", "master")
	q.Set("encrypt", "true")
	q.Set("TrustServerCertificate", "true")
	q.Set("connection timeout", strconv.Itoa(int(readCap/time.Second)))
	q.Set("dial timeout", "3")
	q.Set("app name", "mssql-operator-groups")
	u.RawQuery = q.Encode()
	return u.String()
}

func (p *Pool) db(t instanceset.Target, bound time.Duration) (*sql.DB, error) {
	readCap := bound + readCapMargin
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.dbs == nil {
		p.dbs = map[string]*sql.DB{}
	}
	k := poolKey(t) + "/" + readCap.String()
	if db, ok := p.dbs[k]; ok {
		return db, nil
	}
	// A new key for the same address (rotated password, new pod on a reused IP): close the old pool.
	prefix := fmt.Sprintf("%s:%d/", t.Host, t.Port)
	for old, db := range p.dbs {
		if strings.HasPrefix(old, prefix) && !strings.HasPrefix(old, poolKey(t)+"/") {
			_ = db.Close()
			delete(p.dbs, old)
		}
	}
	db, err := sql.Open("sqlserver", poolDSN(t, readCap))
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(max(p.MaxConns, 2))
	db.SetMaxIdleConns(1)
	db.SetConnMaxIdleTime(2 * time.Minute)
	p.dbs[k] = db
	return db, nil
}

func sanitize(err error) error {
	if err == nil {
		return nil
	}
	var me mssql.Error
	if errors.As(err, &me) {
		return fmt.Errorf("sql error %d: %s", me.Number, me.Message)
	}
	return errors.New("connection failed")
}

// Exec runs one batch.
func (p *Pool) Exec(ctx context.Context, t instanceset.Target, batch string) error {
	db, err := p.db(t, execTimeout)
	if err != nil {
		return sanitize(err)
	}
	ctx, cancel := context.WithTimeout(ctx, execTimeout)
	defer cancel()
	_, err = db.ExecContext(ctx, batch)
	return sanitize(err)
}

// LoginCap bounds the TCP connect and every read of the login phase of a long statement's
// connection (review item 1): the long bound applies only once the login is proven.
var LoginCap = 15 * time.Second

// phasedConn applies its own deadlines. During connect and login: ONE deadline for the whole phase
// (LoginCap from the dial; review r3 item 5: a server that dribbles a byte at a time cannot stretch
// it). Once the login is proven: a per-read cap of the statement's bound. The driver's own
// "connection timeout" is 0 on this connection.
type phasedConn struct {
	net.Conn
	loginDeadline time.Time
	cap           atomic.Int64 // nanoseconds; 0 while logging in
}

func (c *phasedConn) deadline() time.Time {
	if d := c.cap.Load(); d > 0 {
		return time.Now().Add(time.Duration(d))
	}
	return c.loginDeadline
}

func (c *phasedConn) Read(b []byte) (int, error) {
	_ = c.SetReadDeadline(c.deadline())
	return c.Conn.Read(b)
}

func (c *phasedConn) Write(b []byte) (int, error) {
	_ = c.SetWriteDeadline(c.deadline())
	return c.Conn.Write(b)
}

type phasedDialer struct{ conn *phasedConn }

func (d *phasedDialer) DialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	deadline := time.Now().Add(LoginCap)
	nc, err := (&net.Dialer{Deadline: deadline}).DialContext(ctx, network, addr)
	if err != nil {
		return nil, err
	}
	pc := &phasedConn{Conn: nc, loginDeadline: deadline}
	d.conn = pc
	return pc, nil
}

// ExecWithin runs one long batch (the rejoin's BACKUP LOG / RESTORE LOG) on its own connection:
// connect and login bounded by LoginCap on the connection itself, then the statement under its own
// bound with a per-read cap of bound + readCapMargin. Callers run it in a tracked background job,
// never inside a reconcile (jobs.go).
func (p *Pool) ExecWithin(ctx context.Context, t instanceset.Target, batch string, bound time.Duration) error {
	dial := &phasedDialer{}
	conn, err := mssql.NewConnector(poolDSN(t, 0))
	if err != nil {
		return sanitize(err)
	}
	conn.Dialer = dial
	db := sql.OpenDB(conn)
	defer func() { _ = db.Close() }()
	db.SetMaxOpenConns(1)
	lctx, lcancel := context.WithTimeout(ctx, LoginCap)
	c, err := db.Conn(lctx)
	lcancel()
	if err != nil {
		return sanitize(err)
	}
	defer func() { _ = c.Close() }()
	if dial.conn != nil {
		dial.conn.cap.Store(int64(bound + readCapMargin)) // login proven: the statement's cap
	}
	ctx, cancel := context.WithTimeout(ctx, bound)
	defer cancel()
	_, err = c.ExecContext(ctx, batch)
	return sanitize(err)
}

// Snapshot runs SnapshotSQL: the member check. It runs on the member's own check connection,
// which stays logged in between checks (a new encrypted login cost ~0.12 CPU-s on a 1-CPU dev
// member, and on 2026-11-24 every check was a new login): a new login happens only after a failure
// closed the connection, and is counted (sqlop_member_check_logins_total). A failure is returned as
// a *CheckError that says whether the member could not be reached at all, did not finish the login
// in time, or was logged in and did not answer in time.
func (p *Pool) Snapshot(ctx context.Context, t instanceset.Target) (*MemberSnapshot, error) {
	start := time.Now()
	cd, err := p.check(t)
	if err != nil {
		return nil, &CheckError{Reason: CheckLoginFailed, Phase: "connect", Limit: snapshotTimeout, Err: sanitize(err)}
	}
	ctx, cancel := context.WithTimeout(ctx, snapshotTimeout)
	defer cancel()
	dials := cd.dialer.count()
	conn, err := cd.db.Conn(ctx) // logs in only when no connection is kept
	dialed := cd.dialer.count() != dials
	if err != nil {
		return nil, cd.connectError(ctx, err, time.Since(start), dialed)
	}
	if dialed {
		checkLogins.WithLabelValues(memberOf(ctx, t)).Inc()
	}
	// Close returns the connection to the check pool; database/sql keeps it unless the driver
	// marked it bad (a failed read), so the next check needs no login.
	defer func() { _ = conn.Close() }()
	snap, err := checkBatch(ctx, conn)
	if err != nil && contended(err) && time.Since(start) < snapshotTimeout/2 {
		// A lock the check lost is held for moments (a login's hash upgrade, a tenant's DDL):
		// read once more inside the bound before reporting it.
		snap, err = checkBatch(ctx, conn)
	}
	if err != nil {
		return nil, queryError(ctx, err, time.Since(start))
	}
	if err := loginsBatch(ctx, conn, snap); err != nil {
		if !contended(err) {
			return nil, queryError(ctx, err, time.Since(start))
		}
		snap.Logins, snap.LoginsUnknown = nil, true
		checkContended.WithLabelValues(memberOf(ctx, t), "logins").Inc()
		checkLog.Info("Member logins read contended; logins are not judged on this member this pass",
			"member", memberOf(ctx, t), "error", sanitize(err).Error(), "elapsedMs", time.Since(start).Milliseconds())
	}
	return snap, nil
}

func checkBatch(ctx context.Context, conn *sql.Conn) (*MemberSnapshot, error) {
	return readBatch(ctx, conn, SnapshotSQL)
}

// readBatch runs batch (SnapshotSQL, or a test's variant of it) and reads it as the member check.
func readBatch(ctx context.Context, conn *sql.Conn, batch string) (*MemberSnapshot, error) {
	rows, err := conn.QueryContext(ctx, batch)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	return readSnapshot(rows)
}

// loginsBatch runs LoginsSQL and fills snap's logins and database owners. Errors are returned as
// the driver gave them.
func loginsBatch(ctx context.Context, conn *sql.Conn, snap *MemberSnapshot) error {
	rows, err := conn.QueryContext(ctx, LoginsSQL)
	if err != nil {
		return err
	}
	defer func() { _ = rows.Close() }()
	got := map[string]logins.Observed{}
	for rows.Next() {
		var name, sid, hash string
		var o logins.Observed
		if err := rows.Scan(&name, &sid, &hash, &o.Disabled, &o.DenyViewDB); err != nil {
			return err
		}
		o.Name = name
		o.SID, _ = logins.ParseHex(sid)
		o.Hash, _ = logins.ParseHex(hash)
		got[strings.ToLower(name)] = o
	}
	if !rows.NextResultSet() {
		return shapeError(rows, "owner")
	}
	owners := map[string]string{}
	for rows.Next() {
		var name, owner string
		if err := rows.Scan(&name, &owner); err != nil {
			return err
		}
		owners[name] = owner
	}
	if err := rows.Err(); err != nil {
		return err
	}
	snap.Logins = got
	for name, owner := range owners {
		if d, ok := snap.Databases[name]; ok {
			d.Owner = owner
			snap.Databases[name] = d
		}
	}
	return nil
}

// readSnapshot reads SnapshotSQL's result sets. Errors are returned as the driver gave them (the
// caller classifies, then sanitizes): a read that timed out ends the result sets early, and is
// reported as the timeout it is, not as a missing result set.
func readSnapshot(rows *sql.Rows) (*MemberSnapshot, error) {
	snap := &MemberSnapshot{Databases: map[string]DatabaseInfo{}, Groups: map[string]*GroupInfo{}, Taken: time.Now()}
	for rows.Next() {
		var d DatabaseInfo
		if err := rows.Scan(&d.Name, &d.State, &d.RecoveryModel, &d.InGroup, &d.Updateability, &d.LogChain, &d.Trustworthy, &d.DBChaining, &d.SizeMB); err != nil {
			return nil, err
		}
		snap.Databases[d.Name] = d
	}
	if !rows.NextResultSet() {
		return nil, shapeError(rows, "group")
	}
	for rows.Next() {
		g := &GroupInfo{Replicas: map[string]ReplicaInfo{}}
		if err := rows.Scan(&g.Name, &g.Sequence, &g.Required, &g.LocalRole, &g.GroupID); err != nil {
			return nil, err
		}
		snap.Groups[g.Name] = g
	}
	if !rows.NextResultSet() {
		return nil, shapeError(rows, "replica")
	}
	for rows.Next() {
		var ag string
		var r ReplicaInfo
		if err := rows.Scan(&ag, &r.Server, &r.IsLocal, &r.Role, &r.Connected, &r.SyncState, &r.Suspended, &r.LastHardened, &r.EndOfLog, &r.SuspendReason, &r.DBState, &r.SessionTimeout, &r.Mode); err != nil {
			return nil, err
		}
		if g, ok := snap.Groups[ag]; ok {
			g.Replicas[r.Server] = r
		}
	}
	if err := readSeeding(rows, snap); err != nil {
		return nil, err
	}
	if err := readSessions(rows, snap); err != nil {
		return nil, err
	}
	if err := readResourceGovernor(rows, snap); err != nil {
		return nil, err
	}
	readInstanceTime(rows, snap)
	return snap, rows.Err()
}

// readInstanceTime reads the last result set: the instance's SYSUTCDATETIME().
func readInstanceTime(rows *sql.Rows, snap *MemberSnapshot) {
	if !rows.NextResultSet() {
		return
	}
	for rows.Next() {
		var v sql.NullString
		if rows.Scan(&v) == nil && v.Valid {
			if at, err := time.Parse("2006-01-02T15:04:05.9999999", v.String); err == nil {
				snap.NowUTC = at.UTC()
			}
		}
	}
}

func readSeeding(rows *sql.Rows, snap *MemberSnapshot) error {
	if rows.NextResultSet() {
		for rows.Next() {
			var ag, server, state string
			var start sql.NullString
			if err := rows.Scan(&ag, &server, &state, &start); err != nil {
				return sanitize(err)
			}
			if g, ok := snap.Groups[ag]; ok {
				if g.SeedingTo == nil {
					g.SeedingTo = map[string]bool{}
				}
				g.SeedingTo[server] = true
				if g.Seeding == nil {
					g.Seeding = map[string]SeedingInfo{}
				}
				at, _ := time.Parse("2006-01-02T15:04:05.999", start.String)
				g.Seeding[server] = SeedingInfo{State: state, StartUTC: at}
			}
		}
	}
	return nil
}

// readSessions reads the user sessions per login (sys.dm_exec_sessions: a DMV, no catalog lock).
func readSessions(rows *sql.Rows, snap *MemberSnapshot) error {
	snap.Logins = map[string]logins.Observed{}
	snap.Sessions = map[string]int{}
	if !rows.NextResultSet() {
		return nil
	}
	for rows.Next() {
		var name string
		var n int
		if err := rows.Scan(&name, &n); err != nil {
			return err
		}
		snap.Sessions[strings.ToLower(name)] = n
	}
	return nil
}

// Query runs a batch and returns every row of its first result set as strings.
func (p *Pool) Query(ctx context.Context, t instanceset.Target, batch string, args ...any) ([][]string, error) {
	return p.QueryWithin(ctx, t, queryTimeout, batch, args...)
}

// QueryWithin is Query bounded by bound instead of queryTimeout, on a connection whose per-read
// cap is bound plus the margin (a hung member ends the call in about bound, the login too).
func (p *Pool) QueryWithin(ctx context.Context, t instanceset.Target, bound time.Duration, batch string, args ...any) ([][]string, error) {
	db, err := p.db(t, bound)
	if err != nil {
		return nil, sanitize(err)
	}
	ctx, cancel := context.WithTimeout(ctx, bound)
	defer cancel()
	rows, err := db.QueryContext(ctx, batch, args...)
	if err != nil {
		return nil, sanitize(err)
	}
	defer func() { _ = rows.Close() }()
	cols, err := rows.Columns()
	if err != nil {
		return nil, sanitize(err)
	}
	var out [][]string
	for rows.Next() {
		vals := make([]sql.NullString, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, sanitize(err)
		}
		row := make([]string, len(cols))
		for i, v := range vals {
			row[i] = v.String
		}
		out = append(out, row)
	}
	return out, sanitize(rows.Err())
}

// readResourceGovernor reads the two result sets before the instance time: the EFFECTIVE state (classifier in effect
// and whether a reconfiguration is pending, from sys.dm_resource_governor_configuration; is_enabled
// from the catalog, which DISABLE and RECONFIGURE change at once) and the workload groups in effect
// with their pools (the join precondition, SQLOP-14).
func readResourceGovernor(rows *sql.Rows, snap *MemberSnapshot) error {
	snap.RG = ResourceGovernorInfo{Groups: map[string]string{}}
	if !rows.NextResultSet() {
		return nil
	}
	for rows.Next() {
		var enabled, pending int
		var name, def string
		if err := rows.Scan(&enabled, &name, &def, &pending); err != nil {
			return sanitize(err)
		}
		snap.RG.Enabled, snap.RG.Classifier, snap.RG.Pending = enabled == 1, name, pending == 1
		snap.RG.ClassifierVersion = rg.VersionOf(def)
	}
	if !rows.NextResultSet() {
		return nil
	}
	for rows.Next() {
		var g, p string
		if err := rows.Scan(&g, &p); err != nil {
			return sanitize(err)
		}
		snap.RG.Groups[strings.ToLower(g)] = p
	}
	return nil
}
