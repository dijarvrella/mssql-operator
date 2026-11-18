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

package rg

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	mssql "github.com/microsoft/go-mssqldb"

	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

// PoolStats and GroupStats are the Resource Governor counters of one member (cumulative since the
// statistics were last reset, normally since SQL Server started).
type PoolStats struct {
	Name                            string
	CPUUsageMs, CPUViolationDelayMs int64
}

// GroupStats are one workload group's counters.
type GroupStats struct {
	Name, Pool                           string
	CPUUsageMs, Requests, QueuedTotal    int64
	QueuedNow, ActiveNow                 int64
	CPULimitViolations, ReducedMemgrants int64
}

// Stats is what the metrics carry.
type Stats struct {
	Pools  []PoolStats
	Groups []GroupStats
}

// Session is one held connection: statements run on it are not re-classified, so it stays usable
// even when a new classifier makes every new login slow (the rescue of a member).
type Session interface {
	Exec(ctx context.Context, batch string) error
	QueryString(ctx context.Context, query string) (string, error)
	Close() error
}

// SQL is the operator's access to one member for Resource Governor.
type SQL interface {
	// Observe reads the configuration (normalized) and the counters in one batch.
	Observe(ctx context.Context, t instanceset.Target) (*Member, *Stats, error)
	// Hold opens a session now and keeps it.
	Hold(ctx context.Context, t instanceset.Target) (Session, error)
	// DAC opens a dedicated administrator connection (admin: protocol, TCP 1434).
	DAC(ctx context.Context, t instanceset.Target) (Session, error)
	// LoginProbe performs n fresh logins (no pooling) and returns the mean time per login.
	LoginProbe(ctx context.Context, t instanceset.Target, n int) (time.Duration, error)
	// TenantProbe logs in as a tenant with the given application name and keeps the session open
	// until the returned closer is closed (its workload group is read meanwhile).
	TenantProbe(ctx context.Context, t instanceset.Target, user, password, database, app string) (io.Closer, error)
}

// ObserveSQL reads the configuration and the counters. Result sets: configuration, pools, groups,
// pool counters, group counters.
const ObserveSQL = `SET NOCOUNT ON;
SELECT CONVERT(int, c.is_enabled),
       ISNULL(OBJECT_SCHEMA_NAME(c.classifier_function_id) + N'.' + OBJECT_NAME(c.classifier_function_id), N''),
       CONVERT(int, d.is_reconfiguration_pending),
       ISNULL(OBJECT_DEFINITION(OBJECT_ID(N'dbo.` + ClassifierName + `')), N''),
       ISNULL((SELECT CONVERT(int, value_in_use) FROM sys.configurations WHERE name = N'max degree of parallelism'), 0)
FROM sys.resource_governor_configuration AS c CROSS JOIN sys.dm_resource_governor_configuration AS d;
SELECT name, min_cpu_percent, max_cpu_percent, cap_cpu_percent, min_memory_percent, max_memory_percent
FROM sys.resource_governor_resource_pools WHERE pool_id > 2;
SELECT g.name, p.name, g.max_dop, CONVERT(int, g.request_max_memory_grant_percent_numeric), g.group_max_requests
FROM sys.resource_governor_workload_groups AS g JOIN sys.resource_governor_resource_pools AS p ON p.pool_id = g.pool_id
WHERE g.group_id > 2;
SELECT name, total_cpu_usage_ms, total_cpu_violation_delay_ms FROM sys.dm_resource_governor_resource_pools WHERE pool_id > 2;
SELECT g.name, p.name, g.total_cpu_usage_ms, g.total_request_count, g.total_queued_request_count, g.queued_request_count,
       g.active_request_count, g.total_cpu_limit_violation_count, g.total_reduced_memgrant_count
FROM sys.dm_resource_governor_workload_groups AS g JOIN sys.dm_resource_governor_resource_pools AS p ON p.pool_id = g.pool_id
WHERE g.group_id > 2;`

// VersionOf extracts the classifier version from a function definition ("" when empty).
func VersionOf(definition string) string {
	if definition == "" {
		return ""
	}
	i := strings.Index(definition, "version: ")
	if i < 0 || len(definition) < i+9+12 {
		return "unknown"
	}
	return definition[i+9 : i+9+12]
}

// TDS is the real SQL implementation over go-mssqldb.
type TDS struct{}

func dsn(t instanceset.Target, host, database, app string, timeout int) string {
	u := &url.URL{Scheme: "sqlserver", User: url.UserPassword(t.User, t.Password), Host: host}
	v := url.Values{}
	v.Set("database", database)
	v.Set("encrypt", "true")
	v.Set("TrustServerCertificate", "true")
	v.Set("connection timeout", strconv.Itoa(timeout))
	v.Set("dial timeout", "3")
	v.Set("app name", app)
	u.RawQuery = v.Encode()
	return u.String()
}

// sanitize turns a driver error into one that carries no secret but says what kind of failure it
// was: a server error keeps its number and message; anything else keeps its class (SQLOP-6: on
// real SQL Server every non-server error read "connection failed", which hid the cause of the
// Resource Governor test failures in run 44233465469 and would hide why a rollback was triggered).
// The connection string (password) never appears: a *url.Error is reported by class only, and
// quoted values in driver messages are removed.
func sanitize(err error) error {
	if err == nil {
		return nil
	}
	var me mssql.Error
	if errors.As(err, &me) {
		return fmt.Errorf("sql error %d: %s (class %d)", me.Number, me.Message, me.Class)
	}
	var oe observeError
	var ue *url.Error
	var se mssql.StreamError
	var ne net.Error
	var op *net.OpError
	switch {
	case errors.As(err, &oe):
		return oe
	case errors.Is(err, context.DeadlineExceeded):
		return errors.New("timeout")
	case errors.Is(err, context.Canceled):
		return errors.New("canceled")
	case errors.As(err, &ue):
		return errors.New("connection failed (invalid connection settings)")
	case errors.As(err, &se):
		return fmt.Errorf("connection failed (TDS stream error: %s)", redact(se.Error()))
	case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		return errors.New("connection failed (closed by the server: EOF)")
	case errors.As(err, &op):
		return fmt.Errorf("connection failed (network: %s, timeout=%v)", op.Op, op.Timeout())
	case errors.As(err, &ne):
		return fmt.Errorf("connection failed (network, timeout=%v)", ne.Timeout())
	case strings.Contains(err.Error(), "tls:") || strings.Contains(err.Error(), "TLS"):
		return errors.New("connection failed (TLS handshake)")
	case strings.HasPrefix(err.Error(), "sql: "):
		return fmt.Errorf("driver: %s", redact(err.Error()))
	case strings.Contains(err.Error(), "login error"):
		return fmt.Errorf("connection failed (login: %s)", redact(err.Error()))
	}
	return fmt.Errorf("connection failed (%T)", rootErr(err))
}

// observeError is an error of the operator's own result-set handling (not of the driver).
type observeError struct{ msg string }

func (e observeError) Error() string { return e.msg }

var reQuoted = regexp.MustCompile(`"[^"]*"|'[^']*'`)

// redact removes quoted values from a driver message.
func redact(s string) string { return reQuoted.ReplaceAllString(s, `"…"`) }

func rootErr(err error) error {
	for {
		u := errors.Unwrap(err)
		if u == nil {
			return err
		}
		err = u
	}
}

// Per-read caps. go-mssqldb applies "connection timeout" to EVERY read, not only to the login (a
// 5 s cap cut every longer statement on real SQL Server: SQLOP-8 run 44219312407). Each cap is the
// call's own context bound plus a margin, never unbounded (the cap is what ends a call to an
// instance that accepts the connection and then never answers). Login probes keep a short cap: they
// only log in, and a login slower than that is exactly what they detect.
const (
	sessionBound  = 60 * time.Second // Session.Exec, the longest call on a held session
	queryBound    = 15 * time.Second // Session.QueryString
	observeBound  = 15 * time.Second
	loginProbeCap = 5 * time.Second
	readCapMargin = 5 * time.Second
)

func capSeconds(bound time.Duration) int { return int((bound + readCapMargin) / time.Second) }

func open(t instanceset.Target, host, database, app string, timeout int) (*sql.DB, error) {
	db, err := sql.Open("sqlserver", dsn(t, host, database, app, timeout))
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(0)
	return db, nil
}

type session struct {
	db   *sql.DB
	conn *sql.Conn
}

func (s *session) Exec(ctx context.Context, batch string) error {
	ctx, cancel := context.WithTimeout(ctx, sessionBound)
	defer cancel()
	_, err := s.conn.ExecContext(ctx, batch)
	return sanitize(err)
}

func (s *session) QueryString(ctx context.Context, query string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, queryBound)
	defer cancel()
	var out sql.NullString
	err := s.conn.QueryRowContext(ctx, query).Scan(&out)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return out.String, sanitize(err)
}

func (s *session) Close() error {
	_ = s.conn.Close()
	return s.db.Close()
}

func hold(ctx context.Context, t instanceset.Target, host string) (Session, error) {
	db, err := open(t, host, "master", "mssql-operator-rg", capSeconds(sessionBound))
	if err != nil {
		return nil, sanitize(err)
	}
	c, err := db.Conn(ctx)
	if err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("held session login: %w", sanitize(err))
	}
	return &session{db: db, conn: c}, nil
}

// Hold opens a held session to the member.
func (TDS) Hold(ctx context.Context, t instanceset.Target) (Session, error) {
	return hold(ctx, t, net.JoinHostPort(t.Host, strconv.Itoa(t.Port)))
}

// DAC opens the dedicated administrator connection: go-mssqldb's "admin" protocol dials TCP 1434
// on the host. From another pod this works only with sp_configure 'remote admin connections' = 1
// and the port open in the NetworkPolicy (spec.resourceGovernor.remoteDAC).
func (TDS) DAC(ctx context.Context, t instanceset.Target) (Session, error) {
	return hold(ctx, t, "admin:"+t.Host)
}

// LoginProbe measures n fresh logins and returns the median.
func (TDS) LoginProbe(ctx context.Context, t instanceset.Target, n int) (time.Duration, error) {
	samples := make([]time.Duration, 0, n)
	for range n {
		db, err := open(t, net.JoinHostPort(t.Host, strconv.Itoa(t.Port)), "master", "mssql-operator-rg-probe", int(loginProbeCap/time.Second))
		if err != nil {
			return 0, sanitize(err)
		}
		start := time.Now()
		err = db.PingContext(ctx)
		samples = append(samples, time.Since(start))
		_ = db.Close()
		if err != nil {
			return 0, fmt.Errorf("login probe: %w", sanitize(err))
		}
	}
	return Median(samples), nil
}

// Median of the samples (0 when none).
func Median(d []time.Duration) time.Duration {
	if len(d) == 0 {
		return 0
	}
	s := slices.Clone(d)
	slices.Sort(s)
	return s[len(s)/2]
}

// TenantProbe logs in as a tenant and keeps the session open.
func (TDS) TenantProbe(ctx context.Context, t instanceset.Target, user, password, database, app string) (io.Closer, error) {
	tt := instanceset.Target{Host: t.Host, Port: t.Port, User: user, Password: password}
	db, err := open(tt, net.JoinHostPort(t.Host, strconv.Itoa(t.Port)), database, app, int(loginProbeCap/time.Second))
	if err != nil {
		return nil, sanitize(err)
	}
	c, err := db.Conn(ctx)
	if err != nil {
		_ = db.Close()
		return nil, sanitize(err)
	}
	return &session{db: db, conn: c}, nil
}

// Observe runs ObserveSQL.
func (TDS) Observe(ctx context.Context, t instanceset.Target) (*Member, *Stats, error) {
	db, err := open(t, net.JoinHostPort(t.Host, strconv.Itoa(t.Port)), "master", "mssql-operator-rg", capSeconds(observeBound))
	if err != nil {
		return nil, nil, fmt.Errorf("observe open: %w", sanitize(err))
	}
	defer func() { _ = db.Close() }()
	ctx, cancel := context.WithTimeout(ctx, observeBound)
	defer cancel()
	rows, err := db.QueryContext(ctx, ObserveSQL)
	if err != nil {
		return nil, nil, fmt.Errorf("observe query: %w", sanitize(err))
	}
	defer func() { _ = rows.Close() }()
	m, st, err := scanObserve(rows)
	if err != nil {
		return nil, nil, fmt.Errorf("observe: %w", sanitize(err))
	}
	return m, st, nil
}

func scanObserve(rows *sql.Rows) (*Member, *Stats, error) {
	m := &Member{}
	st := &Stats{}
	if rows.Next() {
		var enabled, pending int
		var classifier, def string
		if err := rows.Scan(&enabled, &classifier, &pending, &def, &m.ServerMaxDOP); err != nil {
			return nil, nil, observeError{"reading the configuration row: " + sanitize(err).Error()}
		}
		m.Enabled, m.ReconfigurePending = enabled == 1, pending == 1
		m.FunctionVersion = VersionOf(def)
		switch {
		case classifier == "":
		case strings.EqualFold(classifier, "dbo."+ClassifierName):
			m.Classifier = m.FunctionVersion
		default:
			m.Classifier = "foreign:" + classifier
		}
	}
	// Drain the configuration set (one row). go-mssqldb reports a next result set only once Next
	// has read to the end of the current one (HasNextResultSet is true only after that); reading
	// one row with Next and then calling NextResultSet found no next set on every real instance
	// ("the pools result set is missing", harness run 44284994153). The fake SQL client never ran
	// this code.
	for rows.Next() {
	}
	next := func() bool { return rows.NextResultSet() }
	if !next() {
		if err := rows.Err(); err != nil {
			return nil, nil, err
		}
		return nil, nil, observeError{"the pools result set is missing"}
	}
	for rows.Next() {
		var p Pool
		if err := rows.Scan(&p.Name, &p.MinCPU, &p.MaxCPU, &p.CapCPU, &p.MinMemory, &p.MaxMemory); err != nil {
			return nil, nil, observeError{"reading a resource pool row: " + sanitize(err).Error()}
		}
		m.Pools = append(m.Pools, p)
	}
	if !next() {
		if err := rows.Err(); err != nil {
			return nil, nil, err
		}
		return nil, nil, observeError{"the workload groups result set is missing"}
	}
	for rows.Next() {
		var g Group
		if err := rows.Scan(&g.Name, &g.Pool, &g.MaxDOP, &g.RequestMaxMemory, &g.MaxRequests); err != nil {
			return nil, nil, observeError{"reading a workload group row: " + sanitize(err).Error()}
		}
		m.Groups = append(m.Groups, g)
	}
	if next() {
		for rows.Next() {
			var p PoolStats
			if err := rows.Scan(&p.Name, &p.CPUUsageMs, &p.CPUViolationDelayMs); err != nil {
				return nil, nil, observeError{"reading a pool statistics row: " + sanitize(err).Error()}
			}
			st.Pools = append(st.Pools, p)
		}
	}
	if next() {
		for rows.Next() {
			var g GroupStats
			if err := rows.Scan(&g.Name, &g.Pool, &g.CPUUsageMs, &g.Requests, &g.QueuedTotal, &g.QueuedNow, &g.ActiveNow, &g.CPULimitViolations, &g.ReducedMemgrants); err != nil {
				return nil, nil, observeError{"reading a group statistics row: " + sanitize(err).Error()}
			}
			st.Groups = append(st.Groups, g)
		}
	}
	return m, st, rows.Err()
}

// SessionGroupSQL returns the workload group of the session with the given application name.
func SessionGroupSQL(app string) string {
	return "SELECT TOP (1) g.name FROM sys.dm_exec_sessions AS s JOIN sys.resource_governor_workload_groups AS g ON g.group_id = s.group_id WHERE s.program_name = " + qs(app) + " ORDER BY s.login_time DESC;"
}
