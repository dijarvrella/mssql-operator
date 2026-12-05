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

package move

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	mssql "github.com/microsoft/go-mssqldb"
	"github.com/microsoft/go-mssqldb/msdsn"
)

// readTimeout bounds every read; reads on the source also set LOCK_TIMEOUT so they never wait
// behind a backup writing msdb.
const readTimeout = 20 * time.Second

// TDS implements SQL over direct TDS connections (one short-lived connection per call; a move
// makes a few calls a minute).
//
// Every connection has a per-read cap ("connection timeout", which go-mssqldb applies to every
// read including the login): the call's own bound plus readCapMargin. It is what ends a call to an
// instance that accepts the connection and never answers; the context alone does not end the
// login phase (SQLOP-8 regression). A RESTORE, BACKUP or RECOVER runs on its own connection whose
// cap is its explicit bound (minutes to hours), watched for progress from a second connection with
// an ordinary cap.
type TDS struct{}

const (
	// readCapMargin is added to each call's bound to form its per-read cap.
	readCapMargin = 5 * time.Second
	// loginTimeout bounds dialling, TLS and login of a long statement's connection; only after
	// the login is proven complete does the connection get the statement's long deadline.
	loginTimeout = 15 * time.Second
)

// deadlineDialer dials TCP and puts an absolute deadline on every connection it makes: the login
// deadline first, extended by extend once the caller proved the login complete. Used for the long
// statements, whose connection has no per-read cap (that would be hours long).
type deadlineDialer struct {
	login time.Duration
	mu    sync.Mutex
	conns []net.Conn
}

func (d *deadlineDialer) DialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	c, err := (&net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}).DialContext(ctx, network, addr)
	if err != nil {
		return nil, err
	}
	if err := c.SetDeadline(time.Now().Add(d.login)); err != nil {
		_ = c.Close()
		return nil, err
	}
	d.mu.Lock()
	d.conns = append(d.conns, c)
	d.mu.Unlock()
	return c, nil
}

func (d *deadlineDialer) extend(until time.Time) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, c := range d.conns {
		if err := c.SetDeadline(until); err != nil {
			return err
		}
	}
	return nil
}

// open returns a one-connection pool. bound > 0 sets the per-read cap bound+readCapMargin (which
// also bounds the login); bound == 0 sets no per-read cap and requires dialer to bound the
// connection instead.
func (c TDS) open(t Target, database string, bound time.Duration) (*sql.DB, error) {
	return c.openWith(t, database, bound, nil)
}

func (c TDS) openWith(t Target, database string, bound time.Duration, dialer *deadlineDialer) (*sql.DB, error) {
	if database == "" {
		database = "master"
	}
	addr := net.JoinHostPort(t.Host, strconv.Itoa(t.Port))
	u := &url.URL{Scheme: "sqlserver", User: url.UserPassword(t.User, t.Password), Host: addr}
	q := url.Values{}
	q.Set("database", database)
	q.Set("encrypt", "true")
	q.Set("TrustServerCertificate", "true")
	if bound > 0 {
		q.Set("connection timeout", strconv.Itoa(int((bound+readCapMargin+time.Second-1)/time.Second)))
	}
	q.Set("dial timeout", "5")
	q.Set("app name", "mssql-operator-move")
	u.RawQuery = q.Encode()
	cfg, err := msdsn.Parse(u.String())
	if err != nil {
		return nil, err
	}
	if t.Production && t.Pin == "" {
		return nil, fmt.Errorf("refused: %s is a production source without a certificate pin; no connection is made", addr)
	}
	if pin := t.Pin; pin != "" {
		tc := &tls.Config{MinVersion: tls.VersionTLS12}
		if cfg.TLSConfig != nil {
			tc = cfg.TLSConfig.Clone()
		}
		// The chain of a self-signed certificate cannot be verified; the pin replaces it.
		tc.InsecureSkipVerify = true
		tc.VerifyPeerCertificate = pinVerifier(addr, pin)
		cfg.TLSConfig = tc
	}
	conn := mssql.NewConnectorConfig(cfg)
	if dialer != nil {
		conn.Dialer = dialer
	}
	db := sql.OpenDB(conn)
	db.SetMaxOpenConns(1)
	return db, nil
}

// pinVerifier accepts only a server certificate whose DER SHA-256 is pin.
func pinVerifier(addr, pin string) func([][]byte, [][]*x509.Certificate) error {
	return func(raw [][]byte, _ [][]*x509.Certificate) error {
		if len(raw) == 0 {
			return errors.New("the server presented no certificate")
		}
		sum := sha256.Sum256(raw[0])
		if !strings.EqualFold(hex.EncodeToString(sum[:]), pin) {
			return fmt.Errorf("the server certificate of %s does not match the pinned SHA-256", addr)
		}
		return nil
	}
}

// sanitize keeps the SQL error number and message and drops anything that could carry the
// connection string (and therefore a password).
func sanitize(err error) error {
	if err == nil {
		return nil
	}
	var me mssql.Error
	if errors.As(err, &me) {
		se := &SQLError{Number: me.Number, Message: me.Message}
		for _, e := range me.All {
			se.Numbers = append(se.Numbers, e.Number)
			if e.Number != 3013 && e.Number != me.Number && len(se.Message) < 400 {
				se.Message += " | " + e.Message
			}
		}
		return se
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return errors.New("timeout")
	}
	msg := err.Error()
	if i := strings.Index(msg, "sqlserver://"); i >= 0 {
		msg = msg[:i] + "<connection string removed>"
	}
	return errors.New(msg)
}

// SQLError is a SQL Server error with its number.
type SQLError struct {
	Number int32
	// Numbers holds every error number of the batch (RESTORE reports the cause, e.g. 4305, before
	// the closing 3013).
	Numbers []int32
	Message string
}

// Has reports whether the error carries the number.
func (e *SQLError) Has(n int32) bool {
	return e.Number == n || slices.Contains(e.Numbers, n)
}

func (e *SQLError) Error() string { return fmt.Sprintf("sql error %d: %s", e.Number, e.Message) }

// HasErrorNumber reports whether err is a SQL error carrying the number.
func HasErrorNumber(err error, n int32) bool {
	var se *SQLError
	return errors.As(err, &se) && se.Has(n)
}

func parseUTC(s string) time.Time {
	if s == "" {
		return time.Time{}
	}
	for _, f := range []string{"2006-01-02T15:04:05.9999999", "2006-01-02T15:04:05", time.RFC3339Nano} {
		if t, err := time.ParseInLocation(f, s, time.UTC); err == nil {
			return t
		}
	}
	return time.Time{}
}

func splitDevices(s string) []string {
	if s == "" {
		return nil
	}
	return strings.Split(s, "|")
}

// The msdb and sys.databases times (backup_finish_date, restore_date, create_date) are the
// instance's local time. @off converts them to UTC: -DATEPART(TZOFFSET, SYSDATETIMEOFFSET()) reads
// the clock ONCE. The earlier DATEDIFF(minute, GETDATE(), GETUTCDATE()) read it twice and counted
// minute boundaries between the two readings: when they fell on both sides of a minute (a busy
// instance near hh:mm:59.99x) it returned -1 on a UTC instance and every converted time was one
// minute early (SQLOP-21: a move's own copy, created 13:35:14.933, was read as created 13:34:14,
// before its restore started, and reported as a StaleCopy for 2 s).

// historySQL: one bounded read of msdb on one instance. @p1 database, @p2 lower LSN bound for logs
// ('0' = the full's last LSN), @p3 days, @p4 log row limit. Uses the backup_finish_date index.
const historySQL = `SET NOCOUNT ON; SET LOCK_TIMEOUT 5000;
DECLARE @off int = -DATEPART(TZOFFSET, SYSDATETIMEOFFSET());
DECLARE @since datetime = DATEADD(day, -CAST(@p3 AS int), GETDATE());
DECLARE @full uniqueidentifier, @fullLast numeric(25,0);
SELECT TOP (1) @full = backup_set_uuid, @fullLast = last_lsn FROM msdb.dbo.backupset
 WHERE database_name = @p1 AND type = 'D' AND is_copy_only = 0 AND backup_finish_date >= @since
 ORDER BY backup_finish_date DESC, backup_set_id DESC;
DECLARE @from numeric(25,0) = CAST(@p2 AS numeric(25,0));
IF @from = 0 SET @from = ISNULL(@fullLast, 0);
SELECT TOP (CAST(@p4 AS int) + 64)
  CASE WHEN bs.backup_set_uuid = @full THEN 'F' WHEN bs.type = 'I' THEN 'I' ELSE 'L' END,
  CONVERT(nvarchar(36), bs.backup_set_uuid), bs.type,
  CAST(bs.first_lsn AS nvarchar(40)), CAST(bs.last_lsn AS nvarchar(40)), CAST(bs.checkpoint_lsn AS nvarchar(40)),
  ISNULL(CONVERT(nvarchar(36), bs.differential_base_guid), N''), CONVERT(nvarchar(36), bs.family_guid),
  CONVERT(varchar(33), DATEADD(minute, @off, bs.backup_finish_date), 126),
  CAST(ISNULL(bs.compressed_backup_size, bs.backup_size) AS bigint),
  (SELECT STRING_AGG(CAST(mf.physical_device_name AS nvarchar(max)), N'|') WITHIN GROUP (ORDER BY mf.family_sequence_number)
     FROM msdb.dbo.backupmediafamily mf WHERE mf.media_set_id = bs.media_set_id AND mf.mirror = 0)
FROM msdb.dbo.backupset bs
WHERE bs.database_name = @p1 AND bs.is_copy_only = 0 AND bs.backup_finish_date >= @since AND (
      bs.backup_set_uuid = @full
   OR (bs.type = 'I' AND bs.differential_base_guid = @full)
   OR (bs.type = 'L' AND bs.last_lsn > @from))
ORDER BY CASE WHEN bs.backup_set_uuid = @full THEN 0 WHEN bs.type = 'I' THEN 1 ELSE 2 END, bs.first_lsn, bs.backup_set_id;`

// History implements SQL.
func (c TDS) History(ctx context.Context, t Target, dbName, fromLSN string, days int32, limit int) (*History, error) {
	db, err := c.open(t, "", readTimeout)
	if err != nil {
		return nil, sanitize(err)
	}
	defer func() { _ = db.Close() }()
	ctx, cancel := context.WithTimeout(ctx, readTimeout)
	defer cancel()
	if fromLSN == "" {
		fromLSN = "0"
	}
	rows, err := db.QueryContext(ctx, historySQL, dbName, fromLSN, strconv.Itoa(int(days)), strconv.Itoa(limit))
	if err != nil {
		return nil, sanitize(err)
	}
	defer func() { _ = rows.Close() }()
	h := &History{}
	logs := 0
	for rows.Next() {
		var kind, finished, devices string
		var b BackupSet
		if err := rows.Scan(&kind, &b.UUID, &b.Type, &b.FirstLSN, &b.LastLSN, &b.CheckpointLSN, &b.DiffBaseGUID, &b.FamilyGUID, &finished, &b.Bytes, &devices); err != nil {
			return nil, sanitize(err)
		}
		b.Finished = parseUTC(finished)
		b.Devices = splitDevices(devices)
		b.Host = t.Host
		switch kind {
		case "F":
			f := b
			h.Full = &f
		case "I":
			h.Diffs = append(h.Diffs, b)
		default:
			if logs >= limit {
				h.Truncated = true
				continue
			}
			logs++
			h.Logs = append(h.Logs, b)
		}
	}
	return h, sanitize(rows.Err())
}

const sourceDBSQL = `SET NOCOUNT ON; SET LOCK_TIMEOUT 5000;
SELECT CAST(CASE WHEN d.database_id IS NULL THEN 0 ELSE 1 END AS bit), ISNULL(d.state_desc, N''), ISNULL(d.recovery_model_desc, N''),
  ISNULL(CAST(DATABASEPROPERTYEX(d.name, 'Updateability') AS nvarchar(20)), N''),
  ISNULL(ag.name, N''), ISNULL(CONVERT(nvarchar(36), ag.group_id), N''), ISNULL(CONVERT(nvarchar(36), d.group_database_id), N''), ISNULL(ars.role_desc, N''), ISNULL(CONVERT(nvarchar(36), rs.family_guid), N''),
  (SELECT COUNT(*) FROM (
     SELECT s.session_id FROM sys.dm_exec_sessions s WHERE s.database_id = d.database_id AND s.is_user_process = 1 AND s.session_id <> @@SPID
     UNION SELECT l.request_session_id FROM sys.dm_tran_locks l WHERE l.resource_database_id = d.database_id AND l.request_session_id <> @@SPID AND l.request_session_id > 0) x),
  CAST(@@SERVERNAME AS nvarchar(128)),
  ISNULL((SELECT CONVERT(nvarchar(36), service_broker_guid) FROM sys.databases WHERE name = N'msdb'), N''),
  CAST(CASE WHEN EXISTS (SELECT 1 FROM sys.dm_exec_requests r OUTER APPLY sys.dm_exec_sql_text(r.sql_handle) q
     WHERE r.command LIKE N'BACKUP%' AND r.session_id <> @@SPID
       AND (r.database_id = d.database_id OR CHARINDEX(QUOTENAME(d.name), ISNULL(q.text, N'')) > 0)) THEN 1 ELSE 0 END AS bit)
FROM (SELECT 1 AS one) o
LEFT JOIN sys.databases d ON d.name = @p1
LEFT JOIN sys.database_recovery_status rs ON rs.database_id = d.database_id
LEFT JOIN sys.availability_databases_cluster adc ON adc.group_database_id = d.group_database_id
LEFT JOIN sys.availability_groups ag ON ag.group_id = adc.group_id
LEFT JOIN sys.dm_hadr_availability_replica_states ars ON ars.group_id = ag.group_id AND ars.is_local = 1;`

// SourceDatabase implements SQL.
func (c TDS) SourceDatabase(ctx context.Context, t Target, dbName string) (*SourceDB, error) {
	db, err := c.open(t, "", readTimeout)
	if err != nil {
		return nil, sanitize(err)
	}
	defer func() { _ = db.Close() }()
	ctx, cancel := context.WithTimeout(ctx, readTimeout)
	defer cancel()
	s := &SourceDB{}
	if err := db.QueryRowContext(ctx, sourceDBSQL, dbName).Scan(&s.Exists, &s.State, &s.RecoveryModel, &s.Updateability, &s.Group, &s.GroupID, &s.GroupDatabaseID, &s.GroupRole, &s.FamilyGUID, &s.Sessions, &s.Server, &s.BrokerGUID, &s.BackupRunning); err != nil {
		return nil, sanitize(err)
	}
	return s, nil
}

const targetDBSQL = `SET NOCOUNT ON;
DECLARE @off int = -DATEPART(TZOFFSET, SYSDATETIMEOFFSET());
SELECT CONVERT(varchar(33), SYSUTCDATETIME(), 126), CAST(CASE WHEN d.database_id IS NULL THEN 0 ELSE 1 END AS bit), ISNULL(d.state_desc, N''),
  ISNULL(CONVERT(varchar(33), DATEADD(minute, @off, d.create_date), 126), ''), CAST(CASE WHEN d.group_database_id IS NULL THEN 0 ELSE 1 END AS bit),
  ISNULL(d.database_id, 0), ISNULL(CONVERT(nvarchar(36), rs.database_guid), N'')
FROM (SELECT 1 AS one) o LEFT JOIN sys.databases d ON d.name = @p1 LEFT JOIN sys.database_recovery_status rs ON rs.database_id = d.database_id;
SELECT TOP (1) CONVERT(nvarchar(36), bs.backup_set_uuid), bs.type, CAST(bs.first_lsn AS nvarchar(40)), CAST(bs.last_lsn AS nvarchar(40)),
  (SELECT STRING_AGG(CAST(mf.physical_device_name AS nvarchar(max)), N'|') WITHIN GROUP (ORDER BY mf.family_sequence_number)
     FROM msdb.dbo.backupmediafamily mf WHERE mf.media_set_id = bs.media_set_id AND mf.mirror = 0)
FROM msdb.dbo.restorehistory rh JOIN msdb.dbo.backupset bs ON bs.backup_set_id = rh.backup_set_id
WHERE rh.destination_database_name = @p1 AND @p2 <> N'' AND bs.family_guid = TRY_CONVERT(uniqueidentifier, @p2)
  AND rh.restore_date >= DATEADD(minute, -@off, CONVERT(datetime2, @p3, 126)) AND rh.restore_type IN ('D', 'I', 'L') AND bs.last_lsn IS NOT NULL
ORDER BY bs.last_lsn DESC, rh.restore_history_id DESC;`

const restoreAuditSQL = `SET NOCOUNT ON; SET LOCK_TIMEOUT 5000;
DECLARE @off int = -DATEPART(TZOFFSET, SYSDATETIMEOFFSET());
DECLARE @since datetime2 = DATEADD(minute, -@off, CONVERT(datetime2, @p3, 126));
SELECT ISNULL(bs.type, N''), ISNULL(CAST(bs.first_lsn AS nvarchar(40)), N''), ISNULL(CAST(bs.last_lsn AS nvarchar(40)), N''),
  ISNULL(CONVERT(nvarchar(36), bs.family_guid), N''), CAST(ISNULL(rh.recovery, 0) AS bit), CAST(CASE WHEN bs.backup_set_id IS NULL THEN 1 ELSE 0 END AS bit)
FROM msdb.dbo.restorehistory rh LEFT JOIN msdb.dbo.backupset bs ON bs.backup_set_id = rh.backup_set_id
WHERE rh.destination_database_name = @p1 AND rh.restore_date >= @since
ORDER BY rh.restore_date, rh.restore_history_id;
SELECT (SELECT COUNT(*) FROM msdb.dbo.backupset b WHERE b.database_name = @p1 AND b.server_name = @@SERVERNAME AND b.backup_start_date >= @since),
  CAST(CASE WHEN EXISTS (SELECT 1 FROM sys.availability_groups ag WHERE ag.name = @p2) THEN 1 ELSE 0 END AS bit),
  ISNULL(d.database_id, 0), ISNULL(CONVERT(varchar(33), DATEADD(minute, @off, d.create_date), 126), ''), ISNULL(CONVERT(nvarchar(36), rs.database_guid), N'')
FROM (SELECT 1 AS one) o LEFT JOIN sys.databases d ON d.name = @p1 LEFT JOIN sys.database_recovery_status rs ON rs.database_id = d.database_id;`

const primaryViewSQL = `SET NOCOUNT ON; SET LOCK_TIMEOUT 5000;
SELECT ar.replica_server_name, ISNULL(drs.synchronization_state_desc, N''), CAST(ISNULL(drs.is_suspended, 0) AS bit)
FROM sys.availability_groups ag
JOIN sys.availability_replicas ar ON ar.group_id = ag.group_id
JOIN sys.dm_hadr_database_replica_states drs ON drs.replica_id = ar.replica_id AND drs.group_id = ag.group_id
WHERE ag.name = @p1 AND drs.database_id = DB_ID(@p2);`

// PrimaryView implements SQL.
func (c TDS) PrimaryView(ctx context.Context, t Target, ag, dbName string) (map[string]ReplicaView, error) {
	db, err := c.open(t, "", readTimeout)
	if err != nil {
		return nil, sanitize(err)
	}
	defer func() { _ = db.Close() }()
	ctx, cancel := context.WithTimeout(ctx, readTimeout)
	defer cancel()
	rows, err := db.QueryContext(ctx, primaryViewSQL, ag, dbName)
	if err != nil {
		return nil, sanitize(err)
	}
	defer func() { _ = rows.Close() }()
	out := map[string]ReplicaView{}
	for rows.Next() {
		var server string
		var v ReplicaView
		if err := rows.Scan(&server, &v.SyncState, &v.Suspended); err != nil {
			return nil, sanitize(err)
		}
		out[server] = v
	}
	return out, sanitize(rows.Err())
}

// RestoreAudit implements SQL.
func (c TDS) RestoreAudit(ctx context.Context, t Target, dbName, ag string, since time.Time) (*RestoreAudit, error) {
	db, err := c.open(t, "", readTimeout)
	if err != nil {
		return nil, sanitize(err)
	}
	defer func() { _ = db.Close() }()
	ctx, cancel := context.WithTimeout(ctx, readTimeout)
	defer cancel()
	rows, err := db.QueryContext(ctx, restoreAuditSQL, dbName, ag, since.UTC().Format("2006-01-02T15:04:05"))
	if err != nil {
		return nil, sanitize(err)
	}
	defer func() { _ = rows.Close() }()
	out := &RestoreAudit{}
	for rows.Next() {
		var a AuditRestore
		if err := rows.Scan(&a.Type, &a.FirstLSN, &a.LastLSN, &a.Family, &a.Recovery, &a.NoBackupSet); err != nil {
			return nil, sanitize(err)
		}
		out.Restores = append(out.Restores, a)
	}
	if !rows.NextResultSet() || !rows.Next() {
		return nil, errors.New("restore audit: no second result")
	}
	var created string
	if err := rows.Scan(&out.BackupsTaken, &out.AGExists, &out.DatabaseID, &created, &out.DatabaseGUID); err != nil {
		return nil, sanitize(err)
	}
	out.CreatedUTC = parseUTC(created)
	return out, sanitize(rows.Err())
}

// TargetDatabase implements SQL.
func (c TDS) TargetDatabase(ctx context.Context, t Target, dbName, family string, since time.Time) (*TargetDB, error) {
	db, err := c.open(t, "", readTimeout)
	if err != nil {
		return nil, sanitize(err)
	}
	defer func() { _ = db.Close() }()
	ctx, cancel := context.WithTimeout(ctx, readTimeout)
	defer cancel()
	rows, err := db.QueryContext(ctx, targetDBSQL, dbName, family, since.UTC().Format("2006-01-02T15:04:05"))
	if err != nil {
		return nil, sanitize(err)
	}
	defer func() { _ = rows.Close() }()
	out := &TargetDB{}
	if rows.Next() {
		var now, created string
		if err := rows.Scan(&now, &out.Exists, &out.State, &created, &out.InGroup, &out.DatabaseID, &out.DatabaseGUID); err != nil {
			return nil, sanitize(err)
		}
		out.NowUTC, out.CreatedUTC = parseUTC(now), parseUTC(created)
	}
	// Drain the first set (one row): go-mssqldb reports the next result set only once Next has read
	// to the end of the current one (as in internal/rg). Reading one row and calling NextResultSet
	// found no second set on the real instances (run 45255015285): Applied stayed nil, and every
	// member restored the full backup again and again.
	for rows.Next() {
	}
	if rows.NextResultSet() && rows.Next() {
		a := &Applied{}
		var devices string
		if err := rows.Scan(&a.UUID, &a.Type, &a.FirstLSN, &a.LastLSN, &devices); err != nil {
			return nil, sanitize(err)
		}
		a.Devices = splitDevices(devices)
		out.Applied = a
	}
	return out, sanitize(rows.Err())
}

// FileList implements SQL (RESTORE FILELISTONLY reads the backup header from the store).
func (c TDS) FileList(ctx context.Context, t Target, devices []string, disk bool) ([]FileInfo, error) {
	db, err := c.open(t, "", 2*time.Minute)
	if err != nil {
		return nil, sanitize(err)
	}
	defer func() { _ = db.Close() }()
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	rows, err := db.QueryContext(ctx, FileListSQL(devices, disk))
	if err != nil {
		return nil, sanitize(err)
	}
	defer func() { _ = rows.Close() }()
	cols, err := rows.Columns()
	if err != nil {
		return nil, sanitize(err)
	}
	idx := map[string]int{}
	for i, c := range cols {
		idx[strings.ToLower(c)] = i
	}
	for _, need := range []string{"logicalname", "physicalname", "type", "fileid", "size"} {
		if _, ok := idx[need]; !ok {
			return nil, fmt.Errorf("RESTORE FILELISTONLY returned no column %s", need)
		}
	}
	var out []FileInfo
	for rows.Next() {
		vals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			return nil, sanitize(err)
		}
		f := FileInfo{
			LogicalName:  asString(vals[idx["logicalname"]]),
			PhysicalName: asString(vals[idx["physicalname"]]),
			Type:         asString(vals[idx["type"]]),
		}
		f.FileID, _ = strconv.ParseInt(asString(vals[idx["fileid"]]), 10, 64)
		f.Size, _ = strconv.ParseInt(asString(vals[idx["size"]]), 10, 64)
		out = append(out, f)
	}
	return out, sanitize(rows.Err())
}

func asString(v any) string {
	switch x := v.(type) {
	case nil:
		return ""
	case []byte:
		return string(x)
	case string:
		return x
	case int64:
		return strconv.FormatInt(x, 10)
	case float64:
		return strconv.FormatFloat(x, 'f', 0, 64)
	default:
		return fmt.Sprint(x)
	}
}

// spaceSQL reads, in one result set, the default data and log directories and, for the files of
// the ONLINE databases, its path, the mount point of its volume and the volume's free bytes. On SQL
// Server on Linux (2025 RTM-CU11 in CI, 17.0.5005.3 on the dev cluster's PVC)
// sys.dm_os_volume_stats returns volume_mount_point, volume_id and file_system_type as NULL; only
// total_bytes and available_bytes are set. The directory of a file is therefore the reliable key,
// the mount point a fallback.
//
// It must not deadlock with a RESTORE on the same instance (SQLOP-32: on production 2026-12-04 the
// earlier one-statement form held a key lock on master.sys.sysbrickfiles while
// sys.dm_os_volume_stats waited on DATABASE: 8:17, the database a differential was restoring, and
// the restore was chosen as the victim). So:
//   - the file list is read in a statement of its own (its locks end with it) and holds only
//     files of ONLINE databases (state 0): no RESTORING copy, in particular none being restored,
//     is ever passed to sys.dm_os_volume_stats; master, model and msdb always qualify;
//   - DEADLOCK_PRIORITY LOW makes this query the victim of any deadlock left, and LOCK_TIMEOUT
//     bounds every wait (msg 1222; the caller reads the space again on its next pass).
const spaceSQL = `SET NOCOUNT ON; SET DEADLOCK_PRIORITY LOW; SET LOCK_TIMEOUT ` + spaceLockTimeoutMS + `;
DECLARE @f TABLE (database_id int NOT NULL, file_id int NOT NULL, physical_name nvarchar(260) NULL);
INSERT INTO @f (database_id, file_id, physical_name)
SELECT mf.database_id, mf.file_id, mf.physical_name FROM sys.master_files mf
WHERE mf.database_id IN (SELECT d.database_id FROM sys.databases d WHERE d.state = 0);
SELECT CAST(SERVERPROPERTY('InstanceDefaultDataPath') AS nvarchar(260)), CAST(SERVERPROPERTY('InstanceDefaultLogPath') AS nvarchar(260)),
  CAST(f.physical_name AS nvarchar(260)), CAST(vs.volume_mount_point AS nvarchar(260)), CAST(vs.available_bytes AS bigint)
FROM @f f CROSS APPLY sys.dm_os_volume_stats(f.database_id, f.file_id) vs;`

// spaceLockTimeoutMS bounds each lock wait of spaceSQL (milliseconds).
const spaceLockTimeoutMS = "5000"

// copyFilesSQL lists the files of one database (sys.master_files rows of that database only),
// LOW and with a lock timeout like spaceSQL. size is in 8 KiB pages; type 1 is the log.
const copyFilesSQL = `SET NOCOUNT ON; SET DEADLOCK_PRIORITY LOW; SET LOCK_TIMEOUT ` + spaceLockTimeoutMS + `;
SELECT CAST(mf.physical_name AS nvarchar(260)), CAST(CASE WHEN mf.type = 1 THEN N'L' ELSE N'D' END AS nvarchar(1)), CAST(mf.size AS bigint) * 8192
FROM sys.master_files mf WHERE mf.database_id = DB_ID(@p1);`

// CopyFiles implements SQL.
func (c TDS) CopyFiles(ctx context.Context, t Target, dbName string) ([]FileInfo, error) {
	db, err := c.open(t, "", readTimeout)
	if err != nil {
		return nil, sanitize(err)
	}
	defer func() { _ = db.Close() }()
	ctx, cancel := context.WithTimeout(ctx, readTimeout)
	defer cancel()
	rows, err := db.QueryContext(ctx, copyFilesSQL, dbName)
	if err != nil {
		return nil, sanitize(err)
	}
	defer func() { _ = rows.Close() }()
	var out []FileInfo
	for rows.Next() {
		var f FileInfo
		if err := rows.Scan(&f.PhysicalName, &f.Type, &f.Size); err != nil {
			return nil, sanitize(err)
		}
		out = append(out, f)
	}
	return out, sanitize(rows.Err())
}

// Space implements SQL: free bytes of the volumes holding the default data and log directories.
func (c TDS) Space(ctx context.Context, t Target) (*Space, error) {
	db, err := c.open(t, "", readTimeout)
	if err != nil {
		return nil, sanitize(err)
	}
	defer func() { _ = db.Close() }()
	ctx, cancel := context.WithTimeout(ctx, readTimeout)
	defer cancel()
	rows, err := db.QueryContext(ctx, spaceSQL)
	if err != nil {
		return nil, sanitize(err)
	}
	defer func() { _ = rows.Close() }()
	var dataDir, logDir sql.NullString
	var vols []volumeFile
	for rows.Next() {
		var v volumeFile
		var mount sql.NullString
		if err := rows.Scan(&dataDir, &logDir, &v.Path, &mount, &v.Free); err != nil {
			return nil, sanitize(err)
		}
		v.Mount = mount.String
		vols = append(vols, v)
	}
	if err := rows.Err(); err != nil {
		return nil, sanitize(err)
	}
	return pickSpace(dataDir.String, logDir.String, vols)
}

// volumeFile is one database file with the volume it lives on (Mount "" = not reported).
type volumeFile struct {
	Path  string
	Mount string
	Free  int64
}

// fileDir returns the directory of a file path with its trailing separator, lower-cased, for comparison.
func fileDir(p string) string {
	if i := strings.LastIndexAny(p, `/\`); i >= 0 {
		return strings.ToLower(p[:i+1])
	}
	return ""
}

func withSep(dir string) string {
	if dir != "" && !strings.HasSuffix(dir, "/") && !strings.HasSuffix(dir, `\`) {
		dir += "/"
	}
	return strings.ToLower(dir)
}

// pickSpace finds the free bytes of the volumes holding dataDir and logDir: from the files that lie
// directly in the directory (the lowest free value among them), else from the longest reported mount
// point that prefixes the directory. SameVolume is true unless both volumes' mount points are known
// and differ: one combined budget is the conservative reading when the volumes cannot be told apart.
func pickSpace(dataDir, logDir string, vols []volumeFile) (*Space, error) {
	pick := func(dir string) (string, int64) {
		want := withSep(dir)
		if want == "" {
			return "", -1
		}
		mount, free := "", int64(-1)
		for _, v := range vols {
			if fileDir(v.Path) == want && (free < 0 || v.Free < free) {
				mount, free = v.Mount, v.Free
			}
		}
		if free >= 0 {
			return mount, free
		}
		for _, v := range vols {
			if v.Mount != "" && strings.HasPrefix(want, strings.ToLower(v.Mount)) && len(v.Mount) > len(mount) {
				mount, free = v.Mount, v.Free
			}
		}
		return mount, free
	}
	dv, df := pick(dataDir)
	lv, lf := pick(logDir)
	if df < 0 || lf < 0 {
		return nil, fmt.Errorf("free space of the data directory %q or the log directory %q could not be determined (%d database files read)", dataDir, logDir, len(vols))
	}
	same := withSep(dataDir) == withSep(logDir) || dv == "" || lv == "" || strings.EqualFold(dv, lv)
	return &Space{DataDir: dataDir, LogDir: logDir, DataFree: df, LogFree: lf, SameVolume: same}, nil
}

// tableRowsSQL reads row counts from metadata only (sys.dm_db_partition_stats: heap or clustered
// index, every partition); no table is scanned.
const tableRowsSQL = `SET NOCOUNT ON; SET LOCK_TIMEOUT 5000;
SELECT s.name, t.name, SUM(ps.row_count)
FROM sys.tables t JOIN sys.schemas s ON s.schema_id = t.schema_id
JOIN sys.dm_db_partition_stats ps ON ps.object_id = t.object_id AND ps.index_id IN (0, 1)
WHERE t.is_ms_shipped = 0
GROUP BY s.name, t.name ORDER BY SUM(ps.row_count) DESC, s.name, t.name;`

// TableChecks implements SQL: metadata row counts of the named tables, or of the sample largest.
func (c TDS) TableChecks(ctx context.Context, t Target, dbName string, tables []string, sample int32) ([]TableCheck, error) {
	db, err := c.open(t, dbName, readTimeout)
	if err != nil {
		return nil, sanitize(err)
	}
	defer func() { _ = db.Close() }()
	ctx, cancel := context.WithTimeout(ctx, readTimeout)
	defer cancel()
	rows, err := db.QueryContext(ctx, tableRowsSQL)
	if err != nil {
		return nil, sanitize(err)
	}
	defer func() { _ = rows.Close() }()
	var all []TableCheck
	for rows.Next() {
		var sch, n string
		var r int64
		if err := rows.Scan(&sch, &n, &r); err != nil {
			return nil, sanitize(err)
		}
		all = append(all, TableCheck{Table: sch + "." + n, Rows: r})
	}
	if err := rows.Err(); err != nil {
		return nil, sanitize(err)
	}
	return pickTables(all, tables, sample), nil
}

// pickTables keeps the named tables (in their order; a missing one is reported with Rows -1), or
// the first sample of all (already ordered by rows).
func pickTables(all []TableCheck, tables []string, sample int32) []TableCheck {
	if len(tables) == 0 {
		return all[:min(len(all), int(sample))]
	}
	by := map[string]TableCheck{}
	for _, tc := range all {
		by[strings.ToLower(tc.Table)] = tc
	}
	out := make([]TableCheck, 0, len(tables))
	for _, tb := range tables {
		if !strings.Contains(tb, ".") {
			tb = "dbo." + tb
		}
		tc, ok := by[strings.ToLower(tb)]
		if !ok {
			tc = TableCheck{Table: tb, Rows: -1}
		}
		out = append(out, tc)
	}
	return out
}

const fullTextSQL = `SET NOCOUNT ON;
SELECT c.name, ISNULL(s.name, N''), ISNULL(t.name, N''), ISNULL(col.name, N'')
FROM sys.fulltext_catalogs c
OUTER APPLY (SELECT TOP (1) i.object_id, ic.column_id FROM sys.fulltext_indexes i
             JOIN sys.fulltext_index_columns ic ON ic.object_id = i.object_id
             WHERE i.fulltext_catalog_id = c.fulltext_catalog_id ORDER BY i.object_id, ic.column_id) x
LEFT JOIN sys.tables t ON t.object_id = x.object_id
LEFT JOIN sys.schemas s ON s.schema_id = t.schema_id
LEFT JOIN sys.columns col ON col.object_id = x.object_id AND col.column_id = x.column_id
ORDER BY c.name;`

// FullTextCatalogs implements SQL.
func (c TDS) FullTextCatalogs(ctx context.Context, t Target, dbName string) ([]FullTextCatalog, error) {
	db, err := c.open(t, dbName, readTimeout)
	if err != nil {
		return nil, sanitize(err)
	}
	defer func() { _ = db.Close() }()
	ctx, cancel := context.WithTimeout(ctx, readTimeout)
	defer cancel()
	rows, err := db.QueryContext(ctx, fullTextSQL)
	if err != nil {
		return nil, sanitize(err)
	}
	defer func() { _ = rows.Close() }()
	var out []FullTextCatalog
	for rows.Next() {
		var f FullTextCatalog
		if err := rows.Scan(&f.Catalog, &f.Schema, &f.Table, &f.Column); err != nil {
			return nil, sanitize(err)
		}
		out = append(out, f)
	}
	return out, sanitize(rows.Err())
}

// Exec implements SQL. The statement runs on its own connection, bounded only by timeout (no
// per-read cap: a RESTORE or BACKUP sends nothing back for minutes). A statement allowed more than
// watchAbove is watched from a second connection (sys.dm_exec_requests.percent_complete of its
// session every watchEvery); when the progress does not move for stallAfter the statement is
// cancelled and reported as stalled, so a hung restore is not waited for until its bound.
func (c TDS) Exec(ctx context.Context, t Target, dbName, stmt string, timeout time.Duration) error {
	if timeout <= watchAbove {
		db, err := c.open(t, dbName, timeout)
		if err != nil {
			return sanitize(err)
		}
		defer func() { _ = db.Close() }()
		ctx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		_, err = db.ExecContext(ctx, stmt)
		return sanitize(err)
	}
	_, err := c.long(ctx, t, dbName, stmt, timeout, false)
	return err
}

// ExecCapture runs a long batch whose first result set is metadata row counts (schema, table,
// rows), e.g. the tail-log backup with the counts read in the same batch.
func (c TDS) ExecCapture(ctx context.Context, t Target, stmt string, timeout time.Duration) ([]TableCheck, error) {
	return c.long(ctx, t, "", stmt, timeout, true)
}

// backupHeaderTimeout bounds the verify and header read of one backup file (a tail is small).
const backupHeaderTimeout = 2 * time.Minute

// absent says whether a RESTORE error means no file exists at the device (msg 3201): operating
// system error 2. SQL Server reports a missing S3 object with that same wording (move-s3, run
// 45461165266: "Operating system error 2(The system cannot find the file specified.)"); a URL's
// 404 / NoSuchKey also count. Nothing else is absence: a device SQL Server cannot reach (a bucket
// without credential, a path that cannot exist), a file being written, a damaged or unreadable
// file (review of #51; TestSQLServerMove/absence-on-the-device asks the server for both kinds).
func absent(err error, disk bool) bool {
	var me mssql.Error
	if !errors.As(err, &me) {
		return false
	}
	for _, e := range append([]mssql.Error{me}, me.All...) {
		if e.Number != 3201 {
			continue
		}
		m := strings.ToLower(e.Message)
		if disk && strings.Contains(m, "operating system error 2(") {
			return true
		}
		if !disk && (strings.Contains(m, "operating system error 2(") || strings.Contains(m, "404") || strings.Contains(m, "nosuchkey")) {
			return true
		}
	}
	return false
}

// allMessages keeps every server message of a batch's error (number and text), or sanitizes.
func allMessages(err error) error {
	var me mssql.Error
	if !errors.As(err, &me) || len(me.All) == 0 {
		return sanitize(err)
	}
	parts := make([]string, 0, len(me.All))
	for _, e := range me.All {
		parts = append(parts, fmt.Sprintf("%d: %s", e.Number, e.Message))
	}
	return errors.New("sql errors " + strings.Join(parts, " | "))
}

// BackupHeader implements SQL.
func (c TDS) BackupHeader(ctx context.Context, t Target, device string, disk bool) (*BackupHeader, error) {
	db, err := c.open(t, "", backupHeaderTimeout)
	if err != nil {
		return nil, sanitize(err)
	}
	defer func() { _ = db.Close() }()
	ctx, cancel := context.WithTimeout(ctx, backupHeaderTimeout)
	defer cancel()
	src := devicesClause([]string{device}, disk)
	if _, err := db.ExecContext(ctx, "RESTORE VERIFYONLY FROM "+src+" WITH CHECKSUM;"); err != nil {
		if absent(err, disk) {
			return nil, ErrBackupAbsent
		}
		// Every server message, so the text says why it is not taken as absence (the messages name
		// the device; no secret).
		return nil, allMessages(err)
	}
	rows, err := db.QueryContext(ctx, "RESTORE HEADERONLY FROM "+src+";")
	if err != nil {
		return nil, sanitize(err)
	}
	defer func() { _ = rows.Close() }()
	cols, err := rows.Columns()
	if err != nil {
		return nil, sanitize(err)
	}
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return nil, sanitize(err)
		}
		return nil, errors.New("RESTORE HEADERONLY returned no backup set")
	}
	var typ, size, tz sql.NullInt64
	var first, last, ckpt, name sql.NullString
	var finished sql.NullTime
	var family, setGUID, diffBase mssql.NullUniqueIdentifier
	dest := make([]any, len(cols))
	for i, col := range cols {
		switch col {
		case "BackupType":
			dest[i] = &typ
		case "FirstLSN":
			dest[i] = &first
		case "LastLSN":
			dest[i] = &last
		case "CheckpointLSN":
			dest[i] = &ckpt
		case "DatabaseName":
			dest[i] = &name
		case "BackupFinishDate":
			dest[i] = &finished
		case "BackupSize":
			dest[i] = &size
		case "TimeZone":
			dest[i] = &tz
		case "FamilyGUID":
			dest[i] = &family
		case "BackupSetGUID":
			dest[i] = &setGUID
		case "DifferentialBaseGUID":
			dest[i] = &diffBase
		default:
			dest[i] = new(any)
		}
	}
	if err := rows.Scan(dest...); err != nil {
		return nil, sanitize(err)
	}
	h := &BackupHeader{DatabaseName: name.String}
	b := &h.BackupSet
	b.FirstLSN, b.LastLSN, b.CheckpointLSN, b.Bytes, b.Devices, b.Host = first.String, last.String, ckpt.String, size.Int64, []string{device}, t.Host
	switch typ.Int64 {
	case 1:
		b.Type = TypeFull
	case 5:
		b.Type = TypeDiff
	case 2:
		b.Type = TypeLog
	default:
		b.Type = fmt.Sprintf("backup type %d", typ.Int64)
	}
	if family.Valid {
		b.FamilyGUID = family.UUID.String()
	}
	if setGUID.Valid {
		b.UUID = setGUID.UUID.String()
	}
	if diffBase.Valid {
		b.DiffBaseGUID = diffBase.UUID.String()
	}
	if finished.Valid {
		// BackupFinishDate is the local time of the instance that took the backup; the header's own
		// TimeZone column is that instance's offset from UTC in 15-minute intervals (127 = unknown).
		wall := time.Date(finished.Time.Year(), finished.Time.Month(), finished.Time.Day(), finished.Time.Hour(), finished.Time.Minute(),
			finished.Time.Second(), finished.Time.Nanosecond(), time.UTC)
		if tz.Valid && tz.Int64 != 127 {
			b.Finished = wall.Add(-time.Duration(tz.Int64) * 15 * time.Minute)
		}
	}
	return h, nil
}

// long runs a statement that may take minutes to hours: dial and login under loginTimeout on a
// connection without a per-read cap, then the statement under an absolute deadline of its bound,
// watched for progress from a second, normally capped connection.
func (c TDS) long(ctx context.Context, t Target, dbName, stmt string, timeout time.Duration, capture bool) ([]TableCheck, error) {
	d := &deadlineDialer{login: loginTimeout}
	db, err := c.openWith(t, dbName, 0, d)
	if err != nil {
		return nil, sanitize(err)
	}
	defer func() { _ = db.Close() }()
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	lctx, lcancel := context.WithTimeout(ctx, loginTimeout)
	conn, err := db.Conn(lctx)
	if err != nil {
		lcancel()
		return nil, sanitize(err)
	}
	defer func() { _ = conn.Close() }()
	var spid int
	err = conn.QueryRowContext(lctx, "SELECT @@SPID;").Scan(&spid)
	lcancel()
	if err != nil {
		return nil, sanitize(err)
	}
	if err := d.extend(time.Now().Add(timeout + readCapMargin)); err != nil {
		return nil, sanitize(err)
	}
	stalled := make(chan string, 1)
	done := make(chan struct{})
	defer close(done)
	go c.watch(t, spid, cancel, stalled, done)
	var out []TableCheck
	if capture {
		out, err = runCapture(ctx, conn, stmt)
	} else {
		_, err = conn.ExecContext(ctx, stmt)
	}
	select {
	case why := <-stalled:
		return nil, errors.New(why)
	default:
	}
	return out, sanitize(err)
}

func runCapture(ctx context.Context, conn *sql.Conn, stmt string) ([]TableCheck, error) {
	rows, err := conn.QueryContext(ctx, stmt)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var out []TableCheck
	for rows.Next() {
		var sch, n string
		var r int64
		if err := rows.Scan(&sch, &n, &r); err != nil {
			return nil, err
		}
		out = append(out, TableCheck{Table: sch + "." + n, Rows: r})
	}
	for rows.NextResultSet() {
		for rows.Next() {
		}
	}
	return out, rows.Err()
}

const (
	watchAbove = 5 * time.Minute
	watchEvery = 30 * time.Second
	stallAfter = 15 * time.Minute
)

// watch cancels the statement of session spid when its percent_complete has not moved for
// stallAfter. Watch reads that fail are ignored (the statement's own bound still holds).
func (c TDS) watch(t Target, spid int, cancel context.CancelFunc, stalled chan<- string, done <-chan struct{}) {
	mon, err := c.open(t, "", readTimeout)
	if err != nil {
		return
	}
	defer func() { _ = mon.Close() }()
	last, since := -1.0, time.Now()
	tick := time.NewTicker(watchEvery)
	defer tick.Stop()
	for {
		select {
		case <-done:
			return
		case <-tick.C:
		}
		rctx, rcancel := context.WithTimeout(context.Background(), 10*time.Second)
		var pct float64
		err := mon.QueryRowContext(rctx, "SELECT CAST(percent_complete AS float) FROM sys.dm_exec_requests WHERE session_id = @p1;", spid).Scan(&pct)
		rcancel()
		if err != nil {
			continue
		}
		if pct != last {
			last, since = pct, time.Now()
			continue
		}
		if time.Since(since) > stallAfter {
			stalled <- fmt.Sprintf("stalled: no progress for %s at %.1f%% (session %d); cancelled", stallAfter, pct, spid)
			cancel()
			return
		}
	}
}

// LoginTest implements SQL.
func (c TDS) LoginTest(ctx context.Context, t Target, dbName string) (string, error) {
	db, err := c.open(t, dbName, readTimeout)
	if err != nil {
		return "", sanitize(err)
	}
	defer func() { _ = db.Close() }()
	ctx, cancel := context.WithTimeout(ctx, readTimeout)
	defer cancel()
	var name string
	var owner sql.NullInt64
	if err := db.QueryRowContext(ctx, "SELECT DB_NAME(), IS_ROLEMEMBER(N'db_owner');").Scan(&name, &owner); err != nil {
		return "", sanitize(err)
	}
	if !strings.EqualFold(name, dbName) {
		return "", fmt.Errorf("connected to database %s instead of %s", name, dbName)
	}
	if !owner.Valid || owner.Int64 != 1 {
		return "", fmt.Errorf("the login is not in db_owner of %s", dbName)
	}
	return fmt.Sprintf("connected as %s to %s, db_owner", t.User, dbName), nil
}

const groupInfoSQL = `SET NOCOUNT ON; SET LOCK_TIMEOUT 5000;
SELECT CAST(ISNULL(ag.required_synchronized_secondaries_to_commit, 0) AS int), ar.replica_server_name, ISNULL(ar.seeding_mode_desc, N''), ISNULL(ars.role_desc, N'')
FROM sys.availability_groups ag
JOIN sys.availability_replicas ar ON ar.group_id = ag.group_id
LEFT JOIN sys.dm_hadr_availability_replica_states ars ON ars.replica_id = ar.replica_id
WHERE ag.name = @p1;`

// GroupInfo implements SQL.
func (c TDS) GroupInfo(ctx context.Context, t Target, ag string) (*GroupInfo, error) {
	db, err := c.open(t, "", readTimeout)
	if err != nil {
		return nil, sanitize(err)
	}
	defer func() { _ = db.Close() }()
	ctx, cancel := context.WithTimeout(ctx, readTimeout)
	defer cancel()
	rows, err := db.QueryContext(ctx, groupInfoSQL, ag)
	if err != nil {
		return nil, sanitize(err)
	}
	defer func() { _ = rows.Close() }()
	out := &GroupInfo{}
	for rows.Next() {
		var ri ReplicaInfo
		if err := rows.Scan(&out.Required, &ri.Server, &ri.SeedingMode, &ri.Role); err != nil {
			return nil, sanitize(err)
		}
		out.Replicas = append(out.Replicas, ri)
	}
	return out, sanitize(rows.Err())
}

const memberStateSQL = `SET NOCOUNT ON; SET LOCK_TIMEOUT 5000;
DECLARE @id int = DB_ID(@p1);
SELECT CAST(CASE WHEN d.database_id IS NULL THEN 0 ELSE 1 END AS bit), ISNULL(d.state_desc, N''), ISNULL(ag.name, N''), ISNULL(ars.role_desc, N''),
  ISNULL((SELECT CAST(MAX(bs.last_lsn) AS nvarchar(40)) FROM msdb.dbo.restorehistory rh JOIN msdb.dbo.backupset bs ON bs.backup_set_id = rh.backup_set_id
     WHERE rh.destination_database_name = @p1 AND bs.family_guid = TRY_CONVERT(uniqueidentifier, @p2)), N''),
  ISNULL((SELECT CAST(MAX(bs.last_lsn) AS nvarchar(40)) FROM msdb.dbo.backupset bs
     WHERE bs.database_name = @p1 AND bs.family_guid = TRY_CONVERT(uniqueidentifier, @p2) AND bs.server_name = @@SERVERNAME), N''),
  ISNULL((SELECT CAST(MAX(mf.redo_start_lsn) AS nvarchar(40)) FROM sys.master_files mf WHERE mf.database_id = @id), N''),
  ISNULL((SELECT CAST(MAX(drs.last_hardened_lsn) AS nvarchar(40)) FROM sys.dm_hadr_database_replica_states drs WHERE drs.database_id = @id AND drs.is_local = 1), N''),
  ISNULL((SELECT STRING_AGG(CAST(x.name AS nvarchar(max)), N'|') WITHIN GROUP (ORDER BY x.name) FROM (SELECT DISTINCT d2.name FROM sys.databases d2
     LEFT JOIN sys.database_recovery_status rs ON rs.database_id = d2.database_id
     WHERE d2.name <> @p1 AND (rs.family_guid = TRY_CONVERT(uniqueidentifier, @p2)
       OR d2.name IN (SELECT rh.destination_database_name FROM msdb.dbo.restorehistory rh JOIN msdb.dbo.backupset bs ON bs.backup_set_id = rh.backup_set_id
          WHERE bs.family_guid = TRY_CONVERT(uniqueidentifier, @p2)))) x), N'')
FROM (SELECT 1 AS one) o
LEFT JOIN sys.databases d ON d.database_id = @id
LEFT JOIN sys.availability_databases_cluster adc ON adc.group_database_id = d.group_database_id
LEFT JOIN sys.availability_groups ag ON ag.group_id = adc.group_id
LEFT JOIN sys.dm_hadr_availability_replica_states ars ON ars.group_id = ag.group_id AND ars.is_local = 1;`

// MemberState implements SQL.
func (c TDS) MemberState(ctx context.Context, t Target, dbName, family string) (*MemberState, error) {
	db, err := c.open(t, "", readTimeout)
	if err != nil {
		return nil, sanitize(err)
	}
	defer func() { _ = db.Close() }()
	ctx, cancel := context.WithTimeout(ctx, readTimeout)
	defer cancel()
	m := &MemberState{}
	var others string
	if err := db.QueryRowContext(ctx, memberStateSQL, dbName, family).Scan(&m.Exists, &m.State, &m.Group, &m.Role, &m.RestoredLSN, &m.BackedUpLSN, &m.RedoLSN,
		&m.HardenedLSN, &others); err != nil {
		return nil, sanitize(err)
	}
	if others != "" {
		m.OtherCopies = strings.Split(others, "|")
	}
	return m, nil
}
