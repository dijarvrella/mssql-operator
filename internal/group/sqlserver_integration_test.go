//go:build sqlserver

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

// Opt-in tests against real SQL Server containers (never run in CI).
//
// One container (single-replica EXTERNAL group around an existing database, the snapshot batch,
// statement idempotence):
//
//	docker network create sqlop-itest
//	docker run -d --name sqlop-a --hostname sqlop-a --network sqlop-itest -m 2560m \
//	  -e ACCEPT_EULA=Y -e MSSQL_PID=EnterpriseDeveloper -e MSSQL_ENABLE_HADR=1 -e MSSQL_MEMORY_LIMIT_MB=2048 \
//	  -e MSSQL_SA_PASSWORD=... -p 127.0.0.1:14333:1433 mcr.microsoft.com/mssql/server:2025-latest
//	SQLOP_TEST_SQL_PORT=14333 SQLOP_TEST_SQL_ENDPOINT_A=tcp://sqlop-a:5022 SQLOP_TEST_SQL_PASSWORD_FILE=... \
//	  go test -tags sqlserver ./internal/group/ -run TestSQLServer -v
//
// Two containers (T01: two-replica EXTERNAL join and the planned move): a second container
// sqlop-b on the same network, published on 14334, plus SQLOP_TEST_SQL_PORT_B=14334 and
// SQLOP_TEST_SQL_ENDPOINT_B=tcp://sqlop-b:5022.

import (
	"context"
	"database/sql"
	"fmt"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

type itestMember struct {
	name     string // member name a / b
	target   instanceset.Target
	endpoint string
	server   string // @@SERVERNAME
}

func itestMembers(t *testing.T) []itestMember {
	t.Helper()
	pwFile := os.Getenv("SQLOP_TEST_SQL_PASSWORD_FILE")
	port, _ := strconv.Atoi(os.Getenv("SQLOP_TEST_SQL_PORT"))
	if pwFile == "" || port == 0 || os.Getenv("SQLOP_TEST_SQL_ENDPOINT_A") == "" {
		t.Skip("SQLOP_TEST_SQL_PORT, SQLOP_TEST_SQL_ENDPOINT_A and SQLOP_TEST_SQL_PASSWORD_FILE not set")
	}
	raw, err := os.ReadFile(pwFile)
	if err != nil {
		t.Fatal(err)
	}
	pw := strings.TrimSpace(string(raw))
	out := []itestMember{{name: "a", target: instanceset.Target{Host: "127.0.0.1", Port: port, User: "sa", Password: pw}, endpoint: os.Getenv("SQLOP_TEST_SQL_ENDPOINT_A")}}
	if pb, _ := strconv.Atoi(os.Getenv("SQLOP_TEST_SQL_PORT_B")); pb != 0 && os.Getenv("SQLOP_TEST_SQL_ENDPOINT_B") != "" {
		out = append(out, itestMember{name: "b", target: instanceset.Target{Host: "127.0.0.1", Port: pb, User: "sa", Password: pw}, endpoint: os.Getenv("SQLOP_TEST_SQL_ENDPOINT_B")})
	}
	for i := range out {
		var s string
		if err := query(t, out[i].target, "master", "SELECT @@SERVERNAME", &s); err != nil {
			t.Fatalf("member %s: %v", out[i].name, err)
		}
		out[i].server = s
	}
	return out
}

func open(t instanceset.Target, database string) (*sql.DB, error) {
	u := &url.URL{Scheme: "sqlserver", User: url.UserPassword(t.User, t.Password), Host: net.JoinHostPort(t.Host, strconv.Itoa(t.Port))}
	q := url.Values{}
	q.Set("database", database)
	q.Set("encrypt", "true")
	q.Set("TrustServerCertificate", "true")
	u.RawQuery = q.Encode()
	return sql.Open("sqlserver", u.String())
}

func query(t *testing.T, tg instanceset.Target, database, q string, dest ...any) error {
	t.Helper()
	db, err := open(tg, database)
	if err != nil {
		return err
	}
	defer func() { _ = db.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return db.QueryRowContext(ctx, q).Scan(dest...)
}

func execIn(t *testing.T, tg instanceset.Target, database, q string) error {
	t.Helper()
	db, err := open(tg, database)
	if err != nil {
		return err
	}
	defer func() { _ = db.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	_, err = db.ExecContext(ctx, q)
	return err
}

// configureEndpoints runs the instance set's real member configuration on every member, twice:
// once to create each endpoint certificate, then again with the peers' public certificates.
func configureEndpoints(t *testing.T, ms []itestMember) {
	t.Helper()
	ctx := context.Background()
	c := instanceset.TDSClient{}
	certs := map[string][]byte{}
	for pass := range 2 {
		for _, m := range ms {
			peers := map[string][]byte{}
			for n, der := range certs {
				if n != m.name {
					peers[n] = der
				}
			}
			info, err := c.Probe(ctx, m.target)
			if err != nil {
				t.Fatalf("probe %s: %v", m.name, err)
			}
			res, err := instanceset.ConfigureMember(ctx, c, m.target, instanceset.MemberConfig{
				Member: m.name, SetName: "itest", MasterKeyPassword: "Dmk-Itest-Passw0rd-1", EndpointPort: 5022,
				CertValidity: 365 * 24 * time.Hour, PeerCerts: peers, Primaries: info.Primaries, Replicas: info.Replicas,
				EndpointRepairAllowed: true,
			}, time.Now())
			if err != nil {
				t.Fatalf("configure %s (pass %d): %v", m.name, pass, err)
			}
			certs[m.name] = res.Certificate.DER
		}
	}
}

func createDatabase(t *testing.T, tg instanceset.Target, name string) {
	t.Helper()
	q := fmt.Sprintf("IF DB_ID(N'%[1]s') IS NULL CREATE DATABASE [%[1]s];\nALTER DATABASE [%[1]s] SET RECOVERY FULL;\n"+
		"BACKUP DATABASE [%[1]s] TO DISK = N'/var/opt/mssql/data/%[1]s.bak' WITH INIT, FORMAT;", name)
	if err := execIn(t, tg, "master", q); err != nil {
		t.Fatalf("create database: %v", err)
	}
	if err := execIn(t, tg, name, "IF OBJECT_ID(N'dbo.t') IS NULL CREATE TABLE dbo.t (id int IDENTITY PRIMARY KEY, at datetime2 NOT NULL DEFAULT SYSUTCDATETIME(), who sysname NOT NULL DEFAULT @@SERVERNAME);"); err != nil {
		t.Fatalf("create table: %v", err)
	}
}

func cleanup(t *testing.T, ms []itestMember, ag, database string) {
	t.Helper()
	for _, m := range ms {
		_ = execIn(t, m.target, "master", fmt.Sprintf(
			"IF EXISTS (SELECT 1 FROM sys.availability_groups WHERE name = N'%[1]s') DROP AVAILABILITY GROUP [%[1]s];", ag))
	}
	for _, m := range ms {
		_ = execIn(t, m.target, "master", fmt.Sprintf(
			"IF DB_ID(N'%[1]s') IS NOT NULL BEGIN IF DATABASEPROPERTYEX(N'%[1]s','Status') = 'ONLINE' ALTER DATABASE [%[1]s] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [%[1]s]; END", database))
	}
}

func snap(t *testing.T, p *Pool, m itestMember) *MemberSnapshot {
	t.Helper()
	s, err := p.Snapshot(context.Background(), m.target)
	if err != nil {
		t.Fatalf("snapshot %s: %v", m.name, err)
	}
	return s
}

func mustExec(t *testing.T, p *Pool, m itestMember, step, batch string) time.Duration {
	t.Helper()
	start := time.Now()
	if err := p.Exec(context.Background(), m.target, batch); err != nil {
		t.Fatalf("%s on %s: %v\n%s", step, m.name, err, batch)
	}
	d := time.Since(start)
	t.Logf("%-28s on %s: ok in %s", step, m.name, d.Round(time.Millisecond))
	return d
}

// waitFor polls cond until it returns true or the timeout passes.
func waitFor(t *testing.T, what string, timeout time.Duration, cond func() (bool, string)) {
	t.Helper()
	start := time.Now()
	last := ""
	for time.Since(start) < timeout {
		ok, state := cond()
		last = state
		if ok {
			t.Logf("%-28s after %s (%s)", what, time.Since(start).Round(time.Millisecond), state)
			return
		}
		time.Sleep(time.Second)
	}
	t.Fatalf("%s: not reached in %s; last state: %s", what, timeout, last)
}

func TestSQLServerSingleReplicaGroup(t *testing.T) {
	ms := itestMembers(t)[:1]
	a := ms[0]
	const database = "OMS_ItestSingle"
	ag := DefaultAGName(database)
	cleanup(t, ms, ag, database)
	t.Cleanup(func() { cleanup(t, ms, ag, database) })
	configureEndpoints(t, ms)
	createDatabase(t, a.target, database)
	p := &Pool{}

	s := snap(t, p, a)
	d, ok := s.Databases[database]
	if !ok || d.State != stateONLINE || d.RecoveryModel != "FULL" || !d.LogChain || d.InGroup || d.Updateability != "READ_WRITE" {
		t.Fatalf("adoption view of the database: %+v", d)
	}
	t.Logf("snapshot before: database %+v, %d groups", d, len(s.Groups))

	mustExec(t, p, a, "CREATE AVAILABILITY GROUP", CreateGroupSQL(ag, database, false, "Automatic", false,
		[]ReplicaDef{{ServerName: a.server, EndpointURL: a.endpoint}}))
	s = snap(t, p, a)
	gi := s.Groups[ag]
	if gi == nil || gi.LocalRole != rolePRIMARY || gi.Sequence == "" || !s.Databases[database].InGroup {
		t.Fatalf("after create: group %+v database %+v", gi, s.Databases[database])
	}
	t.Logf("snapshot after: role %s sequence %s required %d replicas %v", gi.LocalRole, gi.Sequence, gi.Required, gi.Replicas)

	// Idempotence of the statements the controller may repeat.
	mustExec(t, p, a, "REQUIRED=0", SetRequiredSQL(ag, 0))
	mustExec(t, p, a, "REQUIRED=0 again", SetRequiredSQL(ag, 0))
	mustExec(t, p, a, "RESUME (guarded no-op)", ResumeSQL(database))
	mustExec(t, p, a, "RESUME again", ResumeSQL(database))
	// CREATE is not idempotent; the controller runs it only when the group exists on no member.
	if err := p.Exec(context.Background(), a.target, CreateGroupSQL(ag, database, false, "Automatic", false,
		[]ReplicaDef{{ServerName: a.server, EndpointURL: a.endpoint}})); err == nil {
		t.Fatalf("a second CREATE must fail")
	} else {
		t.Logf("second CREATE fails as expected: %v", err)
	}
	// Without the session context the statement is refused on an EXTERNAL group.
	if err := p.Exec(context.Background(), a.target, strings.TrimPrefix(SetRequiredSQL(ag, 0), externalCluster)); err != nil {
		t.Logf("REQUIRED without external_cluster context: %v", err)
	} else {
		t.Logf("REQUIRED without external_cluster context: accepted")
	}
	if err := execIn(t, a.target, database, "INSERT dbo.t DEFAULT VALUES;"); err != nil {
		t.Fatalf("write on the single-replica group: %v", err)
	}
}

func TestSQLServerTwoReplicaJoinAndPlannedMove(t *testing.T) {
	ms := itestMembers(t)
	if len(ms) < 2 {
		t.Skip("SQLOP_TEST_SQL_PORT_B / SQLOP_TEST_SQL_ENDPOINT_B not set")
	}
	a, b := ms[0], ms[1]
	const database = "OMS_ItestT01"
	ag := DefaultAGName(database)
	cleanup(t, ms, ag, database)
	t.Cleanup(func() { cleanup(t, ms, ag, database) })
	configureEndpoints(t, ms)
	createDatabase(t, a.target, database)
	p := &Pool{}

	// Bootstrap on a, join b with automatic seeding.
	mustExec(t, p, a, "CREATE AVAILABILITY GROUP", CreateGroupSQL(ag, database, false, "Automatic", false,
		[]ReplicaDef{{ServerName: a.server, EndpointURL: a.endpoint}, {ServerName: b.server, EndpointURL: b.endpoint}}))
	mustExec(t, p, b, "JOIN", JoinSQL(ag))
	syncedOn := func(prim, sec itestMember) func() (bool, string) {
		return func() (bool, string) {
			s, err := p.Snapshot(context.Background(), prim.target)
			if err != nil {
				return false, err.Error()
			}
			gi := s.Groups[ag]
			if gi == nil {
				return false, "no group on " + prim.name
			}
			r := gi.Replicas[sec.server]
			return r.Connected == connCONNECTED && r.SyncState == stateSYNCED, fmt.Sprintf("%s sees %s: %+v", prim.name, sec.name, r)
		}
	}
	waitFor(t, "b SYNCHRONIZED (seeded)", 5*time.Minute, syncedOn(a, b))
	mustExec(t, p, a, "REQUIRED=1", SetRequiredSQL(ag, 1))
	if err := execIn(t, a.target, database, "INSERT dbo.t DEFAULT VALUES;"); err != nil {
		t.Fatalf("write on a with REQUIRED=1: %v", err)
	}
	sa, sb := snap(t, p, a), snap(t, p, b)
	t.Logf("before move: a role %s seq %s required %d; b role %s seq %s; b database %+v",
		sa.Groups[ag].LocalRole, sa.Groups[ag].Sequence, sa.Groups[ag].Required, sb.Groups[ag].LocalRole, sb.Groups[ag].Sequence, sb.Databases[database])
	if sa.Groups[ag].Sequence != sb.Groups[ag].Sequence {
		t.Logf("NOTE: sequence numbers differ before the move: a %s b %s", sa.Groups[ag].Sequence, sb.Groups[ag].Sequence)
	}

	plannedMove(t, p, ag, database, a, b)
	if err := execIn(t, b.target, database, "INSERT dbo.t DEFAULT VALUES;"); err != nil {
		t.Fatalf("write on the new primary b: %v", err)
	}
	var n int
	var who string
	if err := query(t, b.target, database, "SELECT COUNT(*), MAX(who) FROM dbo.t", &n, &who); err != nil || n != 2 {
		t.Fatalf("rows on b after the move: %d %v", n, err)
	}
	t.Logf("rows on b after the move: %d (the row written on a before the move is there)", n)

	// And back, to show the sequence is repeatable.
	plannedMove(t, p, ag, database, b, a)
	if err := query(t, a.target, database, "SELECT COUNT(*) FROM dbo.t", &n); err != nil || n != 2 {
		t.Fatalf("rows on a after moving back: %d %v", n, err)
	}
	if err := execIn(t, a.target, database, "INSERT dbo.t DEFAULT VALUES;"); err != nil {
		t.Fatalf("write on a after moving back: %v", err)
	}
	t.Logf("moved back to a; 3 rows, writes accepted")
}

// logLSNs records, for T01, every member's own row (role, last_hardened_lsn, end_of_log_lsn,
// NULL shown as NULL) and the primary's view of every replica, so the first real run settles what
// these values are on a synchronous-commit primary and on a replica that has just gone RESOLVING.
func logLSNs(t *testing.T, p *Pool, ag, step string, ms ...itestMember) {
	t.Helper()
	null := func(v string) string {
		if v == "" {
			return "NULL"
		}
		return v
	}
	for _, m := range ms {
		s, err := p.Snapshot(context.Background(), m.target)
		if err != nil {
			t.Logf("LSN %-24s %s: snapshot error %v", step, m.name, err)
			continue
		}
		gi := s.Groups[ag]
		if gi == nil {
			t.Logf("LSN %-24s %s: no group", step, m.name)
			continue
		}
		l := gi.Local()
		t.Logf("LSN %-24s %s: role %s local last_hardened_lsn=%s end_of_log_lsn=%s seq %s", step, m.name, gi.LocalRole, null(l.LastHardened), null(l.EndOfLog), gi.Sequence)
		if gi.LocalRole == rolePRIMARY {
			for server, r := range gi.Replicas {
				if !r.IsLocal {
					t.Logf("LSN %-24s %s: primary's view of %s: %s %s last_hardened_lsn=%s end_of_log_lsn=%s", step, m.name, server, r.Connected, r.SyncState, null(r.LastHardened), null(r.EndOfLog))
				}
			}
		}
	}
}

// plannedMove runs the design 3.5 sequence exactly as the controller does: OFFLINE on the old
// primary, wait for RESOLVING, FORCE_FAILOVER on the synchronized target, SET ROLE = SECONDARY on
// the old primary, RESUME, then wait for SYNCHRONIZED again.
func plannedMove(t *testing.T, p *Pool, ag, database string, from, to itestMember) {
	t.Helper()
	t.Logf("---- planned move %s -> %s ----", from.name, to.name)
	start := time.Now()
	role := func(m itestMember) string {
		s, err := p.Snapshot(context.Background(), m.target)
		if err != nil {
			return "error: " + err.Error()
		}
		if gi := s.Groups[ag]; gi != nil {
			return gi.LocalRole
		}
		return "absent"
	}
	logLSNs(t, p, ag, "before OFFLINE", from, to)
	mustExec(t, p, from, "OFFLINE", OfflineSQL(ag))
	logLSNs(t, p, ag, "right after OFFLINE", from, to)
	waitFor(t, from.name+" left PRIMARY", time.Minute, func() (bool, string) {
		r := role(from)
		return r == roleRESOLVING || r == roleSECONDARY, r
	})
	logLSNs(t, p, ag, "old primary left PRIMARY", from, to)
	mustExec(t, p, to, "FORCE_FAILOVER_ALLOW_DATA_LOSS", ForceFailoverSQL(ag))
	waitFor(t, to.name+" PRIMARY", time.Minute, func() (bool, string) { r := role(to); return r == rolePRIMARY, r })
	logLSNs(t, p, ag, "after FORCE", from, to)
	mustExec(t, p, from, "SET (ROLE = SECONDARY)", SetRoleSecondarySQL(ag))
	waitFor(t, from.name+" SECONDARY", time.Minute, func() (bool, string) { r := role(from); return r == roleSECONDARY, r })
	logLSNs(t, p, ag, "after SET ROLE", from, to)
	mustExec(t, p, from, "RESUME", ResumeSQL(database))
	waitFor(t, from.name+" SYNCHRONIZED again", 3*time.Minute, func() (bool, string) {
		s, err := p.Snapshot(context.Background(), to.target)
		if err != nil {
			return false, err.Error()
		}
		gi := s.Groups[ag]
		if gi == nil {
			return false, "no group"
		}
		r := gi.Replicas[from.server]
		return r.Connected == connCONNECTED && r.SyncState == stateSYNCED, fmt.Sprintf("%+v", r)
	})
	logLSNs(t, p, ag, "SYNCHRONIZED again", from, to)
	st, sf := snap(t, p, to), snap(t, p, from)
	t.Logf("after move: %s role %s seq %s required %d database %s/%s; %s role %s seq %s database %s",
		to.name, st.Groups[ag].LocalRole, st.Groups[ag].Sequence, st.Groups[ag].Required, st.Databases[database].State, st.Databases[database].Updateability,
		from.name, sf.Groups[ag].LocalRole, sf.Groups[ag].Sequence, sf.Databases[database].State)
	if st.Databases[database].State != stateONLINE || st.Databases[database].Updateability != "READ_WRITE" {
		t.Fatalf("the new primary's database is not ONLINE/READ_WRITE: %+v", st.Databases[database])
	}
	t.Logf("planned move %s -> %s total %s", from.name, to.name, time.Since(start).Round(time.Millisecond))
}
