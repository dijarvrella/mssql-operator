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

// Opt-in test of the tenant login T-SQL on ONE real SQL Server instance on 127.0.0.1. It reads only
// the two variables every sqlserver-tagged test reads (no endpoint, no second instance):
//
//	SQLOP_TEST_SQL_PORT=14333 SQLOP_TEST_SQL_PASSWORD_FILE=<file holding the sa password> \
//	  go test -tags sqlserver ./internal/group/ -run TestSQLServerTenantLogin -v
//
// It proves: CREATE LOGIN with our SID and our computed password HASHED (PWDCOMPARE accepts the
// password; the snapshot reads back the same SID and hash, so a second plan is empty), the user
// mapping in db_owner, what DENY VIEW ANY DATABASE hides and what it does not break for the app's
// own connection, the cross-database denial, and the re-map of an orphaned user after a
// restore-like sequence (the login recreated with another SID).

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/dijarvrella/mssql-operator/internal/instanceset"
	"github.com/dijarvrella/mssql-operator/internal/logins"
	"github.com/dijarvrella/mssql-operator/internal/sqltest"
)

func connectAs(t *testing.T, sa instanceset.Target, user, pw, database string) (*sql.DB, error) {
	t.Helper()
	return open(instanceset.Target{Host: sa.Host, Port: sa.Port, User: user, Password: pw}, database)
}

// loginTarget is the sa target from SQLOP_TEST_SQL_PORT and SQLOP_TEST_SQL_PASSWORD_FILE only.
func loginTarget(t *testing.T) itestMember {
	t.Helper()
	pwFile := os.Getenv("SQLOP_TEST_SQL_PASSWORD_FILE")
	port, _ := strconv.Atoi(os.Getenv("SQLOP_TEST_SQL_PORT"))
	if pwFile == "" || port == 0 {
		t.Skip("SQLOP_TEST_SQL_PORT and SQLOP_TEST_SQL_PASSWORD_FILE not set")
	}
	raw, err := os.ReadFile(pwFile)
	if err != nil {
		t.Fatal(err)
	}
	tg := instanceset.Target{Host: "127.0.0.1", Port: port, User: "sa", Password: strings.TrimSpace(string(raw))}
	// Safety guard (internal/sqltest/guard.go): the first batch proves this is a test container.
	if err := sqltest.GuardServer(sqltest.Conn{Host: tg.Host, Port: tg.Port, User: tg.User, Password: tg.Password}); err != nil {
		t.Fatal(err)
	}
	return itestMember{name: "a", target: tg}
}

func TestSQLServerTenantLogin(t *testing.T) {
	a := loginTarget(t)
	ctx := context.Background()
	const own, other = "OMS_ItestTenant", "OMS_ItestOther"
	base := logins.Slug(own)
	cleanupLogins := func() {
		for _, d := range []string{own, other} {
			_ = execIn(t, a.target, "master", fmt.Sprintf("IF DB_ID(N'%[1]s') IS NOT NULL BEGIN ALTER DATABASE [%[1]s] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [%[1]s]; END", d))
		}
		for _, n := range []string{base, base + logins.SlotBSuffix} {
			_ = execIn(t, a.target, "master", fmt.Sprintf("IF SUSER_ID(N'%[1]s') IS NOT NULL DROP LOGIN [%[1]s];", n))
		}
	}
	cleanupLogins()
	t.Cleanup(cleanupLogins)
	for _, d := range []string{own, other} {
		if err := execIn(t, a.target, "master", fmt.Sprintf("CREATE DATABASE [%[1]s]; ALTER DATABASE [%[1]s] SET RECOVERY FULL;", d)); err != nil {
			t.Fatal(err)
		}
	}
	p := &Pool{}

	// 1. Login with our SID and our computed hash.
	pw, _ := logins.NewPassword()
	sid, _ := logins.NewSID()
	hash, _ := logins.NewHash(pw)
	d := logins.Desired{Name: base, SID: sid, Hash: hash, Enabled: true, HideDBs: true, Database: own}
	stmts, err := logins.Plan(d, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Exec(ctx, a.target, strings.Join(stmts, "\n")); err != nil {
		t.Fatalf("CREATE LOGIN ... HASHED: %v", err)
	}
	var match int
	db, _ := open(a.target, "master")
	if err := db.QueryRowContext(ctx, "SELECT PWDCOMPARE(@p1, password_hash) FROM sys.sql_logins WHERE name = @p2", pw, base).Scan(&match); err != nil || match != 1 {
		t.Fatalf("PWDCOMPARE of the generated password against the stored hash: %d %v (the computed hash format is wrong)", match, err)
	}
	_ = db.Close()
	snap, err := p.Snapshot(ctx, a.target)
	if err != nil {
		t.Fatal(err)
	}
	o, ok := snap.Logins[base]
	if !ok || !bytes.Equal(o.SID, sid) || !bytes.Equal(o.Hash, hash) || !o.DenyViewDB || o.Disabled {
		t.Fatalf("snapshot of the login: present %v sid-equal %v hash-equal %v deny %v disabled %v", ok, bytes.Equal(o.SID, sid), bytes.Equal(o.Hash, hash), o.DenyViewDB, o.Disabled)
	}
	if again, _ := logins.Plan(d, &o); len(again) != 0 {
		t.Fatalf("second plan must be empty (compare before altering): %d statements", len(again))
	}
	t.Logf("login %s created with our SID and HASHED password; PWDCOMPARE=1; second plan empty", base)
	if dbi := snap.Databases[own]; dbi.Trustworthy || dbi.DBChaining || dbi.Owner == "" {
		t.Fatalf("snapshot of the new database: trustworthy %v chaining %v owner %q", dbi.Trustworthy, dbi.DBChaining, dbi.Owner)
	} else {
		t.Logf("database %s: TRUSTWORTHY off, DB_CHAINING off, owner %s", own, dbi.Owner)
	}

	// 2. The user in db_owner of its own database.
	userStep := func(label string) {
		rows, err := p.Query(ctx, a.target, logins.UserQuerySQL(own, []string{base}, [][]byte{sid}))
		if err != nil {
			t.Fatalf("%s: user query: %v", label, err)
		}
		var users []logins.UserRow
		for _, r := range rows {
			s, _ := logins.ParseHex(r[1])
			n, _ := strconv.Atoi(r[2])
			users = append(users, logins.UserRow{Name: r[0], SID: s, DBOwner: n == 1, LoginName: r[3]})
		}
		plan, err := logins.UserMapPlan(own, base, sid, users)
		if err != nil {
			t.Fatalf("%s: %v", label, err)
		}
		for _, s := range plan {
			if err := p.Exec(ctx, a.target, s); err != nil {
				t.Fatalf("%s: %v", label, err)
			}
		}
		rows, _ = p.Query(ctx, a.target, logins.UserQuerySQL(own, []string{base}, [][]byte{sid}))
		users = users[:0]
		for _, r := range rows {
			s, _ := logins.ParseHex(r[1])
			n, _ := strconv.Atoi(r[2])
			users = append(users, logins.UserRow{Name: r[0], SID: s, DBOwner: n == 1, LoginName: r[3]})
		}
		role, err := logins.RolePlan(own, sid, users)
		if err != nil {
			t.Fatalf("%s: the user read back does not carry our SID: %v", label, err)
		}
		for _, s := range role {
			if err := p.Exec(ctx, a.target, s); err != nil {
				t.Fatalf("%s: %v", label, err)
			}
		}
		plan = append(plan, role...)
		t.Logf("%s: %d user statement(s) (%v)", label, len(plan), users)
	}
	userStep("first user pass")
	userStep("second user pass (expect 0)")

	// 3. Connect as the tenant: own database works, others are hidden and denied.
	tdb, err := connectAs(t, a.target, base, pw, own)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tdb.Close() }()
	var cur string
	if err := tdb.QueryRowContext(ctx, "SELECT DB_NAME()").Scan(&cur); err != nil || cur != own {
		t.Fatalf("tenant connection to its own database (DENY VIEW ANY DATABASE in effect): %q %v", cur, err)
	}
	if _, err := tdb.ExecContext(ctx, "CREATE TABLE dbo.t (id int IDENTITY PRIMARY KEY); INSERT dbo.t DEFAULT VALUES;"); err != nil {
		t.Fatalf("db_owner work in its own database: %v", err)
	}
	rows, err := tdb.QueryContext(ctx, "SELECT name FROM sys.databases ORDER BY name")
	if err != nil {
		t.Fatal(err)
	}
	var visible []string
	for rows.Next() {
		var n string
		_ = rows.Scan(&n)
		visible = append(visible, n)
	}
	_ = rows.Close()
	t.Logf("sys.databases as the tenant: %v", visible)
	for _, n := range visible {
		if n == other {
			t.Fatalf("another tenant's database name is visible: %v", visible)
		}
	}
	var ownID, otherID sql.NullInt64
	_ = tdb.QueryRowContext(ctx, "SELECT DB_ID(N'"+own+"'), DB_ID(N'"+other+"')").Scan(&ownID, &otherID)
	t.Logf("DB_ID(own)=%v DB_ID(other)=%v (as the tenant)", ownID, otherID)
	if _, err := tdb.ExecContext(ctx, "SELECT COUNT(*) FROM ["+other+"].sys.tables"); err == nil {
		t.Fatalf("cross-database read must be denied")
	} else {
		t.Logf("cross-database read denied: %v", err)
	}
	if odb, err := connectAs(t, a.target, base, pw, other); err == nil {
		if err := odb.PingContext(ctx); err == nil {
			t.Fatalf("connecting to another tenant's database must fail")
		} else {
			t.Logf("connection to another database refused: %v", err)
		}
		_ = odb.Close()
	}

	// 4. Restore-like sequence: the login disappears and is recreated with another SID (a new
	// instance); the user is orphaned and is re-mapped by ALTER USER ... WITH LOGIN, not dropped.
	_ = tdb.Close()
	// The server ends a session shortly after its client closed it: DROP LOGIN right after the
	// close met msg 15434 ("currently logged in", run 45425711725). Wait until the tenant has no
	// session left (bounded), then drop.
	for i := 0; ; i++ {
		rows, err := p.Query(ctx, a.target, "SELECT COUNT(*) FROM sys.dm_exec_sessions WHERE login_name = @p1", base)
		if err != nil {
			t.Fatal(err)
		}
		if len(rows) == 1 && rows[0][0] == "0" {
			break
		}
		if i == 100 {
			t.Fatalf("the tenant's sessions did not end within 10 s: %v", rows)
		}
		time.Sleep(100 * time.Millisecond)
	}
	if err := p.Exec(ctx, a.target, "DROP LOGIN ["+base+"];"); err != nil {
		t.Fatal(err)
	}
	sid2, _ := logins.NewSID()
	d.SID = sid2
	stmts, _ = logins.Plan(d, nil)
	if err := p.Exec(ctx, a.target, strings.Join(stmts, "\n")); err != nil {
		t.Fatal(err)
	}
	sid = sid2
	userStep("orphan re-map")
	tdb2, _ := connectAs(t, a.target, base, pw, own)
	var n int
	if err := tdb2.QueryRowContext(ctx, "SELECT COUNT(*) FROM dbo.t").Scan(&n); err != nil || n != 1 {
		t.Fatalf("after the re-map the tenant reads its data again: %d %v", n, err)
	}
	_ = tdb2.Close()

	// 5. Rotation statements: slot B, then disable A; sessions are counted per login.
	pwB, _ := logins.NewPassword()
	sidB, _ := logins.NewSID()
	hashB, _ := logins.NewHash(pwB)
	dB := logins.Desired{Name: base + logins.SlotBSuffix, SID: sidB, Hash: hashB, Enabled: true, HideDBs: true, Database: own}
	stmts, _ = logins.Plan(dB, nil)
	if err := p.Exec(ctx, a.target, strings.Join(stmts, "\n")); err != nil {
		t.Fatal(err)
	}
	snap, _ = p.Snapshot(ctx, a.target)
	oA := snap.Logins[base]
	d.Enabled = false
	stmts, _ = logins.Plan(d, &oA)
	if err := p.Exec(ctx, a.target, strings.Join(stmts, "\n")); err != nil {
		t.Fatalf("disable slot A: %v", err)
	}
	snap, _ = p.Snapshot(ctx, a.target)
	if !snap.Logins[base].Disabled || snap.Logins[base+logins.SlotBSuffix].Disabled {
		t.Fatalf("A disabled, B enabled expected")
	}
	t.Logf("rotation statements ok; sessions per login read: %v", snap.Sessions)
}

// #58: the tenant logs in with the hash the operator set (0x0200); SQL Server 2025 stores the same
// password in its own format (0x0300, required here: the CI image is SQL Server 2025). The operator's
// local check (logins.VerifyStored: PBKDF2-SHA512) accepts that real server-made hash with the slot's
// password and refuses another password, so three login passes afterwards plan no ALTER LOGIN and
// no statement carries the password. A second login holding the operator's 0x0200 hash (as on a
// member the tenant never logged in to) accepts the same password, so a failover finds the same
// credentials everywhere. A hash of another password is still planned for a rewrite.
func TestSQLServerTenantLoginHashUpgrade(t *testing.T) {
	a := loginTarget(t)
	ctx := context.Background()
	const login, twin = "oms_itest_upgrade", "oms_itest_upgrade_twin"
	cleanup := func() {
		for _, n := range []string{login, twin} {
			_ = execIn(t, a.target, "master", fmt.Sprintf("IF SUSER_ID(N'%[1]s') IS NOT NULL DROP LOGIN [%[1]s];", n))
		}
	}
	cleanup()
	t.Cleanup(cleanup)
	p := &Pool{}
	pw, _ := logins.NewPassword()
	hash, _ := logins.NewHash(pw)
	for _, n := range []string{login, twin} {
		sid, _ := logins.NewSID()
		stmts, _ := logins.Plan(logins.Desired{Name: n, SID: sid, Hash: hash, Enabled: true}, nil)
		if err := p.Exec(ctx, a.target, strings.Join(stmts, "\n")); err != nil {
			t.Fatal(err)
		}
	}
	samePassword := func(stored []byte) bool {
		same, err := logins.VerifyStored(pw, stored)
		if err != nil {
			t.Fatalf("local check of the stored hash (format 0x%04X): %v", logins.HashVersion(stored), err)
		}
		return same
	}
	loginOnce := func(n string) {
		db, err := connectAs(t, a.target, n, pw, "master")
		if err == nil {
			err = db.PingContext(ctx)
			_ = db.Close()
		}
		if err != nil {
			t.Fatalf("login as %s: %v", n, err)
		}
	}
	version := func(n string) uint16 {
		snap, err := p.Snapshot(ctx, a.target)
		if err != nil {
			t.Fatal(err)
		}
		return logins.HashVersion(snap.Logins[n].Hash)
	}
	loginOnce(login)
	got := version(login)
	for i := 0; got != 0x0300 && i < 10; i++ { // the upgrade is written by the login; allow it 5 s
		time.Sleep(500 * time.Millisecond)
		got = version(login)
	}
	t.Logf("stored hash format after the tenant's first login: 0x%04X (set: 0x0200)", got)
	if got != 0x0300 {
		t.Fatalf("SQL Server 2025 stores the hash as 0x0300 at a login; got 0x%04X (is the image 2025?)", got)
	}
	var upgraded []byte
	{
		snap, err := p.Snapshot(ctx, a.target)
		if err != nil {
			t.Fatal(err)
		}
		stored := snap.Logins[login].Hash
		upgraded = stored
		if !samePassword(stored) {
			t.Fatal("the local 0x0300 check does not accept the hash SQL Server 2025 made from the slot's password")
		}
		if ok, _ := logins.VerifyStored(pw+"x", stored); ok {
			t.Fatal("the local 0x0300 check accepts another password")
		}
	}
	for pass := range 3 {
		snap, err := p.Snapshot(ctx, a.target)
		if err != nil {
			t.Fatal(err)
		}
		o := snap.Logins[login]
		// The operator keeps one answer per stored hash: it only helps if SQL Server 2025 keeps the
		// same 0x0300 bytes across logins (no new salt per login).
		if !bytes.Equal(o.Hash, upgraded) {
			t.Fatalf("pass %d: the stored 0x0300 hash changed after another login (format 0x%04X): SQL Server re-salts per login", pass+1, logins.HashVersion(o.Hash))
		}
		d := logins.Desired{Name: login, SID: o.SID, Hash: hash, Enabled: true, SamePassword: samePassword}
		steps, err := logins.PlanSteps(d, &o)
		if err != nil || len(steps) != 0 {
			kinds := make([]string, 0, len(steps))
			for _, s := range steps {
				kinds = append(kinds, s.Kind+" ("+s.Reason+")")
			}
			t.Fatalf("pass %d after the tenant's login (stored format 0x%04X): planned %v %v", pass+1, logins.HashVersion(o.Hash), kinds, err)
		}
		loginOnce(login)
	}
	// The twin still holds the operator's own hash: same password, so both members would accept it.
	if v := version(twin); v != 0x0200 {
		t.Fatalf("the twin was never logged in to: format 0x%04X", v)
	}
	if !samePassword(hash) {
		t.Fatal("the slot password against the operator's own 0x0200 hash")
	}
	loginOnce(twin)
	other, _ := logins.NewHash("another-password-1A!")
	if samePassword(other) {
		t.Fatal("a hash of another password must not compare equal")
	}
	t.Logf("3 passes after the tenant's logins planned no ALTER LOGIN, and the stored 0x0300 bytes stayed the same; final format 0x%04X", version(login))
}

// #49: the member check under the locks a busy tenant takes. One connection holds a
// schema-modification lock on a table of a user database, another holds a login row changed in an
// open transaction (as a login's password-hash upgrade does). The check answers within its bound
// with the databases; the logins read either reads or, when it lost its lock after 2 s, leaves
// the logins unknown for that pass. Once the locks are gone, logins are read again. It also logs
// the stored hash's version after the tenant logged in (SQL Server 2025 upgrades 0x0200 hashes).
func TestSQLServerTenantLoginLockedCheck(t *testing.T) {
	a := loginTarget(t)
	ctx := context.Background()
	const dbName, login = "OMS_ItestLocked", "oms_itest_locked"
	cleanup := func() {
		_ = execIn(t, a.target, "master", fmt.Sprintf("IF DB_ID(N'%[1]s') IS NOT NULL BEGIN ALTER DATABASE [%[1]s] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [%[1]s]; END", dbName))
		_ = execIn(t, a.target, "master", fmt.Sprintf("IF SUSER_ID(N'%[1]s') IS NOT NULL DROP LOGIN [%[1]s];", login))
	}
	cleanup()
	t.Cleanup(cleanup)
	if err := execIn(t, a.target, "master", fmt.Sprintf("CREATE DATABASE [%[1]s];", dbName)); err != nil {
		t.Fatal(err)
	}
	if err := execIn(t, a.target, dbName, "CREATE TABLE dbo.t (id int);"); err != nil {
		t.Fatal(err)
	}
	p := &Pool{}
	pw, _ := logins.NewPassword()
	sid, _ := logins.NewSID()
	hash, _ := logins.NewHash(pw)
	stmts, _ := logins.Plan(logins.Desired{Name: login, SID: sid, Hash: hash, Enabled: true, Database: dbName}, nil)
	if err := p.Exec(ctx, a.target, strings.Join(stmts, "\n")); err != nil {
		t.Fatal(err)
	}
	if tdb, err := connectAs(t, a.target, login, pw, "master"); err == nil {
		_ = tdb.PingContext(ctx)
		_ = tdb.Close()
	}
	if snap, err := p.Snapshot(ctx, a.target); err == nil {
		if o, ok := snap.Logins[login]; ok && len(o.Hash) > 1 {
			t.Logf("stored hash version after the tenant's login: 0x%02X%02X (sent 0x0200; equal to ours: %v)", o.Hash[0], o.Hash[1], bytes.Equal(o.Hash, hash))
		}
	}

	hold := func(database, stmt string) (*sql.DB, *sql.Tx) {
		t.Helper()
		db, err := open(a.target, database)
		if err != nil {
			t.Fatal(err)
		}
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := tx.ExecContext(ctx, stmt); err != nil {
			_ = tx.Rollback()
			_ = db.Close()
			t.Fatalf("holding the lock (%s): %v", stmt, err)
		}
		return db, tx
	}
	db1, tx1 := hold(dbName, "ALTER TABLE dbo.t ADD c int;") // Sch-M on dbo.t until rollback
	hash2, _ := logins.NewHash(pw)
	db2, tx2 := hold("master", fmt.Sprintf("ALTER LOGIN [%s] WITH PASSWORD = %s HASHED;", login, logins.Hex(hash2)))
	start := time.Now()
	snap, err := p.Snapshot(ctx, a.target)
	took := time.Since(start)
	_ = tx1.Rollback()
	_ = tx2.Rollback()
	_ = db1.Close()
	_ = db2.Close()
	if err != nil {
		t.Fatalf("the check under a user-database Sch-M lock and a locked login row: %v (after %s)", err, took)
	}
	if took >= snapshotTimeout {
		t.Fatalf("the check took %s, bound %s", took, snapshotTimeout)
	}
	if _, ok := snap.Databases[dbName]; !ok {
		t.Fatalf("the check lacks database %s", dbName)
	}
	if snap.LoginsUnknown && snap.Logins != nil {
		t.Fatal("logins unknown but a logins map was returned")
	}
	t.Logf("check under locks: answered in %s; logins read contended (unknown this pass): %v", took.Round(time.Millisecond), snap.LoginsUnknown)
	snap, err = p.Snapshot(ctx, a.target)
	if err != nil || snap.LoginsUnknown {
		t.Fatalf("after the locks: %v, logins unknown %v", err, snap != nil && snap.LoginsUnknown)
	}
	if o, ok := snap.Logins[login]; !ok || !bytes.Equal(o.SID, sid) {
		t.Fatalf("login read again after the locks: present %v", ok)
	}
}

// Review of #57: a lock timeout (1222) ends only its statement unless XACT_ABORT is on. Here a
// statement is put into the check batch right before its sixth result set (sessions per login): a
// dynamic batch (compiled when it is reached, after five result sets were sent) that waits for a
// Sch-M lock another session holds on a user table. The check must return "contended", never a
// snapshot with result sets missing or shifted. The same batch without XACT_ABORT ON is run as well
// and its outcome logged, to show what the driver returns without it.
func TestSQLServerTenantLoginCheckLaterStatementLocked(t *testing.T) {
	a := loginTarget(t)
	ctx := context.Background()
	const dbName = "OMS_ItestLaterLock"
	cleanup := func() {
		_ = execIn(t, a.target, "master", fmt.Sprintf("IF DB_ID(N'%[1]s') IS NOT NULL BEGIN ALTER DATABASE [%[1]s] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [%[1]s]; END", dbName))
	}
	cleanup()
	t.Cleanup(cleanup)
	if err := execIn(t, a.target, "master", fmt.Sprintf("CREATE DATABASE [%[1]s];", dbName)); err != nil {
		t.Fatal(err)
	}
	if err := execIn(t, a.target, dbName, "CREATE TABLE dbo.t (id int);"); err != nil {
		t.Fatal(err)
	}
	const sessions = "SELECT login_name, COUNT(*) FROM sys.dm_exec_sessions"
	if strings.Count(SnapshotSQL, sessions) != 1 {
		t.Fatal("SnapshotSQL changed: the sessions statement is not found once")
	}
	locked := strings.Replace(SnapshotSQL, sessions,
		fmt.Sprintf("EXEC(N'DECLARE @n int; SELECT @n = COUNT(*) FROM [%s].dbo.t;');\n%s", dbName, sessions), 1)
	noAbort := strings.Replace(locked, " SET XACT_ABORT ON;", "", 1)
	if noAbort == locked {
		t.Fatal("SnapshotSQL does not set XACT_ABORT ON")
	}

	holder, err := open(a.target, dbName)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = holder.Close() }()
	tx, err := holder.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, "ALTER TABLE dbo.t ADD c int;"); err != nil { // Sch-M on dbo.t until rollback
		t.Fatal(err)
	}

	db, err := open(a.target, "master")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	run := func(batch string) (*MemberSnapshot, time.Duration, error) {
		t.Helper()
		cctx, cancel := context.WithTimeout(ctx, snapshotTimeout)
		defer cancel()
		conn, err := db.Conn(cctx)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = conn.Close() }()
		start := time.Now()
		snap, err := readBatch(cctx, conn, batch)
		took := time.Since(start)
		if err != nil {
			return nil, took, queryError(cctx, err, took)
		}
		return snap, took, nil
	}

	snap, took, err := run(locked)
	if err == nil {
		t.Fatalf("the check returned a snapshot while its sixth statement was locked out (sessions %v, RG %+v, instance time %s)",
			snap.Sessions, snap.RG, snap.NowUTC)
	}
	if !IsContended(err) {
		t.Fatalf("a later statement's lock timeout must be contended: %v (after %s)", err, took)
	}
	if took >= snapshotTimeout {
		t.Fatalf("the check took %s, bound %s", took, snapshotTimeout)
	}
	t.Logf("XACT_ABORT ON: contended after %s: %v", took.Round(time.Millisecond), err)

	snap, took, err = run(noAbort)
	switch {
	case err != nil:
		reason, _ := checkReason(err)
		t.Logf("without XACT_ABORT the driver returned an error after %s (reason %s): %v", took.Round(time.Millisecond), reason, err)
	default:
		t.Logf("without XACT_ABORT the driver returned a snapshot after %s: %d databases, sessions %v, RG enabled %v, instance time %s (the shape XACT_ABORT ON prevents)",
			took.Round(time.Millisecond), len(snap.Databases), snap.Sessions, snap.RG.Enabled, snap.NowUTC)
	}

	_ = tx.Rollback()
	if snap, _, err := run(SnapshotSQL); err != nil || snap.NowUTC.IsZero() {
		t.Fatalf("after the lock: %v", err)
	}
}
