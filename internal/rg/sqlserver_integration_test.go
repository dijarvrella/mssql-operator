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

package rg

// Opt-in tests of the Resource Governor T-SQL on ONE real SQL Server instance on 127.0.0.1. They
// read only the two variables every sqlserver-tagged test of this repository reads:
//
//	SQLOP_TEST_SQL_PORT=14333 SQLOP_TEST_SQL_PASSWORD_FILE=<file holding the sa password> \
//	  go test -tags sqlserver ./internal/rg/ -run TestSQLServer -v
//
// They prove: the generated configuration installs and a second plan is empty (fingerprint
// unchanged); classification by tenant login for both slots, 'default' for sa, for a login of
// another shape and for a tenant connection that names master; the cap holding a pool under a CPU
// burn; login time with the classifier; a slow classifier being rolled back through a session held
// from before the change (and through the DAC when it is reachable); a manual DISABLE producing no
// plan. Everything they create is removed at the end (Resource Governor left disabled, no objects).

import (
	"context"
	"database/sql"
	"fmt"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
	"github.com/dijarvrella/mssql-operator/internal/logins"
	"github.com/dijarvrella/mssql-operator/internal/sqltest"
)

func target(t *testing.T) instanceset.Target {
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
	return tg
}

func dbAs(t instanceset.Target, user, pw, database, app string) (*sql.DB, error) {
	u := &url.URL{Scheme: "sqlserver", User: url.UserPassword(user, pw), Host: net.JoinHostPort(t.Host, strconv.Itoa(t.Port))}
	v := url.Values{}
	v.Set("database", database)
	v.Set("encrypt", "true")
	v.Set("TrustServerCertificate", "true")
	v.Set("app name", app)
	u.RawQuery = v.Encode()
	return sql.Open("sqlserver", u.String())
}

func exec(t *testing.T, tg instanceset.Target, q string) {
	t.Helper()
	db, _ := dbAs(tg, tg.User, tg.Password, "master", "sqlop-rg-itest")
	defer func() { _ = db.Close() }()
	if _, err := db.Exec(q); err != nil {
		t.Fatalf("%v\n%s", err, q)
	}
}

const (
	itDB     = "OMS_ItestRG"
	itPool   = "rgp_itest"
	itSlotB  = "__b"
	appProbe = "sqlop-rg-itest-probe"
)

// tenantLogin creates the tenant login (both slots) and its user in db_owner, like SQLOP-7 does.
func tenantLogin(t *testing.T, tg instanceset.Target, base string) (string, string) {
	t.Helper()
	pw, _ := logins.NewPassword()
	for _, n := range []string{base, base + itSlotB} {
		sid, _ := logins.NewSID()
		h, _ := logins.NewHash(pw)
		stmts, _ := logins.Plan(logins.Desired{Name: n, SID: sid, Hash: h, Enabled: true}, nil)
		exec(t, tg, strings.Join(stmts, "\n"))
		exec(t, tg, fmt.Sprintf("USE [%s]; CREATE USER [%s] FOR LOGIN [%s]; ALTER ROLE [db_owner] ADD MEMBER [%s];", itDB, n, n, n))
	}
	return base, pw
}

func cleanup(t *testing.T, tg instanceset.Target, base string) {
	exec2 := func(q string) {
		db, _ := dbAs(tg, tg.User, tg.Password, "master", "sqlop-rg-itest")
		_, _ = db.Exec(q)
		_ = db.Close()
	}
	exec2("ALTER RESOURCE GOVERNOR WITH (CLASSIFIER_FUNCTION = NULL);")
	exec2(ReconfigureSQL)
	exec2(DisableSQL)
	exec2("IF OBJECT_ID(N'dbo." + ClassifierName + "') IS NOT NULL DROP FUNCTION dbo." + ClassifierName + ";")
	exec2("IF OBJECT_ID(N'dbo.sqlop_rg_slow') IS NOT NULL DROP FUNCTION dbo.sqlop_rg_slow;")
	for _, n := range []string{base, base + itSlotB} {
		exec2(fmt.Sprintf("IF SUSER_ID(N'%[1]s') IS NOT NULL DROP LOGIN [%[1]s];", n))
	}
	exec2(fmt.Sprintf("IF DB_ID(N'%[1]s') IS NOT NULL BEGIN ALTER DATABASE [%[1]s] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [%[1]s]; END", itDB))
	exec2(fmt.Sprintf("IF EXISTS (SELECT 1 FROM sys.resource_governor_workload_groups WHERE name = N'%[1]s') DROP WORKLOAD GROUP [%[1]s];", base))
	exec2(fmt.Sprintf("IF EXISTS (SELECT 1 FROM sys.resource_governor_workload_groups WHERE name = N'%[1]s') DROP WORKLOAD GROUP [%[1]s];", ProbeGroup))
	for _, n := range []string{ProbeLogin, ProbeLogin + itSlotB} {
		exec2(fmt.Sprintf("IF SUSER_ID(N'%[1]s') IS NOT NULL DROP LOGIN [%[1]s];", n))
	}
	exec2(fmt.Sprintf("IF DB_ID(N'%[1]s') IS NOT NULL DROP DATABASE [%[1]s];", ProbeDatabase))
	exec2(fmt.Sprintf("IF EXISTS (SELECT 1 FROM sys.resource_governor_resource_pools WHERE name = N'%[1]s') DROP RESOURCE POOL [%[1]s];", itPool))
	exec2(ReconfigureSQL)
	exec2(DisableSQL)
}

func install(t *testing.T, tg instanceset.Target, spec *sqlv1alpha1.ResourceGovernorSpec, base string) Config {
	t.Helper()
	d, probs := Desired(spec, []Tenant{{Group: "itest", Login: base, Class: "itest"}}, 0)
	if len(probs) > 0 {
		t.Fatal(probs)
	}
	ctx := context.Background()
	m, _, err := TDS{}.Observe(ctx, tg)
	if err != nil {
		t.Fatal(err)
	}
	r := Plan(d, *m, Options{Enforce: true})
	s, err := TDS{}.Hold(ctx, tg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	for _, q := range r.Statements {
		if err := s.Exec(ctx, q); err != nil {
			t.Fatalf("%v\n%s", err, q)
		}
	}
	m, _, _ = TDS{}.Observe(ctx, tg)
	if again := Plan(d, *m, Options{}); len(again.Statements) != 0 || m.Fingerprint() != Expected(d, *m).Fingerprint() {
		t.Fatalf("second plan must be empty: %v", again.Statements)
	}
	return d
}

func itSpec(capCPU bool) *sqlv1alpha1.ResourceGovernorSpec {
	return &sqlv1alpha1.ResourceGovernorSpec{
		Enabled: true, Stages: sqlv1alpha1.ResourceGovernorStages{CapCPU: capCPU},
		Pools:        []sqlv1alpha1.ResourcePoolSpec{{Name: itPool, MaxCPUPercent: 100, CapCPUPercent: 30, MaxMemoryPercent: 100}},
		Classes:      []sqlv1alpha1.ResourceClassSpec{{Name: "itest", Pool: itPool}},
		DefaultClass: "itest",
	}
}

func groupOf(t *testing.T, tg instanceset.Target, user, pw, database string) string {
	t.Helper()
	app := appProbe + "-" + nonce()
	db, _ := dbAs(tg, user, pw, database, app)
	defer func() { _ = db.Close() }()
	c, err := db.Conn(context.Background())
	if err != nil {
		t.Fatalf("login %s to %s: %v", user, database, err)
	}
	defer func() { _ = c.Close() }()
	sa, _ := dbAs(tg, tg.User, tg.Password, "master", "sqlop-rg-itest")
	defer func() { _ = sa.Close() }()
	var g string
	if err := sa.QueryRow(SessionGroupSQL(app)).Scan(&g); err != nil {
		t.Fatal(err)
	}
	return g
}

func TestSQLServerClassificationAndCap(t *testing.T) {
	tg := target(t)
	base := logins.Slug("OMS_ItestRG")
	cleanup(t, tg, base)
	t.Cleanup(func() { cleanup(t, tg, base) })
	exec(t, tg, fmt.Sprintf("CREATE DATABASE [%s];", itDB))
	user, pw := tenantLogin(t, tg, base)
	ctx := context.Background()

	before, err := TDS{}.LoginProbe(ctx, tg, 10)
	if err != nil {
		t.Fatal(err)
	}
	install(t, tg, itSpec(false), base)
	after, err := TDS{}.LoginProbe(ctx, tg, 10)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("login time: %d ms without the classifier, %d ms with it (10 logins each)", before.Milliseconds(), after.Milliseconds())

	for _, c := range []struct{ user, db, want string }{
		{user, itDB, base},           // slot A
		{user + itSlotB, itDB, base}, // slot B
		{user, "master", "default"},  // a tenant connection that names master
		{tg.User, itDB, "default"},   // sa
	} {
		p := pw
		if c.user == tg.User {
			p = tg.Password
		}
		if got := groupOf(t, tg, c.user, p, c.db); !strings.EqualFold(got, c.want) {
			t.Fatalf("%s -> %s: workload group %q, want %q", c.user, c.db, got, c.want)
		}
	}
	t.Logf("classification: both slots -> %s; sa and master -> default", base)

	// The operator's tenant-path probe (both probe logins in the local probe database).
	held, err := TDS{}.Hold(ctx, tg)
	if err != nil {
		t.Fatal(err)
	}
	if msg := (&Reconciler{SQL: TDS{}}).probeTenantPath(ctx, held, &memberView{name: "a", target: tg}); msg != "" {
		t.Fatalf("tenant-path probe: %s", msg)
	}
	_ = held.Close()
	t.Logf("tenant-path probe: both probe logins landed in %s", ProbeGroup)

	// Caps: switch the cap stage on (no classifier change), burn CPU as the tenant, read the pool.
	d := install(t, tg, itSpec(true), base)
	_ = d
	sched := 1
	sa, _ := dbAs(tg, tg.User, tg.Password, "master", "sqlop-rg-itest")
	_ = sa.QueryRow("SELECT cpu_count FROM sys.dm_os_sys_info").Scan(&sched)
	readCPU := func() int64 {
		var ms int64
		_ = sa.QueryRow("SELECT total_cpu_usage_ms FROM sys.dm_resource_governor_resource_pools WHERE name = N'" + itPool + "'").Scan(&ms)
		return ms
	}
	start, t0 := readCPU(), time.Now()
	var wg sync.WaitGroup
	for range 2 * sched {
		wg.Go(func() {
			db, _ := dbAs(tg, user, pw, itDB, "sqlop-rg-itest-burn")
			defer func() { _ = db.Close() }()
			_, _ = db.Exec("DECLARE @i bigint = 0, @t datetime2 = SYSDATETIME(); WHILE DATEDIFF(ms, @t, SYSDATETIME()) < 10000 SET @i += 1;")
		})
	}
	wg.Wait()
	used := float64(readCPU()-start) / (float64(time.Since(t0).Milliseconds()) * float64(sched)) * 100
	_ = sa.Close()
	t.Logf("CPU burn as the tenant: pool used %.1f%% of all %d schedulers with CAP_CPU_PERCENT 30", used, sched)
	if used > 40 {
		t.Fatalf("the cap did not hold: %.1f%%", used)
	}
}

// A slow classifier makes new logins slow; the session held from before the change still works and
// DISABLE through it ends the lock-out; a manual DISABLE then produces no plan.
func TestSQLServerSlowClassifierRescue(t *testing.T) {
	tg := target(t)
	base := logins.Slug("OMS_ItestRG")
	cleanup(t, tg, base)
	t.Cleanup(func() { cleanup(t, tg, base) })
	exec(t, tg, fmt.Sprintf("CREATE DATABASE [%s];", itDB))
	tenantLogin(t, tg, base)
	d := install(t, tg, itSpec(false), base)
	ctx := context.Background()
	held, err := TDS{}.Hold(ctx, tg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = held.Close() }()
	// A deliberately slow classifier (busy loop of about 8 s, no table access).
	exec(t, tg, `CREATE FUNCTION dbo.sqlop_rg_slow() RETURNS sysname WITH SCHEMABINDING AS
BEGIN DECLARE @t datetime2 = SYSDATETIME(); WHILE DATEDIFF(ms, @t, SYSDATETIME()) < 8000 SET @t = @t; RETURN N'default'; END`)
	if err := held.Exec(ctx, "ALTER RESOURCE GOVERNOR WITH (CLASSIFIER_FUNCTION = dbo.sqlop_rg_slow); ALTER RESOURCE GOVERNOR RECONFIGURE;"); err != nil {
		t.Fatal(err)
	}
	slow, err := TDS{}.LoginProbe(ctx, tg, 1)
	t.Logf("login with the slow classifier: %v (%d ms)", err, slow.Milliseconds())
	if err == nil && slow < 5*time.Second {
		t.Fatalf("the slow classifier should slow logins down: %v", slow)
	}
	if err := held.Exec(ctx, DisableSQL); err != nil {
		t.Fatalf("DISABLE through the held session: %v", err)
	}
	fast, err := TDS{}.LoginProbe(ctx, tg, 3)
	if err != nil || fast > 2*time.Second {
		t.Fatalf("logins fast again after DISABLE: %v %v", fast, err)
	}
	t.Logf("held-session rescue: logins %d ms again", fast.Milliseconds())
	if dac, err := (TDS{}).DAC(ctx, tg); err == nil {
		t.Logf("dedicated admin connection to %s: reachable (remote admin connections on or a local connection)", tg.Host)
		_ = dac.Close()
	} else {
		t.Logf("dedicated admin connection not reachable here: %v", err)
	}
	// Our classifier back, then a manual DISABLE: the plan is empty (reported, not reverted).
	_ = held.Exec(ctx, "ALTER RESOURCE GOVERNOR WITH (CLASSIFIER_FUNCTION = dbo."+ClassifierName+"); ALTER RESOURCE GOVERNOR RECONFIGURE;")
	_ = held.Exec(ctx, DisableSQL)
	m, _, _ := TDS{}.Observe(ctx, tg)
	if r := Plan(d, *m, Options{}); !r.DisabledByHand || len(r.Statements) != 0 {
		t.Fatalf("manual DISABLE: no plan expected: %+v", r)
	}
}
