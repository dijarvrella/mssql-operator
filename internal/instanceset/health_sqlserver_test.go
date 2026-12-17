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

// The slow-member detector's reads on real SQL Server (SQLOP-48), as a login that may only look at
// server state: a batch that changed anything would be refused. Runs in the parts whose instance-set
// tests match TestSQLServer: core (Enterprise) and standard-pass (Standard).
package instanceset_test

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"testing"

	"github.com/dijarvrella/mssql-operator/internal/health"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
	"github.com/dijarvrella/mssql-operator/internal/sqltest"
)

func TestSQLServerHealthReads(t *testing.T) {
	e := sqltest.Load(t)
	c := e.Need(t, 1)[0].Conn()
	sa := instanceset.Target{Host: c.Host, Port: c.Port, User: c.User, Password: c.Password}
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	ro := sa
	ro.User, ro.Password = "sqlop_health_reader", "Aa1!"+hex.EncodeToString(b)
	ctx := context.Background()
	run := func(q string) error { return instanceset.TDSClient{}.Exec(ctx, sa, q) }
	const drop = "IF SUSER_ID(N'sqlop_health_reader') IS NOT NULL DROP LOGIN [sqlop_health_reader];"
	if err := run(drop + " CREATE LOGIN [sqlop_health_reader] WITH PASSWORD = N'" + ro.Password + "'; " +
		"GRANT VIEW SERVER STATE TO [sqlop_health_reader]; GRANT VIEW ANY DEFINITION TO [sqlop_health_reader];"); err != nil {
		t.Fatalf("creating the read-only login failed: %v", sqltest.Describe(err))
	}
	p := &health.Pool{}
	defer func() {
		p.Forget(nil) // a login with an open connection cannot be dropped
		if err := run(drop); err != nil {
			t.Logf("dropping the login: %v", sqltest.Describe(err))
		}
	}()
	first, err := p.Counters(ctx, ro)
	if err != nil {
		t.Fatalf("counters on %s: %v", e.Edition, err)
	}
	if err := run("CHECKPOINT;"); err != nil {
		t.Fatal(sqltest.Describe(err))
	}
	second, err := p.Counters(ctx, ro)
	if err != nil {
		t.Fatalf("counters on %s: %v", e.Edition, err)
	}
	if first.Started == "" || first.Started != second.Started || second.LogWait.N < first.LogWait.N {
		t.Errorf("start time %q then %q, WRITELOG %+v then %+v", first.Started, second.Started, first.LogWait, second.LogWait)
	}
	kinds := map[string]int{}
	for _, f := range second.Files {
		kinds[f.Kind]++
	}
	if kinds["tempdb"] < 2 || kinds["other"] < 1 {
		t.Errorf("files by kind: %v, want tempdb's and the system databases' logs", kinds)
	}
	copies, err := p.Copies(ctx, ro)
	if err != nil {
		t.Fatalf("copies on %s: %v", e.Edition, err)
	}
	t.Logf("%s: files %v, HADR_SYNC_COMMIT %+v, WRITELOG %+v, %d copies", e.Edition, kinds, second.Commit, second.LogWait, len(copies))
}
