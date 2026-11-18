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

package instanceset

// Opt-in test against a real SQL Server (never run in CI):
//
//	docker run -d --name sqlop-mssql -e ACCEPT_EULA=Y -e MSSQL_PID=EnterpriseDeveloper -e MSSQL_ENABLE_HADR=1 \
//	  -e MSSQL_SA_PASSWORD=... -p 127.0.0.1:14333:1433 mcr.microsoft.com/mssql/server:2025-latest
//	SQLOP_TEST_SQL_PORT=14333 SQLOP_TEST_SQL_PASSWORD_FILE=... go test -tags sqlserver ./internal/instanceset/ -run TestSQLServer -v
//
// It runs the real T-SQL of ConfigureMember through the real TDS client: master key, endpoint
// certificate, endpoint, a peer certificate and login, sp_configure, credential; then checks that
// a second pass changes nothing and that drift is repaired.

import (
	"context"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"
)

func sqlTarget(t *testing.T) Target {
	t.Helper()
	pwFile := os.Getenv("SQLOP_TEST_SQL_PASSWORD_FILE")
	port, _ := strconv.Atoi(os.Getenv("SQLOP_TEST_SQL_PORT"))
	if pwFile == "" || port == 0 {
		t.Skip("SQLOP_TEST_SQL_PORT and SQLOP_TEST_SQL_PASSWORD_FILE not set")
	}
	pw, err := os.ReadFile(pwFile)
	if err != nil {
		t.Fatal(err)
	}
	return Target{Host: "127.0.0.1", Port: port, User: "sa", Password: strings.TrimSpace(string(pw))}
}

func TestSQLServerConfigureMember(t *testing.T) {
	tg := sqlTarget(t)
	ctx := context.Background()
	c := TDSClient{}

	info, err := c.Probe(ctx, tg)
	if err != nil {
		t.Fatalf("probe: %v", err)
	}
	t.Logf("edition %q version %s primaries %d", info.Edition, info.ProductVersion, info.Primaries)

	if err := c.Exec(ctx, tg, MasterKeySQL("Dmk-Itest-Passw0rd-1")); err != nil {
		t.Fatalf("master key: %v", err)
	}
	// A peer certificate: create a throwaway certificate, read its public part, drop it.
	if err := c.Exec(ctx, tg, "CREATE CERTIFICATE [sqlop_tmp_peer] WITH SUBJECT = N'tmp peer', EXPIRY_DATE = '20300101';"); err != nil {
		t.Fatalf("tmp cert: %v", err)
	}
	peer, err := c.Certificate(ctx, tg, "sqlop_tmp_peer")
	if err != nil || len(peer.DER) == 0 {
		t.Fatalf("read tmp cert: %v", err)
	}
	if err := c.Exec(ctx, tg, "DROP CERTIFICATE [sqlop_tmp_peer];"); err != nil {
		t.Fatalf("drop tmp cert: %v", err)
	}

	cfg := MemberConfig{
		Member: "a", SetName: "itest", MasterKeyPassword: "Dmk-Itest-Passw0rd-1", EndpointPort: 5022,
		CertValidity:          365 * 24 * time.Hour,
		SPConfigure:           map[string]int64{"max server memory (MB)": 3072, "max degree of parallelism": 2, "cost threshold for parallelism": 50},
		PeerCerts:             map[string][]byte{"b": peer.DER},
		Credential:            &Credential{URL: "s3://s3.example.invalid/bucket", AccessKey: "AKITEST", SecretKey: "SKITEST"},
		EndpointRepairAllowed: true,
	}
	res, err := ConfigureMember(ctx, c, tg, cfg, time.Now())
	if err != nil {
		t.Fatalf("first pass: %v", err)
	}
	t.Logf("first pass: %d changing statements, peers %d, cert thumbprint %s not after %s",
		res.Statements, res.PeersConfigured, res.Certificate.Thumbprint, res.Certificate.NotAfter.Format(time.DateOnly))
	if res.PeersConfigured != 1 || res.Certificate == nil || len(res.Certificate.DER) == 0 {
		t.Fatalf("result %+v", res)
	}
	eps, err := c.MirroringEndpoints(ctx, tg)
	if err != nil || len(eps) != 1 || eps[0].Name != EndpointName || eps[0].Port != 5022 || eps[0].State != EndpointStateStarted || eps[0].CertName != EndpointCertName("a") {
		t.Fatalf("endpoint %+v %v", eps, err)
	}
	vals, err := c.Configurations(ctx, tg, []string{"max server memory (MB)", "max degree of parallelism", "cost threshold for parallelism"})
	if err != nil || vals["max server memory (MB)"] != 3072 || vals["max degree of parallelism"] != 2 || vals["cost threshold for parallelism"] != 50 {
		t.Fatalf("sp_configure in use %v %v", vals, err)
	}
	if ok, err := c.CredentialExists(ctx, tg, cfg.Credential.URL); err != nil || !ok {
		t.Fatalf("credential %v %v", ok, err)
	}

	// Second pass: nothing to change.
	cfg.AppliedCredentialHash = res.CredentialHash
	res2, err := ConfigureMember(ctx, c, tg, cfg, time.Now())
	if err != nil || res2.Statements != 0 || string(res2.Certificate.DER) != string(res.Certificate.DER) {
		t.Fatalf("second pass must be a no-op: %+v %v", res2, err)
	}

	// Drift: stop the endpoint and change MAXDOP by hand; the next pass repairs exactly that.
	if err := c.Exec(ctx, tg, "ALTER ENDPOINT [sqlop_hadr] STATE = STOPPED; EXEC sp_configure 'show advanced options', 1; RECONFIGURE; EXEC sp_configure 'max degree of parallelism', 4; RECONFIGURE;"); err != nil {
		t.Fatalf("inject drift: %v", err)
	}
	res3, err := ConfigureMember(ctx, c, tg, cfg, time.Now())
	if err != nil || res3.Statements != 2 {
		t.Fatalf("drift repair: %+v %v", res3, err)
	}
	eps, _ = c.MirroringEndpoints(ctx, tg)
	vals, _ = c.Configurations(ctx, tg, []string{"max degree of parallelism"})
	if eps[0].State != EndpointStateStarted || vals["max degree of parallelism"] != 2 {
		t.Fatalf("not repaired: %+v %v", eps, vals)
	}

	// A peer rebuilt with a new certificate replaces the old one and its login.
	if err := c.Exec(ctx, tg, "CREATE CERTIFICATE [sqlop_tmp_peer2] WITH SUBJECT = N'tmp peer 2', EXPIRY_DATE = '20300101';"); err != nil {
		t.Fatal(err)
	}
	peer2, _ := c.Certificate(ctx, tg, "sqlop_tmp_peer2")
	_ = c.Exec(ctx, tg, "DROP CERTIFICATE [sqlop_tmp_peer2];")
	if err := c.Exec(ctx, tg, PeerSQL("b", peer2.DER)); err != nil {
		t.Fatalf("peer replacement: %v", err)
	}
	got, err := c.Certificate(ctx, tg, PeerCertName("b"))
	if err != nil || got.Thumbprint != peer2.Thumbprint {
		t.Fatalf("peer certificate not replaced: %v", err)
	}
}
