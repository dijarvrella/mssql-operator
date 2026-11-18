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

// Opt-in tests against real SQL Server containers (build tag sqlserver). They run in the workflow
// .github/workflows/sql-integration.yml, which starts the containers and sets the SQLOP_ITEST_*
// variables (see internal/sqltest). Locally the same variables can point at containers started
// the same way; nothing here starts containers by itself.
//
// They run the real T-SQL of ConfigureMember through the real TDS client: master key, endpoint
// certificate, endpoint, peer certificates exchanged as CERTENCODED binaries, peer logins,
// sp_configure, credential; idempotence and drift repair; and the replacement of a member's
// certificate while its peers hold live endpoint sessions.

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/dijarvrella/mssql-operator/internal/sqltest"
)

func target(in *sqltest.Instance) Target {
	c := in.Conn()
	return Target{Host: c.Host, Port: c.Port, User: c.User, Password: c.Password}
}

// maxServerMemoryMB keeps every container's buffer pool small (the runner has little memory).
func maxServerMemoryMB() int64 {
	if v, err := strconv.ParseInt(os.Getenv("SQLOP_ITEST_MAX_SERVER_MEMORY_MB"), 10, 64); err == nil && v > 0 {
		return v
	}
	return 768
}

const dmk = "Dmk-Itest-Passw0rd-1"

func memberConfig(member string, peers map[string][]byte, info InstanceInfo) MemberConfig {
	return MemberConfig{
		Member: member, SetName: "itest", MasterKeyPassword: dmk, EndpointPort: 5022,
		CertValidity: 365 * 24 * time.Hour, PeerCerts: peers, Primaries: info.Primaries, Replicas: info.Replicas,
		SPConfigure:           map[string]int64{"max server memory (MB)": maxServerMemoryMB()},
		EndpointRepairAllowed: true,
	}
}

func TestSQLServerConfigureMember(t *testing.T) {
	e := sqltest.Load(t)
	in := e.Need(t, 1)[0]
	tg := target(in)
	ctx := context.Background()
	c := TDSClient{}
	k := e.NewCase(t, "IS1 instance-set SQL on one member (ConfigureMember)", "", "", false)
	fail := func(format string, args ...any) { t.Helper(); k.Stop(fmt.Sprintf(format, args...)) }

	info, err := c.Probe(ctx, tg)
	if err != nil {
		fail("probe: %v", sqltest.Describe(err))
	}
	k.Note("edition %q version %s primaries %d replicas %d", info.Edition, info.ProductVersion, info.Primaries, info.Replicas)
	k.Number("edition", "%s %s", info.Edition, info.ProductVersion)

	// Regression check: with "connection timeout=5" the TDS client failed every statement that ran
	// longer than 5 s (go-mssqldb applies it to every read).
	start := time.Now()
	err = c.Exec(ctx, tg, "WAITFOR DELAY '00:00:07';")
	k.Number("operator TDSClient: a 7 s statement", "%s after %s", sqltest.Describe(err), time.Since(start).Round(time.Millisecond))
	if err != nil {
		k.Failf("the instance set's TDS client fails a statement that runs 7 s: %v (after %s)", err, time.Since(start).Round(time.Millisecond))
	}

	if err := c.Exec(ctx, tg, MasterKeySQL(dmk)); err != nil {
		fail("master key: %v", err)
	}
	// A peer certificate: create a throwaway certificate, read its public part, drop it.
	if err := c.Exec(ctx, tg, "IF CERT_ID(N'sqlop_tmp_peer') IS NULL CREATE CERTIFICATE [sqlop_tmp_peer] WITH SUBJECT = N'tmp peer', EXPIRY_DATE = '20300101';"); err != nil {
		fail("tmp cert: %v", err)
	}
	peer, err := c.Certificate(ctx, tg, "sqlop_tmp_peer")
	if err != nil || len(peer.DER) == 0 {
		fail("read tmp cert: %v", err)
	}
	if err := c.Exec(ctx, tg, "DROP CERTIFICATE [sqlop_tmp_peer];"); err != nil {
		fail("drop tmp cert: %v", err)
	}

	cfg := MemberConfig{
		Member: in.Member, SetName: "itest", MasterKeyPassword: dmk, EndpointPort: 5022,
		CertValidity: 365 * 24 * time.Hour,
		SPConfigure: map[string]int64{"max server memory (MB)": maxServerMemoryMB(), "max degree of parallelism": 2,
			"cost threshold for parallelism": 50},
		PeerCerts:             map[string][]byte{"zz": peer.DER},
		Credential:            &Credential{URL: "s3://s3.example.invalid/bucket", AccessKey: "AKITEST", SecretKey: "SKITEST"},
		Replicas:              info.Replicas,
		EndpointRepairAllowed: true,
	}
	res, err := ConfigureMember(ctx, c, tg, cfg, time.Now())
	if err != nil {
		fail("first pass: %v", err)
	}
	k.Note("first pass: %d changing statements, peers %d, cert thumbprint %s not after %s",
		res.Statements, res.PeersConfigured, res.Certificate.Thumbprint, res.Certificate.NotAfter.Format(time.DateOnly))
	if res.PeersConfigured != 1 || res.Certificate == nil || len(res.Certificate.DER) == 0 {
		fail("result %+v", res)
	}
	eps, err := c.MirroringEndpoints(ctx, tg)
	if err != nil || len(eps) != 1 || eps[0].Name != EndpointName || eps[0].Port != 5022 || eps[0].State != EndpointStateStarted || eps[0].CertName != EndpointCertName(in.Member) {
		fail("endpoint %+v %v", eps, err)
	}
	vals, err := c.Configurations(ctx, tg, []string{"max server memory (MB)", "max degree of parallelism", "cost threshold for parallelism"})
	if err != nil || vals["max server memory (MB)"] != maxServerMemoryMB() || vals["max degree of parallelism"] != 2 || vals["cost threshold for parallelism"] != 50 {
		fail("sp_configure in use %v %v", vals, err)
	}
	if ok, err := c.CredentialExists(ctx, tg, cfg.Credential.URL); err != nil || !ok {
		fail("credential %v %v", ok, err)
	}

	// Second pass: nothing to change.
	cfg.AppliedCredentialHash = res.CredentialHash
	res2, err := ConfigureMember(ctx, c, tg, cfg, time.Now())
	if err != nil || res2.Statements != 0 || !bytes.Equal(res2.Certificate.DER, res.Certificate.DER) {
		fail("second pass must be a no-op: %+v %v", res2, err)
	}
	k.Note("second pass: %d changing statements (idempotent)", res2.Statements)

	// Drift: stop the endpoint and change MAXDOP by hand; the next pass repairs exactly that.
	if err := c.Exec(ctx, tg, "ALTER ENDPOINT [sqlop_hadr] STATE = STOPPED; EXEC sp_configure 'show advanced options', 1; RECONFIGURE; EXEC sp_configure 'max degree of parallelism', 4; RECONFIGURE;"); err != nil {
		fail("inject drift: %v", err)
	}
	res3, err := ConfigureMember(ctx, c, tg, cfg, time.Now())
	if err != nil || res3.Statements != 2 {
		fail("drift repair: %+v %v", res3, err)
	}
	eps, _ = c.MirroringEndpoints(ctx, tg)
	vals, _ = c.Configurations(ctx, tg, []string{"max degree of parallelism"})
	if eps[0].State != EndpointStateStarted || vals["max degree of parallelism"] != 2 {
		fail("not repaired: %+v %v", eps, vals)
	}
	k.Note("drift (endpoint STOPPED, MAXDOP 4) repaired with %d statements", res3.Statements)

	// A peer rebuilt with a new certificate replaces the old one and its login (no live session).
	if err := c.Exec(ctx, tg, "CREATE CERTIFICATE [sqlop_tmp_peer2] WITH SUBJECT = N'tmp peer 2', EXPIRY_DATE = '20300101';"); err != nil {
		fail("tmp cert 2: %v", err)
	}
	peer2, _ := c.Certificate(ctx, tg, "sqlop_tmp_peer2")
	_ = c.Exec(ctx, tg, "DROP CERTIFICATE [sqlop_tmp_peer2];")
	if err := c.Exec(ctx, tg, PeerSQL("zz", peer2.DER)); err != nil {
		fail("peer replacement: %v", err)
	}
	got, err := c.Certificate(ctx, tg, PeerCertName("zz"))
	if err != nil || got.Thumbprint != peer2.Thumbprint {
		fail("peer certificate not replaced: %v", err)
	}
	// Remove the throwaway peer so later tests see only real members.
	_ = c.Exec(ctx, tg, fmt.Sprintf("IF SUSER_ID(N'%[1]s') IS NOT NULL DROP LOGIN [%[1]s]; IF CERT_ID(N'%[2]s') IS NOT NULL DROP CERTIFICATE [%[2]s];",
		PeerLoginName("zz"), PeerCertName("zz")))
	_ = c.Exec(ctx, tg, "EXEC sp_configure 'max degree of parallelism', 0; EXEC sp_configure 'cost threshold for parallelism', 5; RECONFIGURE;")
	k.Pass("master key, endpoint certificate, endpoint, peer login, sp_configure and credential created; second pass changes nothing; drift repaired; a changed peer certificate replaced")
}

// configureAll runs ConfigureMember on every member in two passes (own certificates first, then
// every peer's public certificate), as the instance set controller does across reconciles.
func configureAll(t *testing.T, ins []*sqltest.Instance) (map[string][]byte, []MemberConfigResult, error) {
	t.Helper()
	ctx := context.Background()
	c := TDSClient{}
	certs := map[string][]byte{}
	var last []MemberConfigResult
	for pass := range 3 {
		last = last[:0]
		for _, in := range ins {
			peers := map[string][]byte{}
			for n, der := range certs {
				if n != in.Member {
					peers[n] = der
				}
			}
			info, err := c.Probe(ctx, target(in))
			if err != nil {
				return certs, last, fmt.Errorf("probe %s: %s", in.Member, sqltest.Describe(err))
			}
			res, err := ConfigureMember(ctx, c, target(in), memberConfig(in.Member, peers, info), time.Now())
			if err != nil {
				return certs, last, fmt.Errorf("configure %s (pass %d): %s", in.Member, pass, sqltest.Describe(err))
			}
			certs[in.Member] = res.Certificate.DER
			last = append(last, res)
		}
	}
	return certs, last, nil
}

// TestSQLServerPeersBetweenInstances checks the certificate exchange between real instances and
// observes what happens when one member's certificate is replaced while its peers have live
// endpoint sessions.
func TestSQLServerPeersBetweenInstances(t *testing.T) {
	e := sqltest.Load(t)
	ins := e.Need(t, 2)
	if len(e.Instances) >= 3 {
		ins = e.Instances[:3]
	}
	ctx := context.Background()
	c := TDSClient{}
	k := e.NewCase(t, "IS2 certificate exchange and peer logins between real instances", "", "", false)

	certs, last, err := configureAll(t, ins)
	if err != nil {
		k.Stop(err.Error())
	}
	for i, res := range last {
		if res.Statements != 0 || res.PeersConfigured != len(ins)-1 {
			k.Failf("third pass on %s: %d changing statements, %d peers configured (want 0 and %d)", ins[i].Member, res.Statements, res.PeersConfigured, len(ins)-1)
		}
	}
	for _, in := range ins {
		for _, p := range ins {
			if p == in {
				continue
			}
			got, err := c.Certificate(ctx, target(in), PeerCertName(p.Member))
			if err != nil || !bytes.Equal(got.DER, certs[p.Member]) {
				k.Failf("on %s the peer certificate of %s is not the CERTENCODED copy of %s's own certificate (%v)", in.Member, p.Member, p.Member, err)
				continue
			}
			var grants int
			q := fmt.Sprintf(`SELECT COUNT(*) FROM sys.server_permissions sp JOIN sys.server_principals pr ON pr.principal_id = sp.grantee_principal_id
				JOIN sys.endpoints ep ON ep.endpoint_id = sp.major_id WHERE sp.class = 105 AND sp.permission_name = N'CONNECT'
				AND sp.state = N'G' AND pr.name = N'%s' AND ep.name = N'%s'`, PeerLoginName(p.Member), EndpointName)
			if err := sqltest.QueryRow(ctx, in.Conn(), "master", q, &grants); err != nil || grants != 1 {
				k.Failf("on %s the login of %s has no CONNECT on the endpoint (%d, %v)", in.Member, p.Member, grants, err)
			}
		}
	}
	k.Note("%d members configured; third pass changed nothing; every member holds every peer's certificate (byte-equal) and a login with CONNECT", len(ins))

	// Live endpoint sessions: a group without databases joins every member, so the endpoints connect.
	const ag = "AG_itest_peers"
	a := ins[0]
	dropAG := func() {
		for _, in := range ins {
			_ = sqltest.Exec(ctx, in.Conn(), "master", "IF EXISTS (SELECT 1 FROM sys.availability_groups WHERE name = N'"+ag+"') DROP AVAILABILITY GROUP ["+ag+"];")
		}
	}
	dropAG()
	t.Cleanup(dropAG)
	k.AG = ag
	defs := ""
	for i, in := range ins {
		if i > 0 {
			defs += ",\n"
		}
		defs += fmt.Sprintf("N'%s' WITH (ENDPOINT_URL = N'TCP://%s:5022', AVAILABILITY_MODE = SYNCHRONOUS_COMMIT, FAILOVER_MODE = EXTERNAL, SEEDING_MODE = AUTOMATIC)",
			in.Container, in.Container)
	}
	ext := "EXEC sp_set_session_context @key = N'external_cluster', @value = N'yes';\n"
	k.Must(a, "CREATE AVAILABILITY GROUP (no database)", ext+"CREATE AVAILABILITY GROUP ["+ag+"] WITH (CLUSTER_TYPE = EXTERNAL) FOR REPLICA ON\n"+defs+";")
	for _, in := range ins[1:] {
		k.Must(in, "JOIN", ext+"ALTER AVAILABILITY GROUP ["+ag+"] JOIN WITH (CLUSTER_TYPE = EXTERNAL);")
		if e.Role(in, ag) == "RESOLVING" {
			k.Must(in, "SET (ROLE = SECONDARY)", ext+"ALTER AVAILABILITY GROUP ["+ag+"] SET (ROLE = SECONDARY);")
		}
	}
	connected := func() (bool, string) {
		v := e.Observe(a, ag, "")
		n := 0
		for _, r := range v.Rows {
			if !r.IsLocal && r.Connected == "CONNECTED" {
				n++
			}
		}
		return n == len(ins)-1, fmt.Sprintf("%d of %d peers CONNECTED on %s", n, len(ins)-1, a.Member)
	}
	k.WaitFor("every peer CONNECTED through the certificate logins", 90*time.Second, connected)
	k.Step("group without databases, all endpoints connected")
	k.Pass("CERTENCODED exchange, peer logins and endpoint CONNECT grants work between real instances; the endpoints authenticate each other")

	certReplacementWithLiveSessions(t, e, ins, certs, ag)
}

// certReplacementWithLiveSessions (OBSERVATION): member b gets a new endpoint certificate while
// it is connected to its peers; the peers run the operator's own statement sequence for it.
func certReplacementWithLiveSessions(t *testing.T, e *sqltest.Env, ins []*sqltest.Instance, certs map[string][]byte, ag string) {
	ctx := context.Background()
	c := TDSClient{}
	a, b := ins[0], ins[1]
	k := e.NewCase(t, "IS3 replace a member's certificate while peers hold live endpoint sessions", ag, "", true)
	const newCert = "sqlop_ep_b_v2"
	restore := func() {
		// Back to the original certificate everywhere, for the tests that follow (group first, so
		// no endpoint session holds the logins).
		for _, in := range ins {
			_ = sqltest.Exec(ctx, in.Conn(), "master", "IF EXISTS (SELECT 1 FROM sys.availability_groups WHERE name = N'"+ag+"') DROP AVAILABILITY GROUP ["+ag+"];")
		}
		_ = sqltest.Exec(ctx, b.Conn(), "master", fmt.Sprintf("IF EXISTS (SELECT 1 FROM sys.database_mirroring_endpoints e JOIN sys.certificates c ON c.certificate_id = e.certificate_id WHERE c.name = N'%s') ALTER ENDPOINT [%s] FOR DATABASE_MIRRORING (AUTHENTICATION = CERTIFICATE [%s]);",
			newCert, EndpointName, EndpointCertName(b.Member)))
		_ = sqltest.Exec(ctx, b.Conn(), "master", "IF CERT_ID(N'"+newCert+"') IS NOT NULL DROP CERTIFICATE ["+newCert+"];")
		for _, in := range ins {
			if in != b {
				_ = c.Exec(ctx, target(in), PeerSQL(b.Member, certs[b.Member]))
			}
		}
	}
	t.Cleanup(restore)

	var sessions string
	_ = sqltest.QueryRow(ctx, a.Conn(), "master", `SELECT ISNULL(STRING_AGG(CONCAT(ISNULL(principal_name, N'?'), N' ', connection_role_desc, N' ', login_state_desc), N'; '), N'none')
		FROM sys.dm_db_mirroring_connections`, &sessions)
	k.Note("endpoint connections on %s before the replacement (principal, role, login state): %s", a.Member, sessions)

	k.Must(b, "CREATE CERTIFICATE (new endpoint certificate for b)", fmt.Sprintf("CREATE CERTIFICATE [%s] WITH SUBJECT = N'sqlop itest member %s endpoint v2', EXPIRY_DATE = '%s';",
		newCert, b.Member, time.Now().AddDate(1, 0, 0).Format("20060102")))
	nc, err := c.Certificate(ctx, target(b), newCert)
	if err != nil {
		k.Stop("read new certificate: " + sqltest.Describe(err))
	}

	// The operator's own path on a peer: ConfigureMember with b's new public certificate. PeerSQL
	// drops b's login (which b's live endpoint session uses) and certificate, then recreates them.
	peers := map[string][]byte{}
	for n, der := range certs {
		if n != a.Member {
			peers[n] = der
		}
	}
	peers[b.Member] = nc.DER
	info, _ := c.Probe(ctx, target(a))
	start := time.Now()
	_, err = ConfigureMember(ctx, c, target(a), memberConfig(a.Member, peers, info), time.Now())
	k.Note("ConfigureMember on %s with b's NEW certificate while b is connected: %s (%s)", a.Member, sqltest.Describe(err), time.Since(start).Round(time.Millisecond))
	k.Number("ConfigureMember with live session", "%s", sqltest.Describe(err))
	got, gerr := c.Certificate(ctx, target(a), PeerCertName(b.Member))
	var loginExists int
	_ = sqltest.QueryRow(ctx, a.Conn(), "master", fmt.Sprintf("SELECT CASE WHEN SUSER_ID(N'%s') IS NULL THEN 0 ELSE 1 END", PeerLoginName(b.Member)), &loginExists)
	switch {
	case gerr != nil:
		k.Note("afterwards on %s: peer certificate of b unreadable or missing (%s); login exists=%d", a.Member, sqltest.Describe(gerr), loginExists)
	case bytes.Equal(got.DER, nc.DER):
		k.Note("afterwards on %s: peer certificate of b is the NEW one; login exists=%d", a.Member, loginExists)
	default:
		k.Note("afterwards on %s: peer certificate of b is still the OLD one; login exists=%d", a.Member, loginExists)
	}
	time.Sleep(3 * time.Second)
	k.Step("after the peer statements on a (b still uses its old certificate)")

	// b switches its endpoint to the new certificate (what a rebuilt b would present).
	eps, _ := c.MirroringEndpoints(ctx, target(b))
	if len(eps) == 1 {
		k.Must(b, "ALTER ENDPOINT to the new certificate (EndpointRepairSQL)", EndpointRepairSQL(eps[0], newCert, 5022))
	}
	d, ok, last := sqltest.Poll(45*time.Second, func() (bool, string) {
		v := e.Observe(a, ag, "")
		r := v.Row(b.Member)
		return r.Connected == "CONNECTED", r.Connected
	})
	k.Note("a sees b %s %s after b switched certificates (connected=%v)", last, d.Round(time.Millisecond), ok)
	k.Step("after b switched its endpoint to the new certificate")
	if !ok {
		// The operator's next reconcile would send the same statements again.
		_, err = ConfigureMember(ctx, c, target(a), memberConfig(a.Member, peers, info), time.Now())
		k.Note("ConfigureMember on %s again (next reconcile): %s", a.Member, sqltest.Describe(err))
		d, ok, last = sqltest.Poll(45*time.Second, func() (bool, string) {
			v := e.Observe(a, ag, "")
			r := v.Row(b.Member)
			return r.Connected == "CONNECTED", r.Connected
		})
		k.Note("a sees b %s %s after the retry (connected=%v)", last, d.Round(time.Millisecond), ok)
		k.Step("after the retry")
	}
	k.Number("reconnected with new certificate", "%v", ok)
	k.Observed(fmt.Sprintf("peer statements with a live session: %s; reconnected with the new certificate: %v", sqltest.Describe(err), ok))
}
