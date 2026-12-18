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

// Opt-in tests against real SQL Server containers (build tag sqlserver), run by the workflow
// .github/workflows/sql-integration.yml (SQLOP-8). The workflow starts the containers, sets the
// SQLOP_ITEST_* variables (internal/sqltest) and KUBEBUILDER_ASSETS, so the operator-driven test
// runs the real Reconciler against an envtest API server and real SQL Servers.
//
// Files: this one (helpers, single-replica group, the operator-driven bootstrap, joins and planned
// moves = T01), sqlserver_t03_test.go (promotion after loss of the primary, observations),
// sqlserver_t28_test.go (Standard edition basic groups), sqlserver_traps_test.go (observations of
// refused and dangerous statements).

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
	"github.com/dijarvrella/mssql-operator/internal/sqltest"
)

func tgt(in *sqltest.Instance) instanceset.Target {
	c := in.Conn()
	return instanceset.Target{Host: c.Host, Port: c.Port, User: c.User, Password: c.Password}
}

func maxServerMemoryMB() int64 {
	if v, err := strconv.ParseInt(os.Getenv("SQLOP_ITEST_MAX_SERVER_MEMORY_MB"), 10, 64); err == nil && v > 0 {
		return v
	}
	return 768
}

// itestMember, open and execIn serve the single-instance tenant login test
// (sqlserver_logins_integration_test.go), which reaches one instance on 127.0.0.1 through
// SQLOP_TEST_SQL_PORT; the workflow publishes member a's port for it.
type itestMember struct {
	name   string
	target instanceset.Target
}

func open(t instanceset.Target, database string) (*sql.DB, error) {
	return sqltest.Open(sqltest.Conn{Host: t.Host, Port: t.Port, User: t.User, Password: t.Password}, database)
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

// itestSet is the SQLInstanceSet the container names and endpoint aliases were derived from.
func itestSet(e *sqltest.Env, members []*sqltest.Instance) *sqlv1alpha1.SQLInstanceSet {
	// Only the members, edition and endpoint matter to the group controller; the rest satisfies the
	// API's validation rules (the containers' real limits are set by the workflow).
	res := corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2"), corev1.ResourceMemory: resource.MustParse("32Gi")}
	set := &sqlv1alpha1.SQLInstanceSet{
		ObjectMeta: metav1.ObjectMeta{Name: e.SetName, Namespace: e.Namespace},
		Spec: sqlv1alpha1.SQLInstanceSetSpec{
			Edition: sqlv1alpha1.SQLEdition(e.Edition), AcceptEULA: true, Image: "mcr.microsoft.com/mssql/server@sha256:" + strings.Repeat("a", 64),
			SAPasswordSecretRef: corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: "sa"}, Key: "password"},
			Resources:           corev1.ResourceRequirements{Requests: res, Limits: res.DeepCopy()},
			Memory:              sqlv1alpha1.InstanceMemorySpec{MemoryLimitMB: 20000, MaxServerMemoryMB: 10000},
			Storage:             sqlv1alpha1.InstanceStorageSpec{Size: resource.MustParse("1Gi")},
		},
	}
	// The API requires three members; a member without a container has no address in the status
	// and is simply not in a group's placement.
	names := []string{"a", "b", "c"}
	for _, in := range members {
		if !slices.Contains(names, in.Member) {
			names = append(names, in.Member)
		}
	}
	for _, n := range names {
		set.Spec.Members = append(set.Spec.Members, sqlv1alpha1.InstanceSetMember{Name: n, NodeSelector: map[string]string{"m": n}})
	}
	return set
}

// replicaDefs are the replicas exactly as the controller's bootstrap writes them.
func replicaDefs(e *sqltest.Env, ins []*sqltest.Instance) []ReplicaDef {
	set := itestSet(e, ins)
	defs := make([]ReplicaDef, 0, len(ins))
	for _, in := range ins {
		defs = append(defs, ReplicaDef{ServerName: instanceset.PodName(set, in.Member), EndpointURL: instanceset.EndpointURL(set, in.Member)})
	}
	return defs
}

// configureEndpoints runs the instance set's real member configuration on every member: once to
// create each endpoint certificate, again with the peers' public certificates, and a third time
// that must change nothing.
func configureEndpoints(t *testing.T, ins []*sqltest.Instance) {
	t.Helper()
	ctx := context.Background()
	c := instanceset.TDSClient{}
	certs := map[string][]byte{}
	for pass := range 3 {
		for _, in := range ins {
			peers := map[string][]byte{}
			for n, der := range certs {
				if n != in.Member {
					peers[n] = der
				}
			}
			info, err := c.Probe(ctx, tgt(in))
			if err != nil {
				t.Fatalf("probe %s: %s", in.Member, sqltest.Describe(err))
			}
			res, err := instanceset.ConfigureMember(ctx, c, tgt(in), instanceset.MemberConfig{
				Member: in.Member, SetName: "itest", MasterKeyPassword: "Dmk-Itest-Passw0rd-1", EndpointPort: 5022,
				CertValidity: 365 * 24 * time.Hour, PeerCerts: peers, Primaries: info.Primaries, Replicas: info.Replicas,
				SPConfigure:           map[string]int64{"max server memory (MB)": maxServerMemoryMB()},
				EndpointRepairAllowed: true,
			}, time.Now())
			if err != nil {
				t.Fatalf("configure %s (pass %d): %s", in.Member, pass, sqltest.Describe(err))
			}
			certs[in.Member] = res.Certificate.DER
		}
	}
}

// createDatabase creates a FULL-recovery database with the ledger, fillerMB of data, and a full
// backup (which starts the log chain the bootstrap requires).
func createDatabase(t *testing.T, in *sqltest.Instance, name string, fillerMB int) {
	t.Helper()
	run := func(database, q string) {
		t.Helper()
		if d, err := sqltest.ExecTimed(in.Conn(), database, q, 5*time.Minute); err != nil {
			t.Fatalf("create database %s on %s: %s (after %s)", name, in.Member, sqltest.Describe(err), d)
		}
	}
	run("master", fmt.Sprintf("IF DB_ID(N'%[1]s') IS NULL CREATE DATABASE [%[1]s];\nALTER DATABASE [%[1]s] SET RECOVERY FULL;", name))
	run(name, sqltest.LedgerSQL)
	if fillerMB > 0 {
		run(name, fmt.Sprintf(`IF OBJECT_ID(N'dbo.filler') IS NULL CREATE TABLE dbo.filler (id int IDENTITY PRIMARY KEY, pad char(1000) NOT NULL DEFAULT 'x');
INSERT dbo.filler (pad) SELECT TOP (%d) 'x' FROM sys.all_columns a CROSS JOIN sys.all_columns b;`, fillerMB*900))
	}
	// The full backup only starts the log chain; it is compressed so large test databases do not
	// fill the runner's disk (a backup to /dev/null is refused on Linux, msg 3634, run 44246701128).
	run("master", fmt.Sprintf("BACKUP DATABASE [%[1]s] TO DISK = N'/var/opt/mssql/data/%[1]s.bak' WITH INIT, FORMAT, COMPRESSION;", name))
}

// cleanupGroup drops the group and the database on every member.
func cleanupGroup(ins []*sqltest.Instance, ag, database string) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	for _, in := range ins {
		_ = sqltest.Exec(ctx, in.Conn(), "master", fmt.Sprintf(
			"IF EXISTS (SELECT 1 FROM sys.availability_groups WHERE name = N'%[1]s') DROP AVAILABILITY GROUP [%[1]s];", ag))
	}
	for _, in := range ins {
		_ = sqltest.Exec(ctx, in.Conn(), "master", fmt.Sprintf(
			"IF DB_ID(N'%[1]s') IS NOT NULL BEGIN IF DATABASEPROPERTYEX(N'%[1]s','Status') = 'ONLINE' ALTER DATABASE [%[1]s] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [%[1]s]; END", database))
	}
}

// synced reports whether the primary sees every listed secondary CONNECTED and SYNCHRONIZED.
func synced(e *sqltest.Env, prim *sqltest.Instance, ag string, secs ...*sqltest.Instance) func() (bool, string) {
	return func() (bool, string) {
		v := e.Observe(prim, ag, "")
		if v.Err != "" || v.LocalRole != rolePRIMARY {
			return false, fmt.Sprintf("%s: role %q %s", prim.Member, v.LocalRole, v.Err)
		}
		parts := []string{}
		ok := true
		for _, s := range secs {
			r := v.Row(s.Member)
			parts = append(parts, fmt.Sprintf("%s %s/%s/%s", s.Member, r.Role, r.Connected, r.SyncState))
			if r.Connected != connCONNECTED || r.SyncState != stateSYNCED || r.Suspended {
				ok = false
			}
		}
		return ok, strings.Join(parts, ", ")
	}
}

// setupGroup builds a healthy group with the operator's statement builders: CREATE on the first
// instance, JOIN (and SET ROLE = SECONDARY when a joined replica is RESOLVING) on the others,
// wait until all are SYNCHRONIZED, then REQUIRED = required.
func setupGroup(k *sqltest.Case, ins []*sqltest.Instance, fillerMB int, required int32) {
	t := k.T.(*testing.T)
	e, ag, database := k.Env, k.AG, k.Database
	cleanupGroup(e.Instances, ag, database)
	t.Cleanup(func() { cleanupGroup(e.Instances, ag, database) })
	createDatabase(t, ins[0], database, fillerMB)
	k.Must(ins[0], "CREATE AVAILABILITY GROUP", CreateGroupSQL(ag, database, !e.Enterprise(), "Automatic", false, replicaDefs(e, ins)))
	for _, in := range ins[1:] {
		k.Must(in, "JOIN", JoinSQL(ag))
		if e.Role(in, ag) == roleRESOLVING {
			k.Must(in, "SET (ROLE = SECONDARY) after JOIN", SetRoleSecondarySQL(ag))
		}
	}
	k.WaitFor("all secondaries SYNCHRONIZED", 5*time.Minute, synced(e, ins[0], ag, ins[1:]...))
	if required > 0 {
		if e.Enterprise() {
			k.Must(ins[0], fmt.Sprintf("REQUIRED=%d", required), SetRequiredSQL(ag, required))
		} else if err := k.Run(ins[0], fmt.Sprintf("REQUIRED=%d", required), SetRequiredSQL(ag, required)); err != nil {
			k.Note("REQUIRED is not available on %s (%s): the group runs with the edition's default", e.Edition, sqltest.Describe(err))
		}
	}
	k.Step("group healthy", ins...)
}

func TestSQLServerSingleReplicaGroup(t *testing.T) {
	e := sqltest.Load(t)
	a := e.Need(t, 1)[0]
	const database = "OMS_ItestSingle"
	ag := DefaultAGName(database)
	k := e.NewCase(t, "G1 single-replica EXTERNAL group around an existing database (statement builders, snapshot)", ag, database, false)
	cleanupGroup(e.Instances, ag, database)
	t.Cleanup(func() { cleanupGroup(e.Instances, ag, database) })
	configureEndpoints(t, e.Instances)
	createDatabase(t, a, database, 0)
	p := &Pool{}
	ctx := context.Background()

	// The shared volume of the workflow: a backup written by one instance is readable by another.
	if shared := os.Getenv("SQLOP_ITEST_SHARED_PATH"); shared != "" && len(e.Instances) > 1 {
		file := shared + "/" + database + ".shared.bak"
		errB := k.Run(a, "BACKUP DATABASE to the shared volume", fmt.Sprintf("BACKUP DATABASE [%s] TO DISK = N'%s' WITH INIT, FORMAT, COPY_ONLY;", database, file))
		errV := k.Run(e.Instances[1], "RESTORE VERIFYONLY from the shared volume on another instance", fmt.Sprintf("RESTORE VERIFYONLY FROM DISK = N'%s';", file))
		k.Number("shared backup volume "+shared, "backup on a: %s; verify on b: %s", sqltest.Describe(errB), sqltest.Describe(errV))
	}

	s, err := p.Snapshot(ctx, tgt(a))
	if err != nil {
		k.Stop("snapshot (SnapshotSQL) failed: " + err.Error())
	}
	d, ok := s.Databases[database]
	if !ok || d.State != stateONLINE || d.RecoveryModel != "FULL" || !d.LogChain || d.InGroup || d.Updateability != "READ_WRITE" {
		k.Stop(fmt.Sprintf("adoption view of the database: %+v", d))
	}
	k.Note("snapshot before CREATE: database %+v (LogChain true after a full backup)", d)

	// SQLOP-21: the member check stays logged in between checks. On dev every check was a new
	// encrypted login (~0.12 CPU-s each on a 1-CPU member); ten more checks must make no new login.
	for i := range 10 {
		if _, err := p.Snapshot(ctx, tgt(a)); err != nil {
			k.Stop(fmt.Sprintf("member check %d: %v", i+2, err))
		}
	}
	cd, err := p.check(tgt(a))
	if err != nil {
		k.Stop("check pool: " + err.Error())
	}
	logins := cd.dialer.count()
	k.Number("member check logins", "11 checks, %d login(s)", logins)
	if logins != 1 {
		k.Stop(fmt.Sprintf("11 member checks made %d logins; the check connection must stay logged in (want 1)", logins))
	}

	defs := replicaDefs(e, []*sqltest.Instance{a})
	defs[0].SessionTimeout = 12 // spec.failover.sessionTimeoutSeconds, as the controller's bootstrap writes it
	k.Must(a, "CREATE AVAILABILITY GROUP (SESSION_TIMEOUT = 12)", CreateGroupSQL(ag, database, !e.Enterprise(), "Automatic", false, defs))
	s, err = p.Snapshot(ctx, tgt(a))
	if err != nil {
		k.Stop("snapshot after CREATE: " + err.Error())
	}
	gi := s.Groups[ag]
	if gi == nil || gi.LocalRole != rolePRIMARY || gi.Sequence == "" || !s.Databases[database].InGroup {
		k.Stop(fmt.Sprintf("after create: group %+v database %+v", gi, s.Databases[database]))
	}
	k.Step("after CREATE", a)
	k.Number("role after CREATE", "%s seq %s required %d", gi.LocalRole, gi.Sequence, gi.Required)
	compareCheckBatches(k, a, "after CREATE") // SQLOP-33: the table-variable check reads what the joins read

	// SESSION_TIMEOUT (spec.failover.sessionTimeoutSeconds): CREATE sets it, the snapshot reads it
	// back from sys.availability_replicas, MODIFY REPLICA on the primary changes it (drift
	// correction), and SQL Server refuses a value below its documented minimum of 5.
	sessionTimeout := func(when string) int32 {
		s, err := p.Snapshot(ctx, tgt(a))
		if err != nil || s.Groups[ag] == nil {
			k.Stop(fmt.Sprintf("snapshot %s: %v", when, err))
		}
		v := s.Groups[ag].Local().SessionTimeout
		k.Number("session_timeout "+when, "%d", v)
		return v
	}
	if v := sessionTimeout("after CREATE"); v != 12 {
		k.Failf("SESSION_TIMEOUT after CREATE with 12: %d", v)
	}
	k.Must(a, "MODIFY REPLICA SESSION_TIMEOUT = 15", SessionTimeoutSQL(ag, defs[0].ServerName, 15))
	if v := sessionTimeout("after MODIFY REPLICA to 15"); v != 15 {
		k.Failf("SESSION_TIMEOUT after MODIFY REPLICA to 15: %d", v)
	}
	k.Must(a, "MODIFY REPLICA SESSION_TIMEOUT = 15 again (idempotent)", SessionTimeoutSQL(ag, defs[0].ServerName, 15))
	if err := k.Run(a, "MODIFY REPLICA SESSION_TIMEOUT = 4 (below the minimum, must fail)", SessionTimeoutSQL(ag, defs[0].ServerName, 4)); err == nil {
		k.Failf("SESSION_TIMEOUT = 4 was accepted; the documented minimum is 5")
	} else {
		k.Number("SESSION_TIMEOUT = 4", "%s", sqltest.Describe(err))
	}
	err = k.Run(a, "MODIFY REPLICA SESSION_TIMEOUT WITHOUT the external_cluster session context", strings.TrimPrefix(SessionTimeoutSQL(ag, defs[0].ServerName, 10), externalCluster))
	k.Number("SESSION_TIMEOUT without session context", "%s", sqltest.Describe(err))
	k.Must(a, "MODIFY REPLICA SESSION_TIMEOUT = 10", SessionTimeoutSQL(ag, defs[0].ServerName, 10))
	if v := sessionTimeout("after MODIFY REPLICA to 10"); v != 10 {
		k.Failf("SESSION_TIMEOUT after MODIFY REPLICA to 10: %d", v)
	}

	// Regression check: with "connection timeout=5" the operator's Pool failed every statement that
	// ran longer than 5 s (go-mssqldb applies it to every read), so OFFLINE, JOIN or CREATE on a busy
	// instance would have been reported as failed while still running.
	start := time.Now()
	err = p.Exec(ctx, tgt(a), "WAITFOR DELAY '00:00:07';")
	k.Number("operator Pool: a 7 s statement", "%s after %s", sqltest.Describe(err), time.Since(start).Round(time.Millisecond))
	if err != nil {
		k.Failf("the operator's Pool fails a statement that runs 7 s: %v (after %s)", err, time.Since(start).Round(time.Millisecond))
	}

	// Idempotence of the statements the controller may repeat.
	if e.Enterprise() {
		k.Must(a, "REQUIRED=0", SetRequiredSQL(ag, 0))
		k.Must(a, "REQUIRED=0 again", SetRequiredSQL(ag, 0))
	} else {
		err := k.Run(a, "REQUIRED=0 (Standard edition)", SetRequiredSQL(ag, 0))
		k.Number("REQUIRED on "+e.Edition, "%s", sqltest.Describe(err))
	}
	k.Must(a, "RESUME (guarded no-op)", ResumeSQL(database))
	k.Must(a, "RESUME again", ResumeSQL(database))
	// CREATE is not idempotent; the controller runs it only when the group exists on no member.
	if err := k.Run(a, "second CREATE (must fail)", CreateGroupSQL(ag, database, !e.Enterprise(), "Automatic", false,
		replicaDefs(e, []*sqltest.Instance{a}))); err == nil {
		k.Failf("a second CREATE must fail")
	}
	// Without the session context the statement is refused on an EXTERNAL group (observation).
	err = k.Run(a, "REQUIRED=0 WITHOUT the external_cluster session context", strings.TrimPrefix(SetRequiredSQL(ag, 0), externalCluster))
	k.Number("REQUIRED without session context", "%s", sqltest.Describe(err))
	if err := k.RunIn(a, database, "INSERT on the single-replica group", "INSERT dbo.ledger (id) VALUES (1);"); err != nil {
		k.Failf("write on the single-replica group: %s", sqltest.Describe(err))
	}
	k.Pass("CREATE around an existing database, snapshot batch, SESSION_TIMEOUT set/read/modified, idempotent REQUIRED/RESUME, second CREATE refused")
}

// ---- operator-driven test: the real Reconciler against an envtest API server and real SQL ----

// recordingExec wraps the operator's executor: every statement is recorded with its duration and
// outcome (the SQL audit log of design 10.2), and the members' DMVs are recorded right after every
// role-changing statement.
type recordingExec struct {
	inner    Executor
	k        *sqltest.Case
	byHost   map[string]string
	mu       sync.Mutex
	log      []stmtRecord
	ins      []*sqltest.Instance
	observed bool
	// after runs after each operator statement (class, member): the T01 capture right after FORCE.
	after func(kind, member string)
	// joinError runs when a JOIN returns an error, before the operator reads the member again.
	joinError func(member string, err error)
}

type stmtRecord struct {
	Member, Kind string
	At           time.Time
	Took         time.Duration
	Err          string
	NonForced    bool
}

func (x *recordingExec) Exec(ctx context.Context, t instanceset.Target, batch string) error {
	start := time.Now()
	err := x.inner.Exec(ctx, t, batch)
	d := time.Since(start)
	member := x.byHost[t.Host]
	k := kind(batch)
	nonForced := strings.Contains(batch, " FAILOVER;") && !strings.Contains(batch, "FORCE_FAILOVER")
	x.mu.Lock()
	x.log = append(x.log, stmtRecord{Member: member, Kind: k, At: start, Took: d, Err: errText(err), NonForced: nonForced})
	x.mu.Unlock()
	x.k.Env.Report.Statement(x.k.T, x.k.ID, member, "operator: "+k, d, err)
	if x.observed && (k == kOffline || k == kForce || k == "SETROLE") {
		x.k.Step("right after operator "+k+" on "+member, x.ins...)
	}
	if x.after != nil {
		x.after(k, member)
	}
	if k == kJoin && err != nil && x.joinError != nil {
		x.joinError(member, err)
	}
	return err
}

func errText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func (x *recordingExec) records() []stmtRecord {
	x.mu.Lock()
	defer x.mu.Unlock()
	return append([]stmtRecord(nil), x.log...)
}

// caseRecorder turns the operator's Events into notes of the case.
type caseRecorder struct{ k *sqltest.Case }

func (c caseRecorder) Eventf(_ runtime.Object, _ runtime.Object, eventtype, reason, _, note string, args ...any) {
	c.k.Note("event %s %s: %s", eventtype, reason, fmt.Sprintf(note, args...))
}

// TestSQLServerOperatorBootstrapJoinMove runs the operator's own group controller (Reconcile,
// bootstrap, joinNext with automatic seeding, adjustRequired, maybeStartMove, continueMove,
// promote, demoteOld) against real SQL Servers: bootstrap around a database with data, join of the
// other members by automatic seeding with rows inserted during seeding, then the planned move
// (T01) a -> b and back, with a ledger writer that connects to whatever address the operator
// publishes in the EndpointSlice, as a client behind the Service would.
func TestSQLServerOperatorBootstrapJoinMove(t *testing.T) {
	e := sqltest.Load(t)
	ins := e.Need(t, 2)
	if len(e.Instances) >= 3 && e.Enterprise() {
		ins = e.Instances[:3]
	}
	const database = "OMS_ItestT01"
	ag := DefaultAGName(database)
	k := e.NewCase(t, fmt.Sprintf("T01 operator-driven bootstrap, seeding joins and planned moves (%d replicas, %s)", len(ins), e.Edition), ag, database, false)
	if k8sClient == nil {
		k.Stop("KUBEBUILDER_ASSETS not set: the operator-driven test needs the envtest API server")
	}
	ctx := context.Background()
	cleanupGroup(e.Instances, ag, database)
	t.Cleanup(func() { cleanupGroup(e.Instances, ag, database) })
	configureEndpoints(t, e.Instances)
	createStart := time.Now()
	createDatabase(t, ins[0], database, 150)
	k.Note("database %s created on %s with ~150 MB of data and a full backup in %s", database, ins[0].Member, time.Since(createStart).Round(time.Second))

	// API objects: namespace, sa Secret, the instance set with its members' addresses, the group.
	ns := e.Namespace
	pw := ins[0].Conn().Password
	if err := k8sClient.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}); err != nil && !apierrors.IsAlreadyExists(err) {
		k.Stop("namespace: " + err.Error())
	}
	if err := k8sClient.Create(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "sa", Namespace: ns},
		Data: map[string][]byte{"password": []byte(pw)}}); err != nil && !apierrors.IsAlreadyExists(err) {
		k.Stop("secret: " + err.Error())
	}
	set := itestSet(e, ins)
	set.Spec.Failover.PlannedMoves = true
	// not the default (10): CREATE must carry it to every replica, and drift is corrected below
	set.Spec.Failover.SessionTimeoutSeconds = 12
	if err := k8sClient.Create(ctx, set); err != nil {
		k.Stop("instance set: " + err.Error())
	}
	t.Cleanup(func() { _ = k8sClient.Delete(context.Background(), set) })
	for _, in := range ins {
		set.Status.Members = append(set.Status.Members, sqlv1alpha1.MemberStatus{Name: in.Member, PodIP: in.Conn().Host, Ready: true, Reachable: true, Configured: true})
	}
	if err := k8sClient.Status().Update(ctx, set); err != nil {
		k.Stop("instance set status: " + err.Error())
	}
	g := &sqlv1alpha1.SQLDatabaseGroup{
		ObjectMeta: metav1.ObjectMeta{Name: "t01", Namespace: ns},
		Spec: sqlv1alpha1.SQLDatabaseGroupSpec{InstanceSet: set.Name, DatabaseName: database,
			Placement: sqlv1alpha1.GroupPlacement{PreferredPrimary: ins[0].Member}},
	}
	if len(ins) < 3 {
		for _, in := range ins {
			g.Spec.Placement.Members = append(g.Spec.Placement.Members, in.Member)
		}
	}
	if err := k8sClient.Create(ctx, g); err != nil {
		k.Stop("group: " + err.Error())
	}
	t.Cleanup(func() {
		cur := &sqlv1alpha1.SQLDatabaseGroup{}
		if k8sClient.Get(context.Background(), types.NamespacedName{Name: "t01", Namespace: ns}, cur) == nil {
			cur.Finalizers = nil
			_ = k8sClient.Update(context.Background(), cur)
			_ = k8sClient.Delete(context.Background(), cur)
		}
	})

	pool := &Pool{}
	byHost := map[string]string{}
	for _, in := range ins {
		byHost[in.Conn().Host] = in.Member
	}
	rec := &recordingExec{inner: pool, k: k, byHost: byHost, ins: ins}
	// The flags as the operator runs with --allow-planned-moves only. The re-synchronization of the
	// replicas after a forced promotion the operator made is part of that move (ladder.go), so it
	// needs no other flag; --allow-automatic-resync and --allow-automatic-rejoin stay off, so
	// anything outside the move (steady-state SET ROLE / RESUME, rejoin) is only reported. Query is
	// the real Pool, as SetupWithManager sets it.
	r := &Reconciler{Client: k8sClient, Snapshots: &SnapshotCache{Observer: pool, TTL: 100 * time.Millisecond},
		Exec: rec, Query: pool, Recorder: caseRecorder{k},
		AllowPlannedMoves: true, AllowAutomaticResync: false, AllowAutomaticRejoin: false}
	key := types.NamespacedName{Name: "t01", Namespace: ns}
	get := func() *sqlv1alpha1.SQLDatabaseGroup {
		cur := &sqlv1alpha1.SQLDatabaseGroup{}
		if err := k8sClient.Get(ctx, key, cur); err != nil {
			k.Stop("get group: " + err.Error())
		}
		return cur
	}
	label := func(cur *sqlv1alpha1.SQLDatabaseGroup) string {
		if tr := cur.Status.Transition; tr != nil {
			return fmt.Sprintf("%s %s->%s step %s (generation %d)", tr.Kind, tr.From, tr.To, tr.Step, cur.Status.Generation)
		}
		return fmt.Sprintf("phase %s primary %s required %d (generation %d)", cur.Status.Phase, cur.Status.Primary, cur.Status.RequiredSynchronizedSecondaries, cur.Status.Generation)
	}
	// onBlocked, when set (during a move), is called with a Blocked condition before drive stops.
	var onBlocked func(c *metav1.Condition)
	// drive reconciles every 500 ms (as watch events and requeues would) until done holds, and
	// records every member's DMVs whenever the recorded transition step changes.
	drive := func(what string, timeout time.Duration, every func(), done func(*sqlv1alpha1.SQLDatabaseGroup) bool) time.Duration {
		start := time.Now()
		last := ""
		for {
			if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key}); err != nil {
				k.Note("reconcile error (retried): %v", err)
			}
			cur := get()
			if l := label(cur); l != last {
				k.Step(what+": "+l, ins...)
				last = l
			}
			if c := cond(cur, CondBlocked); c != nil && c.Status == metav1.ConditionTrue {
				if !e.Enterprise() && c.Reason == "SetRequiredFailed" && strings.Contains(c.Message, "41199") {
					k.ExpectedFailure("Standard mode, #15 finding 14.1 item 5",
						"Standard edition refuses REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT (msg 41199), the group stays Blocked SetRequiredFailed")
					t.SkipNow()
				}
				if onBlocked != nil {
					onBlocked(c)
				}
				k.Stop(fmt.Sprintf("%s: group Blocked %s: %s", what, c.Reason, c.Message))
			}
			if c := cond(cur, CondMove); c != nil && c.Reason == "Refused" && time.Since(start) > 30*time.Second {
				k.Stop(fmt.Sprintf("%s: the operator refuses the move for 30 s: %s", what, c.Message))
			}
			if done(cur) {
				return time.Since(start)
			}
			if time.Since(start) > timeout {
				k.Stop(fmt.Sprintf("%s: not done after %s; status %s", what, timeout, label(cur)))
			}
			if every != nil {
				every()
			}
			time.Sleep(500 * time.Millisecond)
		}
	}

	// The writer connects to the address the operator publishes, as a client of the Service would.
	resolve := func() (sqltest.Conn, bool) {
		es := &discoveryv1.EndpointSlice{}
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: EndpointSliceName(g), Namespace: ns}, es); err != nil {
			return sqltest.Conn{}, false
		}
		for _, ep := range es.Endpoints {
			for _, a := range ep.Addresses {
				return sqltest.Conn{Host: a, Port: SQLPort, User: "sa", Password: pw}, true
			}
		}
		return sqltest.Conn{}, false
	}
	w := sqltest.NewWriter(database, 0, resolve)
	w.Start()
	defer w.Stop()
	// The writer's summary is written into the result whichever way the case ends (also when it
	// stops early): acknowledged writes, the longest gap, and the seconds without an acknowledged
	// write around the move in progress or last made.
	var curMove string
	var curMoveStart time.Time
	k.BeforeFinish = func() {
		acks := w.Acks()
		k.Number("writer: acknowledged writes", "%d", len(acks))
		k.Number("writer: failed attempts", "%d", len(w.Failures()))
		if len(acks) > 0 {
			k.Number("writer: longest gap between acknowledged writes", "%s", w.OutageIn(acks[0].At, time.Now()).MaxGap.Round(time.Millisecond))
			k.Number("writer: since the last acknowledged write", "%s", time.Since(acks[len(acks)-1].At).Round(time.Millisecond))
		}
		if curMoveStart.IsZero() {
			return
		}
		before, after := curMoveStart, time.Time{}
		for _, a := range acks {
			if a.At.Before(curMoveStart) {
				before = a.At
			} else if after.IsZero() {
				after = a.At
			}
		}
		open := ""
		if after.IsZero() {
			after, open = time.Now(), " (no acknowledged write since the move started; still open when the case ended)"
		}
		k.Number("writer: seconds without acknowledged writes around move "+curMove, "%.1f%s", after.Sub(before).Seconds(), open)
	}

	// Bootstrap and joins. While a join seeds, read the seeding DMVs on every member and the
	// operator's snapshot on the primary (its fourth result set reports the seeding target).
	seedingSeen := map[string]bool{}
	seedRecords := 0
	// Each instance's SYSUTCDATETIME() against the runner's clock (the join time recorded for a
	// member is the member's own clock; seeding rows carry the primary's).
	clocks := func(when string) {
		for _, in := range ins {
			func() {
				db, err := sqltest.OpenCap(in.Conn(), "master", 8*time.Second)
				if err != nil {
					k.Note("clock %s %s: %v", in.Member, when, sqltest.Describe(err))
					return
				}
				defer func() { _ = db.Close() }()
				before := time.Now().UTC()
				var v string
				if err := db.QueryRowContext(ctx, "SELECT CONVERT(nvarchar(30), SYSUTCDATETIME(), 126)").Scan(&v); err != nil {
					k.Note("clock %s %s: %v", in.Member, when, sqltest.Describe(err))
					return
				}
				after := time.Now().UTC()
				at, err := time.Parse("2006-01-02T15:04:05.9999999", v)
				if err != nil {
					k.Note("clock %s %s: unparsable %q", in.Member, when, v)
					return
				}
				mid := before.Add(after.Sub(before) / 2)
				k.Number(fmt.Sprintf("clock %s minus runner (%s)", in.Member, when), "%s (round trip %s)", at.Sub(mid).Round(time.Millisecond), after.Sub(before).Round(time.Millisecond))
			}()
		}
	}
	clocks("before the joins")
	// Review of PR #37: on every JOIN error, every instance's group_id of the group and both views
	// (the member's and the primary's), at the error and again at the next sampler tick (after the
	// operator's own re-read); the slot and seed Lease timeline across a backoff (sampler).
	groupIDs := func() map[string]string {
		out := map[string]string{}
		for _, in := range ins {
			func() {
				db, err := sqltest.OpenCap(in.Conn(), "master", 8*time.Second)
				if err != nil {
					out[in.Member] = "error: " + sqltest.Describe(err)
					return
				}
				defer func() { _ = db.Close() }()
				var id string
				switch err := db.QueryRowContext(ctx, "SELECT CONVERT(nvarchar(40), group_id) FROM sys.availability_groups WHERE name = @p1", ag).Scan(&id); {
				case errors.Is(err, sql.ErrNoRows):
					out[in.Member] = "none"
				case err != nil:
					out[in.Member] = "error: " + sqltest.Describe(err)
				default:
					out[in.Member] = id
				}
			}()
		}
		return out
	}
	var joinErrMu sync.Mutex
	joinErrPending := map[string]string{} // member -> error, to capture again at the next tick
	joinErrCapture := func(moment, member, errText string) {
		cur := &sqlv1alpha1.SQLDatabaseGroup{}
		_ = k8sClient.Get(ctx, key, cur)
		prim := cur.Status.Primary
		views := map[string]sqltest.MemberView{member: e.Observe(e.Member(member), ag, database)}
		if prim != "" && prim != member {
			views[prim] = e.Observe(e.Member(prim), ag, database)
		}
		ids := groupIDs()
		k.Data("join-error", fmt.Sprintf("JOIN error on %s (%s): group_id %v; error %s", member, moment, ids, errText),
			map[string]any{"member": member, "moment": moment, "error": errText, "groupIDs": ids, "views": views, "primary": prim})
	}
	rec.joinError = func(member string, err error) {
		joinErrCapture("at the error", member, err.Error())
		joinErrMu.Lock()
		joinErrPending[member] = err.Error()
		joinErrMu.Unlock()
	}
	lastLeases := ""
	leaseTimeline := func() {
		list := &coordinationv1.LeaseList{}
		if err := k8sClient.List(ctx, list, client.InNamespace(key.Namespace)); err != nil {
			return
		}
		var held []string
		for _, l := range list.Items {
			if l.Labels[LabelGroup] == key.Name || l.Name == SeedLeaseName(g) {
				held = append(held, l.Name)
			}
		}
		slices.Sort(held)
		if now := strings.Join(held, ","); now != lastLeases {
			lastLeases = now
			k.Data("leases", fmt.Sprintf("seeding slots and seed Lease held: [%s]", now), map[string]any{"held": held})
		}
	}
	// From each JOIN until the member is SYNCHRONIZED on the primary, once per second: the
	// primary's seeding rows toward it (state, start, completion) and transferred bytes, the
	// primary's row for it, its own row and database (state, in group), and what the operator
	// publishes (status.replicas[].seeding). It answers which states a genuine seed passes
	// through and for how long, what both views show meanwhile, and whether a seed target ever
	// shows CONNECTED with SUSPEND_FROM_PARTNER (review of PR #35).
	var joinSampled time.Time
	joinSynced := map[string]bool{}
	sampleJoins := func(cur *sqlv1alpha1.SQLDatabaseGroup) {
		if time.Since(joinSampled) < 900*time.Millisecond || cur.Status.Primary == "" {
			return
		}
		joinedAt := map[string]time.Time{}
		for _, s := range rec.records() {
			if s.Kind == kJoin && s.Err == "" {
				joinedAt[s.Member] = s.At
			}
		}
		var targets []string
		for m := range joinedAt {
			if !joinSynced[m] {
				targets = append(targets, m)
			}
		}
		if len(targets) == 0 {
			return
		}
		slices.Sort(targets)
		joinSampled = time.Now()
		prim := e.Member(cur.Status.Primary)
		pv := e.Observe(prim, ag, database)
		auto, phys, et := e.Seeding(prim, ag)
		published := map[string]string{}
		for _, r := range cur.Status.Replicas {
			published[r.Member] = r.Seeding
		}
		per := map[string]any{}
		var lines []string
		for _, m := range targets {
			var prow sqltest.ReplicaRow
			for _, r := range pv.Rows {
				if r.Replica == m {
					prow = r
				}
			}
			own := e.Observe(e.Member(m), ag, database)
			var lrow sqltest.ReplicaRow
			for _, r := range own.Rows {
				if r.IsLocal {
					lrow = r
				}
			}
			inGroup := "?"
			if sn, err := pool.Snapshot(ctx, tgt(e.Member(m))); err == nil {
				if d, ok := sn.Databases[database]; ok {
					inGroup = fmt.Sprint(d.InGroup)
				} else {
					inGroup = "absent"
				}
			}
			var rows []sqltest.SeedingRow
			states := []string{}
			for _, r := range auto {
				if r["remote_replica"] == m && r["is_source"] == "1" {
					rows = append(rows, r)
					states = append(states, r["current_state"]+"@"+r["start_time"]+"->"+r["completion_time"])
				}
			}
			bytes := []string{}
			for _, r := range phys {
				if strings.Contains(r["remote_machine_name"], "-"+m+"-") {
					bytes = append(bytes, r["internal_state_desc"]+":"+r["transferred_size_bytes"])
				}
			}
			per[m] = map[string]any{"sinceJoin": time.Since(joinedAt[m]).Round(100 * time.Millisecond).String(), "seedingRows": rows, "transfer": bytes,
				"primaryRow": prow, "ownRow": lrow, "ownDatabase": own.DBState, "ownInGroup": inGroup, "published": published[m], "ownError": own.Err}
			lines = append(lines, fmt.Sprintf("%s +%s: rows %v; transfer %v; primary %s/%s susp=%v(%s) lsn %s; own row %s db %s inGroup %s; status %q",
				m, time.Since(joinedAt[m]).Round(100*time.Millisecond), states, bytes, prow.Connected, prow.SyncState, prow.Suspended, prow.SuspendReason,
				prow.LastHardened, lrow.SyncState, own.DBState, inGroup, published[m]))
			if prow.SyncState == "SYNCHRONIZED" {
				joinSynced[m] = true
			}
		}
		k.Data("join-seeding", "join sample: "+strings.Join(lines, " | "), map[string]any{"targets": per, "seedingError": et, "primaryError": pv.Err})
	}
	everyJoin := func() {
		cur := get()
		if cur.Status.Primary == "" || (cur.Status.Phase == PhaseHealthy && cur.Status.Transition == nil) {
			return
		}
		prim := e.Member(cur.Status.Primary)
		if s, err := pool.Snapshot(ctx, tgt(prim)); err == nil && s.Groups[ag] != nil {
			for server := range s.Groups[ag].SeedingTo {
				seedingSeen[e.ByServer(server)] = true
			}
		}
		if seedRecords < 6 {
			seedRecords++
			per, errs := map[string][2][]sqltest.SeedingRow{}, map[string]string{}
			for _, in := range ins {
				a, p, et := e.Seeding(in, ag)
				per[in.Member] = [2][]sqltest.SeedingRow{a, p}
				if et != "" {
					errs[in.Member] = et
				}
			}
			e.Report.Seeding(t, k.ID, fmt.Sprintf("during %s", label(cur)), per, errs)
		}
	}
	// Enterprise: Healthy with REQUIRED = 1. Standard (bf0f346): REQUIRED is never sent there (msg
	// 41199), so Healthy with REQUIRED = 0 and Protected=False EditionStandard.
	healthy := func(cur *sqlv1alpha1.SQLDatabaseGroup) bool {
		if cur.Status.Phase != PhaseHealthy || cur.Status.Transition != nil {
			return false
		}
		if !e.Enterprise() {
			c := cond(cur, CondProtected)
			return cur.Status.RequiredSynchronizedSecondaries == 0 && c != nil && c.Reason == "EditionStandard"
		}
		return cur.Status.RequiredSynchronizedSecondaries == 1
	}
	// The sampler runs on its own one-second ticker: a JOIN statement blocks the reconcile loop for
	// 9-10 s, so sampling from the loop took two samples per target (runs 44316883608..44321328538).
	stopJoinSampler, joinSamplerDone := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(joinSamplerDone)
		tk := time.NewTicker(time.Second)
		defer tk.Stop()
		for {
			select {
			case <-stopJoinSampler:
				return
			case <-tk.C:
				joinErrMu.Lock()
				pending := joinErrPending
				joinErrPending = map[string]string{}
				joinErrMu.Unlock()
				for m, et := range pending {
					joinErrCapture("next second, after the operator's re-read", m, et)
				}
				leaseTimeline()
				cur := &sqlv1alpha1.SQLDatabaseGroup{}
				if k8sClient.Get(ctx, key, cur) == nil { // never k.Stop off the test goroutine
					sampleJoins(cur)
				}
			}
		}
	}()
	took := drive("bootstrap and joins", 8*time.Minute, everyJoin, healthy)
	close(stopJoinSampler)
	<-joinSamplerDone
	clocks("after the joins")
	joins := map[string]int{}
	for _, s := range rec.records() {
		if s.Kind == kJoin {
			joins[s.Member]++
		}
	}
	for _, in := range ins {
		k.Number("JOIN statements on "+in.Member, "%d", joins[in.Member])
	}
	k.Number("bootstrap+joins to Healthy", "%s", took.Round(time.Second))
	k.Number("seeding target seen in the operator snapshot", "%v", seedingSeen)
	// Final seeding rows (completed operations) and the snapshot batch on every member.
	per, errs := map[string][2][]sqltest.SeedingRow{}, map[string]string{}
	for _, in := range ins {
		a, p, et := e.Seeding(in, ag)
		per[in.Member] = [2][]sqltest.SeedingRow{a, p}
		if et != "" {
			errs[in.Member] = et
		}
	}
	e.Report.Seeding(t, k.ID, "after the joins", per, errs)
	if len(errs) > 0 {
		k.Failf("seeding DMV query failed: %v", errs)
	}
	for _, in := range ins {
		s, err := pool.Snapshot(ctx, tgt(in))
		if err != nil {
			k.Failf("operator snapshot batch on %s failed: %v", in.Member, err)
			continue
		}
		gi := s.Groups[ag]
		if gi == nil || gi.LocalHardenedLSN() == "" {
			k.Failf("operator snapshot on %s: group %+v has no local last_hardened_lsn", in.Member, gi)
			continue
		}
		k.Note("operator snapshot on %s: role %s seq %s required %d local last_hardened_lsn %s end_of_log_lsn %s database %+v",
			in.Member, gi.LocalRole, gi.Sequence, gi.Required, gi.LocalHardenedLSN(), gi.Local().EndOfLog, s.Databases[database])
	}
	// SESSION_TIMEOUT: every replica carries the set's 12 after bootstrap and joins (as the primary's
	// sys.availability_replicas shows it); a replica changed by hand is set back by the controller.
	timeouts := func() map[string]int32 {
		out := map[string]int32{}
		ps, err := pool.Snapshot(ctx, tgt(ins[0]))
		if err != nil || ps.Groups[ag] == nil {
			k.Failf("snapshot on the primary %s: %v", ins[0].Member, err)
			return out
		}
		for name, ri := range ps.Groups[ag].Replicas {
			out[name] = ri.SessionTimeout
		}
		return out
	}
	allAt := func(m map[string]int32, want int32) bool {
		for _, v := range m {
			if v != want {
				return false
			}
		}
		return len(m) == len(ins)
	}
	if got := timeouts(); !allAt(got, 12) {
		k.Failf("SESSION_TIMEOUT after bootstrap and joins: %v (want 12 on all %d replicas)", got, len(ins))
	} else {
		k.Number("SESSION_TIMEOUT after bootstrap and joins", "%v", got)
	}
	driftPod := instanceset.PodName(set, ins[1].Member)
	k.Must(ins[0], "drift: MODIFY REPLICA SESSION_TIMEOUT = 20 by hand", SessionTimeoutSQL(ag, driftPod, 20))
	corrected := drive("session timeout drift correction", time.Minute, nil, func(cur *sqlv1alpha1.SQLDatabaseGroup) bool {
		c := cond(cur, CondSessionTimeout)
		return c != nil && c.Status == metav1.ConditionTrue && allAt(timeouts(), 12)
	})
	k.Number("SESSION_TIMEOUT drift corrected after", "%s (%v)", corrected.Round(time.Millisecond), timeouts())
	if c := cond(get(), CondSessionTimeout); c == nil || c.Status != metav1.ConditionTrue {
		k.Failf("condition %s after the correction: %+v", CondSessionTimeout, c)
	}
	if !e.Enterprise() {
		// Planned moves are not offered on Standard (coordinator.go, move.go): the Standard part
		// checks bootstrap and the join only.
		if !t.Failed() {
			k.Pass("Standard: bootstrap and the join reached Healthy with REQUIRED = 0 (never sent: msg 41199) and Protected=False EditionStandard; no planned move on Standard")
		}
		return
	}
	rec.observed = true

	// Capture (review of run 44284994153): before each move, right after FORCE, and every 5 s until
	// the test ends: the group's status as the operator wrote it (phase, primary, transition with
	// its step and observations, status.resync with rungs and history, conditions), what the
	// operator's own snapshot says each member is seeding to, the operator's statements since the
	// previous capture (class, member, time, result; never statement text), and SQL Server's own
	// seeding views and seeding modes on every instance. It answers: did the operator believe a
	// replica was seeding after FORCE, and what did SQL Server say at that time.
	var capMu sync.Mutex
	capSeen := 0
	capture := func(moment string) {
		capMu.Lock()
		defer capMu.Unlock()
		payload := map[string]any{"moment": moment}
		phase := "?"
		cur := &sqlv1alpha1.SQLDatabaseGroup{}
		if err := k8sClient.Get(ctx, key, cur); err != nil {
			payload["groupError"] = err.Error()
		} else {
			st := cur.Status.DeepCopy()
			st.Login = nil // not needed here
			payload["status"] = st
			phase = st.Phase
		}
		believed := map[string]any{}
		seeding := []string{}
		for _, in := range ins {
			s, err := pool.Snapshot(ctx, tgt(in))
			switch {
			case err != nil:
				believed[in.Member] = "snapshot error: " + sqltest.Describe(err)
			case s.Groups[ag] == nil:
				believed[in.Member] = "group not present"
			default:
				to := []string{}
				for server, row := range s.Groups[ag].Seeding {
					to = append(to, e.ByServer(server)+"("+row.State+")")
				}
				slices.Sort(to)
				believed[in.Member] = map[string]any{"role": s.Groups[ag].LocalRole, "openSeedingRowsTo": to}
				if len(to) > 0 {
					seeding = append(seeding, in.Member+"->"+strings.Join(to, ","))
				}
			}
		}
		payload["operatorSnapshot"] = believed
		recs := rec.records()
		stmts := []map[string]any{}
		for _, s := range recs[min(capSeen, len(recs)):] {
			stmts = append(stmts, map[string]any{"at": s.At.UTC().Format(time.RFC3339Nano), "class": s.Kind, "member": s.Member,
				"tookMs": s.Took.Milliseconds(), "error": s.Err})
		}
		capSeen = len(recs)
		payload["operatorStatements"] = stmts
		sqlSide := map[string]any{}
		for _, in := range ins {
			auto, phys, et := e.Seeding(in, ag)
			modes, mt := e.SeedingModes(in, ag)
			sqlSide[in.Member] = map[string]any{"automaticSeeding": auto, "physicalSeedingStats": phys, "seedingModes": modes,
				"seedingError": et, "modesError": mt}
		}
		payload["sqlServer"] = sqlSide
		published := []string{}
		if st, ok := payload["status"].(*sqlv1alpha1.SQLDatabaseGroupStatus); ok {
			for _, r := range st.Replicas {
				if r.Seeding != "" {
					published = append(published, r.Member+": "+strings.SplitN(r.Seeding, ":", 2)[0])
				}
			}
		}
		k.Data("capture", fmt.Sprintf("capture %s: phase %s; open seeding rows in the operator snapshot %v; operator status seeding %v; %d operator statement(s) since the previous capture",
			moment, phase, seeding, published, len(stmts)), payload)
	}
	rec.after = func(kind, member string) {
		if kind == kForce {
			capture("right after operator FORCE on " + member)
		}
	}
	stopCap, capDone := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(capDone)
		tk := time.NewTicker(5 * time.Second)
		defer tk.Stop()
		for {
			select {
			case <-stopCap:
				return
			case <-tk.C:
				capture("every 5 s")
			}
		}
	}()
	defer func() { close(stopCap); <-capDone }()

	// T01: planned move to each other member in turn and back to the first. After each move:
	// (1) the new primary must acknowledge a write within the T01 outage limit (15 s) of the move
	//     starting; otherwise the test FAILS with full evidence (a write outage is not the known
	//     defect);
	// (2) every other replica must be SYNCHRONIZED and not suspended as the new primary sees it.
	// Every outcome other than a clean pass FAILS, and the result names which one:
	// "KNOWN DEFECT #20 (signature ...)": writes are acknowledged, EXACTLY one replica shows
	//   SUSPEND_FROM_PARTNER on the new primary while every other replica is SYNCHRONIZED, that
	//   replica's own row says is_suspended = 0, and the next move to it is refused;
	// "WRITE OUTAGE (signature ..., seconds refused)": no acknowledged write within the outage limit;
	// "UNEXPECTED (...)": anything else.
	const outageLimit = 15 * time.Second
	evidence := func(what string, since time.Time) {
		k.Step(what, ins...)
		cur := get()
		k.Note("operator status: phase %s primary %s generation %d transition %+v conditions %+v", cur.Status.Phase, cur.Status.Primary,
			cur.Status.Generation, cur.Status.Transition, cur.Status.Conditions)
		for _, in := range ins {
			lines, errText := e.ErrorLog(in, since, database, ag)
			if len(lines) > 30 {
				lines = lines[len(lines)-30:]
			}
			k.Note("error log of %s since the move (%d lines, %s):", in.Member, len(lines), errText)
			for _, l := range lines {
				k.Note("    %s: %s", in.Member, l)
			}
		}
	}
	moveTo := func(to string) {
		k.Note("---- planned move %s -> %s ----", get().Status.Primary, to)
		capture(fmt.Sprintf("before move %s -> %s", get().Status.Primary, to))
		cur := get()
		if cur.Annotations == nil {
			cur.Annotations = map[string]string{}
		}
		cur.Annotations[AnnotationMovePrimaryTo] = to
		if err := k8sClient.Update(ctx, cur); err != nil {
			k.Stop("annotate: " + err.Error())
		}
		from := cur.Status.Primary
		time.Sleep(time.Second) // a second of steady writes before the move
		start := time.Now()
		curMove, curMoveStart = from+"->"+to, start
		// "WRITES REFUSED AFTER MOVE": the operator itself reports the new primary refusing writes
		// (Blocked WritesRefused) instead of finishing the move. A failure.
		onBlocked = func(c *metav1.Condition) {
			if c.Reason != ReasonWritesRefused {
				return
			}
			recs := rec.records()
			forceAt := time.Time{}
			for _, s := range recs {
				if s.At.After(start) && s.Kind == kForce {
					forceAt = s.At
				}
			}
			n, secs := 0, "no FORCE recorded"
			if !forceAt.IsZero() {
				for _, s := range recs {
					if s.At.After(forceAt) {
						n++
					}
				}
				secs = fmt.Sprintf("%.0f", time.Since(forceAt).Seconds())
			}
			capture(fmt.Sprintf("writes refused after move %s -> %s", from, to))
			k.Number("operator's condition", "Blocked %s: %s", c.Reason, c.Message)
			k.Failf("WRITES REFUSED AFTER MOVE (operator reported it; statements sent after FORCE: %d; seconds since FORCE: %s)", n, secs)
			t.FailNow()
		}
		defer func() { onBlocked = nil }()
		took := drive("move "+from+"->"+to, 3*time.Minute, nil, func(cur *sqlv1alpha1.SQLDatabaseGroup) bool {
			c := cond(cur, CondMove)
			return cur.Status.Primary == to && cur.Status.Transition == nil && c != nil && c.Reason == "Done"
		})
		end := time.Now()
		ackAfter := func(t0 time.Time) func() (bool, string) {
			return func() (bool, string) {
				for _, a := range w.Acks() {
					if a.At.After(t0) {
						return true, ""
					}
				}
				return false, ""
			}
		}
		wait := time.Until(start.Add(outageLimit))
		if wait < 5*time.Second {
			wait = 5 * time.Second
		}
		if _, resumed, _ := sqltest.Poll(wait, ackAfter(end)); !resumed {
			o := w.OutageIn(start, time.Now())
			evidence(fmt.Sprintf("FAIL: move %s->%s reported Done, but the new primary acknowledged no write within %s of the move starting", from, to, outageLimit), start)
			// The signature seen, so a different failure in this part is told apart from the known
			// one (issue #20): each other replica as the new primary sees it and its own database
			// state, and the refused writes.
			sig := []string{}
			pv := e.Observe(e.Member(to), ag, database)
			for _, in := range ins {
				if in.Member == to {
					continue
				}
				r := pv.Row(in.Member)
				own := e.Observe(in, ag, database)
				role := "other replica"
				if in.Member == from {
					role = "old primary"
				}
				sig = append(sig, fmt.Sprintf("%s %s: on the new primary %s/%s suspended=%v %s; own database %s", role, in.Member,
					r.Connected, r.SyncState, r.Suspended, r.SuspendReason, own.DBState))
			}
			n988 := 0
			for msg, n := range o.ErrorCounts {
				if strings.Contains(msg, "msg 988") {
					n988 += n
				}
			}
			sig = append(sig, fmt.Sprintf("writes refused with msg 988: %d; no acknowledged write for %s since the move started", n988, time.Since(start).Round(time.Second)))
			k.Number("signature seen", "%s", strings.Join(sig, "; "))
			k.Failf("WRITE OUTAGE (signature: move %s -> %s, controller Done after %s; %s)",
				from, to, took.Round(time.Millisecond), strings.Join(sig, "; "))
			// Diagnostic only (the test has failed): does the corrected follow-up restore writes?
			var secs []*sqltest.Instance
			for _, in := range ins {
				if in.Member != to {
					secs = append(secs, in)
				}
			}
			fixAt := time.Now()
			ok := resumeAll(k, e.Member(to), secs)
			d, resumed, _ := sqltest.Poll(30*time.Second, ackAfter(fixAt))
			k.Note("diagnostic (harness, not the operator): corrected follow-up on every secondary: resumed=%v; writes accepted again: %v after %s", ok, resumed, d.Round(time.Millisecond))
			k.Step(fmt.Sprintf("move %s->%s after the harness's diagnostic follow-up", from, to), ins...)
			t.FailNow()
		}
		time.Sleep(2 * time.Second) // writes resume on the new primary
		o := w.OutageIn(start, end.Add(2*time.Second))
		k.Number("move "+from+"->"+to+" duration", "%s", took.Round(time.Millisecond))
		k.Number("move "+from+"->"+to+" write outage (writer, via EndpointSlice)", "%s (%d failed writes: %v)", o.MaxGap.Round(time.Millisecond), o.Failed, o.ErrorCounts)
		for _, s := range rec.records() {
			if s.At.After(start) && (s.Kind == kOffline || s.Kind == kForce || s.Kind == "SETROLE" || s.Kind == "RESUME") {
				k.Number(fmt.Sprintf("move %s->%s %s on %s", from, to, s.Kind, s.Member), "%s %s", s.Took.Round(time.Millisecond), s.Err)
				if s.Kind == kOffline && s.Took > 10*time.Second {
					k.Failf("OFFLINE on %s took %s (T01 limit 10 s)", s.Member, s.Took)
				}
			}
		}
		if o.MaxGap > outageLimit {
			k.Failf("write outage %s during move %s -> %s exceeds the T01 limit of %s", o.MaxGap, from, to, outageLimit)
		}
		missing, unacked, err := sqltest.Missing(e.Member(to).Conn(), database, w.Acks())
		switch {
		case err != nil:
			k.Failf("reading the ledger on the new primary %s: %s", to, sqltest.Describe(err))
		case len(missing) > 0:
			k.Failf("LOST WRITES: %d acknowledged ids missing on the new primary %s: %v", len(missing), to, missing[:min(len(missing), 20)])
		default:
			k.Note("every one of %d acknowledged writes is on the new primary %s (%d more rows present that the client never saw acknowledged)", len(w.Acks()), to, unacked)
		}
		var secs []*sqltest.Instance
		for _, in := range ins {
			if in.Member != to {
				secs = append(secs, in)
			}
		}
		if _, ok, _ := sqltest.Poll(30*time.Second, synced(e, e.Member(to), ag, secs...)); ok {
			return
		}
		evidence(fmt.Sprintf("move %s->%s: not every replica SYNCHRONIZED 30 s after Done", from, to), start)
		v := e.Observe(e.Member(to), ag, database)
		var stuck []sqltest.ReplicaRow
		for _, r := range v.Rows {
			if !r.IsLocal && !(r.Connected == connCONNECTED && r.SyncState == stateSYNCED && !r.Suspended) {
				stuck = append(stuck, r)
			}
		}
		sig := len(stuck) == 1 && stuck[0].Suspended && stuck[0].SuspendReason == "SUSPEND_FROM_PARTNER"
		own := sqltest.ReplicaRow{}
		if sig {
			own = e.Observe(e.Member(stuck[0].Replica), ag, database).Local()
			sig = !own.Suspended
		}
		desc := []string{}
		for _, r := range stuck {
			desc = append(desc, fmt.Sprintf("%s %s/%s suspended=%v %s", r.Replica, r.Connected, r.SyncState, r.Suspended, r.SuspendReason))
		}
		if !sig {
			k.Failf("UNEXPECTED (after the move %s -> %s the replicas are not synchronized, not the signature of #20: primary's view %v; own row of the first %+v)",
				from, to, desc, own)
			t.FailNow()
		}
		k.Number("known defect: the stuck replica's own row", "is_suspended=%v sync=%s (primary's view: SUSPEND_FROM_PARTNER)", own.Suspended, own.SyncState)
		// The rest of the signature: the next move to the stuck replica is refused.
		next := stuck[0].Replica
		cur2 := get()
		if cur2.Annotations == nil {
			cur2.Annotations = map[string]string{}
		}
		cur2.Annotations[AnnotationMovePrimaryTo] = next
		if err := k8sClient.Update(ctx, cur2); err != nil {
			k.Stop("annotate: " + err.Error())
		}
		refused := ""
		for range 20 {
			if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key}); err != nil {
				k.Note("reconcile error: %v", err)
			}
			if c := cond(get(), CondMove); c != nil && c.Reason == "Refused" {
				refused = c.Message
				break
			}
			time.Sleep(500 * time.Millisecond)
		}
		if !strings.Contains(refused, "not a connected, SYNCHRONIZED") {
			k.Failf("UNEXPECTED (after the move %s -> %s one replica %s is suspended as in #20, but the next move to it was not refused: condition %q)", from, to, desc[0], refused)
			t.FailNow()
		}
		k.Number("known defect: next move to the stuck replica", "refused: %s", refused)
		k.Failf("KNOWN DEFECT #20 (signature: after the move %s -> %s, controller Done and writes acknowledged, the new primary shows exactly one replica %s, its own row is_suspended=0, the next move to it is refused)", from, to, desc[0])
		t.FailNow()
	}
	for _, in := range append(append([]*sqltest.Instance(nil), ins[1:]...), ins[0]) {
		moveTo(in.Member)
	}
	w.Stop()
	finalPrimary := e.Member(get().Status.Primary)
	missing, _, err := sqltest.Missing(finalPrimary.Conn(), database, w.Acks())
	if err != nil || len(missing) > 0 {
		k.Failf("final ledger check on %s: missing %v (%v)", finalPrimary.Member, missing, err)
	}
	k.Number("acknowledged writes", "%d", len(w.Acks()))
	k.Number("lost acknowledged writes", "%d", len(missing))
	if slices.ContainsFunc(rec.records(), func(s stmtRecord) bool { return s.NonForced }) {
		k.Failf("the operator sent a non-forced FAILOVER (design 10.2 criterion 5)")
	}
	if !t.Failed() {
		k.Pass(fmt.Sprintf("bootstrap, %d seeding join(s) and %d planned moves driven by the controller; every replica SYNCHRONIZED after each; no acknowledged write lost", len(ins)-1, len(ins)))
	}
}
