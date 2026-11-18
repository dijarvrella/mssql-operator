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

package move

// Real SQL Server test of the whole move (build tag sqlserver), for the harness of
// .github/workflows/sql-integration.yml (SQLOP-8). It needs, and skips cleanly without:
//
//   - SQLOP_ITEST_INSTANCES (members a,b,c = containers sqlop-<set>-<m>-0), SQLOP_ITEST_PASSWORD_FILE,
//     SQLOP_ITEST_CONTROL_NETWORK, SQLOP_ITEST_SET, SQLOP_ITEST_NAMESPACE, SQLOP_ITEST_EDITION
//     (Enterprise only), KUBEBUILDER_ASSETS;
//   - the old tier: SQLOP_ITEST_OLD_TIER_CONTAINER and SQLOP_TEST_SQL_PORT_OLD (workflow input
//     old_tier); without it member c plays the old tier and a, b are the targets;
//   - SQLOP_ITEST_SHARED_BACKUP_DIR: a directory mounted at that same path in every SQL container
//     (one Docker volume, writable by the mssql user, uid 10001). There is no S3 store in CI, so
//     the backups go TO DISK there; the controller's code path is the same as with URL (the device
//     clause is the only difference).
//
// It creates a database on the old tier, takes full, differential and log backups while a writer
// inserts rows, pre-seeds the targets with the real controller (TDS), cuts over with the real group
// controller (CREATE, manual-seeding JOIN), checks that every acknowledged row is on the new
// primary, then exercises the way back before the tenant started (new copy taken back WITH
// NORECOVERY, its log shipped to the old tier, old tier recovered) and checks every row again.

import (
	"context"
	"database/sql"
	"fmt"
	"net"
	"net/url"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/group"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

type itInstance struct {
	member, container string
	t                 Target
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func containerIP(name, network string) (string, error) {
	out, err := exec.Command("docker", "inspect", "-f", "{{(index .NetworkSettings.Networks \""+network+"\").IPAddress}}", name).Output()
	if err != nil {
		return "", fmt.Errorf("docker inspect %s: %v", name, err)
	}
	return strings.TrimSpace(string(out)), nil
}

func openDB(t Target, database string) (*sql.DB, error) {
	u := &url.URL{Scheme: "sqlserver", User: url.UserPassword(t.User, t.Password), Host: net.JoinHostPort(t.Host, strconv.Itoa(t.Port))}
	q := url.Values{}
	q.Set("database", database)
	q.Set("encrypt", "true")
	q.Set("TrustServerCertificate", "true")
	q.Set("dial timeout", "5")
	q.Set("app name", "itest-move")
	u.RawQuery = q.Encode()
	return sql.Open("sqlserver", u.String())
}

func run(t *testing.T, tg Target, database, q string) {
	t.Helper()
	db, err := openDB(tg, database)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	if _, err := db.ExecContext(ctx, q); err != nil {
		t.Fatalf("%s on %s: %v", firstLine(q), tg.Host, sanitize(err))
	}
}

func firstLine(s string) string {
	if i := strings.IndexByte(s, '\n'); i > 0 {
		return s[:i]
	}
	return s
}

func ids(t *testing.T, tg Target, database string) map[int64]bool {
	t.Helper()
	db, err := openDB(tg, database)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	rows, err := db.QueryContext(ctx, "SELECT id FROM dbo.ledger")
	if err != nil {
		t.Fatalf("read ledger on %s: %v", tg.Host, sanitize(err))
	}
	defer func() { _ = rows.Close() }()
	out := map[int64]bool{}
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		out[id] = true
	}
	return out
}

// writer inserts rows on the old tier and records every id whose INSERT returned without error.
type writer struct {
	mu    sync.Mutex
	acked []int64
	stop  chan struct{}
	done  chan struct{}
}

func startWriter(t *testing.T, tg Target, database string) *writer {
	w := &writer{stop: make(chan struct{}), done: make(chan struct{})}
	db, err := openDB(tg, database)
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		defer close(w.done)
		defer func() { _ = db.Close() }()
		for id := int64(1); ; id++ {
			select {
			case <-w.stop:
				return
			default:
			}
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			_, err := db.ExecContext(ctx, "INSERT dbo.ledger (id, at) VALUES (@p1, SYSUTCDATETIME())", id)
			cancel()
			if err == nil {
				w.mu.Lock()
				w.acked = append(w.acked, id)
				w.mu.Unlock()
			}
			time.Sleep(20 * time.Millisecond)
		}
	}()
	return w
}

func (w *writer) halt() []int64 {
	close(w.stop)
	<-w.done
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]int64(nil), w.acked...)
}

func configureEndpoints(t *testing.T, set string, ins []itInstance) {
	t.Helper()
	ctx := context.Background()
	c := instanceset.TDSClient{}
	certs := map[string][]byte{}
	for pass := range 3 {
		for _, in := range ins {
			peers := map[string][]byte{}
			for n, der := range certs {
				if n != in.member {
					peers[n] = der
				}
			}
			info, err := c.Probe(ctx, in.t)
			if err != nil {
				t.Fatalf("probe %s: %v", in.member, err)
			}
			res, err := instanceset.ConfigureMember(ctx, c, in.t, instanceset.MemberConfig{
				Member: in.member, SetName: set, MasterKeyPassword: "Dmk-Itest-Passw0rd-1", EndpointPort: 5022,
				CertValidity: 365 * 24 * time.Hour, PeerCerts: peers, Primaries: info.Primaries, Replicas: info.Replicas,
				EndpointRepairAllowed: true,
			}, time.Now())
			if err != nil {
				t.Fatalf("configure %s (pass %d): %v", in.member, pass, err)
			}
			certs[in.member] = res.Certificate.DER
		}
	}
}

func TestSQLServerMove(t *testing.T) {
	spec, pwFile, dir := os.Getenv("SQLOP_ITEST_INSTANCES"), os.Getenv("SQLOP_ITEST_PASSWORD_FILE"), os.Getenv("SQLOP_ITEST_SHARED_BACKUP_DIR")
	switch {
	case spec == "" || pwFile == "":
		t.Skip("SQLOP_ITEST_INSTANCES / SQLOP_ITEST_PASSWORD_FILE not set (sql-integration workflow only)")
	case dir == "":
		t.Skip("SQLOP_ITEST_SHARED_BACKUP_DIR not set: the move test needs a backup directory shared by every SQL container")
	case k8sClient == nil:
		t.Skip("KUBEBUILDER_ASSETS not set")
	case strings.HasPrefix(envOr("SQLOP_ITEST_EDITION", "EnterpriseDeveloper"), "Standard"):
		t.Skip("Standard edition: REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT is refused (41199), the group never reports Protected; the move test runs in the Enterprise job")
	}
	raw, err := os.ReadFile(pwFile)
	if err != nil {
		t.Fatal("password file")
	}
	pw := strings.TrimSpace(string(raw))
	network := envOr("SQLOP_ITEST_CONTROL_NETWORK", "bridge")
	setName, ns := envOr("SQLOP_ITEST_SET", "itest"), envOr("SQLOP_ITEST_NAMESPACE", "sqlop")
	var members []itInstance
	for part := range strings.SplitSeq(spec, ",") {
		m, c, ok := strings.Cut(strings.TrimSpace(part), "=")
		if !ok {
			continue
		}
		ip, err := containerIP(c, network)
		if err != nil {
			t.Fatal(err)
		}
		members = append(members, itInstance{member: m, container: c, t: Target{Host: ip, Port: 1433, User: "sa", Password: pw}})
	}
	var old itInstance
	if c := os.Getenv("SQLOP_ITEST_OLD_TIER_CONTAINER"); c != "" {
		port, _ := strconv.Atoi(envOr("SQLOP_TEST_SQL_PORT_OLD", "14334"))
		old = itInstance{member: "old", container: c, t: Target{Host: "127.0.0.1", Port: port, User: "sa", Password: pw}}
	} else {
		if len(members) < 3 {
			t.Skip("needs three instances (or two plus the old tier)")
		}
		old, members = members[len(members)-1], members[:len(members)-1]
		t.Logf("no old-tier container: member %s plays the old tier", old.member)
	}
	if len(members) < 2 {
		t.Skip("needs two target members")
	}
	const database = "OMS_MoveT1"
	ctx := context.Background()
	prefix := strings.TrimSuffix(dir, "/") + "/"
	cleanup := func() {
		for _, in := range append([]itInstance{old}, members...) {
			db, err := openDB(in.t, "master")
			if err != nil {
				continue
			}
			c, cancel := context.WithTimeout(ctx, time.Minute)
			_, _ = db.ExecContext(c, fmt.Sprintf("IF EXISTS (SELECT 1 FROM sys.availability_groups WHERE name = N'%[1]s') DROP AVAILABILITY GROUP [%[1]s];", group.DefaultAGName(database)))
			_, _ = db.ExecContext(c, fmt.Sprintf("IF DB_ID(N'%[1]s') IS NOT NULL BEGIN IF DATABASEPROPERTYEX(N'%[1]s','Status') = 'ONLINE' ALTER DATABASE [%[1]s] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [%[1]s]; END", database))
			cancel()
			_ = db.Close()
		}
	}
	cleanup()
	t.Cleanup(cleanup)
	ins := make([]itInstance, 0, len(members))
	ins = append(ins, members...)
	configureEndpoints(t, setName, ins)

	// The old tier: database, ledger, a writer, full + differential + log backups.
	run(t, old.t, "master", fmt.Sprintf("CREATE DATABASE [%[1]s]; ALTER DATABASE [%[1]s] SET RECOVERY FULL;", database))
	run(t, old.t, database, "CREATE TABLE dbo.ledger (id bigint PRIMARY KEY, at datetime2 NOT NULL);")
	n := 0
	backup := func(kind string) {
		n++
		switch kind {
		case "full":
			run(t, old.t, "master", fmt.Sprintf("BACKUP DATABASE [%s] TO DISK = N'%s%s_full_%d.bak' WITH INIT, FORMAT, CHECKSUM;", database, prefix, database, n))
		case "diff":
			run(t, old.t, "master", fmt.Sprintf("BACKUP DATABASE [%s] TO DISK = N'%s%s_diff_%d.bak' WITH DIFFERENTIAL, INIT, FORMAT, CHECKSUM;", database, prefix, database, n))
		default:
			run(t, old.t, "master", fmt.Sprintf("BACKUP LOG [%s] TO DISK = N'%s%s_log_%d.trn' WITH INIT, FORMAT, CHECKSUM;", database, prefix, database, n))
		}
	}
	w := startWriter(t, old.t, database)
	backup("full")
	time.Sleep(2 * time.Second)
	backup("log")
	time.Sleep(2 * time.Second)
	backup("diff")
	time.Sleep(2 * time.Second)
	backup("log")

	// API objects.
	if err := k8sClient.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}); err != nil && !apierrors.IsAlreadyExists(err) {
		t.Fatal(err)
	}
	for name, data := range map[string]map[string][]byte{
		"sa-move":   {"password": []byte(pw)},
		"legacy-sa": {"username": []byte("sa"), "password": []byte(pw)},
	} {
		if err := k8sClient.Create(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns}, Data: data}); err != nil && !apierrors.IsAlreadyExists(err) {
			t.Fatal(err)
		}
	}
	res := corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2"), corev1.ResourceMemory: resource.MustParse("32Gi")}
	set := &sqlv1alpha1.SQLInstanceSet{
		ObjectMeta: metav1.ObjectMeta{Name: setName, Namespace: ns},
		Spec: sqlv1alpha1.SQLInstanceSetSpec{
			Edition: sqlv1alpha1.SQLEdition(envOr("SQLOP_ITEST_EDITION", "EnterpriseDeveloper")), AcceptEULA: true, Image: "mcr.microsoft.com/mssql/server@sha256:" + strings.Repeat("a", 64),
			SAPasswordSecretRef: corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: "sa-move"}, Key: "password"},
			Resources:           corev1.ResourceRequirements{Requests: res, Limits: res.DeepCopy()},
			Memory:              sqlv1alpha1.InstanceMemorySpec{MemoryLimitMB: 20000, MaxServerMemoryMB: 10000},
			Storage:             sqlv1alpha1.InstanceStorageSpec{Size: resource.MustParse("1Gi")},
		},
	}
	for _, m := range []string{"a", "b", "c"} {
		set.Spec.Members = append(set.Spec.Members, sqlv1alpha1.InstanceSetMember{Name: m, NodeSelector: map[string]string{"m": m}})
	}
	if err := k8sClient.Create(ctx, set); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = k8sClient.Delete(context.Background(), set) })
	var placement []string
	for _, in := range members {
		set.Status.Members = append(set.Status.Members, sqlv1alpha1.MemberStatus{Name: in.member, PodIP: in.t.Host, Ready: true, Reachable: true, Configured: true})
		placement = append(placement, in.member)
	}
	if err := k8sClient.Status().Update(ctx, set); err != nil {
		t.Fatal(err)
	}
	preferred := members[1].member
	mv := &sqlv1alpha1.SQLDatabaseMove{
		ObjectMeta: metav1.ObjectMeta{Name: "itest-move", Namespace: ns},
		Spec: sqlv1alpha1.SQLDatabaseMoveSpec{
			InstanceSet: setName, DatabaseName: database,
			Source:  sqlv1alpha1.MoveSource{Host: old.t.Host, Port: int32(old.t.Port), CredentialsSecretRef: sqlv1alpha1.MoveCredentialsRef{Name: "legacy-sa"}},
			Backup:  sqlv1alpha1.MoveBackupSpec{URLPrefix: prefix},
			Group:   sqlv1alpha1.MoveGroupSpec{Name: "itest-move", Members: placement, PreferredPrimary: preferred},
			PreSeed: true, MinFreeGiB: 1,
		},
	}
	if err := k8sClient.Create(ctx, mv); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cur := &sqlv1alpha1.SQLDatabaseMove{}
		if k8sClient.Get(context.Background(), types.NamespacedName{Name: "itest-move", Namespace: ns}, cur) == nil {
			cur.Finalizers = nil
			_ = k8sClient.Update(context.Background(), cur)
			_ = k8sClient.Delete(context.Background(), cur)
		}
	})

	r := &Reconciler{Client: k8sClient, APIReader: k8sClient, SQL: TDS{}, Runner: &Runner{}, HistoryEvery: 2 * time.Second}
	pool := &group.Pool{}
	gr := &group.Reconciler{Client: k8sClient, Snapshots: &group.SnapshotCache{Observer: pool, TTL: 100 * time.Millisecond}, Exec: pool, Query: pool}
	key := types.NamespacedName{Name: "itest-move", Namespace: ns}
	gkey := types.NamespacedName{Name: "itest-move", Namespace: ns}
	get := func() *sqlv1alpha1.SQLDatabaseMove {
		cur := &sqlv1alpha1.SQLDatabaseMove{}
		if err := k8sClient.Get(ctx, key, cur); err != nil {
			t.Fatal(err)
		}
		return cur
	}
	update := func(fn func(*sqlv1alpha1.SQLDatabaseMove)) {
		for range 10 {
			cur := get()
			fn(cur)
			if err := k8sClient.Update(ctx, cur); err == nil {
				return
			} else if !apierrors.IsConflict(err) {
				t.Fatal(err)
			}
		}
		t.Fatal("update conflicts")
	}
	last := ""
	drive := func(what string, timeout time.Duration, every func(), done func(*sqlv1alpha1.SQLDatabaseMove) bool) {
		t.Helper()
		start := time.Now()
		for {
			if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key}); err != nil {
				t.Logf("move reconcile error (retried): %v", err)
			}
			if _, err := gr.Reconcile(ctx, ctrl.Request{NamespacedName: gkey}); err != nil {
				t.Logf("group reconcile error (retried): %v", err)
			}
			cur := get()
			label := cur.Status.Phase
			if c := cur.Status.Cutover; c != nil {
				label += " step " + c.Step
			}
			if rb := cur.Status.Rollback; rb != nil {
				label += " rollback " + rb.Path + "/" + rb.Step
			}
			if b := cond(cur, CondBlocked); b != nil && b.Status == metav1.ConditionTrue {
				label += " blocked " + b.Reason + ": " + b.Message
			}
			if label != last {
				t.Logf("%s [%s]: %s", what, time.Since(start).Round(time.Second), label)
				last = label
			}
			if done(cur) {
				return
			}
			if time.Since(start) > timeout {
				t.Fatalf("%s: not done after %s; %s", what, timeout, label)
			}
			if every != nil {
				every()
			}
			time.Sleep(time.Second)
		}
	}

	// Pre-seed while the tenant keeps writing and the old tier keeps taking log backups.
	lastLog := time.Now()
	logs := func() {
		if time.Since(lastLog) > 5*time.Second {
			backup("log")
			lastLog = time.Now()
		}
	}
	drive("pre-seed", 6*time.Minute, logs, func(m *sqlv1alpha1.SQLDatabaseMove) bool { return m.Status.Phase == PhaseReadyForCutover })
	backup("log")
	drive("following the newest log", 2*time.Minute, nil, func(m *sqlv1alpha1.SQLDatabaseMove) bool {
		return m.Status.Phase == PhaseReadyForCutover && m.Status.SourceLastLogBackup != nil && m.Status.Members[0].LastApplied != nil &&
			m.Status.Members[0].LastApplied.LastLSN == m.Status.SourceLastLogBackup.LastLSN
	})

	// The stop: the tenant halts; the person sets the instruction, the switch and the marker.
	acked := w.halt()
	t.Logf("writer acknowledged %d rows on the old tier", len(acked))
	update(func(m *sqlv1alpha1.SQLDatabaseMove) {
		m.Spec.Cutover = sqlv1alpha1.MoveCutoverSpec{Requested: true, RequestedBy: "itest", TenantStopped: true,
			WindowStart: &metav1.Time{Time: time.Now().Add(-time.Minute)}, WindowEnd: &metav1.Time{Time: time.Now().Add(time.Hour)}}
		m.Spec.AllowSourceTailLogBackup = true
	})
	drive("cutover", 10*time.Minute, nil, func(m *sqlv1alpha1.SQLDatabaseMove) bool { return m.Status.Phase == PhaseCutOver })
	cur := get()
	c := cur.Status.Cutover
	t.Logf("cutover: tail %s at %s, recovered %s, group ready %s, published %s; SQL-side stop %d s",
		c.TailURL, c.StoppedAt.UTC().Format(time.RFC3339), c.RecoveredAt.UTC().Format(time.RFC3339), c.GroupReadyAt.UTC().Format(time.RFC3339),
		c.PublishedAt.UTC().Format(time.RFC3339), c.WriteOutageSeconds)

	var prim Target
	for _, in := range members {
		if in.member == preferred {
			prim = in.t
		}
	}
	got := ids(t, prim, database)
	for _, id := range acked {
		if !got[id] {
			t.Fatalf("acknowledged row %d is missing on the new primary", id)
		}
	}
	t.Logf("all %d acknowledged rows are on the new primary %s (%d rows there)", len(acked), preferred, len(got))

	// The way back before the tenant started on the new tier.
	update(func(m *sqlv1alpha1.SQLDatabaseMove) {
		m.Spec.Rollback = sqlv1alpha1.MoveRollbackSpec{Requested: true, AllowSourceRecovery: true, Reason: "itest: way back before start"}
	})
	drive("rollback waits for the group", 2*time.Minute, nil, func(m *sqlv1alpha1.SQLDatabaseMove) bool {
		return m.Status.Rollback != nil && m.Status.Rollback.Step == RStepWaitGroupDeleted
	})
	g := &sqlv1alpha1.SQLDatabaseGroup{}
	if err := k8sClient.Get(ctx, gkey, g); err != nil {
		t.Fatal(err)
	}
	g.Annotations = map[string]string{sqlv1alpha1.AnnotationConfirmDelete: g.Name}
	if err := k8sClient.Update(ctx, g); err != nil {
		t.Fatal(err)
	}
	if err := k8sClient.Delete(ctx, g); err != nil {
		t.Fatal(err)
	}
	drive("rollback", 10*time.Minute, nil, func(m *sqlv1alpha1.SQLDatabaseMove) bool { return m.Status.Phase == PhaseRolledBack })
	back := ids(t, old.t, database)
	for _, id := range acked {
		if !back[id] {
			t.Fatalf("acknowledged row %d is missing on the old tier after the rollback", id)
		}
	}
	src, err := TDS{}.SourceDatabase(ctx, prim, database)
	if err != nil {
		t.Fatal(err)
	}
	if src.State != stateRESTORING {
		t.Fatalf("the new copy on %s is %s after the rollback, want RESTORING", preferred, src.State)
	}
	t.Logf("rolled back: every acknowledged row is on the old tier, which is ONLINE; the new copy is RESTORING")
}
