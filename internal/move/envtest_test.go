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
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/group"
)

var (
	k8sClient client.Client
	nsCounter atomic.Int32
)

func TestMain(m *testing.M) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		os.Exit(m.Run())
	}
	env := &envtest.Environment{CRDDirectoryPaths: []string{filepath.Join("..", "..", "config", "crd", "bases")}, ErrorIfCRDPathMissing: true}
	cfg, err := env.Start()
	if err != nil {
		fmt.Fprintln(os.Stderr, "envtest:", err)
		os.Exit(1)
	}
	scheme := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(scheme)
	_ = sqlv1alpha1.AddToScheme(scheme)
	k8sClient, err = client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		fmt.Fprintln(os.Stderr, "client:", err)
		os.Exit(1)
	}
	code := m.Run()
	_ = env.Stop()
	os.Exit(code)
}

const (
	srcHost   = "10.9.0.1"
	ipA       = "10.3.0.11"
	ipB       = "10.3.0.12"
	ipC       = "10.3.0.13"
	tdb       = "OMS_SkoolKraft"
	srcAG     = "OMS_AG"
	diskPfx   = "/var/opt/mssql/backup/OMS_SkoolKraft/"
	srcPW     = "SrcPw-must-never-show-9f3a"
	saPW      = "SaPw-must-never-show-7c1e"
	tenantPW  = "TenantPw-must-never-show-2b8d"
	groupName = "oms-skoolkraft"
)

type recorder struct {
	mu    sync.Mutex
	notes []string
}

func (r *recorder) Eventf(_ runtime.Object, _ runtime.Object, typ, reason, action, note string, args ...any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.notes = append(r.notes, typ+" "+reason+" "+action+" "+fmt.Sprintf(note, args...))
}

func (r *recorder) all() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return strings.Join(r.notes, "\n")
}

type harness struct {
	t    *testing.T
	ns   string
	fake *fakeSQL
	r    *Reconciler
	rec  *recorder
	mu   sync.Mutex
	now  time.Time
}

func (h *harness) clock() time.Time {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.now
}

func (h *harness) tick(d time.Duration) {
	h.mu.Lock()
	h.now = h.now.Add(d)
	h.mu.Unlock()
}

func newHarness(t *testing.T, mutate func(*sqlv1alpha1.SQLDatabaseMove)) *harness {
	t.Helper()
	if k8sClient == nil {
		t.Skip("KUBEBUILDER_ASSETS not set; run via make test")
	}
	ctx := context.Background()
	h := &harness{t: t, ns: fmt.Sprintf("mv-%d", nsCounter.Add(1)), rec: &recorder{}, now: time.Date(2026, 11, 17, 20, 0, 0, 0, time.UTC)}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(k8sClient.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: h.ns}}))
	must(k8sClient.Create(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "sa", Namespace: h.ns}, Data: map[string][]byte{"password": []byte(saPW)}}))
	must(k8sClient.Create(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "legacy-sa", Namespace: h.ns},
		Data: map[string][]byte{"username": []byte("sa"), "password": []byte(srcPW)}}))
	res := corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2"), corev1.ResourceMemory: resource.MustParse("32Gi")}
	set := &sqlv1alpha1.SQLInstanceSet{
		ObjectMeta: metav1.ObjectMeta{Name: "tier1", Namespace: h.ns},
		Spec: sqlv1alpha1.SQLInstanceSetSpec{
			Edition: sqlv1alpha1.EditionEnterpriseDeveloper, AcceptEULA: true, Image: "ghcr.io/x/y@sha256:" + strings.Repeat("a", 64),
			SAPasswordSecretRef: corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: "sa"}, Key: "password"},
			Members: []sqlv1alpha1.InstanceSetMember{
				{Name: "a", NodeSelector: map[string]string{"m": "a"}},
				{Name: "b", NodeSelector: map[string]string{"m": "b"}},
				{Name: "c", NodeSelector: map[string]string{"m": "c"}},
			},
			Resources: corev1.ResourceRequirements{Requests: res, Limits: res.DeepCopy()},
			Memory:    sqlv1alpha1.InstanceMemorySpec{MemoryLimitMB: 20000, MaxServerMemoryMB: 10000},
			Storage:   sqlv1alpha1.InstanceStorageSpec{Size: resource.MustParse("1Gi")},
		},
	}
	must(k8sClient.Create(ctx, set))
	set.Status.Members = []sqlv1alpha1.MemberStatus{
		{Name: "a", PodIP: ipA, Ready: true, Reachable: true, Configured: true},
		{Name: "b", PodIP: ipB, Ready: true, Reachable: true, Configured: true},
		{Name: "c", PodIP: ipC, Ready: true, Reachable: true, Configured: true},
	}
	must(k8sClient.Status().Update(ctx, set))

	h.fake = newFakeSQL(h.clock)
	h.fake.host(srcHost).dbs[tdb] = &fakeDB{state: stateONLINE, group: srcAG, role: rolePRIMARY, family: "fam-1", rows: 100, created: h.now.Add(-1000 * time.Hour)}
	h.fake.takeBackup(srcHost, TypeFull, diskPfx+"full_1.bak", h.now.Add(-48*time.Hour))
	h.write(10)
	h.fake.takeBackup(srcHost, TypeLog, diskPfx+"log_1.trn", h.now.Add(-47*time.Hour))
	h.write(10)
	h.fake.takeBackup(srcHost, TypeDiff, diskPfx+"diff_1.bak", h.now.Add(-24*time.Hour))
	h.write(10)
	h.fake.takeBackup(srcHost, TypeLog, diskPfx+"log_2.trn", h.now.Add(-30*time.Minute))
	h.write(10)
	h.fake.takeBackup(srcHost, TypeLog, diskPfx+"log_3.trn", h.now.Add(-15*time.Minute))

	h.r = h.newReconciler()
	mv := &sqlv1alpha1.SQLDatabaseMove{
		ObjectMeta: metav1.ObjectMeta{Name: "move-skoolkraft", Namespace: h.ns},
		Spec: sqlv1alpha1.SQLDatabaseMoveSpec{
			InstanceSet:  "tier1",
			DatabaseName: tdb,
			Source:       sqlv1alpha1.MoveSource{Endpoint: "oms-ag", AvailabilityGroup: srcAG},
			Backup:       sqlv1alpha1.MoveBackupSpec{URLPrefix: diskPfx},
			Group:        sqlv1alpha1.MoveGroupSpec{Name: groupName, PreferredPrimary: "b"},
			PreSeed:      true,
		},
	}
	if mutate != nil {
		mutate(mv)
	}
	must(k8sClient.Create(ctx, mv))
	// One move per source database exists cluster-wide (G2): every test's move goes away with it.
	t.Cleanup(func() {
		cur := &sqlv1alpha1.SQLDatabaseMove{}
		if k8sClient.Get(context.Background(), types.NamespacedName{Name: mv.Name, Namespace: h.ns}, cur) == nil {
			cur.Finalizers = nil
			_ = k8sClient.Update(context.Background(), cur)
			_ = k8sClient.Delete(context.Background(), cur)
		}
	})
	return h
}

func (h *harness) newReconciler() *Reconciler {
	return &Reconciler{Client: k8sClient, APIReader: k8sClient, SQL: h.fake, Runner: &Runner{}, Recorder: h.rec, Now: h.clock,
		Sources: map[string]SourceEndpoint{"oms-ag": {Name: "oms-ag", Host: srcHost, Port: 1433, Production: boolp(false),
			CredentialsSecret: SecretRef{Namespace: h.ns, Name: "legacy-sa", UsernameKey: "username", PasswordKey: "password"}}}}
}

// write adds rows on the source (a tenant writing).
func (h *harness) write(n int64) {
	h.fake.mu.Lock()
	defer h.fake.mu.Unlock()
	d := h.fake.host(srcHost).dbs[tdb]
	d.rows += n
	d.lsn += n
}

func (h *harness) get() *sqlv1alpha1.SQLDatabaseMove {
	h.t.Helper()
	mv := &sqlv1alpha1.SQLDatabaseMove{}
	if err := k8sClient.Get(context.Background(), types.NamespacedName{Name: "move-skoolkraft", Namespace: h.ns}, mv); err != nil {
		h.t.Fatal(err)
	}
	return mv
}

func (h *harness) update(fn func(*sqlv1alpha1.SQLDatabaseMove)) {
	h.t.Helper()
	for range 5 {
		mv := h.get()
		fn(mv)
		err := k8sClient.Update(context.Background(), mv)
		if err == nil {
			return
		}
		if !apierrors.IsConflict(err) {
			h.t.Fatal(err)
		}
	}
	h.t.Fatal("update kept conflicting")
}

// step runs one reconcile, waits for the statements it started, and checks the invariant.
func (h *harness) step() {
	h.t.Helper()
	if _, err := h.r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Name: "move-skoolkraft", Namespace: h.ns}}); err != nil {
		h.t.Fatal(err)
	}
	for range 200 {
		if !h.r.Runner.Busy(h.ns + "/move-skoolkraft@") {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	h.invariant()
	h.tick(10 * time.Second)
}

func (h *harness) until(what string, n int, pred func(*sqlv1alpha1.SQLDatabaseMove) bool) *sqlv1alpha1.SQLDatabaseMove {
	h.t.Helper()
	for range n {
		h.step()
		if mv := h.get(); pred(mv) {
			return mv
		}
	}
	mv := h.get()
	b, _ := json.MarshalIndent(mv.Status, "", " ")
	h.t.Fatalf("%s not reached after %d passes; status: %s", what, n, b)
	return nil
}

// invariant: never two writable copies (source ONLINE outside any recovery counts as writable).
func (h *harness) invariant() {
	h.t.Helper()
	h.fake.mu.Lock()
	defer h.fake.mu.Unlock()
	var w []string
	for _, host := range []string{srcHost, ipA, ipB, ipC} {
		if h.fake.failRead[host] != nil {
			continue // a dead instance: no client reaches its copy either
		}
		d := h.fake.host(host).dbs[tdb]
		if d != nil && d.state == stateONLINE && (d.group == "" || d.role == rolePRIMARY) {
			w = append(w, host)
		}
	}
	if len(w) > 1 {
		h.t.Fatalf("two writable copies: %v", w)
	}
}

func cond(mv *sqlv1alpha1.SQLDatabaseMove, typ string) *metav1.Condition {
	return apimeta.FindStatusCondition(mv.Status.Conditions, typ)
}

// sourceWrites returns the statements sent to the source; every one must carry the identity guard.
func sourceWrites(f *fakeSQL) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []string
	for _, c := range f.calls {
		if c.Host == srcHost {
			if !c.Guarded {
				panic("a statement reached the source without the identity guard: " + c.Stmt)
			}
			out = append(out, c.Stmt)
		}
	}
	return out
}

// ready: ReadyForCutover with every member at the source's newest log backup and nothing running.
func ready(mv *sqlv1alpha1.SQLDatabaseMove) bool {
	if mv.Status.Phase != PhaseReadyForCutover {
		return false
	}
	for _, ms := range mv.Status.Members {
		if ms.PendingBackups != 0 || ms.Running != "" {
			return false
		}
	}
	return true
}

// requestCutover sets the person's instruction (window around now).
func (h *harness) requestCutover(allow bool) {
	now := h.clock()
	h.update(func(mv *sqlv1alpha1.SQLDatabaseMove) {
		mv.Spec.Cutover.Requested = true
		mv.Spec.Cutover.RequestedBy = "wave-1 owner"
		mv.Spec.Cutover.WindowStart = &metav1.Time{Time: now.Add(-time.Hour)}
		mv.Spec.Cutover.WindowEnd = &metav1.Time{Time: now.Add(3 * time.Hour)}
		mv.Spec.AllowSourceTailLogBackup = allow
	})
}

// groupHealthy plays the group controller: the move's group joined and healthy, primary b.
func (h *harness) groupHealthy() {
	h.t.Helper()
	ctx := context.Background()
	g := &sqlv1alpha1.SQLDatabaseGroup{}
	if err := k8sClient.Get(ctx, types.NamespacedName{Name: groupName, Namespace: h.ns}, g); err != nil {
		b, _ := json.MarshalIndent(h.get().Status, "", " ")
		h.t.Fatalf("%v; move status: %s", err, b)
	}
	ag := group.SpecAGName(g)
	h.fake.mu.Lock()
	for host, role := range map[string]string{ipA: "SECONDARY", ipB: rolePRIMARY, ipC: "SECONDARY"} {
		if d := h.fake.host(host).dbs[tdb]; d != nil {
			d.group, d.role = ag, role
		}
	}
	h.fake.mu.Unlock()
	g.Status.Phase, g.Status.Primary, g.Status.EndpointTarget = group.PhaseHealthy, "b", ipB
	// observed after any step this test waits in (the group controller writes the time of its oldest
	// member check; groupReady wants it after the step began)
	g.Status.LastObserved = &metav1.Time{Time: time.Date(2100, 1, 1, 0, 0, 0, 0, time.UTC)}
	g.Status.Replicas = []sqlv1alpha1.GroupReplicaStatus{
		{Member: "a", Joined: true, SynchronizationState: synchronized},
		{Member: "b", Joined: true, Role: rolePRIMARY},
		{Member: "c", Joined: true, SynchronizationState: synchronized},
	}
	for _, c := range []string{group.CondReady, group.CondProtected, group.CondLogins} {
		apimeta.SetStatusCondition(&g.Status.Conditions, metav1.Condition{Type: c, Status: metav1.ConditionTrue, Reason: "Test", Message: "test"})
	}
	if err := k8sClient.Status().Update(ctx, g); err != nil {
		h.t.Fatal(err)
	}
	cs := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: group.CredentialSecretName(g), Namespace: h.ns},
		Data: map[string][]byte{"ACTIVE": []byte("A"), "A_PASSWORD": []byte(tenantPW)}}
	if err := k8sClient.Create(ctx, cs); err != nil && !apierrors.IsAlreadyExists(err) {
		h.t.Fatal(err)
	}
}

func (h *harness) cutOver() {
	h.t.Helper()
	h.until("ready", 40, ready)
	h.requestCutover(true)
	h.update(func(mv *sqlv1alpha1.SQLDatabaseMove) { mv.Spec.Cutover.TenantStopped = true })
	h.until("group created", 60, func(mv *sqlv1alpha1.SQLDatabaseMove) bool {
		return mv.Status.Cutover != nil && mv.Status.Cutover.GroupCreated
	})
	h.step()
	h.groupHealthy()
	h.until("cut over", 30, func(mv *sqlv1alpha1.SQLDatabaseMove) bool { return mv.Status.Phase == PhaseCutOver })
}

func TestPreSeedRestoresChainAndFollows(t *testing.T) {
	h := newHarness(t, nil)
	mv := h.until("ready for cutover", 40, ready)
	for _, ms := range mv.Status.Members {
		if ms.State != MemberFollowing || ms.LastApplied == nil || ms.LastApplied.Devices[0] != diskPfx+"log_3.trn" || ms.LagSeconds != 0 {
			t.Fatalf("member %+v", ms)
		}
	}
	// Order on a member: full, differential, then only the logs after it (log_1 is contained).
	stmts := h.fake.execs(ipB)
	got := make([]string, 0, len(stmts))
	for _, s := range stmts {
		got = append(got, s[:strings.Index(s, " FROM")])
	}
	if strings.Join(got, "|") != "RESTORE DATABASE [OMS_SkoolKraft]|RESTORE DATABASE [OMS_SkoolKraft]|RESTORE LOG [OMS_SkoolKraft]|RESTORE LOG [OMS_SkoolKraft]" {
		t.Fatalf("statements on b: %v", got)
	}
	if !strings.Contains(h.fake.execs(ipB)[0], "MOVE N'data' TO N'/var/opt/mssql/data/OMS_SkoolKraft_data.mdf'") {
		t.Fatalf("full restore without MOVE: %s", h.fake.execs(ipB)[0])
	}
	// A new log backup on the source is followed.
	h.write(5)
	h.fake.takeBackup(srcHost, TypeLog, diskPfx+"log_4.trn", h.clock())
	h.tick(2 * time.Minute)
	h.until("log_4 applied", 20, func(mv *sqlv1alpha1.SQLDatabaseMove) bool {
		for _, ms := range mv.Status.Members {
			if ms.LastApplied == nil || ms.LastApplied.Devices[0] != diskPfx+"log_4.trn" {
				return false
			}
		}
		return true
	})
	if w := sourceWrites(h.fake); len(w) != 0 {
		t.Fatalf("pre-seed sent statements to the source: %v", w)
	}
	// The restore slot Leases were released.
	if err := h.r.releaseSlots(context.Background(), h.get(), ""); err != nil {
		t.Fatal(err)
	}
}

func TestCutoverNeverStartsWithoutInstructionOrSwitch(t *testing.T) {
	h := newHarness(t, func(mv *sqlv1alpha1.SQLDatabaseMove) { mv.Spec.Cutover.TenantStopped = true })
	h.until("ready", 40, ready)
	for range 10 {
		h.step()
	}
	if mv := h.get(); mv.Status.Cutover != nil {
		t.Fatal("cutover started without spec.cutover.requested")
	}
	// Requested inside the window but without the source switch: still nothing.
	h.requestCutover(false)
	for range 10 {
		h.step()
	}
	mv := h.get()
	if mv.Status.Cutover != nil || !strings.Contains(cond(mv, CondCutover).Message, "allowSourceTailLogBackup") {
		t.Fatalf("cutover started without the switch: %+v", cond(mv, CondCutover))
	}
	// Switch on, but the window is over.
	h.update(func(mv *sqlv1alpha1.SQLDatabaseMove) {
		mv.Spec.AllowSourceTailLogBackup = true
		mv.Spec.Cutover.WindowEnd = &metav1.Time{Time: h.clock().Add(-time.Minute)}
	})
	for range 5 {
		h.step()
	}
	if mv := h.get(); mv.Status.Cutover != nil {
		t.Fatal("cutover started outside the window")
	}
	if w := sourceWrites(h.fake); len(w) != 0 {
		t.Fatalf("statements reached the source: %v", w)
	}
}

func TestCutoverHappyPath(t *testing.T) {
	h := newHarness(t, func(mv *sqlv1alpha1.SQLDatabaseMove) {
		mv.Spec.Group.Login = &sqlv1alpha1.GroupLoginSpec{Secret: sqlv1alpha1.TenantSecretRef{Namespace: "tenant-skoolkraft"}}
	})
	// The tenant namespace is paired with the group before the cutover (SQLOP-21).
	pairTenant(t, "tenant-skoolkraft", h.ns, "")
	h.until("ready", 40, ready)
	h.requestCutover(true)
	// Waits for the tenant-stopped marker, then refuses while sessions remain.
	h.until("waiting for marker", 5, func(mv *sqlv1alpha1.SQLDatabaseMove) bool {
		return mv.Status.Cutover != nil && mv.Status.Cutover.Step == StepWaitTenantStopped
	})
	h.fake.db(srcHost).sessions = 3
	h.update(func(mv *sqlv1alpha1.SQLDatabaseMove) { mv.Spec.Cutover.TenantStopped = true })
	mv := h.until("sessions refused", 3, func(mv *sqlv1alpha1.SQLDatabaseMove) bool {
		c := cond(mv, CondBlocked)
		return c != nil && c.Reason == "TenantSessions"
	})
	if mv.Status.Cutover.Step != StepWaitTenantStopped || len(sourceWrites(h.fake)) != 0 {
		t.Fatal("must not pass the session check")
	}
	h.fake.db(srcHost).sessions = 0
	// A last log backup arrives during the stop: caught up before the tail.
	h.fake.takeBackup(srcHost, TypeLog, diskPfx+"log_4.trn", h.clock())
	h.until("group created", 60, func(mv *sqlv1alpha1.SQLDatabaseMove) bool {
		return mv.Status.Cutover != nil && mv.Status.Cutover.GroupCreated
	})
	h.step()
	h.groupHealthy()
	mv = h.until("cut over", 30, func(mv *sqlv1alpha1.SQLDatabaseMove) bool { return mv.Status.Phase == PhaseCutOver })

	w := sourceWrites(h.fake)
	if len(w) != 2 || w[0] != "ALTER AVAILABILITY GROUP [OMS_AG] REMOVE DATABASE [OMS_SkoolKraft];" || !strings.HasPrefix(w[1], "BACKUP LOG [OMS_SkoolKraft] TO DISK = N'"+diskPfx+"OMS_SkoolKraft_tail_") {
		t.Fatalf("source statements: %v", w)
	}
	for _, host := range []string{ipA, ipC} {
		for _, s := range h.fake.execs(host) {
			if strings.Contains(s, "WITH RECOVERY") {
				t.Fatalf("%s recovered: %s", host, s)
			}
		}
	}
	if d := h.fake.db(srcHost); d.state != stateRESTORING {
		t.Fatalf("source copy %s", d.state)
	}
	c := mv.Status.Cutover
	if c.StoppedAt == nil || c.PublishedAt == nil || c.RecoveredAt == nil || c.Tail == nil || c.PublishedAddress == "" {
		t.Fatalf("cutover record incomplete: %+v", c)
	}
	if !mv.Status.Verification.DataMatch || mv.Status.Verification.Tables[0].SourceRows != h.fake.db(ipB).rows {
		t.Fatalf("verification %+v", mv.Status.Verification)
	}
	if !strings.Contains(mv.Status.Verification.LoginTest, "oms_skoolkraft") {
		t.Fatalf("login test: %s", mv.Status.Verification.LoginTest)
	}
	g := &sqlv1alpha1.SQLDatabaseGroup{}
	if err := k8sClient.Get(context.Background(), types.NamespacedName{Name: groupName, Namespace: h.ns}, g); err != nil {
		t.Fatal(err)
	}
	if g.Spec.Seeding.Mode != sqlv1alpha1.SeedingManual || g.Spec.Placement.PreferredPrimary != "b" || g.Labels[LabelMove] != "move-skoolkraft" {
		t.Fatalf("group spec %+v", g.Spec)
	}
	if c := cond(mv, CondTenantMayStart); c == nil || c.Status != metav1.ConditionTrue {
		t.Fatalf("TenantMayStart %+v", c)
	}
	h.noSecrets()
	// Finalize records the clean-up and drops nothing.
	n := len(h.fake.calls)
	h.update(func(mv *sqlv1alpha1.SQLDatabaseMove) { mv.Spec.Finalize = true })
	mv = h.until("finalized", 3, func(mv *sqlv1alpha1.SQLDatabaseMove) bool { return mv.Status.Phase == PhaseFinalized })
	if len(mv.Status.Cleanup) == 0 || len(h.fake.calls) != n {
		t.Fatalf("finalize: cleanup %v, statements sent %d", mv.Status.Cleanup, len(h.fake.calls)-n)
	}
}

// noSecrets: no password in the status, the events or the statements.
func (h *harness) noSecrets() {
	h.t.Helper()
	b, _ := json.Marshal(h.get())
	var sb strings.Builder
	sb.Write(b)
	sb.WriteString(h.rec.all())
	for _, c := range h.fake.calls {
		sb.WriteString(c.Stmt)
	}
	all := sb.String()
	for _, pw := range []string{srcPW, saPW, tenantPW} {
		if strings.Contains(all, pw) {
			h.t.Fatalf("a password leaked into status, events or statements")
		}
	}
}

func TestChainBreakStopsPreSeed(t *testing.T) {
	h := newHarness(t, nil)
	h.until("ready", 40, ready)
	// log_4 is lost (not in the history), log_5 continues after it.
	h.fake.takeBackup(srcHost, TypeLog, diskPfx+"log_4.trn", h.clock())
	h.fake.mu.Lock()
	hist := h.fake.host(srcHost).history
	h.fake.host(srcHost).history = hist[:len(hist)-1]
	h.fake.mu.Unlock()
	h.fake.takeBackup(srcHost, TypeLog, diskPfx+"log_5.trn", h.clock())
	h.tick(2 * time.Minute)
	mv := h.until("chain break", 10, func(mv *sqlv1alpha1.SQLDatabaseMove) bool { return mv.Status.ChainBreak != "" })
	if mv.Status.Phase != PhaseBlocked || cond(mv, CondBlocked).Reason != "ChainBroken" {
		t.Fatalf("phase %s %+v", mv.Status.Phase, cond(mv, CondBlocked))
	}
	before := len(h.fake.execs(ipA))
	for range 5 {
		h.tick(2 * time.Minute)
		h.step()
	}
	if len(h.fake.execs(ipA)) != before {
		t.Fatal("restores continued past a chain break")
	}
	// A cutover is refused while the chain is broken.
	h.requestCutover(true)
	h.step()
	if mv := h.get(); mv.Status.Cutover != nil {
		t.Fatal("cutover started over a broken chain")
	}
}

func TestStaleCopyIsNeverRestoredOver(t *testing.T) {
	h := newHarness(t, nil)
	h.fake.host(ipC).dbs[tdb] = &fakeDB{state: stateRESTORING, created: h.clock().Add(-24 * time.Hour), family: "old"}
	mv := h.until("blocked", 10, func(mv *sqlv1alpha1.SQLDatabaseMove) bool { return mv.Status.Phase == PhaseBlocked })
	if !strings.Contains(cond(mv, CondBlocked).Message, "StaleCopy") {
		t.Fatalf("%+v", cond(mv, CondBlocked))
	}
	if n := len(h.fake.execs(ipC)); n != 0 {
		t.Fatalf("statements sent to the member with the stale copy: %v", h.fake.execs(ipC))
	}
}

func TestInsufficientSpaceRefusesFullRestore(t *testing.T) {
	h := newHarness(t, nil)
	h.fake.host(ipA).free = 3 << 30 // 1.5 GiB files + 5 GiB reserve do not fit
	mv := h.until("blocked", 10, func(mv *sqlv1alpha1.SQLDatabaseMove) bool { return mv.Status.Phase == PhaseBlocked })
	if !strings.Contains(cond(mv, CondBlocked).Message, "InsufficientSpace") || len(h.fake.execs(ipA)) != 0 {
		t.Fatalf("%+v %v", cond(mv, CondBlocked), h.fake.execs(ipA))
	}
}

func TestRestoreSlotsAreShared(t *testing.T) {
	h := newHarness(t, nil)
	ctx := context.Background()
	// Both seeding slots of member a are held by groups seeding right now.
	for i := range 2 {
		hold := fmt.Sprintf("group-%d", i)
		d := int32(120)
		now := metav1.NewMicroTime(h.clock())
		l := &coordinationv1.Lease{
			ObjectMeta: metav1.ObjectMeta{Name: group.SeedSlotLeaseName("tier1", "a", i), Namespace: h.ns},
			Spec:       coordinationv1.LeaseSpec{HolderIdentity: &hold, LeaseDurationSeconds: &d, AcquireTime: &now, RenewTime: &now},
		}
		if err := k8sClient.Create(ctx, l); err != nil {
			t.Fatal(err)
		}
	}
	for range 5 {
		h.step()
	}
	if len(h.fake.execs(ipA)) != 0 {
		t.Fatalf("a full restore started on a member whose slots are all taken: %v", h.fake.execs(ipA))
	}
	if len(h.fake.execs(ipB)) == 0 {
		t.Fatal("member b has free slots and should restore")
	}
}

// Failure at every statement of the cutover: the tenant stays fully on one side, never writable
// on both, the move reports where it is, and after an operator restart and a retry it completes.
func TestCutoverFailureAtEveryStepResumes(t *testing.T) {
	for _, tc := range []struct {
		name, fail, where string
	}{
		{"remove", "REMOVE DATABASE", "on the old tier, unchanged"},
		{"applytail", "RESTORE LOG [OMS_SkoolKraft] FROM DISK = N'" + diskPfx + "OMS_SkoolKraft_tail_", "nowhere writable"},
		{"recover", "WITH RECOVERY", "nowhere writable"},
		{"fulltext", "FULLTEXT CATALOG", "on the new tier only"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, func(mv *sqlv1alpha1.SQLDatabaseMove) { mv.Spec.FullTextRebuild = sqlv1alpha1.FullTextAlways })
			h.until("ready", 40, ready)
			h.fake.setFail(tc.fail, &SQLError{Number: 50000, Message: "injected"})
			h.requestCutover(true)
			h.update(func(mv *sqlv1alpha1.SQLDatabaseMove) { mv.Spec.Cutover.TenantStopped = true })
			if tc.name == "fulltext" {
				h.until("group created", 60, func(mv *sqlv1alpha1.SQLDatabaseMove) bool {
					return mv.Status.Cutover != nil && mv.Status.Cutover.GroupCreated
				})
				h.step()
				h.groupHealthy()
			}
			mv := h.until("blocked after 3 attempts", 80, func(mv *sqlv1alpha1.SQLDatabaseMove) bool {
				c := cond(mv, CondBlocked)
				return c != nil && c.Status == metav1.ConditionTrue && (strings.Contains(c.Message, "not retried until") || strings.Contains(c.Message, "to try again"))
			})
			if !strings.Contains(cond(mv, CondBlocked).Message, tc.where) {
				t.Fatalf("message does not say where the tenant is (%q): %s", tc.where, cond(mv, CondBlocked).Message)
			}
			// Nothing more is tried without the retry annotation.
			n := len(h.fake.calls)
			for range 3 {
				h.step()
			}
			if len(h.fake.calls) != n && tc.name != "applytail" {
				// applytail: other members may still apply their logs; the failing statement is not resent.
				t.Fatalf("statements sent while blocked: %d", len(h.fake.calls)-n)
			}
			// Operator restart (new process: no jobs in memory), fault cleared, retry.
			h.r = h.newReconciler()
			h.fake.setFail(tc.fail, nil)
			h.update(func(mv *sqlv1alpha1.SQLDatabaseMove) {
				if mv.Annotations == nil {
					mv.Annotations = map[string]string{}
				}
				mv.Annotations[AnnotationRetry] = "1"
			})
			if tc.name != "fulltext" {
				h.until("group created", 60, func(mv *sqlv1alpha1.SQLDatabaseMove) bool {
					return mv.Status.Cutover != nil && mv.Status.Cutover.GroupCreated
				})
				h.step()
				h.groupHealthy()
			}
			h.until("cut over", 40, func(mv *sqlv1alpha1.SQLDatabaseMove) bool { return mv.Status.Phase == PhaseCutOver })
			tails := 0
			for _, s := range sourceWrites(h.fake) {
				if strings.HasPrefix(s, "BACKUP LOG") && !strings.Contains(tc.fail, "BACKUP LOG") {
					tails++
				}
			}
			if tc.fail != "BACKUP LOG" && tails != 1 {
				t.Fatalf("the tail-log backup ran %d times", tails)
			}
		})
	}
}

// Operator restart between every pass of the cutover (no job survives in memory).
func TestCutoverSurvivesRestartAtAnyPoint(t *testing.T) {
	h := newHarness(t, nil)
	h.until("ready", 40, ready)
	h.requestCutover(true)
	h.update(func(mv *sqlv1alpha1.SQLDatabaseMove) { mv.Spec.Cutover.TenantStopped = true })
	for range 80 {
		h.r = h.newReconciler()
		h.step()
		mv := h.get()
		if mv.Status.Cutover != nil && mv.Status.Cutover.GroupCreated {
			break
		}
	}
	h.step()
	h.groupHealthy()
	for range 30 {
		h.r = h.newReconciler()
		h.step()
		if h.get().Status.Phase == PhaseCutOver {
			break
		}
	}
	mv := h.get()
	if mv.Status.Phase != PhaseCutOver {
		t.Fatalf("phase %s step %s", mv.Status.Phase, mv.Status.Cutover.Step)
	}
	tails := 0
	for _, s := range sourceWrites(h.fake) {
		if strings.HasPrefix(s, "BACKUP LOG") {
			tails++
		}
	}
	if tails != 1 {
		t.Fatalf("tail-log backups: %d", tails)
	}
}

func TestAbortBeforeSourceStatement(t *testing.T) {
	h := newHarness(t, nil)
	h.until("ready", 40, ready)
	h.requestCutover(true)
	h.until("waiting for the tenant", 5, func(mv *sqlv1alpha1.SQLDatabaseMove) bool { return mv.Status.Cutover != nil })
	h.update(func(mv *sqlv1alpha1.SQLDatabaseMove) { mv.Spec.Cutover.Requested = false })
	mv := h.until("aborted", 3, func(mv *sqlv1alpha1.SQLDatabaseMove) bool { return mv.Status.Cutover == nil })
	if c := cond(mv, CondCutover); c == nil || c.Reason != "Aborted" {
		t.Fatalf("%+v", c)
	}
	if len(sourceWrites(h.fake)) != 0 {
		t.Fatal("source touched")
	}
}

// The way back before the tenant started on the new tier: the tail was taken, recovery failed.
func TestRollbackAfterTailNeedsItsSwitch(t *testing.T) {
	h := newHarness(t, nil)
	h.until("ready", 40, ready)
	h.fake.setFail("WITH RECOVERY", &SQLError{Number: 50000, Message: "injected"})
	h.requestCutover(true)
	h.update(func(mv *sqlv1alpha1.SQLDatabaseMove) { mv.Spec.Cutover.TenantStopped = true })
	h.until("stuck at recover", 60, func(mv *sqlv1alpha1.SQLDatabaseMove) bool {
		return mv.Status.Cutover != nil && mv.Status.Cutover.Step == StepRecover && mv.Status.Cutover.Attempts >= maxAttempts
	})
	h.fake.setFail("WITH RECOVERY", nil)
	n := len(sourceWrites(h.fake))
	h.update(func(mv *sqlv1alpha1.SQLDatabaseMove) { mv.Spec.Rollback.Requested = true })
	// Round 6: no group was ever made and every copy's restore history is exactly the move's own
	// restores: "never recovered" proves them, no statement needed.
	mv := h.until("waiting for the source switch", 5, func(mv *sqlv1alpha1.SQLDatabaseMove) bool {
		c := cond(mv, CondBlocked)
		return c != nil && c.Reason == "SourceRecoveryNotAllowed"
	})
	// RECOVER was recorded (the statement failed): the way back reads every member, finds none
	// writable and ships back what was backed up (nothing), then recovers the source.
	if mv.Status.Rollback.Path != PathAfterRecovery || mv.Status.Rollback.NewTierPrimary != "" || len(sourceWrites(h.fake)) != n {
		t.Fatalf("path %s, source statements %v", mv.Status.Rollback.Path, sourceWrites(h.fake)[n:])
	}
	for _, o := range mv.Status.WayBackObservations {
		if !strings.HasPrefix(o.Proof, "never recovered") {
			t.Fatalf("%s not proven by the never-recovered rule: %+v", o.Member, o)
		}
	}
	h.update(func(mv *sqlv1alpha1.SQLDatabaseMove) { mv.Spec.Rollback.AllowSourceRecovery = true })
	h.until("rolled back", 10, func(mv *sqlv1alpha1.SQLDatabaseMove) bool { return mv.Status.Phase == PhaseRolledBack })
	w := sourceWrites(h.fake)[n:]
	if len(w) != 1 || w[0] != "RESTORE DATABASE [OMS_SkoolKraft] WITH RECOVERY;" {
		b, _ := json.MarshalIndent(h.get().Status.Cutover, "", " ")
		t.Fatalf("rollback statements on the source: %v; all source statements %v; cutover %s", w, sourceWrites(h.fake), b)
	}
	d := h.fake.db(srcHost)
	if d.state != stateONLINE || d.group != "" || !strings.Contains(cond(h.get(), CondRollback).Message, "OUTSIDE its availability group") {
		t.Fatalf("source %+v", d)
	}
	for _, host := range []string{ipA, ipB, ipC} {
		if s := h.fake.db(host).state; s != stateRESTORING {
			t.Fatalf("%s copy is %s; nothing must be recovered there", host, s)
		}
	}
}

// The way back after the cutover, with tenant writes on the new tier and one new-tier log backup:
// no acknowledged row is lost and the copies are never writable on both sides.
func TestRollbackAfterRecoveryShipsLogBack(t *testing.T) {
	for _, started := range []bool{false, true} {
		t.Run(fmt.Sprintf("tenantStarted=%v", started), func(t *testing.T) {
			h := newHarness(t, nil)
			h.cutOver()
			if started {
				h.fake.mu.Lock()
				d := h.fake.host(ipB).dbs[tdb]
				d.rows += 7
				d.lsn += 7
				h.fake.mu.Unlock()
				h.fake.takeBackup(ipB, TypeLog, diskPfx+"newtier_log_1.trn", h.clock())
				h.fake.mu.Lock()
				d.rows += 3
				d.lsn += 3
				h.fake.mu.Unlock()
			}
			want := h.fake.db(ipB).rows
			h.update(func(mv *sqlv1alpha1.SQLDatabaseMove) {
				mv.Spec.Rollback.Requested = true
				mv.Spec.Rollback.AllowSourceRecovery = true
			})
			mv := h.until("waiting for group deletion", 5, func(mv *sqlv1alpha1.SQLDatabaseMove) bool {
				return mv.Status.Rollback != nil && mv.Status.Rollback.Step == RStepWaitGroupDeleted
			})
			if mv.Status.Rollback.Path != PathAfterRecovery || mv.Status.Rollback.NewTierPrimary != "b" {
				t.Fatalf("%+v", mv.Status.Rollback)
			}
			g := &sqlv1alpha1.SQLDatabaseGroup{ObjectMeta: metav1.ObjectMeta{Name: groupName, Namespace: h.ns}}
			if err := k8sClient.Delete(context.Background(), g); err != nil {
				t.Fatal(err)
			}
			h.until("rolled back", 30, func(mv *sqlv1alpha1.SQLDatabaseMove) bool { return mv.Status.Phase == PhaseRolledBack })
			d := h.fake.db(srcHost)
			if d.state != stateONLINE || d.group != "" || d.rows != want {
				t.Fatalf("source after rollback: %s in %q with %d rows, want %d", d.state, d.group, d.rows, want)
			}
			if s := h.fake.db(ipB).state; s != stateRESTORING {
				t.Fatalf("new copy is %s", s)
			}
			stmts := h.fake.execs(ipB)
			if !strings.Contains(strings.Join(stmts, "\n"), "REMOVE DATABASE [OMS_SkoolKraft]") {
				t.Fatalf("new copy was not removed from its group: %v", stmts)
			}
			// The secondaries left RESTORING by that REMOVE are proven by the hardened positions the
			// move read and recorded before it, not by what their instances report.
			rb := h.get().Status.Rollback
			if len(rb.HardenedReadings) != 2 || rb.NewGroupRemoval == nil || rb.NewGroupRemoval.DoneAt == nil || rb.HardenedReadings[0].PrimarySync != synchronized {
				t.Fatalf("readings %+v removal %+v", rb.HardenedReadings, rb.NewGroupRemoval)
			}
			if _, rec, _ := h.r.readLedger(context.Background(), h.get()); rec == nil || len(rec.Hardened) != 2 || rec.Removal == nil {
				t.Fatalf("the readings are not in the operator's record: %+v", rec)
			}
			for _, o := range h.get().Status.WayBackObservations {
				if o.Member != "b" && !strings.Contains(o.Proof, "hardened") {
					t.Fatalf("%+v", o)
				}
			}
			// SQLOP-32: the new-tier tail-log backup runs HIGH, like the source's tail.
			h.fake.mu.Lock()
			tails, high := 0, 0
			for _, c := range h.fake.calls {
				if c.Host == ipB && strings.HasPrefix(c.Stmt, "BACKUP LOG") {
					tails++
					if c.High {
						high++
					}
				}
			}
			h.fake.mu.Unlock()
			if tails == 0 || high != tails {
				t.Fatalf("new-tier tail-log backups: %d, %d of them with DEADLOCK_PRIORITY HIGH", tails, high)
			}
			h.noSecrets()
		})
	}
}

func TestDeletionDuringCutoverNeedsConfirmation(t *testing.T) {
	h := newHarness(t, nil)
	h.until("ready", 40, ready)
	h.requestCutover(true)
	h.until("cutting over", 5, func(mv *sqlv1alpha1.SQLDatabaseMove) bool { return mv.Status.Phase == PhaseCuttingOver })
	if err := k8sClient.Delete(context.Background(), h.get()); err != nil {
		t.Fatal(err)
	}
	h.step()
	mv := h.get()
	if mv.DeletionTimestamp.IsZero() || cond(mv, CondBlocked).Reason != "DeletionNotConfirmed" {
		t.Fatalf("%+v", cond(mv, CondBlocked))
	}
	h.update(func(mv *sqlv1alpha1.SQLDatabaseMove) {
		mv.Annotations = map[string]string{AnnotationConfirmDelete: mv.Name}
	})
	if _, err := h.r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Name: "move-skoolkraft", Namespace: h.ns}}); err != nil {
		t.Fatal(err)
	}
	err := k8sClient.Get(context.Background(), types.NamespacedName{Name: "move-skoolkraft", Namespace: h.ns}, &sqlv1alpha1.SQLDatabaseMove{})
	if !apierrors.IsNotFound(err) {
		t.Fatalf("still there: %v", err)
	}
}

func TestValidation(t *testing.T) {
	h := newHarness(t, func(mv *sqlv1alpha1.SQLDatabaseMove) {
		mv.Spec.Backup.URLPrefix = "s3://other.example/bucket/x/"
		mv.Spec.Group.PreferredPrimary = "z"
	})
	h.step()
	mv := h.get()
	if mv.Status.Phase != PhaseInvalid || !strings.Contains(cond(mv, CondValid).Message, "backup credential") || !strings.Contains(cond(mv, CondValid).Message, "preferredPrimary") {
		t.Fatalf("%s %+v", mv.Status.Phase, cond(mv, CondValid))
	}
	// CEL: a cutover request needs its window and author.
	mv.Spec.Cutover.Requested = true
	if err := k8sClient.Update(context.Background(), mv); err == nil {
		t.Fatal("a cutover request without a window was accepted")
	}
}

func boolp(b bool) *bool { return &b }
