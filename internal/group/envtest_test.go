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

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

var (
	k8sClient      client.Client
	k8sWatchClient client.WithWatch
	nsCounter      atomic.Int32
	// testCfg is the envtest API server's config (tests that run the controller in a manager).
	testCfg *rest.Config
)

func TestMain(m *testing.M) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		os.Exit(m.Run())
	}
	env := &envtest.Environment{CRDDirectoryPaths: []string{filepath.Join("..", "..", "config", "crd", "bases")}, ErrorIfCRDPathMissing: true}
	// a /16 service range: one test creates 85 groups (one client Service each)
	env.ControlPlane.GetAPIServer().Configure().Set("service-cluster-ip-range", "10.96.0.0/16")
	cfg, err := env.Start()
	if err != nil {
		fmt.Fprintln(os.Stderr, "envtest:", err)
		os.Exit(1)
	}
	testCfg = cfg
	scheme := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(scheme)
	_ = sqlv1alpha1.AddToScheme(scheme)
	k8sWatchClient, err = client.NewWithWatch(cfg, client.Options{Scheme: scheme})
	if err != nil {
		fmt.Fprintln(os.Stderr, "client:", err)
		os.Exit(1)
	}
	k8sClient = k8sWatchClient
	code := m.Run()
	_ = env.Stop()
	os.Exit(code)
}

const (
	ipA = "10.2.0.11"
	ipB = "10.2.0.12"
	ipC = "10.2.0.13"
	db  = "OMS_SkoolKraft"
)

type harness struct {
	t     *testing.T
	ns    string
	fake  *fakeCluster
	r     *Reconciler
	set   *sqlv1alpha1.SQLInstanceSet
	now   time.Time
	nowMu sync.Mutex // a background job (jobs.go) reads the clock through the fake while reconcile advances it
	cache *SnapshotCache
	rec   *recordingRecorder
	// tick advances the clock after every reconcile (0 = a frozen clock); tests of the
	// re-synchronization ladder set it so its rungs time out as they would in real time.
	tick time.Duration
}

func newHarness(t *testing.T, edition sqlv1alpha1.SQLEdition) *harness {
	t.Helper()
	if k8sClient == nil {
		t.Skip("KUBEBUILDER_ASSETS not set; run via make test")
	}
	ctx := context.Background()
	ns := fmt.Sprintf("grp-%d", nsCounter.Add(1))
	if err := k8sClient.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}); err != nil {
		t.Fatal(err)
	}
	if err := k8sClient.Create(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "sa", Namespace: ns},
		Data: map[string][]byte{"password": []byte("x")}}); err != nil {
		t.Fatal(err)
	}
	res := corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2"), corev1.ResourceMemory: resource.MustParse("32Gi")}
	set := &sqlv1alpha1.SQLInstanceSet{
		ObjectMeta: metav1.ObjectMeta{Name: "tier1", Namespace: ns},
		Spec: sqlv1alpha1.SQLInstanceSetSpec{
			Edition: edition, AcceptEULA: true, Image: "ghcr.io/x/y@sha256:" + strings.Repeat("a", 64),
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
	if err := k8sClient.Create(ctx, set); err != nil {
		t.Fatal(err)
	}
	set.Status.Members = []sqlv1alpha1.MemberStatus{
		{Name: "a", PodIP: ipA, Ready: true, Reachable: true, Configured: true},
		{Name: "b", PodIP: ipB, Ready: true, Reachable: true, Configured: true},
		{Name: "c", PodIP: ipC, Ready: true, Reachable: true, Configured: true},
	}
	if err := k8sClient.Status().Update(ctx, set); err != nil {
		t.Fatal(err)
	}
	h := &harness{t: t, ns: ns, fake: newFakeCluster(), set: set, now: time.Date(2026, 11, 18, 3, 0, 0, 0, time.UTC)}
	h.fake.add(ipA, instanceset.PodName(set, "a"))
	h.fake.add(ipB, instanceset.PodName(set, "b"))
	h.fake.add(ipC, instanceset.PodName(set, "c"))
	h.fake.now = func() time.Time {
		h.nowMu.Lock()
		defer h.nowMu.Unlock()
		return h.now
	}
	h.cache = &SnapshotCache{Observer: h.fake, TTL: time.Nanosecond, Now: func() time.Time { return time.Now() }}
	h.rec = &recordingRecorder{}
	h.r = &Reconciler{Client: k8sClient, Snapshots: h.cache, Exec: h.fake, Query: h.fake, Recorder: h.rec, Now: func() time.Time { return h.now }}
	// a short settle interval for tests of other behaviour; the run-44239666531 regression test uses
	// the default (30 s)
	h.r.ResyncSettle = 6 * time.Second
	return h
}

func (h *harness) newGroup(name, preferred string, mutate func(*sqlv1alpha1.SQLDatabaseGroup)) {
	h.t.Helper()
	g := &sqlv1alpha1.SQLDatabaseGroup{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: h.ns},
		Spec: sqlv1alpha1.SQLDatabaseGroupSpec{InstanceSet: "tier1", DatabaseName: db,
			Placement: sqlv1alpha1.GroupPlacement{PreferredPrimary: preferred}},
	}
	if mutate != nil {
		mutate(g)
	}
	if err := k8sClient.Create(context.Background(), g); err != nil {
		h.t.Fatal(err)
	}
}

func (h *harness) reconcile(name string) ctrl.Result {
	h.t.Helper()
	res, err := h.r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Name: name, Namespace: h.ns}})
	h.nowMu.Lock()
	h.now = h.now.Add(h.tick)
	h.nowMu.Unlock()
	if err != nil {
		h.t.Fatalf("reconcile: %v", err)
	}
	return res
}

func (h *harness) reconcileN(name string, n int) {
	for range n {
		h.reconcile(name)
	}
}

func (h *harness) group(name string) *sqlv1alpha1.SQLDatabaseGroup {
	h.t.Helper()
	g := &sqlv1alpha1.SQLDatabaseGroup{}
	if err := k8sClient.Get(context.Background(), types.NamespacedName{Name: name, Namespace: h.ns}, g); err != nil {
		h.t.Fatal(err)
	}
	return g
}

func (h *harness) slice(name string) *discoveryv1.EndpointSlice {
	h.t.Helper()
	g := h.group(name)
	es := &discoveryv1.EndpointSlice{}
	if err := k8sClient.Get(context.Background(), types.NamespacedName{Name: EndpointSliceName(g), Namespace: h.ns}, es); err != nil {
		h.t.Fatal(err)
	}
	return es
}

func addresses(es *discoveryv1.EndpointSlice) []string {
	out := make([]string, 0, len(es.Endpoints))
	for _, e := range es.Endpoints {
		out = append(out, e.Addresses...)
	}
	return out
}

func (h *harness) setPlannedMoves() {
	on := true
	h.t.Helper()
	set := &sqlv1alpha1.SQLInstanceSet{}
	_ = k8sClient.Get(context.Background(), types.NamespacedName{Name: "tier1", Namespace: h.ns}, set)
	set.Spec.Failover.PlannedMoves = on
	if err := k8sClient.Update(context.Background(), set); err != nil {
		h.t.Fatal(err)
	}
	h.r.AllowPlannedMoves = on // the operator flag --allow-planned-moves
}

func (h *harness) annotate(key, value string) {
	name := "g"
	h.t.Helper()
	g := h.group(name)
	if g.Annotations == nil {
		g.Annotations = map[string]string{}
	}
	g.Annotations[key] = value
	if err := k8sClient.Update(context.Background(), g); err != nil {
		h.t.Fatal(err)
	}
}

func cond(g *sqlv1alpha1.SQLDatabaseGroup, typ string) *metav1.Condition {
	return apimeta.FindStatusCondition(g.Status.Conditions, typ)
}

// ---- tests ----

func TestEnvBootstrapAdoptJoinRequiredEndpoint(t *testing.T) {
	h := newHarness(t, "")
	h.fake.addDB(ipB, stateONLINE)
	h.newGroup("skoolkraft", "b", nil)
	h.reconcileN("skoolkraft", 8)

	g := h.group("skoolkraft")
	if g.Status.Phase != PhaseHealthy || g.Status.Primary != "b" || g.Status.RequiredSynchronizedSecondaries != 1 {
		t.Fatalf("status %+v", g.Status)
	}
	if got := h.fake.kinds(ipB); !slices.Equal(got, []string{"CREATE", "REQUIRED"}) {
		t.Fatalf("statements on the primary %v", got)
	}
	if !slices.Equal(h.fake.kinds(ipA), []string{"JOIN"}) || !slices.Equal(h.fake.kinds(ipC), []string{"JOIN"}) {
		t.Fatalf("joins a=%v c=%v", h.fake.kinds(ipA), h.fake.kinds(ipC))
	}
	// Generation: Bootstrap, Join a, Join c, RequiredChange = 4 bumps.
	if g.Status.Generation != 4 || g.Status.Transition != nil {
		t.Fatalf("generation %d transition %+v", g.Status.Generation, g.Status.Transition)
	}
	if a := addresses(h.slice("skoolkraft")); !slices.Equal(a, []string{ipB}) {
		t.Fatalf("endpoint must hold exactly the primary: %v", a)
	}
	svc := &corev1.Service{}
	if err := k8sClient.Get(context.Background(), types.NamespacedName{Name: "sql-skoolkraft", Namespace: h.ns}, svc); err != nil {
		t.Fatal(err)
	}
	if svc.Spec.Selector != nil || len(svc.OwnerReferences) != 0 || len(h.slice("skoolkraft").OwnerReferences) != 0 {
		t.Fatalf("selector-less Service without owner references expected")
	}
	if es := h.slice("skoolkraft"); es.Labels[discoveryv1.LabelManagedBy] != EndpointSliceManager || es.Labels[discoveryv1.LabelServiceName] != "sql-skoolkraft" {
		t.Fatalf("slice labels %v", es.Labels)
	}
	for _, rs := range g.Status.Replicas {
		if !rs.Joined {
			t.Fatalf("replica %+v not joined", rs)
		}
		if rs.Member != "b" && (!rs.Promotable || rs.SynchronizationState != stateSYNCED) {
			t.Fatalf("secondary %+v", rs)
		}
	}
	if c := cond(g, CondProtected); c == nil || c.Status != metav1.ConditionTrue {
		t.Fatalf("Protected %+v", c)
	}
	// Steady state: no further statements.
	n := len(h.fake.all())
	h.reconcileN("skoolkraft", 3)
	if len(h.fake.all()) != n {
		t.Fatalf("statements in steady state: %v", h.fake.all()[n:])
	}
}

func TestEnvAdoptionRefusals(t *testing.T) {
	cases := map[string]func(h *harness){
		"DatabaseMissing": func(h *harness) {},
		"DatabaseNotOnline": func(h *harness) {
			h.fake.addDB(ipB, stateRESTORING)
		},
		"NotFullRecovery": func(h *harness) {
			h.fake.addDB(ipB, stateONLINE)
			d := h.fake.byHost[ipB].dbs[db]
			d.RecoveryModel = "SIMPLE"
			h.fake.byHost[ipB].dbs[db] = d
		},
		"NoLogChain": func(h *harness) {
			h.fake.addDB(ipB, stateONLINE)
			d := h.fake.byHost[ipB].dbs[db]
			d.LogChain = false
			h.fake.byHost[ipB].dbs[db] = d
		},
		"InAnotherGroup": func(h *harness) {
			h.fake.addDB(ipB, stateONLINE)
			d := h.fake.byHost[ipB].dbs[db]
			d.InGroup = true
			h.fake.byHost[ipB].dbs[db] = d
		},
		"StaleCopy": func(h *harness) {
			h.fake.addDB(ipB, stateONLINE)
			h.fake.addDB(ipC, stateONLINE) // the stale same-name copy trap
		},
	}
	for reason, setup := range cases {
		t.Run(reason, func(t *testing.T) {
			h := newHarness(t, "")
			setup(h)
			h.newGroup("g", "b", nil)
			h.reconcileN("g", 3)
			g := h.group("g")
			c := cond(g, CondBlocked)
			if g.Status.Phase != PhaseBlocked || c == nil || c.Reason != reason {
				t.Fatalf("expected Blocked/%s, got phase %s cond %+v", reason, g.Status.Phase, c)
			}
			if len(h.fake.all()) != 0 {
				t.Fatalf("no statement may run: %v", h.fake.all())
			}
			if a := addresses(h.slice("g")); len(a) != 0 {
				t.Fatalf("no address while blocked: %v", a)
			}
		})
	}
}

func TestEnvStaleCopyOnJoinAndManualSeeding(t *testing.T) {
	// Manual seeding: a RESTORING copy prepared by the migration is accepted, an ONLINE copy is not.
	h := newHarness(t, "")
	h.fake.addDB(ipB, stateONLINE)
	h.fake.addDB(ipA, stateRESTORING)
	h.fake.addDB(ipC, stateONLINE)
	h.newGroup("g", "b", func(g *sqlv1alpha1.SQLDatabaseGroup) { g.Spec.Seeding.Mode = sqlv1alpha1.SeedingManual })
	h.reconcileN("g", 3)
	if c := cond(h.group("g"), CondBlocked); c == nil || c.Reason != "StaleCopy" || !strings.Contains(c.Message, "c (ONLINE)") || strings.Contains(c.Message, "a (") {
		t.Fatalf("only the ONLINE copy on c is stale: %+v", c)
	}
	// Remove the ONLINE copy by hand (what a person would do): the group is created, a is joined
	// manually (JOIN + SET HADR AVAILABILITY GROUP).
	delete(h.fake.byHost[ipC].dbs, db)
	h.reconcileN("g", 6)
	if got := h.fake.kinds(ipA); !slices.Equal(got, []string{"JOIN", "JOINDB"}) {
		t.Fatalf("manual join on a: %v", got)
	}
}

func TestEnvGenerationWrittenBeforeAnyStatement(t *testing.T) {
	h := newHarness(t, "")
	h.fake.addDB(ipB, stateONLINE)
	h.newGroup("g", "b", nil)
	failing := true
	h.r.Client = interceptor.NewClient(k8sWatchClient, interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, c client.Client, sub string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			if g, ok := obj.(*sqlv1alpha1.SQLDatabaseGroup); ok && failing && g.Status.Transition != nil {
				return apierrors.NewConflict(sqlv1alpha1.GroupVersion.WithResource("sqldatabasegroups").GroupResource(), g.Name, errors.New("injected"))
			}
			return c.SubResource(sub).Patch(ctx, obj, patch, opts...)
		},
	})
	h.reconcileN("g", 3)
	if len(h.fake.all()) != 0 {
		t.Fatalf("a statement ran although the generation could not be written: %v", h.fake.all())
	}
	failing = false
	h.reconcileN("g", 2)
	if !slices.Contains(h.fake.kinds(ipB), "CREATE") {
		t.Fatalf("CREATE expected once the generation can be written")
	}
}

func TestEnvTwoPrimariesEmptiesEndpointAndActsOnNothing(t *testing.T) {
	h := newHarness(t, "")
	h.fake.addDB(ipB, stateONLINE)
	h.newGroup("g", "b", nil)
	h.reconcileN("g", 8)
	if a := addresses(h.slice("g")); len(a) != 1 {
		t.Fatalf("setup: %v", a)
	}
	ag := AGName(h.group("g"))
	h.fake.byHost[ipA].ags[ag].role = rolePRIMARY // split brain
	n := len(h.fake.all())
	h.reconcileN("g", 3)
	g := h.group("g")
	if c := cond(g, CondBlocked); c == nil || c.Reason != reasonTwoPrimaries {
		t.Fatalf("TwoPrimaries expected: %+v", c)
	}
	if a := addresses(h.slice("g")); len(a) != 0 {
		t.Fatalf("the address must be emptied: %v", a)
	}
	if len(h.fake.all()) != n {
		t.Fatalf("no statement may run: %v", h.fake.all()[n:])
	}
}

func TestEnvEndpointNeverTwoAndEmptyWhenNotWritable(t *testing.T) {
	h := newHarness(t, "")
	h.fake.addDB(ipB, stateONLINE)
	h.newGroup("g", "b", nil)
	h.reconcileN("g", 8)
	d := h.fake.byHost[ipB].dbs[db]
	d.Updateability = "READ_ONLY"
	h.fake.byHost[ipB].dbs[db] = d
	h.reconcile("g")
	if a := addresses(h.slice("g")); len(a) != 0 {
		t.Fatalf("not READ_WRITE: no address, got %v", a)
	}
	d.Updateability = updRW
	h.fake.byHost[ipB].dbs[db] = d
	h.reconcile("g")
	if a := addresses(h.slice("g")); !slices.Equal(a, []string{ipB}) {
		t.Fatalf("address back: %v", a)
	}
}

func TestEnvSeedingBoundAndBackupLease(t *testing.T) {
	h := newHarness(t, "")
	set := &sqlv1alpha1.SQLInstanceSet{}
	_ = k8sClient.Get(context.Background(), types.NamespacedName{Name: "tier1", Namespace: h.ns}, set)
	set.Spec.Seeding.MaxConcurrentPerInstance = 1
	if err := k8sClient.Update(context.Background(), set); err != nil {
		t.Fatal(err)
	}
	// Another group holds the only seeding slot of member a.
	otherHolder := "other"
	slotDur := int32(120)
	slotRenew := metav1.NewMicroTime(h.now)
	slot := &coordinationv1.Lease{
		ObjectMeta: metav1.ObjectMeta{Name: SeedSlotLeaseName("tier1", "a", 0), Namespace: h.ns,
			Labels: map[string]string{LabelGroup: otherHolder, labelMember: "a", labelSeedSlot: "true"}},
		Spec: coordinationv1.LeaseSpec{HolderIdentity: &otherHolder, LeaseDurationSeconds: &slotDur, RenewTime: &slotRenew},
	}
	if err := k8sClient.Create(context.Background(), slot); err != nil {
		t.Fatal(err)
	}
	h.fake.addDB(ipB, stateONLINE)
	h.newGroup("g", "b", func(g *sqlv1alpha1.SQLDatabaseGroup) { g.Spec.Placement.Members = []string{"a", "b"} })
	h.reconcileN("g", 4)
	if slices.Contains(h.fake.kinds(ipA), "JOIN") {
		t.Fatalf("the seeding bound must hold the join of a")
	}
	if c := cond(h.group("g"), CondSeedingQueue); c == nil || c.Status != metav1.ConditionTrue || !strings.Contains(c.Message, "held by other") {
		t.Fatalf("SeedingQueued expected: %+v", c)
	}
	// The other seed finishes (its slot is released); now the backup job holds its Lease: still no join.
	if err := k8sClient.Delete(context.Background(), slot); err != nil {
		t.Fatal(err)
	}
	holder := "backup-job"
	dur := int32(300)
	renew := metav1.NewMicroTime(h.now)
	if err := k8sClient.Create(context.Background(), &coordinationv1.Lease{
		ObjectMeta: metav1.ObjectMeta{Name: BackupLeaseName(h.group("g")), Namespace: h.ns},
		Spec:       coordinationv1.LeaseSpec{HolderIdentity: &holder, LeaseDurationSeconds: &dur, RenewTime: &renew},
	}); err != nil {
		t.Fatal(err)
	}
	h.reconcileN("g", 2)
	if slices.Contains(h.fake.kinds(ipA), "JOIN") {
		t.Fatalf("no seeding while the backup Lease is held")
	}
	h.now = h.now.Add(10 * time.Minute) // backup Lease expired
	h.fake.seedDone = false
	h.reconcileN("g", 2)
	if !slices.Contains(h.fake.kinds(ipA), "JOIN") {
		t.Fatalf("join expected after the backup Lease expired")
	}
	// While seeding, the operator holds its seed Lease; after SYNCHRONIZED it is removed.
	h.reconcile("g")
	l := &coordinationv1.Lease{}
	if err := k8sClient.Get(context.Background(), types.NamespacedName{Name: SeedLeaseName(h.group("g")), Namespace: h.ns}, l); err != nil {
		t.Fatalf("seed Lease must exist while seeding: %v", err)
	}
	h.fake.seedDone = true
	h.reconcileN("g", 3)
	if err := k8sClient.Get(context.Background(), types.NamespacedName{Name: SeedLeaseName(h.group("g")), Namespace: h.ns}, l); !apierrors.IsNotFound(err) {
		t.Fatalf("seed Lease must be removed after seeding: %v", err)
	}
}

func TestEnvPlannedMoveSwitchOffRefuses(t *testing.T) {
	h := newHarness(t, "")
	h.fake.addDB(ipB, stateONLINE)
	h.newGroup("g", "b", nil)
	h.reconcileN("g", 8)
	h.annotate(AnnotationMovePrimaryTo, "c")
	n := len(h.fake.all())
	h.reconcileN("g", 3)
	if len(h.fake.all()) != n {
		t.Fatalf("no statement with planned moves disabled: %v", h.fake.all()[n:])
	}
	if c := cond(h.group("g"), CondMove); c == nil || c.Reason != reasonRefused || !strings.Contains(c.Message, "plannedMoves=false") {
		t.Fatalf("refusal expected: %+v", c)
	}
}

func TestEnvPlannedMoveSequence(t *testing.T) {
	h := newHarness(t, "")
	h.tick = 3 * time.Second  // the ladder's rungs time out in real time
	h.r.StepsPerReconcile = 1 // observe each step of the move
	h.fake.addDB(ipB, stateONLINE)
	h.newGroup("g", "b", nil)
	h.reconcileN("g", 8)
	h.setPlannedMoves()
	h.annotate(AnnotationMovePrimaryTo, "c")
	n := len(h.fake.all())
	// During the move the slice is empty.
	h.reconcile("g") // start: bump
	h.reconcile("g") // EmptyEndpoint + OFFLINE on b
	if a := addresses(h.slice("g")); len(a) != 0 {
		t.Fatalf("slice must be empty during the move: %v", a)
	}
	h.reconcileN("g", 8)
	seq := h.fake.all()[n:]
	want := []string{ipB + ": OFFLINE", ipC + ": FORCE", ipB + ": SETROLE"}
	idx := 0
	for _, s := range seq {
		if idx < len(want) && s == want[idx] {
			idx++
		}
	}
	if idx != len(want) {
		t.Fatalf("planned move order: got %v, want subsequence %v", seq, want)
	}
	g := h.group("g")
	if g.Status.Primary != "c" || g.Status.Transition != nil {
		t.Fatalf("after the move: primary %s transition %+v", g.Status.Primary, g.Status.Transition)
	}
	if a := addresses(h.slice("g")); !slices.Equal(a, []string{ipC}) {
		t.Fatalf("slice must point at the new primary: %v", a)
	}
	if _, ok := g.Annotations[AnnotationMovePrimaryTo]; ok {
		t.Fatalf("request annotation must be removed")
	}
	for _, s := range seq {
		if strings.HasSuffix(s, ": FAILOVER") {
			t.Fatalf("the non-forced FAILOVER must never be used")
		}
	}
}

func TestEnvPlannedMoveAbortsWhenOfflineFails(t *testing.T) {
	h := newHarness(t, "")
	h.fake.addDB(ipB, stateONLINE)
	h.newGroup("g", "b", nil)
	h.reconcileN("g", 8)
	h.setPlannedMoves()
	h.annotate(AnnotationMovePrimaryTo, "c")
	h.fake.failOn = " OFFLINE;"
	h.reconcileN("g", 4) // OFFLINE fails, b stays PRIMARY: resent while the step is young
	if slices.Contains(h.fake.kinds(ipC), "FORCE") {
		t.Fatalf("nothing may be promoted when OFFLINE failed")
	}
	if c := cond(h.group("g"), CondBlocked); c != nil && c.Status == metav1.ConditionTrue {
		t.Fatalf("no abort before the step timeout: %+v", c)
	}
	h.now = h.now.Add(2 * offlineTimeout) // measured from the Offline step's own start
	h.reconcile("g")
	g := h.group("g")
	if c := cond(g, CondBlocked); c == nil || c.Reason != "PlannedMoveAborted" {
		t.Fatalf("abort expected: %+v", c)
	}
	if _, ok := g.Annotations[AnnotationMovePrimaryTo]; ok {
		t.Fatalf("the request must be dropped so the move is not retried by itself")
	}
	h.fake.failOn = ""
	h.reconcileN("g", 3)
	n := strings.Count(strings.Join(h.fake.all(), "\n"), ": OFFLINE")
	h.reconcileN("g", 3)
	if n2 := strings.Count(strings.Join(h.fake.all(), "\n"), ": OFFLINE"); n2 != n {
		t.Fatalf("an aborted move must not be retried: %d -> %d OFFLINE statements", n, n2)
	}
	if a := addresses(h.slice("g")); !slices.Equal(a, []string{ipB}) {
		t.Fatalf("the endpoint returns to the old primary: %v", a)
	}
	if c := cond(h.group("g"), CondMove); c == nil || c.Reason != ReasonMoveAborted {
		t.Fatalf("the aborted move stays visible: %+v", c)
	}
	// The coordinator does not ask again for a group whose move was aborted.
	set := &sqlv1alpha1.SQLInstanceSet{}
	_ = k8sClient.Get(context.Background(), types.NamespacedName{Name: "tier1", Namespace: h.ns}, set)
	co := Coordinator{Reader: k8sClient, Writer: k8sClient, Now: func() time.Time { return h.now }, AllowPlannedMoves: true}
	if ready, why, _ := co.PrepareRestart(context.Background(), set, instanceset.MemberView{Name: "b", Primaries: 1}); ready || !strings.Contains(why, "aborted") {
		t.Fatalf("coordinator must refuse after an aborted move: %q", why)
	}
	if _, ok := h.group("g").Annotations[AnnotationMovePrimaryOff]; ok {
		t.Fatalf("coordinator must not re-request after an aborted move")
	}
	if a := addresses(h.slice("g")); !slices.Equal(a, []string{ipB}) {
		t.Fatalf("the endpoint returns to the old primary: %v", a)
	}
}

func TestEnvCoordinator(t *testing.T) {
	h := newHarness(t, "")
	h.tick = 3 * time.Second // the ladder's rungs time out in real time
	h.fake.addDB(ipB, stateONLINE)
	h.newGroup("g", "b", nil)
	h.reconcileN("g", 8)
	set := &sqlv1alpha1.SQLInstanceSet{}
	_ = k8sClient.Get(context.Background(), types.NamespacedName{Name: "tier1", Namespace: h.ns}, set)
	c := Coordinator{Reader: k8sClient, Writer: k8sClient, Now: func() time.Time { return h.now }, AllowPlannedMoves: true}
	ctx := context.Background()
	ready, why, err := c.PrepareRestart(ctx, set, instanceset.MemberView{Name: "b", Primaries: 1})
	if err != nil || ready || !strings.Contains(why, "planned moves are disabled") {
		t.Fatalf("b holds a primary, moves disabled: %v %q %v", ready, why, err)
	}
	if ready, why, _ = c.PrepareRestart(ctx, set, instanceset.MemberView{Name: "b", Primaries: -1}); ready || !strings.Contains(why, "unknown") {
		t.Fatalf("unknown probe count must refuse: %q", why)
	}
	if ready, why, _ = c.PrepareRestart(ctx, set, instanceset.MemberView{Name: "b", Primaries: 0}); ready || !strings.Contains(why, "agree") {
		t.Fatalf("disagreement must refuse: %q", why)
	}
	if ready, _, _ = c.PrepareRestart(ctx, set, instanceset.MemberView{Name: "a", Primaries: 0}); !ready {
		t.Fatalf("a holds no primary: ready expected")
	}
	if done, _, _ := c.RestartComplete(ctx, set, instanceset.MemberView{Name: "a"}); !done {
		t.Fatalf("a is SYNCHRONIZED: done expected")
	}
	// Stale observation: unknown, refuse.
	stale := Coordinator{Reader: k8sClient, Now: func() time.Time { return h.now.Add(time.Hour) }}
	if ready, why, _ = stale.PrepareRestart(ctx, set, instanceset.MemberView{Name: "a", Primaries: 0}); ready || !strings.Contains(why, "not observed recently") {
		t.Fatalf("stale state must refuse: %q", why)
	}
	// Moves enabled: the coordinator asks the group to move its primary off b, the group does it.
	set.Spec.Failover.PlannedMoves = true
	if ready, why, _ = c.PrepareRestart(ctx, set, instanceset.MemberView{Name: "b", Primaries: 1}); ready || !strings.Contains(why, "moving 1 primary") {
		t.Fatalf("moves enabled: %q", why)
	}
	if h.group("g").Annotations[AnnotationMovePrimaryOff] != "b" {
		t.Fatalf("move-primary-off annotation expected")
	}
	h.setPlannedMoves()
	h.reconcileN("g", 12)
	g := h.group("g")
	if g.Status.Primary == "b" || g.Status.Primary == "" {
		t.Fatalf("the primary must have moved off b: %s", g.Status.Primary)
	}
	if _, ok := g.Annotations[AnnotationMovePrimaryOff]; ok {
		t.Fatalf("move-primary-off must be cleared once the primary moved")
	}
	if ready, _, _ = c.PrepareRestart(ctx, set, instanceset.MemberView{Name: "b", Primaries: 0}); !ready {
		t.Fatalf("b holds no primary any more: ready expected")
	}
}

// The invalid groups below protect databases of their own: groups of one set that share a database
// conflict, and the winner is the bootstrapped, then the OLDER object (creationTimestamp, one-second
// resolution), then the name. With one shared database "basic" won only while all four were
// created within the same second (its name sorts first); on a loaded runner it was created a second
// later, lost to "pref"/"readable"/"three", was Blocked on Conflict and sent no CREATE (run
// 44298260895: "Standard must create a BASIC group on two replicas:" with an empty batch).
func TestEnvValidation(t *testing.T) {
	h := newHarness(t, sqlv1alpha1.EditionStandardDeveloper)
	own := func(name string) func(*sqlv1alpha1.SQLDatabaseGroup) {
		return func(g *sqlv1alpha1.SQLDatabaseGroup) { g.Spec.DatabaseName = "OMS_Validation_" + name }
	}
	h.newGroup("three", "b", func(g *sqlv1alpha1.SQLDatabaseGroup) { // Standard with 3 members in its spec
		own("three")(g)
		g.Spec.Placement.Members = []string{"a", "b", "c"}
	})
	h.reconcile("three")
	if g := h.group("three"); g.Status.Phase != PhaseInvalid || !strings.Contains(cond(g, CondValid).Message, "exactly 2") {
		t.Fatalf("Standard needs 2 members: %+v", g.Status)
	}
	h.newGroup("readable", "b", func(g *sqlv1alpha1.SQLDatabaseGroup) {
		own("readable")(g)
		g.Spec.Placement.Members = []string{"a", "b"}
		g.Spec.ReadableSecondary = true
	})
	h.reconcile("readable")
	if g := h.group("readable"); !strings.Contains(cond(g, CondValid).Message, "readableSecondary") {
		t.Fatalf("readable on Standard: %+v", cond(g, CondValid))
	}
	h.newGroup("pref", "c", func(g *sqlv1alpha1.SQLDatabaseGroup) { own("pref")(g); g.Spec.Placement.Members = []string{"a", "b"} })
	h.reconcile("pref")
	if g := h.group("pref"); !strings.Contains(cond(g, CondValid).Message, "preferredPrimary") {
		t.Fatalf("preferred outside members: %+v", cond(g, CondValid))
	}
	// Standard, two members: the group is BASIC.
	h.fake.addDB(ipB, stateONLINE)
	h.newGroup("basic", "b", func(g *sqlv1alpha1.SQLDatabaseGroup) { g.Spec.Placement.Members = []string{"a", "b"} })
	var created string
	h.r.Exec = execFunc(func(ctx context.Context, tg instanceset.Target, batch string) error {
		if strings.Contains(batch, "CREATE AVAILABILITY GROUP") {
			created = batch
		}
		return h.fake.Exec(ctx, tg, batch)
	})
	h.reconcileN("basic", 2)
	if !strings.Contains(created, "BASIC") || strings.Contains(created, "sqlop-tier1-c-0") {
		g := h.group("basic")
		t.Fatalf("Standard must create a BASIC group on two replicas; CREATE batch %q; phase %s; conditions %+v; statements %v",
			created, g.Status.Phase, g.Status.Conditions, h.fake.all())
	}
}

type execFunc func(ctx context.Context, t instanceset.Target, batch string) error

func (f execFunc) Exec(ctx context.Context, t instanceset.Target, batch string) error {
	return f(ctx, t, batch)
}

func TestEnvImmutableFields(t *testing.T) {
	h := newHarness(t, "")
	h.newGroup("g", "b", func(g *sqlv1alpha1.SQLDatabaseGroup) { g.Spec.AvailabilityGroupName = "AG_X" })
	ctx := context.Background()
	for name, mutate := range map[string]func(*sqlv1alpha1.SQLDatabaseGroup){
		"databaseName":          func(g *sqlv1alpha1.SQLDatabaseGroup) { g.Spec.DatabaseName = "OMS_Other" },
		"instanceSet":           func(g *sqlv1alpha1.SQLDatabaseGroup) { g.Spec.InstanceSet = "tier2" },
		"availabilityGroupName": func(g *sqlv1alpha1.SQLDatabaseGroup) { g.Spec.AvailabilityGroupName = "AG_Y" },
	} {
		g := h.group("g")
		mutate(g)
		if err := k8sClient.Update(ctx, g); err == nil || !strings.Contains(err.Error(), "immutable") {
			t.Errorf("%s change must be refused: %v", name, err)
		}
	}
}

func TestEnvDeletionKeepsEverything(t *testing.T) {
	h := newHarness(t, "")
	h.fake.addDB(ipB, stateONLINE)
	h.newGroup("g", "b", nil)
	h.reconcileN("g", 8)
	ctx := context.Background()
	if err := k8sClient.Delete(ctx, h.group("g")); err != nil {
		t.Fatal(err)
	}
	h.reconcile("g")
	if c := cond(h.group("g"), CondBlocked); c == nil || c.Reason != "DeletionNotConfirmed" {
		t.Fatalf("deletion must wait for confirmation: %+v", c)
	}
	h.annotate(AnnotationConfirmDelete, "g")
	n := len(h.fake.all())
	h.reconcile("g")
	if err := k8sClient.Get(ctx, types.NamespacedName{Name: "g", Namespace: h.ns}, &sqlv1alpha1.SQLDatabaseGroup{}); !apierrors.IsNotFound(err) {
		t.Fatalf("group should be gone: %v", err)
	}
	if len(h.fake.all()) != n {
		t.Fatalf("deletion must not run SQL: %v", h.fake.all()[n:])
	}
	if err := k8sClient.Get(ctx, types.NamespacedName{Name: "sql-g", Namespace: h.ns}, &corev1.Service{}); err != nil {
		t.Fatalf("the client Service stays: %v", err)
	}
}

// A person's edit of a fixed group's list is not acted on by the group itself (the planner turns it
// into copy changes, design 18 5.1): the recorded placement, the replicas and the address stay.
// A replica defined on the primary that the recorded placement does not know still blocks.
func TestEnvMembershipChangeBlocks(t *testing.T) {
	h := newHarness(t, "")
	h.fake.addDB(ipB, stateONLINE)
	h.newGroup("g", "b", func(g *sqlv1alpha1.SQLDatabaseGroup) { g.Spec.Placement.Members = []string{"a", "b"} })
	h.reconcileN("g", 6)
	g := h.group("g")
	g.Spec.Placement.Members = []string{"a", "b", "c"}
	if err := k8sClient.Update(context.Background(), g); err != nil {
		t.Fatal(err)
	}
	n := len(h.fake.all())
	h.reconcileN("g", 2)
	g = h.group("g")
	if p := g.Status.Placement; p == nil || !slices.Equal(p.Members, []string{"a", "b"}) {
		t.Fatalf("the recorded placement must stay until a copy change: %+v", p)
	}
	if c := cond(g, CondBlocked); c != nil && c.Status == metav1.ConditionTrue {
		t.Fatalf("a spec edit alone must not block: %+v", c)
	}
	if len(h.fake.all()) != n {
		t.Fatalf("no statement on a spec edit: %v", h.fake.all()[n:])
	}
	// a replica added behind the operator's back blocks
	h.fake.mu.Lock()
	p := h.fake.byHost[ipB].ags[AGName(g)]
	p.servers = append(p.servers, instanceset.PodName(h.set, "c"))
	h.fake.mu.Unlock()
	h.reconcileN("g", 2)
	if c := cond(h.group("g"), CondBlocked); c == nil || c.Reason != reasonMembershipDrift || !strings.Contains(c.Message, instanceset.PodName(h.set, "c")) {
		t.Fatalf("membership change must block: %+v", c)
	}
	if len(h.fake.all()) != n {
		t.Fatalf("no statement on a membership change: %v", h.fake.all()[n:])
	}
	if a := addresses(h.slice("g")); !slices.Equal(a, []string{ipB}) {
		t.Fatalf("clients keep the primary while blocked on membership: %v", a)
	}
}
