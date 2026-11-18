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

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	corev1 "k8s.io/api/core/v1"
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
	"github.com/dijarvrella/mssql-operator/internal/logins"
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
	ipA = "10.3.0.11"
	ipB = "10.3.0.12"
	ipC = "10.3.0.13"
)

type harness struct {
	t    *testing.T
	ns   string
	fake *fakeSQL
	r    *Reconciler
	now  time.Time
}

func rgSpec() *sqlv1alpha1.ResourceGovernorSpec {
	return &sqlv1alpha1.ResourceGovernorSpec{
		Enabled:        true,
		MaxLoginMillis: 2000,
		Pools:          []sqlv1alpha1.ResourcePoolSpec{{Name: "rgp_medium", MaxCPUPercent: 100, CapCPUPercent: 50, MaxMemoryPercent: 100}, {Name: "rgp_small", MaxCPUPercent: 100, CapCPUPercent: 25, MaxMemoryPercent: 100}},
		Classes: []sqlv1alpha1.ResourceClassSpec{
			{Name: "large", OwnPool: &sqlv1alpha1.ResourcePoolSpec{Name: "rgp_large", MaxCPUPercent: 100, CapCPUPercent: 30, MaxMemoryPercent: 100}, MaxDOP: 2, GroupMaxRequests: 40},
			{Name: "medium", Pool: "rgp_medium", MaxDOP: 2, GroupMaxRequests: 20},
			{Name: "small", Pool: "rgp_small", MaxDOP: 1, GroupMaxRequests: 10},
		},
		DefaultClass: "small",
	}
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	if k8sClient == nil {
		t.Skip("KUBEBUILDER_ASSETS not set; run via make test")
	}
	ctx := context.Background()
	ns := fmt.Sprintf("rg-%d", nsCounter.Add(1))
	must(t, k8sClient.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}))
	must(t, k8sClient.Create(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "sa", Namespace: ns}, Data: map[string][]byte{"password": []byte("x")}}))
	res := corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2"), corev1.ResourceMemory: resource.MustParse("32Gi")}
	maxdop := int32(2)
	set := &sqlv1alpha1.SQLInstanceSet{
		ObjectMeta: metav1.ObjectMeta{Name: "tier1", Namespace: ns},
		Spec: sqlv1alpha1.SQLInstanceSetSpec{
			AcceptEULA: true, Image: "ghcr.io/x/y@sha256:" + strings.Repeat("a", 64),
			SAPasswordSecretRef: corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: "sa"}, Key: "password"},
			Members: []sqlv1alpha1.InstanceSetMember{
				{Name: "a", NodeSelector: map[string]string{"m": "a"}},
				{Name: "b", NodeSelector: map[string]string{"m": "b"}},
				{Name: "c", NodeSelector: map[string]string{"m": "c"}},
			},
			Resources:        corev1.ResourceRequirements{Requests: res, Limits: res.DeepCopy()},
			Memory:           sqlv1alpha1.InstanceMemorySpec{MemoryLimitMB: 20000, MaxServerMemoryMB: 10000},
			Storage:          sqlv1alpha1.InstanceStorageSpec{Size: resource.MustParse("1Gi")},
			SQLConfig:        sqlv1alpha1.InstanceSQLConfig{MaxDegreeOfParallelism: &maxdop},
			ResourceGovernor: rgSpec(),
		},
	}
	must(t, k8sClient.Create(ctx, set))
	set.Status.Members = []sqlv1alpha1.MemberStatus{{Name: "a", PodIP: ipA}, {Name: "b", PodIP: ipB}, {Name: "c", PodIP: ipC}}
	must(t, k8sClient.Status().Update(ctx, set))
	h := &harness{t: t, ns: ns, fake: newFakeSQL(ipA, ipB, ipC), now: time.Date(2026, 11, 18, 4, 0, 0, 0, time.UTC)}
	h.r = &Reconciler{Client: k8sClient, SQL: h.fake, Metrics: NewCollector(), Now: func() time.Time { return h.now }, Sleep: func(time.Duration) {}}
	// Two tenants with logins, primaries on b and c; a holds none.
	h.tenant("skoolkraft", "OMS_SkoolKraft", "b", "large")
	h.tenant("blutub", "OMS_Blutub", "c", "")
	return h
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func (h *harness) tenant(name, database, primary, class string) {
	h.t.Helper()
	ctx := context.Background()
	login := logins.Slug(database)
	g := &sqlv1alpha1.SQLDatabaseGroup{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: h.ns},
		Spec: sqlv1alpha1.SQLDatabaseGroupSpec{InstanceSet: "tier1", DatabaseName: database, ResourceClass: class,
			Placement: sqlv1alpha1.GroupPlacement{PreferredPrimary: primary},
			Login:     &sqlv1alpha1.GroupLoginSpec{Secret: sqlv1alpha1.TenantSecretRef{Namespace: "t-" + name}}},
	}
	must(h.t, k8sClient.Create(ctx, g))
	g.Status.Primary = primary
	g.Status.Login = &sqlv1alpha1.GroupLoginStatus{Name: login, ActiveSlot: "A", ActiveLogin: login}
	must(h.t, k8sClient.Status().Update(ctx, g))
	must(h.t, k8sClient.Create(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "sqlop-login-" + name, Namespace: h.ns},
		Data: map[string][]byte{"ACTIVE": []byte("A"), "A_PASSWORD": []byte("pw")}}))
}

func (h *harness) reconcile() {
	h.t.Helper()
	if _, err := h.r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Name: "tier1", Namespace: h.ns}}); err != nil {
		h.t.Fatalf("reconcile: %v", err)
	}
}

func (h *harness) reconcileN(n int) {
	for range n {
		h.reconcile()
	}
}

func (h *harness) set() *sqlv1alpha1.SQLInstanceSet {
	h.t.Helper()
	s := &sqlv1alpha1.SQLInstanceSet{}
	must(h.t, k8sClient.Get(context.Background(), types.NamespacedName{Name: "tier1", Namespace: h.ns}, s))
	return s
}

func (h *harness) updateSpec(fn func(*sqlv1alpha1.ResourceGovernorSpec)) {
	h.t.Helper()
	s := h.set()
	fn(s.Spec.ResourceGovernor)
	must(h.t, k8sClient.Update(context.Background(), s))
}

func (h *harness) member(name string) sqlv1alpha1.ResourceGovernorMemberStatus {
	for _, m := range h.set().Status.ResourceGovernor.Members {
		if m.Name == name {
			return m
		}
	}
	return sqlv1alpha1.ResourceGovernorMemberStatus{}
}

func (h *harness) cond(typ string) *metav1.Condition {
	return apimeta.FindStatusCondition(h.set().Status.Conditions, typ)
}

func touched(f *fakeSQL, host string) bool { return len(f.stmts(host)) > 0 }

// Install one member per reconcile, the member holding no primary first, each verified.
func TestEnvInstallOneMemberAtATime(t *testing.T) {
	h := newHarness(t)
	h.reconcile()
	if !touched(h.fake, ipA) || touched(h.fake, ipB) || touched(h.fake, ipC) {
		t.Fatalf("first reconcile: only a (no primary): a=%d b=%d c=%d", len(h.fake.stmts(ipA)), len(h.fake.stmts(ipB)), len(h.fake.stmts(ipC)))
	}
	if m := h.member("a"); m.State != StateApplied || m.LoginMillis == 0 {
		t.Fatalf("a applied and measured: %+v", m)
	}
	if c := h.cond(CondConsistent); c.Status != metav1.ConditionFalse {
		t.Fatalf("members differ while installing: %+v", c)
	}
	h.reconcileN(3)
	for _, n := range []string{"a", "b", "c"} {
		if m := h.member(n); m.State != StateApplied {
			t.Fatalf("%s: %+v", n, m)
		}
	}
	st := h.set().Status.ResourceGovernor
	fp := st.Members[0].Fingerprint
	for _, m := range st.Members {
		if m.Fingerprint != fp || m.ClassifierVersion != ClassifierVersion() {
			t.Fatalf("every member equal: %+v", st.Members)
		}
	}
	if h.cond(CondConsistent).Status != metav1.ConditionTrue || h.cond(CondReady).Status != metav1.ConditionTrue {
		t.Fatalf("consistent and ready: %+v %+v", h.cond(CondConsistent), h.cond(CondReady))
	}
	b := strings.Join(h.fake.stmts(ipB), "\n")
	for _, want := range []string{"CREATE RESOURCE POOL [rgp_oms_skoolkraft]", "CREATE WORKLOAD GROUP [oms_skoolkraft]", "USING [rgp_oms_skoolkraft]", "CREATE WORKLOAD GROUP [oms_blutub]", "USING [rgp_small]", "CREATE FUNCTION dbo.sqlop_rg_classifier"} {
		if !strings.Contains(b, want) {
			t.Errorf("b lacks %q", want)
		}
	}
	// Labels only: no caps.
	if strings.Contains(b, "CAP_CPU_PERCENT = 50") {
		t.Fatalf("labels only must not cap")
	}
	// Steady state: nothing, no RECONFIGURE.
	n := len(h.fake.all())
	h.reconcileN(3)
	if len(h.fake.all()) != n {
		t.Fatalf("compare before altering: %v", h.fake.all()[n:])
	}
	// Metrics carry pool and group counters per member.
	if c := testutil.CollectAndCount(h.r.Metrics); c == 0 {
		t.Fatalf("metrics expected")
	}
}

// A slow classifier (every new login slow) is rolled back on the first member and never reaches
// a second member; a spec change lets it try again.
func TestEnvSlowClassifierNeverReachesSecondMember(t *testing.T) {
	h := newHarness(t)
	h.fake.set(ipA, func(i *fakeInstance) { i.slow = true })
	h.reconcileN(4)
	m := h.member("a")
	if m.State != StateRolledBack || !strings.Contains(m.Message, "DISABLED on this member through the held session") {
		t.Fatalf("a rolled back expected: %+v", m)
	}
	a := h.fake.stmts(ipA)
	if a[len(a)-1] != DisableSQL {
		t.Fatalf("the last statement on a is DISABLE: %v", a)
	}
	if touched(h.fake, ipB) || touched(h.fake, ipC) {
		t.Fatalf("no second member: b=%v c=%v", h.fake.stmts(ipB), h.fake.stmts(ipC))
	}
	// Nothing was ever applied on all members: the tier is made consistent by keeping Resource
	// Governor off everywhere (b and c were never enabled), and the condition says so per member.
	if c := h.cond(CondRolledBack); c.Status != metav1.ConditionTrue || c.Reason != "DisabledEverywhere" || !strings.Contains(c.Message, "a=") || !strings.Contains(c.Message, "c=") {
		t.Fatalf("RolledBack/DisabledEverywhere naming every member: %+v", c)
	}
	// The cause is fixed and the spec changes: a gets the new configuration (it was our rollback,
	// not a manual DISABLE), then the others.
	h.fake.set(ipA, func(i *fakeInstance) { i.slow = false })
	h.updateSpec(func(s *sqlv1alpha1.ResourceGovernorSpec) { s.Stages.CapCPU = true })
	h.reconcileN(4)
	for _, n := range []string{"a", "b", "c"} {
		if m := h.member(n); m.State != StateApplied || !m.Enabled {
			t.Fatalf("%s after the spec change: %+v", n, m)
		}
	}
}

// Failed logins after the change roll back too; when the held session cannot DISABLE, the
// dedicated admin connection does (remoteDAC), or the message names the manual step.
func TestEnvRollbackThroughDAC(t *testing.T) {
	h := newHarness(t)
	h.updateSpec(func(s *sqlv1alpha1.ResourceGovernorSpec) { s.RemoteDAC = true })
	h.fake.set(ipA, func(i *fakeInstance) { i.loginErr, i.disableFails = true, true })
	h.reconcile()
	if m := h.member("a"); m.State != StateRolledBack || !strings.Contains(m.Message, "dedicated admin connection") {
		t.Fatalf("DAC rollback: %+v", m)
	}
	if !slices.Contains(h.fake.all(), "dac:"+ipA+": "+DisableSQL) {
		t.Fatalf("DISABLE through the DAC expected: %v", h.fake.all())
	}
}

func TestEnvRollbackWithoutDACNamesTheManualStep(t *testing.T) {
	h := newHarness(t)
	h.fake.set(ipA, func(i *fakeInstance) { i.loginErr, i.disableFails = true, true })
	h.reconcile()
	if m := h.member("a"); m.State != StateRolledBack || !strings.Contains(m.Message, "admin:localhost") {
		t.Fatalf("manual DAC step expected: %+v", m)
	}
	for _, l := range h.fake.all() {
		if strings.HasPrefix(l, "dac:") {
			t.Fatalf("no DAC without remoteDAC")
		}
	}
}

// A tenant whose session does not land in its group: rollback on that member.
func TestEnvClassificationCheck(t *testing.T) {
	h := newHarness(t)
	h.fake.set(ipB, func(i *fakeInstance) { i.misclassify = true })
	h.reconcileN(3)
	if m := h.member("b"); m.State != StateRolledBack || !strings.Contains(m.Message, `landed in workload group "default"`) {
		t.Fatalf("classification failure on b: %+v", m)
	}
	if touched(h.fake, ipC) {
		t.Fatalf("c must not be touched after b failed")
	}
}

// A person disables Resource Governor on c: reported, not reverted, and later changes skip c;
// enforceEnabled re-enables it.
func TestEnvManualDisableRespected(t *testing.T) {
	h := newHarness(t)
	h.reconcileN(4)
	h.fake.set(ipC, func(i *fakeInstance) { i.m.Enabled = false })
	n := len(h.fake.stmts(ipC))
	h.reconcileN(2)
	if m := h.member("c"); m.State != StateDisabledByHand {
		t.Fatalf("c disabled by hand: %+v", m)
	}
	if c := h.cond(CondDrift); c.Status != metav1.ConditionTrue {
		t.Fatalf("drift reported: %+v", c)
	}
	h.updateSpec(func(s *sqlv1alpha1.ResourceGovernorSpec) { s.Stages.CapCPU = true })
	h.reconcileN(4)
	if len(h.fake.stmts(ipC)) != n {
		t.Fatalf("nothing on c (a RECONFIGURE would re-enable it): %v", h.fake.stmts(ipC)[n:])
	}
	if !strings.Contains(strings.Join(h.fake.stmts(ipA), "\n"), "CAP_CPU_PERCENT = 50") {
		t.Fatalf("the cap change still reaches a")
	}
	h.updateSpec(func(s *sqlv1alpha1.ResourceGovernorSpec) { s.EnforceEnabled = true })
	h.reconcileN(2)
	if m := h.member("c"); m.State != StateApplied || !m.Enabled {
		t.Fatalf("enforce re-enables c: %+v", m)
	}
}

// A cap change never touches the classifier; a new tenant needs only its workload group.
func TestEnvCapChangeAndNewTenant(t *testing.T) {
	h := newHarness(t)
	h.reconcileN(4)
	n := len(h.fake.all())
	h.updateSpec(func(s *sqlv1alpha1.ResourceGovernorSpec) { s.Stages.CapCPU = true })
	h.reconcileN(4)
	for _, l := range h.fake.all()[n:] {
		if strings.Contains(l, "FUNCTION") || strings.Contains(l, "CLASSIFIER") {
			t.Fatalf("a cap change must not touch the classifier: %s", l)
		}
	}
	n = len(h.fake.all())
	h.tenant("crusters", "OMS_Crusters", "b", "medium")
	h.reconcileN(4)
	for _, l := range h.fake.all()[n:] {
		probe := strings.Contains(l, ProbeDatabase) || strings.Contains(l, "ALTER LOGIN [oms_sqlop_rgprobe")
		if !strings.Contains(l, "CREATE WORKLOAD GROUP [oms_crusters]") && !strings.HasSuffix(l, ReconfigureSQL) && !probe {
			t.Fatalf("a new tenant creates only its group (plus the tenant-path probe): %s", l)
		}
	}
}

// Nothing is changed while a member rollout or a group transition is in progress, nor while a
// member cannot be read.
func TestEnvHeld(t *testing.T) {
	h := newHarness(t)
	s := h.set()
	s.Status.Rollout = &sqlv1alpha1.RolloutStatus{Member: "a", Phase: "Restarting"}
	must(t, k8sClient.Status().Update(context.Background(), s))
	h.reconcile()
	if len(h.fake.all()) != 0 || !strings.Contains(h.cond(CondHeld).Message, "rollout") {
		t.Fatalf("held during a rollout: %v %+v", h.fake.all(), h.cond(CondHeld))
	}
	s = h.set()
	s.Status.Rollout = nil
	must(t, k8sClient.Status().Update(context.Background(), s))
	g := &sqlv1alpha1.SQLDatabaseGroup{}
	must(t, k8sClient.Get(context.Background(), types.NamespacedName{Name: "blutub", Namespace: h.ns}, g))
	g.Status.Transition = &sqlv1alpha1.GroupTransition{Kind: "PlannedMove", Generation: 1}
	must(t, k8sClient.Status().Update(context.Background(), g))
	h.reconcile()
	if len(h.fake.all()) != 0 || !strings.Contains(h.cond(CondHeld).Message, "blutub") {
		t.Fatalf("held during a transition: %+v", h.cond(CondHeld))
	}
	g.Status.Transition = nil
	must(t, k8sClient.Status().Update(context.Background(), g))
	h.fake.set(ipC, func(i *fakeInstance) { i.down = true })
	h.reconcile()
	if len(h.fake.all()) != 0 || !strings.Contains(h.cond(CondHeld).Message, "c cannot be read") {
		t.Fatalf("held while a member is unreadable: %+v", h.cond(CondHeld))
	}
}

// enabled: false disables every member at once and keeps the objects.
func TestEnvSpecDisabled(t *testing.T) {
	h := newHarness(t)
	h.reconcileN(4)
	h.updateSpec(func(s *sqlv1alpha1.ResourceGovernorSpec) { s.Enabled = false })
	h.reconcile()
	for _, ip := range []string{ipA, ipB, ipC} {
		st := h.fake.stmts(ip)
		if st[len(st)-1] != DisableSQL {
			t.Fatalf("DISABLE on %s expected: %v", ip, st)
		}
	}
	n := len(h.fake.all())
	h.reconcileN(2)
	if len(h.fake.all()) != n {
		t.Fatalf("already disabled: nothing more")
	}
	for _, m := range h.set().Status.ResourceGovernor.Members {
		if m.Enabled || m.State != StateApplied {
			t.Fatalf("disabled and applied: %+v", m)
		}
	}
}

// An invalid spec changes nothing anywhere.
func TestEnvInvalidSpecChangesNothing(t *testing.T) {
	h := newHarness(t)
	h.updateSpec(func(s *sqlv1alpha1.ResourceGovernorSpec) { s.Classes[1].Pool = "rgp_missing" })
	h.reconcileN(2)
	if len(h.fake.all()) != 0 || h.cond(CondValid).Status != metav1.ConditionFalse {
		t.Fatalf("invalid spec: %v %+v", h.fake.all(), h.cond(CondValid))
	}
}

// Without spec.resourceGovernor the operator does not touch Resource Governor at all.
func TestEnvNotConfigured(t *testing.T) {
	h := newHarness(t)
	s := h.set()
	s.Spec.ResourceGovernor = nil
	must(t, k8sClient.Update(context.Background(), s))
	h.reconcileN(2)
	if len(h.fake.all()) != 0 || h.set().Status.ResourceGovernor != nil {
		t.Fatalf("nothing at all")
	}
}
