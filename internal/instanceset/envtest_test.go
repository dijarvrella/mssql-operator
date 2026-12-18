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

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
)

var (
	k8sClient client.Client
	// k8sWatchClient is the same API server as a WithWatch client, for the interceptor tests.
	k8sWatchClient client.WithWatch
	testEnv        *envtest.Environment
	nsCounter      atomic.Int32
	restCfg        *rest.Config
)

// TestMain starts an envtest API server when KUBEBUILDER_ASSETS is set (make test does that).
// Without it only the unit tests run; the envtest tests skip.
func TestMain(m *testing.M) {
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		os.Exit(m.Run())
	}
	testEnv = &envtest.Environment{
		CRDDirectoryPaths:     []string{filepath.Join("..", "..", "config", "crd", "bases")},
		ErrorIfCRDPathMissing: true,
	}
	cfg, err := testEnv.Start()
	if err != nil {
		fmt.Fprintln(os.Stderr, "envtest start:", err)
		os.Exit(1)
	}
	scheme := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(scheme)
	_ = sqlv1alpha1.AddToScheme(scheme)
	k8sWatchClient, err = client.NewWithWatch(cfg, client.Options{Scheme: scheme})
	if err != nil {
		fmt.Fprintln(os.Stderr, "client:", err)
		os.Exit(1)
	}
	k8sClient = k8sWatchClient
	restCfg = cfg
	code := m.Run()
	_ = testEnv.Stop()
	os.Exit(code)
}

func needEnv(t *testing.T) {
	t.Helper()
	if k8sClient == nil {
		t.Skip("KUBEBUILDER_ASSETS not set; run via make test")
	}
}

type harness struct {
	t   *testing.T
	ns  string
	sql *fakeSQL
	r   *Reconciler
	set *sqlv1alpha1.SQLInstanceSet
	now time.Time
}

func newHarness(t *testing.T) *harness {
	needEnv(t)
	ctx := context.Background()
	ns := fmt.Sprintf("sqlop-test-%d", nsCounter.Add(1))
	if err := k8sClient.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}); err != nil {
		t.Fatal(err)
	}
	for name, data := range map[string]map[string][]byte{
		"sqlop-tier1-sa": {"password": []byte("Sa-Passw0rd")},
		"sql-backup-s3":  {"AWS_ACCESS_KEY_ID": []byte("AK"), "AWS_SECRET_ACCESS_KEY": []byte("SK")},
	} {
		if err := k8sClient.Create(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns}, Data: data}); err != nil {
			t.Fatal(err)
		}
	}
	h := &harness{t: t, ns: ns, sql: newFakeSQL(), now: time.Date(2026, 11, 18, 3, 0, 0, 0, time.UTC)}
	h.r = &Reconciler{
		Client: k8sClient, Scheme: k8sClient.Scheme(), SQL: h.sql, Coordinator: RefuseWithPrimaries{},
		Resolver:          fakeResolver{"s3.us-east-va.io.cloud.ovh.us": {"51.81.92.24"}},
		OperatorNamespace: "sqlop-system", Now: func() time.Time { return h.now },
	}
	h.set = newTestSet(ns)
	if err := k8sClient.Create(ctx, h.set); err != nil {
		t.Fatal(err)
	}
	return h
}

func (h *harness) reconcile() ctrl.Result {
	h.t.Helper()
	res, err := h.r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Name: "tier1", Namespace: h.ns}})
	if err != nil {
		h.t.Fatalf("reconcile: %v", err)
	}
	return res
}

func (h *harness) get(name string, obj client.Object) error {
	return k8sClient.Get(context.Background(), types.NamespacedName{Name: name, Namespace: h.ns}, obj)
}

func (h *harness) fresh() *sqlv1alpha1.SQLInstanceSet {
	h.t.Helper()
	s := &sqlv1alpha1.SQLInstanceSet{}
	if err := h.get("tier1", s); err != nil {
		h.t.Fatal(err)
	}
	return s
}

// childObjects lists every object the controller is expected to create.
func (h *harness) childObjects() map[string]client.Object {
	objs := map[string]client.Object{
		"svc/sqlop-tier1-hadr":      &corev1.Service{},
		"cm/sqlop-tier1-mssql-conf": &corev1.ConfigMap{},
		"secret/sqlop-tier1-dmk":    &corev1.Secret{},
		"pdb/sqlop-tier1":           &policyv1.PodDisruptionBudget{},
		"np/sqlop-tier1-ingress":    &networkingv1.NetworkPolicy{},
		"np/sqlop-tier1-egress":     &networkingv1.NetworkPolicy{},
		"sts/sqlop-tier1-a":         &appsv1.StatefulSet{},
		"sts/sqlop-tier1-b":         &appsv1.StatefulSet{},
		"sts/sqlop-tier1-c":         &appsv1.StatefulSet{},
	}
	for key, obj := range objs {
		_, name, _ := strings.Cut(key, "/")
		if err := h.get(name, obj); err != nil {
			h.t.Fatalf("%s: %v", key, err)
		}
	}
	return objs
}

// makePod creates a member pod as the StatefulSet controller would (envtest runs no controllers),
// marks it Ready with an IP and the given revision label.
func (h *harness) makePod(member, ip, revision string) {
	h.t.Helper()
	ctx := context.Background()
	labels := MemberLabels(h.set, member)
	labels[appsv1.ControllerRevisionHashLabelKey] = revision
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: PodName(h.set, member), Namespace: h.ns, Labels: labels},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: ContainerName, Image: testDigest}}},
	}
	if err := k8sClient.Create(ctx, pod); err != nil {
		h.t.Fatal(err)
	}
	pod.Status = corev1.PodStatus{
		PodIP:      ip,
		PodIPs:     []corev1.PodIP{{IP: ip}},
		Phase:      corev1.PodRunning,
		Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
	}
	if err := k8sClient.Status().Update(ctx, pod); err != nil {
		h.t.Fatal(err)
	}
}

func (h *harness) setUpdateRevision(member, rev string) {
	h.t.Helper()
	sts := &appsv1.StatefulSet{}
	if err := h.get(StatefulSetName(h.set, member), sts); err != nil {
		h.t.Fatal(err)
	}
	sts.Status.UpdateRevision = rev
	sts.Status.CurrentRevision = rev
	sts.Status.Replicas = 1
	sts.Status.ObservedGeneration = sts.Generation
	if err := k8sClient.Status().Update(context.Background(), sts); err != nil {
		h.t.Fatal(err)
	}
}

func TestEnvCreatesThreePinnedMembersWithoutOwnerReferences(t *testing.T) {
	h := newHarness(t)
	h.reconcile()
	objs := h.childObjects()
	for key, obj := range objs {
		if len(obj.GetOwnerReferences()) != 0 {
			t.Fatalf("%s has owner references %v", key, obj.GetOwnerReferences())
		}
		if obj.GetLabels()[LabelInstanceSet] != testSetName {
			t.Fatalf("%s lacks the instance-set label", key)
		}
	}
	for _, m := range []string{"a", "b", "c"} {
		sts := objs["sts/sqlop-tier1-"+m].(*appsv1.StatefulSet)
		if sts.Spec.Template.Spec.NodeSelector["sqlop.digitaldisruptors.tech/member"] != m {
			t.Fatalf("member %s not pinned", m)
		}
		if sts.Spec.UpdateStrategy.Type != appsv1.OnDeleteStatefulSetStrategyType {
			t.Fatalf("member %s strategy %s", m, sts.Spec.UpdateStrategy.Type)
		}
	}
	set := h.fresh()
	if !controllerHasFinalizer(set) {
		t.Fatalf("finalizer missing")
	}
	if set.Spec.Edition != sqlv1alpha1.EditionEnterpriseCore {
		t.Fatalf("CRD default edition must be EnterpriseCore, got %q", set.Spec.Edition)
	}
	if c := apimeta.FindStatusCondition(set.Status.Conditions, CondNetworkPolicyApplied); c == nil || c.Status != metav1.ConditionTrue {
		t.Fatalf("network policy condition %+v", c)
	}
	if len(set.Status.BackupAddresses) != 1 || set.Status.BackupAddresses[0].Address != "51.81.92.24" {
		t.Fatalf("backup addresses %+v", set.Status.BackupAddresses)
	}
	if set.Status.Phase != PhaseSetPending {
		t.Fatalf("no pods yet: phase %s", set.Status.Phase)
	}
}

func controllerHasFinalizer(s *sqlv1alpha1.SQLInstanceSet) bool {
	return slices.Contains(s.Finalizers, Finalizer)
}

func TestEnvIdempotent(t *testing.T) {
	h := newHarness(t)
	h.reconcile()
	before := map[string]string{}
	for k, o := range h.childObjects() {
		before[k] = o.GetResourceVersion()
	}
	h.reconcile()
	h.reconcile()
	for k, o := range h.childObjects() {
		if o.GetResourceVersion() != before[k] {
			t.Fatalf("%s was rewritten by a no-op reconcile (%s -> %s)", k, before[k], o.GetResourceVersion())
		}
	}
}

func TestEnvDeletingTheSetNeverDeletesChildren(t *testing.T) {
	h := newHarness(t)
	h.reconcile()
	ctx := context.Background()
	// A PVC as the StatefulSet controller would create it.
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: PVCName(h.set, "a"), Namespace: h.ns, Labels: MemberLabels(h.set, "a")},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			Resources:   corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: h.set.Spec.Storage.Size}},
		},
	}
	if err := k8sClient.Create(ctx, pvc); err != nil {
		t.Fatal(err)
	}
	h.makePod("a", "10.2.0.11", "")

	if err := k8sClient.Delete(ctx, h.fresh()); err != nil {
		t.Fatal(err)
	}
	h.reconcile()
	set := h.fresh()
	if set.DeletionTimestamp.IsZero() {
		t.Fatalf("deletion timestamp expected")
	}
	if c := apimeta.FindStatusCondition(set.Status.Conditions, CondDeletionBlocked); c == nil || c.Status != metav1.ConditionTrue {
		t.Fatalf("deletion must be blocked without confirmation: %+v", c)
	}
	set.Annotations = map[string]string{AnnotationConfirmDelete: "tier1"}
	if err := k8sClient.Update(ctx, set); err != nil {
		t.Fatal(err)
	}
	h.reconcile()
	if err := h.get("tier1", &sqlv1alpha1.SQLInstanceSet{}); !apierrors.IsNotFound(err) {
		t.Fatalf("set should be gone after confirmation, got %v", err)
	}
	// Everything else is still there and owned by nobody, so no garbage collector can remove it.
	for k, o := range h.childObjects() {
		if len(o.GetOwnerReferences()) != 0 {
			t.Fatalf("%s has owner references", k)
		}
	}
	for name, obj := range map[string]client.Object{pvc.Name: &corev1.PersistentVolumeClaim{}, PodName(h.set, "a"): &corev1.Pod{}} {
		if err := h.get(name, obj); err != nil {
			t.Fatalf("%s must survive deletion of the set: %v", name, err)
		}
		if len(obj.GetOwnerReferences()) != 0 {
			t.Fatalf("%s has owner references", name)
		}
	}
}

func TestEnvSchemaValidation(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()

	set := h.fresh()
	set.Spec.Edition = sqlv1alpha1.EditionStandard
	if err := k8sClient.Update(ctx, set); err == nil || !strings.Contains(err.Error(), "edition is immutable") {
		t.Fatalf("edition switch must be refused: %v", err)
	}
	// SQLOP-19: 2..16 members and spec.placement are accepted by the schema; a rename or a removal is
	// stored and refused by the controller (TestEnvRenameKeepsProbing, TestEnvDrainAndRemove).

	bad := map[string]func(s *sqlv1alpha1.SQLInstanceSet){
		"image by tag":      func(s *sqlv1alpha1.SQLInstanceSet) { s.Spec.Image = "ghcr.io/x/y:latest" },
		"eula":              func(s *sqlv1alpha1.SQLInstanceSet) { s.Spec.AcceptEULA = false },
		"max server memory": func(s *sqlv1alpha1.SQLInstanceSet) { s.Spec.Memory.MaxServerMemoryMB = 1023 },
		"one member":        func(s *sqlv1alpha1.SQLInstanceSet) { s.Spec.Members = s.Spec.Members[:1] },
		"seventeen members": func(s *sqlv1alpha1.SQLInstanceSet) { withMembers(s, 17) },
		"duplicate members": func(s *sqlv1alpha1.SQLInstanceSet) { s.Spec.Members[1].Name = "a" },
		"unknown edition":   func(s *sqlv1alpha1.SQLInstanceSet) { s.Spec.Edition = "Developer" },
		"empty pool selector": func(s *sqlv1alpha1.SQLInstanceSet) {
			s.Spec.Placement = &sqlv1alpha1.InstanceSetPlacement{NodeSelector: map[string]string{}}
		},
		"unknown spread": func(s *sqlv1alpha1.SQLInstanceSet) {
			s.Spec.Placement = poolPlacement()
			s.Spec.Placement.Spread = "Sideways"
		},
		"five concurrent moves": func(s *sqlv1alpha1.SQLInstanceSet) {
			s.Spec.Rebalance = &sqlv1alpha1.RebalanceSpec{MaxConcurrentMoves: 5}
		},
		"maxMembers above 16": func(s *sqlv1alpha1.SQLInstanceSet) { s.Spec.ScaleOut = &sqlv1alpha1.ScaleOutSpec{MaxMembers: 17} },
		"maxMembers below the member count": func(s *sqlv1alpha1.SQLInstanceSet) {
			s.Spec.ScaleOut = &sqlv1alpha1.ScaleOutSpec{MaxMembers: 2}
		},
		"reclaim Delete": func(s *sqlv1alpha1.SQLInstanceSet) {
			s.Spec.Storage.ReclaimPolicy = corev1.PersistentVolumeReclaimDelete
		},
		"memory limit below 2048": func(s *sqlv1alpha1.SQLInstanceSet) {
			s.Spec.Memory = sqlv1alpha1.InstanceMemorySpec{MemoryLimitMB: 2047, MaxServerMemoryMB: 1024}
		},
		"member max server memory": func(s *sqlv1alpha1.SQLInstanceSet) {
			s.Spec.Members[1].Memory = &sqlv1alpha1.InstanceMemorySpec{MemoryLimitMB: 4608, MaxServerMemoryMB: 1023}
		},
		"member memory limit below 2048": func(s *sqlv1alpha1.SQLInstanceSet) {
			s.Spec.Members[1].Memory = &sqlv1alpha1.InstanceMemorySpec{MemoryLimitMB: 2000, MaxServerMemoryMB: 1024}
		},
	}
	for name, mutate := range bad {
		s := newTestSet(h.ns)
		s.Name = "bad-" + strings.ReplaceAll(name, " ", "-")
		mutate(s)
		if err := k8sClient.Create(ctx, s); err == nil {
			t.Errorf("%s: create should have been refused", name)
		}
	}

	// SQLOP-19: the schema accepts 2..16 members, a pool placement and the planner's settings.
	for name, mutate := range map[string]func(s *sqlv1alpha1.SQLInstanceSet){
		"two-members":     func(s *sqlv1alpha1.SQLInstanceSet) { s.Spec.Members = s.Spec.Members[:2] },
		"sixteen-members": func(s *sqlv1alpha1.SQLInstanceSet) { withMembers(s, 16) },
		"pool-placement": func(s *sqlv1alpha1.SQLInstanceSet) {
			s.Spec.Placement = poolPlacement()
			s.Spec.Placement.Spread = sqlv1alpha1.SpreadPreferred
			for i := range s.Spec.Members {
				s.Spec.Members[i].NodeSelector = nil
			}
		},
		"rebalance": func(s *sqlv1alpha1.SQLInstanceSet) {
			s.Spec.Rebalance = &sqlv1alpha1.RebalanceSpec{Enabled: true, MaxConcurrentMoves: 4}
			s.Spec.ScaleOut = &sqlv1alpha1.ScaleOutSpec{MaxMembers: 5}
		},
	} {
		s := newTestSet(h.ns)
		s.Name = "scale-" + name
		mutate(s)
		if err := k8sClient.Create(ctx, s); err != nil {
			t.Errorf("%s: the schema must accept it: %v", name, err)
		}
	}

	// SQLOP-18 (OQ-08): the schema takes the user's sizing as given; maxServerMemoryMB above
	// memoryLimitMB is accepted (SQL Server caps it), set-wide and per member.
	for name, mutate := range map[string]func(s *sqlv1alpha1.SQLInstanceSet){
		"max-above-limit": func(s *sqlv1alpha1.SQLInstanceSet) {
			s.Spec.Memory.MaxServerMemoryMB = 237569
		},
		"member-max-above-limit": func(s *sqlv1alpha1.SQLInstanceSet) {
			s.Spec.Members[1].Memory = &sqlv1alpha1.InstanceMemorySpec{MemoryLimitMB: 4608, MaxServerMemoryMB: 4609}
		},
	} {
		s := newTestSet(h.ns)
		s.Name = "given-" + name
		mutate(s)
		if err := k8sClient.Create(ctx, s); err != nil {
			t.Errorf("%s: the schema must accept it: %v", name, err)
		}
	}

	// A Standard set is accepted at creation (edition is only immutable afterwards).
	std := newTestSet(h.ns)
	std.Name = "standard"
	std.Spec.Edition = sqlv1alpha1.EditionStandardDeveloper
	if err := k8sClient.Create(ctx, std); err != nil {
		t.Fatalf("standard set: %v", err)
	}
}

func TestEnvInvalidSpecChangesNothing(t *testing.T) {
	h := newHarness(t)
	set := h.fresh()
	set.Spec.Resources.Requests[corev1.ResourceCPU] = resource.MustParse("40") // above the 31 limit
	if err := k8sClient.Update(context.Background(), set); err != nil {
		t.Fatal(err)
	}
	h.reconcile()
	if err := h.get("sqlop-tier1-a", &appsv1.StatefulSet{}); !apierrors.IsNotFound(err) {
		t.Fatalf("an invalid set must not create children: %v", err)
	}
	set = h.fresh()
	if c := apimeta.FindStatusCondition(set.Status.Conditions, CondValid); c == nil || c.Status != metav1.ConditionFalse {
		t.Fatalf("Valid=False expected: %+v", c)
	}
}

func (h *harness) startAllMembers() {
	const revision = "rev1"
	h.reconcile()
	for i, m := range []string{"a", "b", "c"} {
		h.setUpdateRevision(m, revision)
		h.makePod(m, fmt.Sprintf("10.2.0.%d", 11+i), revision)
	}
	// Two passes: the first stores each member's certificate, the second installs the peers.
	h.reconcile()
	h.reconcile()
}

func TestEnvConfiguresMembersAndExchangesCertificates(t *testing.T) {
	h := newHarness(t)
	h.startAllMembers()
	set := h.fresh()
	if set.Status.Phase != PhaseSetReady {
		t.Fatalf("phase %s: %+v", set.Status.Phase, set.Status.Members)
	}
	for _, ms := range set.Status.Members {
		if !ms.Configured || !ms.Reachable || !ms.Ready || !ms.UpToDate || ms.EndpointCertificateThumbprint == "" {
			t.Fatalf("member %+v", ms)
		}
	}
	certs := &corev1.ConfigMap{}
	if err := h.get(CertConfigMapName(h.set), certs); err != nil || len(certs.BinaryData) != 3 {
		t.Fatalf("certificate configmap: %v %d", err, len(certs.BinaryData))
	}
	if len(certs.OwnerReferences) != 0 {
		t.Fatalf("certificate configmap has owner references")
	}
	a := h.sql.all("10.2.0.11")
	for _, want := range []string{"sqlop_peer_b_login", "sqlop_peer_c_login", "N'max server memory (MB)', 221184",
		"N'max degree of parallelism', 2", "CREATE CREDENTIAL [s3://s3.us-east-va.io.cloud.ovh.us/squiderp-oms-attachments]"} {
		if !strings.Contains(a, want) {
			t.Fatalf("member a configuration lacks %q", want)
		}
	}
	if strings.Contains(a, "sqlop_peer_a_login") {
		t.Fatalf("a member must not trust itself as a peer")
	}

	// Steady state: no reconfiguration until the pod, the generation or the age changes.
	n := len(h.sql.batches["10.2.0.11"])
	h.reconcile()
	if len(h.sql.batches["10.2.0.11"]) != n {
		t.Fatalf("configuration re-applied without cause")
	}
	h.now = h.now.Add(11 * time.Minute)
	h.reconcile()
	if len(h.sql.batches["10.2.0.11"]) == n {
		t.Fatalf("configuration must be re-applied after %s to repair drift", reconfigureEvery)
	}

	// An unreachable member makes the set Degraded.
	h.sql.down["10.2.0.12"] = true
	h.reconcile()
	if s := h.fresh(); s.Status.Phase != PhaseSetDegraded {
		t.Fatalf("phase %s", s.Status.Phase)
	}
}

// countingRecorder counts events by reason.
type countingRecorder struct{ reasons map[string]int }

func (c *countingRecorder) Eventf(_ runtime.Object, _ runtime.Object, _, reason, _, _ string, _ ...any) {
	c.reasons[reason]++
}

func TestEnvRolloutRefusesMemberHoldingPrimaryThenRestarts(t *testing.T) {
	h := newHarness(t)
	rec := &countingRecorder{reasons: map[string]int{}}
	h.r.Recorder = rec
	h.startAllMembers()
	// New revision: member b is outdated and holds 2 primaries; a and c are up to date.
	for _, m := range []string{"a", "c"} {
		h.setUpdateRevision(m, "rev1")
	}
	h.setUpdateRevision("b", "rev2")
	h.sql.primaries["10.2.0.12"] = 2
	podB := &corev1.Pod{}
	if err := h.get(PodName(h.set, "b"), podB); err != nil {
		t.Fatal(err)
	}

	for range 3 {
		h.reconcile()
	}
	set := h.fresh()
	if set.Status.Rollout == nil || set.Status.Rollout.Member != "b" || set.Status.Rollout.Phase != PhasePreparing {
		t.Fatalf("rollout status %+v", set.Status.Rollout)
	}
	if !strings.Contains(set.Status.Rollout.Message, "holds 2 primary") {
		t.Fatalf("refusal reason %q", set.Status.Rollout.Message)
	}
	for range 5 {
		h.reconcile()
	}
	if rec.reasons["RestartRefused"] != 1 {
		t.Fatalf("RestartRefused must be emitted once per reason, got %d", rec.reasons["RestartRefused"])
	}
	if err := h.get(PodName(h.set, "b"), &corev1.Pod{}); err != nil {
		t.Fatalf("pod b must not be deleted while it holds a primary: %v", err)
	}

	// Primaries gone: the pod is deleted (UID precondition) and the rollout waits for the new pod.
	h.sql.primaries["10.2.0.12"] = 0
	h.reconcile()
	if err := h.get(PodName(h.set, "b"), &corev1.Pod{}); !apierrors.IsNotFound(err) {
		t.Fatalf("pod b should be deleted now: %v", err)
	}
	if s := h.fresh(); s.Status.Rollout == nil || s.Status.Rollout.Phase != PhaseRestarting {
		t.Fatalf("rollout %+v", s.Status.Rollout)
	}
	// Other members are untouched.
	for _, m := range []string{"a", "c"} {
		if err := h.get(PodName(h.set, m), &corev1.Pod{}); err != nil {
			t.Fatalf("member %s pod must stay: %v", m, err)
		}
	}
	// The StatefulSet controller would recreate the pod at rev2; simulate it.
	h.makePod("b", "10.2.0.22", "rev2")
	for range 4 {
		h.reconcile()
	}
	set = h.fresh()
	if set.Status.Rollout != nil {
		t.Fatalf("rollout should be finished: %+v", set.Status.Rollout)
	}
	if rec.reasons["MemberRestart"] != 1 {
		t.Fatalf("MemberRestart must be emitted once, got %d", rec.reasons["MemberRestart"])
	}
	if set.Status.Phase != PhaseSetReady {
		t.Fatalf("phase %s: %+v", set.Status.Phase, set.Status.Members)
	}
}

func TestEnvRolloutHealthGate(t *testing.T) {
	h := newHarness(t)
	h.startAllMembers()
	h.setUpdateRevision("a", "rev2")
	h.sql.down["10.2.0.13"] = true // member c unreachable
	for range 3 {
		h.reconcile()
	}
	set := h.fresh()
	if set.Status.Rollout != nil {
		t.Fatalf("no member may be restarted while another is unhealthy: %+v", set.Status.Rollout)
	}
	c := apimeta.FindStatusCondition(set.Status.Conditions, CondRolloutInProgress)
	if c == nil || !strings.Contains(c.Message, "health gate") {
		t.Fatalf("health gate condition %+v", c)
	}
	if err := h.get(PodName(h.set, "a"), &corev1.Pod{}); err != nil {
		t.Fatalf("pod a must stay: %v", err)
	}
}

func TestEnvTemplateChangeUpdatesStatefulSetWithoutRestart(t *testing.T) {
	h := newHarness(t)
	h.startAllMembers()
	set := h.fresh()
	set.Spec.Image = strings.Replace(testDigest, "c154", "d154", 1)
	if err := k8sClient.Update(context.Background(), set); err != nil {
		t.Fatal(err)
	}
	h.reconcile()
	for _, m := range []string{"a", "b", "c"} {
		sts := &appsv1.StatefulSet{}
		if err := h.get(StatefulSetName(h.set, m), sts); err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(sts.Spec.Template.Spec.Containers[0].Image, "d154") {
			t.Fatalf("member %s template not updated", m)
		}
		if err := h.get(PodName(h.set, m), &corev1.Pod{}); err != nil {
			t.Fatalf("a template change alone must not delete pod %s: %v", m, err)
		}
	}
}

func TestEnvNetworkPolicyFollowsSpec(t *testing.T) {
	h := newHarness(t)
	h.reconcile()
	set := h.fresh()
	set.Spec.Network.Clients = append(set.Spec.Network.Clients, sqlv1alpha1.NetworkClient{
		Name: "ecp", NamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"kubernetes.io/metadata.name": "ecp"}},
	})
	if err := k8sClient.Update(context.Background(), set); err != nil {
		t.Fatal(err)
	}
	h.reconcile()
	np := &networkingv1.NetworkPolicy{}
	if err := h.get(IngressPolicyName(h.set), np); err != nil {
		t.Fatal(err)
	}
	if got := len(np.Spec.Ingress[0].From); got != 5 {
		t.Fatalf("expected 5 peers on 1433 after adding ecp, got %d", got)
	}
}

func (h *harness) childVersions() map[string]string {
	out := map[string]string{}
	for k, o := range h.childObjects() {
		out[k] = o.GetResourceVersion()
	}
	cm := &corev1.ConfigMap{}
	if err := h.get(CertConfigMapName(h.set), cm); err == nil {
		out["cm/certs"] = cm.ResourceVersion
	}
	for _, m := range []string{"a", "b", "c"} {
		p := &corev1.Pod{}
		if err := h.get(PodName(h.set, m), p); err == nil {
			out["pod/"+m] = p.ResourceVersion
		}
	}
	return out
}

func TestEnvIdempotentWithPods(t *testing.T) {
	h := newHarness(t)
	h.startAllMembers()
	h.reconcile()
	before := h.childVersions()
	batches := map[string]int{}
	for _, ip := range []string{"10.2.0.11", "10.2.0.12", "10.2.0.13"} {
		batches[ip] = h.sql.count(ip)
	}
	statusBefore := h.fresh().ResourceVersion
	for range 3 {
		h.reconcile()
	}
	after := h.childVersions()
	for k, v := range before {
		if after[k] != v {
			t.Fatalf("%s rewritten by a no-op reconcile (%s -> %s)", k, v, after[k])
		}
	}
	for ip, n := range batches {
		if h.sql.count(ip) != n {
			t.Fatalf("SQL statements sent to %s in steady state:\n%s", ip, h.sql.all(ip))
		}
	}
	if h.fresh().ResourceVersion != statusBefore {
		t.Fatalf("the set's status was rewritten by a no-op reconcile")
	}
}

// Adapted from the review (F2): a pod replaced out of band while Preparing must not be deleted.
func TestEnvPreparingDoesNotDeleteReplacedPod(t *testing.T) {
	h := newHarness(t)
	h.startAllMembers()
	h.setUpdateRevision("b", "rev2")
	h.sql.primaries["10.2.0.12"] = 2
	for range 3 {
		h.reconcile()
	}
	if s := h.fresh(); s.Status.Rollout == nil || s.Status.Rollout.Phase != PhasePreparing {
		t.Fatalf("expected Preparing: %+v", s.Status.Rollout)
	}
	old := &corev1.Pod{}
	_ = h.get(PodName(h.set, "b"), old)
	if err := k8sClient.Delete(context.Background(), old); err != nil {
		t.Fatal(err)
	}
	h.makePod("b", "10.2.0.22", "rev2") // replaced out of band, already at rev2, no primaries
	for range 4 {
		h.reconcile()
	}
	p := &corev1.Pod{}
	if err := h.get(PodName(h.set, "b"), p); err != nil {
		t.Fatalf("the up-to-date replacement pod was deleted by the rollout: %v", err)
	}
	if p.UID == old.UID {
		t.Fatalf("unexpected pod")
	}
	if s := h.fresh(); s.Status.Rollout != nil {
		t.Fatalf("the stale step must be aborted: %+v", s.Status.Rollout)
	}
}

// Adapted from the review (F3): a terminating member (still Ready, still answering) fails the gate.
func TestEnvTerminatingPodFailsHealthGate(t *testing.T) {
	h := newHarness(t)
	h.startAllMembers()
	ctx := context.Background()
	pc := &corev1.Pod{}
	_ = h.get(PodName(h.set, "c"), pc)
	pc.Finalizers = []string{"review/hold"}
	if err := k8sClient.Update(ctx, pc); err != nil {
		t.Fatal(err)
	}
	if err := k8sClient.Delete(ctx, pc); err != nil {
		t.Fatal(err)
	}
	h.setUpdateRevision("a", "rev2")
	for range 4 {
		h.reconcile()
	}
	if err := h.get(PodName(h.set, "a"), &corev1.Pod{}); err != nil {
		t.Fatalf("pod a was deleted while pod c was terminating: two members down: %v", err)
	}
	if s := h.fresh(); s.Status.Rollout != nil {
		t.Fatalf("no rollout may start: %+v", s.Status.Rollout)
	}
	pc = &corev1.Pod{}
	_ = h.get(PodName(h.set, "c"), pc)
	pc.Finalizers = nil
	_ = k8sClient.Update(ctx, pc)
}

// The rollout records Phase=Restarting with the pod UID before it deletes the pod; if that write
// fails, the pod is not deleted.
func TestEnvRestartIsPersistedBeforeDelete(t *testing.T) {
	h := newHarness(t)
	h.startAllMembers()
	h.setUpdateRevision("b", "rev2")
	var order []string
	failStatus := true
	h.r.Client = interceptor.NewClient(k8sWatchClient, interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, c client.Client, sub string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			if s, ok := obj.(*sqlv1alpha1.SQLInstanceSet); ok && s.Status.Rollout != nil && s.Status.Rollout.Phase == PhaseRestarting {
				if failStatus {
					return apierrors.NewConflict(sqlv1alpha1.GroupVersion.WithResource("sqlinstancesets").GroupResource(), s.Name, errors.New("injected"))
				}
				order = append(order, "status:Restarting")
			}
			return c.SubResource(sub).Patch(ctx, obj, patch, opts...)
		},
		Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			if _, ok := obj.(*corev1.Pod); ok {
				order = append(order, "delete:"+obj.GetName())
			}
			return c.Delete(ctx, obj, opts...)
		},
	})
	// Start -> Preparing; then Prepare with a failing status write: no delete may happen.
	ctx := context.Background()
	for range 3 {
		_, _ = h.r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "tier1", Namespace: h.ns}})
	}
	if len(order) != 0 {
		t.Fatalf("nothing may be deleted when Restarting cannot be recorded: %v", order)
	}
	if err := h.get(PodName(h.set, "b"), &corev1.Pod{}); err != nil {
		t.Fatalf("pod b must still exist: %v", err)
	}
	failStatus = false
	for range 2 {
		_, _ = h.r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "tier1", Namespace: h.ns}})
	}
	if len(order) < 2 || order[0] != "status:Restarting" || order[1] != "delete:"+PodName(h.set, "b") {
		t.Fatalf("Restarting must be recorded before the delete: %v", order)
	}
	s := h.fresh()
	if s.Status.Rollout == nil || s.Status.Rollout.Phase != PhaseRestarting || s.Status.Rollout.PodUID == "" {
		t.Fatalf("stored rollout %+v", s.Status.Rollout)
	}
	// Deleted exactly once, even across further reconciles while the new pod is missing.
	for range 3 {
		_, _ = h.r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "tier1", Namespace: h.ns}})
	}
	deletes := 0
	for _, o := range order {
		if strings.HasPrefix(o, "delete:") {
			deletes++
		}
	}
	if deletes != 1 {
		t.Fatalf("pod deleted %d times: %v", deletes, order)
	}
}

func TestEnvRevisionChangeDuringRestartReplans(t *testing.T) {
	h := newHarness(t)
	h.startAllMembers()
	h.setUpdateRevision("b", "rev2")
	for range 3 {
		h.reconcile()
	}
	if s := h.fresh(); s.Status.Rollout == nil || s.Status.Rollout.Phase != PhaseRestarting {
		t.Fatalf("expected Restarting: %+v", s.Status.Rollout)
	}
	// The StatefulSet controller recreates the pod at rev2, but the spec moved on to rev3 meanwhile.
	h.makePod("b", "10.2.0.22", "rev2")
	h.setUpdateRevision("b", "rev3")
	for range 2 {
		h.reconcile()
	}
	s := h.fresh()
	p := &corev1.Pod{}
	if err := h.get(PodName(h.set, "b"), p); err != nil {
		t.Fatal(err)
	}
	if s.Status.Rollout == nil || s.Status.Rollout.Phase != PhasePreparing || s.Status.Rollout.PodUID != string(p.UID) {
		t.Fatalf("expected a fresh plan (Preparing) for the rev2 pod %s, got %+v", p.UID, s.Status.Rollout)
	}
}

func TestEnvCertificateChangePropagatesImmediately(t *testing.T) {
	h := newHarness(t)
	h.startAllMembers()
	ctx := context.Background()
	// Member c (configured last in a pass) is rebuilt from an empty volume: new pod, new certificate.
	// a and b were configured earlier in the same pass and still trust c's old certificate.
	pc := &corev1.Pod{}
	_ = h.get(PodName(h.set, "c"), pc)
	if err := k8sClient.Delete(ctx, pc); err != nil {
		t.Fatal(err)
	}
	h.sql.certGen["10.2.0.33"] = 7
	h.makePod("c", "10.2.0.33", "rev1")
	res := h.reconcile()
	s := h.fresh()
	if s.Status.Phase == PhaseSetReady {
		t.Fatalf("set must not be Ready while peers trust a stale certificate: %+v", s.Status.Members)
	}
	if res.RequeueAfter > 2*time.Second {
		t.Fatalf("expected an immediate requeue, got %s", res.RequeueAfter)
	}
	h.reconcile()
	if s = h.fresh(); s.Status.Phase != PhaseSetReady {
		t.Fatalf("peers should have the new certificate now: %+v", s.Status.Members)
	}
	newDER := fmt.Sprintf("%X", []byte("der:10.2.0.33:sqlop_ep_c:7"))
	for _, ip := range []string{"10.2.0.11", "10.2.0.12"} {
		if !strings.Contains(h.sql.all(ip), newDER) {
			t.Fatalf("peer %s did not receive member c's new certificate", ip)
		}
	}

	// Member a (configured first) is rebuilt: b and c pick the new certificate up in the same pass.
	pa := &corev1.Pod{}
	_ = h.get(PodName(h.set, "a"), pa)
	if err := k8sClient.Delete(ctx, pa); err != nil {
		t.Fatal(err)
	}
	h.sql.certGen["10.2.0.31"] = 3
	h.makePod("a", "10.2.0.31", "rev1")
	h.reconcile()
	newDER = fmt.Sprintf("%X", []byte("der:10.2.0.31:sqlop_ep_a:3"))
	for _, ip := range []string{"10.2.0.12", "10.2.0.33"} {
		if !strings.Contains(h.sql.all(ip), newDER) {
			t.Fatalf("peer %s did not receive member a's new certificate in the same pass", ip)
		}
	}
	if s = h.fresh(); s.Status.Phase != PhaseSetReady {
		t.Fatalf("phase %s", s.Status.Phase)
	}
}

func TestEnvMissingBackupSecretIsItsOwnCondition(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	if err := k8sClient.Delete(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "sql-backup-s3", Namespace: h.ns}}); err != nil {
		t.Fatal(err)
	}
	h.startAllMembers()
	s := h.fresh()
	for _, ms := range s.Status.Members {
		if !ms.Reachable || !ms.Configured {
			t.Fatalf("a missing credential Secret must not make members unreachable: %+v", ms)
		}
	}
	c := apimeta.FindStatusCondition(s.Status.Conditions, CondBackupCredential)
	if c == nil || c.Status != metav1.ConditionFalse || c.Reason != "SecretMissing" {
		t.Fatalf("backup credential condition %+v", c)
	}
}

func TestEnvNetworkDisabledRemovesOnlyOwnPolicies(t *testing.T) {
	h := newHarness(t)
	h.reconcile()
	ctx := context.Background()
	// A same-named policy in another set's namespace is not ours; here: relabel nothing, but add an
	// unrelated policy that must survive.
	foreign := &networkingv1.NetworkPolicy{ObjectMeta: metav1.ObjectMeta{Name: "someone-elses", Namespace: h.ns},
		Spec: networkingv1.NetworkPolicySpec{PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress}}}
	if err := k8sClient.Create(ctx, foreign); err != nil {
		t.Fatal(err)
	}
	set := h.fresh()
	set.Spec.Network.Disabled = true
	if err := k8sClient.Update(ctx, set); err != nil {
		t.Fatal(err)
	}
	h.reconcile()
	for _, n := range []string{IngressPolicyName(h.set), EgressPolicyName(h.set)} {
		if err := h.get(n, &networkingv1.NetworkPolicy{}); !apierrors.IsNotFound(err) {
			t.Fatalf("%s must be removed when network.disabled is true: %v", n, err)
		}
	}
	if err := h.get("someone-elses", &networkingv1.NetworkPolicy{}); err != nil {
		t.Fatalf("an unrelated policy must not be touched: %v", err)
	}
	c := apimeta.FindStatusCondition(h.fresh().Status.Conditions, CondNetworkPolicyApplied)
	if c == nil || c.Status != metav1.ConditionFalse || c.Reason != "Disabled" || !strings.Contains(c.Message, "not isolated") {
		t.Fatalf("condition must say the pods are not isolated: %+v", c)
	}
	// A policy with our name but without our label is left alone.
	impostor := &networkingv1.NetworkPolicy{ObjectMeta: metav1.ObjectMeta{Name: IngressPolicyName(h.set), Namespace: h.ns},
		Spec: networkingv1.NetworkPolicySpec{PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress}}}
	if err := k8sClient.Create(ctx, impostor); err != nil {
		t.Fatal(err)
	}
	h.reconcile()
	if err := h.get(IngressPolicyName(h.set), &networkingv1.NetworkPolicy{}); err != nil {
		t.Fatalf("an unlabelled object must not be deleted: %v", err)
	}
	// Re-enabling recreates them.
	set = h.fresh()
	set.Spec.Network.Disabled = false
	if err := k8sClient.Update(ctx, set); err != nil {
		t.Fatal(err)
	}
	h.reconcile()
	if err := h.get(EgressPolicyName(h.set), &networkingv1.NetworkPolicy{}); err != nil {
		t.Fatalf("egress policy must come back: %v", err)
	}
}

// Adapted from the review (F4): the endpoint block is defaulted, so its port stays immutable even
// when it was omitted at creation.
func TestEnvEndpointOmittedAtCreationStaysImmutable(t *testing.T) {
	h := newHarness(t)
	raw := []byte(`{"apiVersion":"sqlop.digitaldisruptors.tech/v1alpha1","kind":"SQLInstanceSet","metadata":{"name":"noep","namespace":"` + h.ns + `"},
"spec":{"acceptEula":true,"image":"` + testDigest + `","saPasswordSecretRef":{"name":"x","key":"password"},
"members":[{"name":"a","nodeSelector":{"m":"a"}},{"name":"b","nodeSelector":{"m":"b"}},{"name":"c","nodeSelector":{"m":"c"}}],
"resources":{},"memory":{"memoryLimitMB":20000,"maxServerMemoryMB":10000},"storage":{"size":"1Gi"}}}`)
	u := &unstructured.Unstructured{}
	if err := u.UnmarshalJSON(raw); err != nil {
		t.Fatal(err)
	}
	if err := k8sClient.Create(context.Background(), u); err != nil {
		t.Fatal(err)
	}
	got := &sqlv1alpha1.SQLInstanceSet{}
	if err := h.get("noep", got); err != nil || got.Spec.Endpoint.Port != 5022 {
		t.Fatalf("endpoint must be defaulted to port 5022: %+v %v", got.Spec.Endpoint, err)
	}
	err := k8sClient.Patch(context.Background(), u, client.RawPatch(types.MergePatchType, []byte(`{"spec":{"endpoint":{"port":6022}}}`)))
	if err == nil || !strings.Contains(err.Error(), "immutable") {
		t.Fatalf("endpoint port change must be refused, got %v", err)
	}
}

// TestEnvManagerWiring runs the real SetupWithManager (scoped cache, label watches, direct Secret
// reads) against the API server and checks that a set is reconciled end to end.
func TestEnvManagerWiring(t *testing.T) {
	needEnv(t)
	mgr, err := ctrl.NewManager(restCfg, ctrl.Options{
		Scheme:  k8sClient.Scheme(),
		Metrics: metricsserver.Options{BindAddress: "0"},
	})
	if err != nil {
		t.Fatal(err)
	}
	r := &Reconciler{SQL: newFakeSQL(), Resolver: fakeResolver{}, OperatorNamespace: "sqlop-system"}
	if err := r.SetupWithManager(mgr); err != nil {
		t.Fatal(err)
	}
	ctx := t.Context() // cancelled when the test ends, which stops the manager
	go func() { _ = mgr.Start(ctx) }()

	ns := fmt.Sprintf("sqlop-mgr-%d", nsCounter.Add(1))
	if err := k8sClient.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}); err != nil {
		t.Fatal(err)
	}
	set := newTestSet(ns)
	if err := k8sClient.Create(ctx, set); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(20 * time.Second)
	for {
		sts := &appsv1.StatefulSet{}
		np := &networkingv1.NetworkPolicy{}
		errSts := k8sClient.Get(ctx, types.NamespacedName{Name: StatefulSetName(set, "c"), Namespace: ns}, sts)
		errNp := k8sClient.Get(ctx, types.NamespacedName{Name: EgressPolicyName(set), Namespace: ns}, np)
		if errSts == nil && errNp == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("manager did not reconcile the set: sts=%v np=%v", errSts, errNp)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// reconcileWith runs a reconcile with another reconciler; errors (injected API failures) are
// expected in these tests and only logged.
func (h *harness) reconcileWith(r *Reconciler) {
	h.t.Helper()
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Name: testSetName, Namespace: h.ns}}); err != nil {
		h.t.Logf("reconcile returned: %v", err)
	}
}

// failingPodDeletes wraps the API client so pod deletes fail while *fail is true.
func failingPodDeletes(fail *bool) client.WithWatch {
	return interceptor.NewClient(k8sWatchClient, interceptor.Funcs{
		Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			if _, ok := obj.(*corev1.Pod); ok && *fail {
				return errors.New("injected: API server unavailable")
			}
			return c.Delete(ctx, obj, opts...)
		},
	})
}

// Adapted from review round 2 (N1): Restarting is recorded, the delete fails; meanwhile another
// member goes down and the target gains primaries. The retry must re-check and not delete.
func TestEnvRestartRetryRechecksGateAndPrimaries(t *testing.T) {
	h := newHarness(t)
	h.startAllMembers()
	h.setUpdateRevision("b", "rev2")
	failDelete := true
	h.r.Client = failingPodDeletes(&failDelete)
	for range 4 {
		h.reconcileWith(h.r)
	}
	if s := h.fresh(); s.Status.Rollout == nil || s.Status.Rollout.Phase != PhaseRestarting {
		t.Fatalf("setup: %+v", s.Status.Rollout)
	}
	h.sql.down["10.2.0.13"] = true
	failDelete = false
	for range 2 {
		h.reconcileWith(h.r)
	}
	if err := h.get(PodName(h.set, "b"), &corev1.Pod{}); err != nil {
		t.Fatalf("pod b deleted on retry although member c is unreachable: %v", err)
	}
	if s := h.fresh(); s.Status.Rollout == nil || s.Status.Rollout.Phase != PhasePreparing {
		t.Fatalf("a failed gate on retry must go back to Preparing: %+v", s.Status.Rollout)
	}
	// c is back but b now holds primaries: the coordinator refuses, b stays.
	h.sql.down["10.2.0.13"] = false
	h.sql.primaries["10.2.0.12"] = 2
	for range 3 {
		h.reconcile()
	}
	if err := h.get(PodName(h.set, "b"), &corev1.Pod{}); err != nil {
		t.Fatalf("pod b deleted although it holds primaries: %v", err)
	}
}

// N1: the operator restarts between "Restarting recorded" and the delete (hours of downtime).
// A fresh reconciler instance re-evaluates and deletes only when the gate and coordinator agree.
func TestEnvOperatorRestartMidRollout(t *testing.T) {
	h := newHarness(t)
	h.startAllMembers()
	h.setUpdateRevision("b", "rev2")
	failDelete := true
	h.r.Client = failingPodDeletes(&failDelete)
	for range 4 {
		h.reconcileWith(h.r)
	}
	if s := h.fresh(); s.Status.Rollout == nil || s.Status.Rollout.Phase != PhaseRestarting {
		t.Fatalf("setup: %+v", s.Status.Rollout)
	}
	// "Operator restarts": a brand-new reconciler with no memory; b gained a primary meanwhile.
	h.sql.primaries["10.2.0.12"] = 1
	fresh := &Reconciler{Client: k8sClient, Scheme: k8sClient.Scheme(), SQL: h.sql, Coordinator: RefuseWithPrimaries{},
		Resolver: h.r.Resolver, OperatorNamespace: "sqlop-system", Now: h.r.Now}
	for range 3 {
		h.reconcileWith(fresh)
	}
	if err := h.get(PodName(h.set, "b"), &corev1.Pod{}); err != nil {
		t.Fatalf("restarted operator deleted pod b although it holds a primary: %v", err)
	}
	s := h.fresh()
	if s.Status.Rollout == nil || s.Status.Rollout.Phase != PhasePreparing || !strings.Contains(s.Status.Rollout.Message, "primary") {
		t.Fatalf("expected Preparing with the refusal reason: %+v", s.Status.Rollout)
	}
	h.sql.primaries["10.2.0.12"] = 0
	for range 2 {
		h.reconcileWith(fresh)
	}
	if err := h.get(PodName(h.set, "b"), &corev1.Pod{}); !apierrors.IsNotFound(err) {
		t.Fatalf("with gate and coordinator agreeing the pod is deleted: %v", err)
	}
}

func (h *harness) badPodAfterRevert() {
	h.t.Helper()
	h.startAllMembers()
	h.setUpdateRevision("b", "rev2")
	for range 4 {
		h.reconcile()
	}
	if err := h.get(PodName(h.set, "b"), &corev1.Pod{}); !apierrors.IsNotFound(err) {
		h.t.Fatalf("setup: b should be deleted by the rollout: %v", err)
	}
	h.makePod("b", "10.2.0.22", "rev2")
	h.sql.down["10.2.0.22"] = true // listener opens, SQL never answers logins
	for range 3 {
		h.reconcile()
	}
	h.setUpdateRevision("b", "rev3") // owner reverts the image
}

// Review round 3 (R1): automatic recovery is out of SQLOP-4. A bad pod after a revert blocks the
// rollout with a condition naming the manual step; a manual pod delete lets it finish.
func TestEnvBadImageThenRevertBlocksUntilManualDelete(t *testing.T) {
	h := newHarness(t)
	rec := &countingRecorder{reasons: map[string]int{}}
	h.r.Recorder = rec
	h.badPodAfterRevert()
	for range 6 {
		h.reconcile()
	}
	// H1: not sustained yet: no RolloutBlocked, no event.
	if c := apimeta.FindStatusCondition(h.fresh().Status.Conditions, CondRolloutBlocked); c != nil && c.Status == metav1.ConditionTrue {
		t.Fatalf("RolloutBlocked before the sustain window: %+v", c)
	}
	if rec.reasons["RolloutBlocked"] != 0 {
		t.Fatalf("no event before the sustain window")
	}
	h.now = h.now.Add(3 * time.Minute)
	for range 3 {
		h.reconcile()
	}
	if err := h.get(PodName(h.set, "b"), &corev1.Pod{}); err != nil {
		t.Fatalf("the operator must not delete the unhealthy pod by itself: %v", err)
	}
	s := h.fresh()
	c := apimeta.FindStatusCondition(s.Status.Conditions, CondRolloutBlocked)
	if c == nil || c.Status != metav1.ConditionTrue || c.Reason != "MemberUnhealthy" {
		t.Fatalf("RolloutBlocked/MemberUnhealthy expected: %+v", c)
	}
	for _, want := range []string{"member b", "revision rev2", "target revision rev3", "unhealthy since", "kubectl -n " + h.ns + " delete pod " + PodName(h.set, "b")} {
		if !strings.Contains(c.Message, want) {
			t.Fatalf("condition must contain %q: %s", want, c.Message)
		}
	}
	if rec.reasons["RolloutBlocked"] != 1 {
		t.Fatalf("one Warning event per new blocked state, got %d", rec.reasons["RolloutBlocked"])
	}
	// Manual step: the owner deletes the pod; the StatefulSet recreates it at rev3.
	p := &corev1.Pod{}
	_ = h.get(PodName(h.set, "b"), p)
	if err := k8sClient.Delete(context.Background(), p); err != nil {
		t.Fatal(err)
	}
	h.makePod("b", "10.2.0.23", "rev3")
	for range 4 {
		h.reconcile()
	}
	s = h.fresh()
	if s.Status.Phase != PhaseSetReady || s.Status.Rollout != nil {
		t.Fatalf("set should finish: phase %s rollout %+v", s.Status.Phase, s.Status.Rollout)
	}
	if c := apimeta.FindStatusCondition(s.Status.Conditions, CondRolloutBlocked); c == nil || c.Status != metav1.ConditionFalse {
		t.Fatalf("RolloutBlocked must clear: %+v", c)
	}
}

// Adapted from review round 3 (R3a): an unreachable member that holds primaries is never deleted.
func TestEnvUnreachablePrimaryIsNeverDeleted(t *testing.T) {
	h := newHarness(t)
	h.startAllMembers()
	h.setUpdateRevision("b", "rev2")
	h.sql.primaries["10.2.0.12"] = 28
	h.sql.down["10.2.0.12"] = true
	for range 6 {
		h.reconcile()
	}
	if err := h.get(PodName(h.set, "b"), &corev1.Pod{}); err != nil {
		t.Fatalf("pod b (primary of 28 groups, unreachable) was deleted: %v", err)
	}
}

// Adapted from review round 3 (R3b): one failed probe on an outdated member deletes nothing.
func TestEnvTransientBlipDeletesNothing(t *testing.T) {
	h := newHarness(t)
	h.startAllMembers()
	for _, m := range []string{"a", "b", "c"} {
		h.setUpdateRevision(m, "rev2")
	}
	h.sql.down["10.2.0.13"] = true
	h.reconcile()
	h.sql.down["10.2.0.13"] = false
	if err := h.get(PodName(h.set, "c"), &corev1.Pod{}); err != nil {
		t.Fatalf("a single failed probe must not lead to a restart of c: %v", err)
	}
}

// Adapted from review round 3 (R3c): a blip on the primary right after an image change.
func TestEnvBlipOnPrimaryAfterImageChangeDeletesNothing(t *testing.T) {
	h := newHarness(t)
	h.startAllMembers()
	h.sql.primaries["10.2.0.12"] = 28
	h.reconcile()
	for _, m := range []string{"a", "b", "c"} {
		h.setUpdateRevision(m, "rev2")
	}
	h.sql.down["10.2.0.12"] = true
	h.reconcile()
	h.sql.down["10.2.0.12"] = false
	if err := h.get(PodName(h.set, "b"), &corev1.Pod{}); err != nil {
		t.Fatalf("the primary must not be restarted after one failed probe: %v", err)
	}
	// And the normal rollout never picks b while it holds primaries.
	for range 8 {
		h.reconcile()
	}
	if err := h.get(PodName(h.set, "b"), &corev1.Pod{}); err != nil {
		t.Fatalf("b holds primaries; RefuseWithPrimaries must keep it: %v", err)
	}
}

// R4: repeated conflicts back off (1 s, 2 s, 4 s ... capped), not a hot 1 s loop.
func TestEnvConflictBackoff(t *testing.T) {
	h := newHarness(t)
	h.startAllMembers()
	h.r.Client = interceptor.NewClient(k8sWatchClient, interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, c client.Client, sub string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			return apierrors.NewConflict(sqlv1alpha1.GroupVersion.WithResource("sqlinstancesets").GroupResource(), obj.GetName(), errors.New("injected"))
		},
	})
	delays := make([]time.Duration, 0, 8)
	for range 8 {
		res, err := h.r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Name: testSetName, Namespace: h.ns}})
		if err != nil {
			t.Fatal(err)
		}
		delays = append(delays, res.RequeueAfter)
	}
	want := []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second, 30 * time.Second, 30 * time.Second, 30 * time.Second}
	for i := range want {
		if delays[i] != want[i] {
			t.Fatalf("backoff %v, want %v", delays, want)
		}
	}
	h.r.Client = k8sClient
	if res := h.reconcile(); res.RequeueAfter >= 30*time.Second && res.RequeueAfter != time.Minute {
		t.Fatalf("a successful write must reset the backoff: %s", res.RequeueAfter)
	}
	if _, ok := h.r.conflicts.Load(types.NamespacedName{Name: testSetName, Namespace: h.ns}); ok {
		t.Fatalf("conflict counter not reset")
	}
}

// N7 rest: an unlabelled same-named certificates ConfigMap is reported, never written.
func TestEnvUnlabelledCertificateConfigMap(t *testing.T) {
	h := newHarness(t)
	foreign := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: CertConfigMapName(h.set), Namespace: h.ns},
		Data: map[string]string{"owner": "someone-else"}}
	if err := k8sClient.Create(context.Background(), foreign); err != nil {
		t.Fatal(err)
	}
	// Label-scoped cache: the unlabelled ConfigMap is invisible to the cached client.
	h.r.Client = interceptor.NewClient(k8sWatchClient, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if err := c.Get(ctx, key, obj, opts...); err != nil {
				return err
			}
			if cm, ok := obj.(*corev1.ConfigMap); ok && cm.Labels[LabelInstanceSet] == "" {
				return apierrors.NewNotFound(corev1.Resource("configmaps"), key.Name)
			}
			return nil
		},
	})
	h.r.APIReader = k8sClient
	h.startAllMembers()
	got := &corev1.ConfigMap{}
	if err := h.get(CertConfigMapName(h.set), got); err != nil {
		t.Fatal(err)
	}
	if len(got.BinaryData) != 0 || got.Data["owner"] != "someone-else" {
		t.Fatalf("the foreign ConfigMap was written: %+v", got)
	}
	c := apimeta.FindStatusCondition(h.fresh().Status.Conditions, CondAdoptionRequired)
	if c == nil || c.Status != metav1.ConditionTrue || !strings.Contains(c.Message, "ConfigMap/"+CertConfigMapName(h.set)) {
		t.Fatalf("AdoptionRequired must name the certificates ConfigMap: %+v", c)
	}
}

// N4: the set used for rollout decisions is read from the API server, not from a (stale) cache.
func TestEnvStaleCacheDoesNotDriveRollout(t *testing.T) {
	h := newHarness(t)
	h.startAllMembers()
	stale := h.fresh().DeepCopy() // no rollout recorded
	h.setUpdateRevision("b", "rev2")
	for range 3 {
		h.reconcile()
	}
	if s := h.fresh(); s.Status.Rollout == nil || s.Status.Rollout.Phase != PhaseRestarting {
		t.Fatalf("setup: %+v", s.Status.Rollout)
	}
	// The cached client returns the stale copy of the set; the API reader is current.
	h.r.Client = interceptor.NewClient(k8sWatchClient, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if s, ok := obj.(*sqlv1alpha1.SQLInstanceSet); ok {
				stale.DeepCopyInto(s)
				return nil
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
	h.r.APIReader = k8sClient
	h.makePod("b", "10.2.0.22", "rev2")
	for range 3 {
		h.reconcile()
	}
	s := h.fresh()
	if s.Status.Rollout != nil {
		t.Fatalf("the restart should have been verified and finished from the current state: %+v", s.Status.Rollout)
	}
	if c := apimeta.FindStatusCondition(s.Status.Conditions, CondRolloutInProgress); c == nil || c.Reason != "MemberDone" && c.Reason != "UpToDate" {
		t.Fatalf("rollout must complete through RestartComplete: %+v", c)
	}
}

// N4: a status write that changes status.rollout uses the resourceVersion lock; a concurrent change
// makes the reconcile stop without acting.
func TestEnvRolloutWriteConflictActsOnNothing(t *testing.T) {
	h := newHarness(t)
	h.startAllMembers()
	h.setUpdateRevision("b", "rev2")
	// Every status patch from the reconciler sees a concurrent writer first.
	h.r.Client = interceptor.NewClient(k8sWatchClient, interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, c client.Client, sub string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			cur := &sqlv1alpha1.SQLInstanceSet{}
			_ = c.Get(ctx, client.ObjectKeyFromObject(obj), cur)
			cur.Annotations = map[string]string{"touched": time.Now().String()}
			_ = c.Update(ctx, cur)
			return c.SubResource(sub).Patch(ctx, obj, patch, opts...)
		},
	})
	for range 5 {
		h.reconcile()
	}
	if err := h.get(PodName(h.set, "b"), &corev1.Pod{}); err != nil {
		t.Fatalf("no pod may be deleted while every status write conflicts: %v", err)
	}
}

// N7: same-named objects without the set's label are reported, never adopted or looped on.
func TestEnvUnlabelledObjectsRequireAdoption(t *testing.T) {
	needEnv(t)
	h := newHarness(t)
	ctx := context.Background()
	// Pre-existing, unlabelled: a StatefulSet for member a, a PVC for member b and the ingress policy.
	stsA := BuildStatefulSet(h.set, h.set.Spec.Members[0])
	stsA.Labels = map[string]string{"app": "someone-else"}
	if err := k8sClient.Create(ctx, stsA); err != nil {
		t.Fatal(err)
	}
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: PVCName(h.set, "b"), Namespace: h.ns},
		Spec: corev1.PersistentVolumeClaimSpec{AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			Resources: corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")}}},
	}
	if err := k8sClient.Create(ctx, pvc); err != nil {
		t.Fatal(err)
	}
	np := &networkingv1.NetworkPolicy{ObjectMeta: metav1.ObjectMeta{Name: IngressPolicyName(h.set), Namespace: h.ns},
		Spec: networkingv1.NetworkPolicySpec{PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress}}}
	if err := k8sClient.Create(ctx, np); err != nil {
		t.Fatal(err)
	}
	// Simulate the label-scoped cache: unlabelled objects are invisible, so Create hits AlreadyExists.
	h.r.Client = interceptor.NewClient(k8sWatchClient, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if err := c.Get(ctx, key, obj, opts...); err != nil {
				return err
			}
			if _, isSet := obj.(*sqlv1alpha1.SQLInstanceSet); !isSet && obj.GetLabels()[LabelInstanceSet] == "" {
				if _, isSecret := obj.(*corev1.Secret); !isSecret {
					return apierrors.NewNotFound(sqlv1alpha1.GroupVersion.WithResource("x").GroupResource(), key.Name)
				}
			}
			return nil
		},
	})
	h.r.APIReader = k8sClient
	for range 3 {
		h.reconcile()
	}
	s := h.fresh()
	c := apimeta.FindStatusCondition(s.Status.Conditions, CondAdoptionRequired)
	if c == nil || c.Status != metav1.ConditionTrue {
		t.Fatalf("AdoptionRequired expected: %+v", c)
	}
	for _, want := range []string{"StatefulSet/" + stsA.Name, "PersistentVolumeClaim/" + pvc.Name, "NetworkPolicy/" + np.Name} {
		if !strings.Contains(c.Message, want) {
			t.Fatalf("condition must name %s: %s", want, c.Message)
		}
	}
	if npc := apimeta.FindStatusCondition(s.Status.Conditions, CondNetworkPolicyApplied); npc == nil || npc.Status != metav1.ConditionFalse {
		t.Fatalf("NetworkPolicyApplied must be False while the policy is not ours: %+v", npc)
	}
	got := &appsv1.StatefulSet{}
	_ = h.get(stsA.Name, got)
	if got.Labels[LabelInstanceSet] != "" {
		t.Fatalf("the unlabelled StatefulSet must not be adopted")
	}
	gotNP := &networkingv1.NetworkPolicy{}
	_ = h.get(np.Name, gotNP)
	if len(gotNP.Spec.Ingress) != 0 || gotNP.Labels[LabelInstanceSet] != "" {
		t.Fatalf("the unlabelled policy must not be changed")
	}
}

// N3 through the controller: a member listed as fenced keeps its stopped endpoint.
func TestEnvFencedEndpointIsLeftAlone(t *testing.T) {
	h := newHarness(t)
	h.startAllMembers()
	set := h.fresh()
	set.Annotations = map[string]string{AnnotationEndpointFenced: "c"}
	if err := k8sClient.Update(context.Background(), set); err != nil {
		t.Fatal(err)
	}
	h.sql.endpoints["10.2.0.13"][0].State = endpointStateStopped
	h.now = h.now.Add(11 * time.Minute) // periodic re-check of the instance configuration
	before := h.sql.count("10.2.0.13")
	for range 2 {
		h.reconcile()
	}
	for _, b := range h.sql.batches["10.2.0.13"][before:] {
		if strings.Contains(b, "ALTER ENDPOINT") {
			t.Fatalf("a fenced member's endpoint must never be altered: %s", b)
		}
	}
	c := apimeta.FindStatusCondition(h.fresh().Status.Conditions, CondEndpointDrift)
	if c == nil || c.Status != metav1.ConditionTrue || !strings.Contains(c.Message, "member c") {
		t.Fatalf("EndpointDrift must report member c: %+v", c)
	}
	// Member b holds primaries and its endpoint drifted: reported, not altered.
	h.sql.primaries["10.2.0.12"] = 3
	h.sql.endpoints["10.2.0.12"][0].State = endpointStateStopped
	h.now = h.now.Add(22 * time.Minute) // force reconfiguration
	before = h.sql.count("10.2.0.12")
	h.reconcile()
	for _, b := range h.sql.batches["10.2.0.12"][before:] {
		if strings.Contains(b, "ALTER ENDPOINT") {
			t.Fatalf("a member holding primaries must not get ALTER ENDPOINT: %s", b)
		}
	}
}

// H1: a single failed probe on the only unhealthy, outdated member does not set RolloutBlocked.
func TestEnvSingleBlipDoesNotReportBlocked(t *testing.T) {
	h := newHarness(t)
	rec := &countingRecorder{reasons: map[string]int{}}
	h.r.Recorder = rec
	h.startAllMembers()
	h.setUpdateRevision("c", "rev2")
	h.sql.down["10.2.0.13"] = true
	h.reconcile()
	h.sql.down["10.2.0.13"] = false
	h.reconcile()
	if c := apimeta.FindStatusCondition(h.fresh().Status.Conditions, CondRolloutBlocked); c != nil && c.Status == metav1.ConditionTrue {
		t.Fatalf("one failed probe must not set RolloutBlocked: %+v", c)
	}
	if rec.reasons["RolloutBlocked"] != 0 {
		t.Fatalf("one failed probe must not emit RolloutBlocked")
	}
}

// H2: a member stuck in Preparing (restart refused) for longer than stuckAfter is reported as
// RolloutBlocked with the manual step, once.
func TestEnvStuckPreparingIsReported(t *testing.T) {
	h := newHarness(t)
	rec := &countingRecorder{reasons: map[string]int{}}
	h.r.Recorder = rec
	h.startAllMembers()
	h.setUpdateRevision("b", "rev2")
	h.sql.primaries["10.2.0.12"] = 4
	for range 3 {
		h.reconcile()
	}
	if c := apimeta.FindStatusCondition(h.fresh().Status.Conditions, CondRolloutBlocked); c != nil && c.Status == metav1.ConditionTrue {
		t.Fatalf("not stuck yet: %+v", c)
	}
	h.now = h.now.Add(16 * time.Minute)
	for range 3 {
		h.reconcile()
	}
	c := apimeta.FindStatusCondition(h.fresh().Status.Conditions, CondRolloutBlocked)
	if c == nil || c.Status != metav1.ConditionTrue || c.Reason != "StuckPreparing" ||
		!strings.Contains(c.Message, "member b") || !strings.Contains(c.Message, "Manual step") {
		t.Fatalf("StuckPreparing expected: %+v", c)
	}
	if rec.reasons["RolloutBlocked"] != 1 {
		t.Fatalf("one event per new stuck state, got %d", rec.reasons["RolloutBlocked"])
	}
	if err := h.get(PodName(h.set, "b"), &corev1.Pod{}); err != nil {
		t.Fatalf("nothing may be deleted: %v", err)
	}
}

// R3: with two members' endpoints stopped, only one is repaired per reconcile, and none while a
// member is unhealthy.
func TestEnvEndpointRepairOneMemberPerReconcile(t *testing.T) {
	h := newHarness(t)
	h.startAllMembers()
	h.sql.endpoints["10.2.0.11"][0].State = endpointStateStopped
	h.sql.endpoints["10.2.0.12"][0].State = endpointStateStopped
	h.now = h.now.Add(11 * time.Minute)
	h.reconcile()
	repaired := 0
	for _, ip := range []string{"10.2.0.11", "10.2.0.12"} {
		if h.sql.endpoints[ip][0].State == EndpointStateStarted {
			repaired++
		}
	}
	if repaired != 1 {
		t.Fatalf("exactly one endpoint repair per reconcile, got %d", repaired)
	}
	h.now = h.now.Add(time.Second)
	h.reconcile()
	for _, ip := range []string{"10.2.0.11", "10.2.0.12"} {
		if h.sql.endpoints[ip][0].State != EndpointStateStarted {
			t.Fatalf("second endpoint should be repaired in the next reconcile")
		}
	}
	// A member down: no repair anywhere.
	h.sql.down["10.2.0.13"] = true
	h.reconcile()
	h.sql.endpoints["10.2.0.11"][0].State = endpointStateStopped
	h.now = h.now.Add(11 * time.Minute)
	h.reconcile()
	if h.sql.endpoints["10.2.0.11"][0].State != endpointStateStopped {
		t.Fatalf("no endpoint repair while another member is unhealthy")
	}
}

// H4 (adapted from the SQLOP-5 review): a long refusal followed by a normal start-up is not stuck.
func TestEnvStuckMeasuredFromPhaseEntry(t *testing.T) {
	h := newHarness(t)
	h.startAllMembers()
	h.setUpdateRevision("b", "rev2")
	h.sql.primaries["10.2.0.12"] = 2
	for range 3 {
		h.reconcile()
	}
	h.now = h.now.Add(14 * time.Minute)
	h.sql.primaries["10.2.0.12"] = 0
	h.reconcile()
	h.reconcile()
	if err := h.get(PodName(h.set, "b"), &corev1.Pod{}); !apierrors.IsNotFound(err) {
		t.Fatalf("setup: b should be deleted now: %v", err)
	}
	h.now = h.now.Add(90 * time.Second)
	h.reconcile()
	if c := apimeta.FindStatusCondition(h.fresh().Status.Conditions, CondRolloutBlocked); c != nil && c.Status == metav1.ConditionTrue {
		t.Fatalf("90 s in Restarting is not stuck: %s %s", c.Reason, c.Message)
	}
	if ro := h.fresh().Status.Rollout; ro == nil || ro.PhaseSince == nil || ro.StartedAt == nil || !ro.PhaseSince.After(ro.StartedAt.Time) {
		t.Fatalf("phaseSince must record the phase entry: %+v", ro)
	}
}

// H3: a PV whose claimRef is not this set's PVC is never patched.
func TestEnvPVPatchedOnlyWhenBoundToOurPVC(t *testing.T) {
	h := newHarness(t)
	h.reconcile()
	ctx := context.Background()
	mkPV := func(name, claimNS, claimName string) *corev1.PersistentVolume {
		pv := &corev1.PersistentVolume{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec: corev1.PersistentVolumeSpec{
				Capacity:                      corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("3Ti")},
				AccessModes:                   []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
				PersistentVolumeReclaimPolicy: corev1.PersistentVolumeReclaimDelete,
				PersistentVolumeSource:        corev1.PersistentVolumeSource{HostPath: &corev1.HostPathVolumeSource{Path: "/tmp/" + name}},
				ClaimRef:                      &corev1.ObjectReference{Namespace: claimNS, Name: claimName},
			},
		}
		if err := k8sClient.Create(ctx, pv); err != nil {
			t.Fatal(err)
		}
		return pv
	}
	ours := mkPV(h.ns+"-ours", h.ns, PVCName(h.set, "a"))
	foreign := mkPV(h.ns+"-foreign", "other-namespace", "someone-elses-claim")
	for name, pvName := range map[string]string{"a": ours.Name, "b": foreign.Name} {
		pvc := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: PVCName(h.set, name), Namespace: h.ns, Labels: MemberLabels(h.set, name)},
			Spec: corev1.PersistentVolumeClaimSpec{AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
				VolumeName: pvName,
				Resources:  corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("3Ti")}}},
		}
		if err := k8sClient.Create(ctx, pvc); err != nil {
			t.Fatal(err)
		}
	}
	h.reconcile()
	got := &corev1.PersistentVolume{}
	_ = k8sClient.Get(ctx, types.NamespacedName{Name: ours.Name}, got)
	if got.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain {
		t.Fatalf("our PV must be set to Retain, got %s", got.Spec.PersistentVolumeReclaimPolicy)
	}
	_ = k8sClient.Get(ctx, types.NamespacedName{Name: foreign.Name}, got)
	if got.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimDelete {
		t.Fatalf("a PV bound to another claim must not be patched")
	}
	c := apimeta.FindStatusCondition(h.fresh().Status.Conditions, CondAdoptionRequired)
	if c == nil || !strings.Contains(c.Message, "PersistentVolume/"+foreign.Name) {
		t.Fatalf("the mismatched PV must be reported: %+v", c)
	}
}

// Review of PR #13: spec.failover.plannedMoves=true takes effect only with --allow-planned-moves;
// without it the set reports the refusal, pointing at T01, and nothing else changes.
func TestEnvPlannedMovesNeedOperatorFlag(t *testing.T) {
	h := newHarness(t)
	set := h.fresh()
	set.Spec.Failover.PlannedMoves = true
	if err := k8sClient.Update(context.Background(), set); err != nil {
		t.Fatal(err)
	}
	h.reconcile()
	c := apimeta.FindStatusCondition(h.fresh().Status.Conditions, CondPlannedMoves)
	if c == nil || c.Status != metav1.ConditionFalse || c.Reason != "RefusedWithoutFlag" || !strings.Contains(c.Message, "T01") {
		t.Fatalf("refusal expected: %+v", c)
	}
	if v := apimeta.FindStatusCondition(h.fresh().Status.Conditions, CondValid); v == nil || v.Status != metav1.ConditionTrue {
		t.Fatalf("the set stays valid and managed: %+v", v)
	}
	h.r.AllowPlannedMoves = true
	h.reconcile()
	if c := apimeta.FindStatusCondition(h.fresh().Status.Conditions, CondPlannedMoves); c == nil || c.Status != metav1.ConditionTrue {
		t.Fatalf("allowed with the flag: %+v", c)
	}
}

// SQLOP-6 (review M6): the operator flag alone arms no set. Without spec.failover.automaticOptIn
// the set reports NotOptedIn (informational) with or without --allow-automatic-failover; opted in,
// it reports NOT active without the flag, Active with it, and DisabledBySpec when
// spec.failover.automatic is false.
func TestEnvAutomaticFailoverNeedsOperatorFlag(t *testing.T) {
	h := newHarness(t)
	reason := func() *metav1.Condition {
		return apimeta.FindStatusCondition(h.fresh().Status.Conditions, CondAutomaticFailover)
	}
	h.reconcile()
	if c := reason(); c == nil || c.Status != metav1.ConditionFalse || c.Reason != "NotOptedIn" {
		t.Fatalf("not opted in expected: %+v", c)
	}
	h.r.AllowAutomaticFailover = true
	h.reconcile()
	if c := reason(); c == nil || c.Status != metav1.ConditionFalse || c.Reason != "NotOptedIn" {
		t.Fatalf("the flag alone must not arm the set: %+v", c)
	}
	h.r.AllowAutomaticFailover = false
	set := h.fresh()
	set.Spec.Failover.AutomaticOptIn = true
	if err := k8sClient.Update(context.Background(), set); err != nil {
		t.Fatal(err)
	}
	h.reconcile()
	if c := reason(); c == nil || c.Status != metav1.ConditionFalse || c.Reason != "RefusedWithoutFlag" || !strings.Contains(c.Message, "NOT active") {
		t.Fatalf("not-active report expected: %+v", c)
	}
	h.r.AllowAutomaticFailover = true
	h.reconcile()
	if c := reason(); c == nil || c.Status != metav1.ConditionTrue || c.Reason != "Active" {
		t.Fatalf("active with the opt-in and the flag: %+v", c)
	}
	set = h.fresh()
	off := false
	set.Spec.Failover.Automatic = &off
	if err := k8sClient.Update(context.Background(), set); err != nil {
		t.Fatal(err)
	}
	h.reconcile()
	if c := reason(); c == nil || c.Status != metav1.ConditionFalse || c.Reason != "DisabledBySpec" {
		t.Fatalf("disabled by spec: %+v", c)
	}
}

// SQLOP-18: a member's own size is applied to that member only (only its StatefulSet template
// changes, so only it is restarted by the staged rollout), and a size below the recommendations is
// accepted and reported with SizingBelowRecommended and one Warning event.
func TestEnvMemberSizeOverride(t *testing.T) {
	h := newHarness(t)
	rec := &countingRecorder{reasons: map[string]int{}}
	h.r.Recorder = rec
	ctx := context.Background()
	h.startAllMembers()
	set := h.fresh()
	if c := apimeta.FindStatusCondition(set.Status.Conditions, CondSizingBelowRecommended); c == nil || c.Status != metav1.ConditionFalse {
		t.Fatalf("SizingBelowRecommended=False expected for the production-sized fixture: %+v", c)
	}
	versions := map[string]string{}
	for _, m := range []string{"a", "b", "c"} {
		sts := &appsv1.StatefulSet{}
		if err := h.get(StatefulSetName(h.set, m), sts); err != nil {
			t.Fatal(err)
		}
		versions[m] = sts.ResourceVersion
	}

	set.Spec.Members[1].Resources = &corev1.ResourceRequirements{
		Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(devCPURequest), corev1.ResourceMemory: resource.MustParse(devMemory)},
		Limits:   corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(devCPULimit), corev1.ResourceMemory: resource.MustParse(devMemory)},
	}
	set.Spec.Members[1].Memory = &sqlv1alpha1.InstanceMemorySpec{MemoryLimitMB: 4608, MaxServerMemoryMB: 3584}
	if err := k8sClient.Update(ctx, set); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		h.reconcile()
	}
	set = h.fresh()
	if c := apimeta.FindStatusCondition(set.Status.Conditions, CondValid); c == nil || c.Status != metav1.ConditionTrue {
		t.Fatalf("a Burstable 6Gi member must be accepted: %+v", c)
	}
	c := apimeta.FindStatusCondition(set.Status.Conditions, CondSizingBelowRecommended)
	if c == nil || c.Status != metav1.ConditionTrue ||
		c.Reason != "b:"+RuleGuaranteedQoS+",b:"+RuleContainerHeadroom+",b:"+RuleMaxServerMemory ||
		!strings.Contains(c.Message, "member b: ") {
		t.Fatalf("SizingBelowRecommended for member b expected: %+v", c)
	}
	if rec.reasons[CondSizingBelowRecommended] != 1 {
		t.Fatalf("one SizingBelowRecommended event expected, got %d", rec.reasons[CondSizingBelowRecommended])
	}
	for _, m := range []string{"a", "c"} {
		sts := &appsv1.StatefulSet{}
		if err := h.get(StatefulSetName(h.set, m), sts); err != nil {
			t.Fatal(err)
		}
		if sts.ResourceVersion != versions[m] {
			t.Fatalf("member %s: another member's size must not touch its StatefulSet", m)
		}
	}
	stsB := &appsv1.StatefulSet{}
	if err := h.get(StatefulSetName(h.set, "b"), stsB); err != nil {
		t.Fatal(err)
	}
	cb := stsB.Spec.Template.Spec.Containers[0]
	if stsB.ResourceVersion == versions["b"] || cb.Resources.Limits.Memory().String() != devMemory || cb.Resources.Requests.Cpu().String() != devCPURequest {
		t.Fatalf("member b template must carry its own size: %v", cb.Resources)
	}
	cm := &corev1.ConfigMap{}
	if err := h.get(ConfigMapName(h.set), cm); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(cm.Data[MemberConfigMapKey("b")], "memorylimitmb = 4608") ||
		!strings.Contains(cm.Data[ConfigMapKeyDefault], "memorylimitmb = 237568") {
		t.Fatalf("configmap keys: %v", cm.Data)
	}
	// The member's own max server memory reaches sp_configure on b (re-applied for the new
	// generation without a restart), the default stays on a and c.
	for ip, want := range map[string]int64{"10.2.0.11": 221184, "10.2.0.12": 3584, "10.2.0.13": 221184} {
		if v := h.sql.configs[ip]["max server memory (MB)"]; v != want {
			t.Fatalf("%s: max server memory %d, want %d", ip, v, want)
		}
	}

	// Back to the default: the condition clears.
	set.Spec.Members[1].Resources, set.Spec.Members[1].Memory = nil, nil
	if err := k8sClient.Update(ctx, set); err != nil {
		t.Fatal(err)
	}
	h.reconcile()
	if c := apimeta.FindStatusCondition(h.fresh().Status.Conditions, CondSizingBelowRecommended); c == nil || c.Status != metav1.ConditionFalse {
		t.Fatalf("SizingBelowRecommended must clear: %+v", c)
	}
}

// Review of PR #48, minor 2: a member that still has one of the set's labelled StatefulSets but is
// in neither spec.members nor status.members (a lost status) makes the set invalid; nothing changes.
func TestEnvRemovalGuardSeesStatefulSets(t *testing.T) {
	h := newHarness(t)
	h.reconcile()
	extra := BuildStatefulSet(h.set, sqlv1alpha1.InstanceSetMember{Name: "z", NodeSelector: map[string]string{"m": "z"}})
	if err := k8sClient.Create(context.Background(), extra); err != nil {
		t.Fatal(err)
	}
	before := map[string]string{}
	for k, o := range h.childObjects() {
		before[k] = o.GetResourceVersion()
	}
	h.reconcile()
	set := h.fresh()
	c := apimeta.FindStatusCondition(set.Status.Conditions, CondValid)
	if c == nil || c.Status != metav1.ConditionFalse || !strings.Contains(c.Message, `belongs to member "z"`) {
		t.Fatalf("a StatefulSet of a member outside the spec must make the set invalid: %+v", c)
	}
	for k, o := range h.childObjects() {
		if o.GetResourceVersion() != before[k] {
			t.Errorf("%s changed (%s -> %s)", k, before[k], o.GetResourceVersion())
		}
	}
}
