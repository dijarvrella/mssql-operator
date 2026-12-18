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

// SQLOP-50 (issue #90), area "address": the client address on the EndpointSlice. The scenario ids
// (SC-nn) are those of _work/sqlop-50/catalog.json. b is the recorded primary in these tests.

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

// healthyB: a healthy group g with primary b, its address published.
func (h *harness) healthyB() {
	h.t.Helper()
	h.fake.addDB(ipB, stateONLINE)
	h.newGroup("g", "b", nil)
	h.reconcileN("g", 8)
	g := h.group("g")
	if g.Status.Primary != "b" || g.Status.EndpointTarget != ipB {
		h.t.Fatalf("setup: primary %q endpointTarget %q phase %s", g.Status.Primary, g.Status.EndpointTarget, g.Status.Phase)
	}
	h.mustAddress("setup", ipB)
}

// setSlice replaces the slice's endpoints (a person's kubectl patch: labels and annotations kept).
func (h *harness) setSlice(ips ...string) {
	h.t.Helper()
	es := h.slice("g")
	es.Endpoints = nil
	if len(ips) > 0 {
		ready := true
		es.Endpoints = []discoveryv1.Endpoint{{Addresses: ips, Conditions: discoveryv1.EndpointConditions{Ready: &ready, Serving: &ready},
			TargetRef: &corev1.ObjectReference{Kind: "Pod", Namespace: h.ns, Name: instanceset.PodName(h.set, "b")}}}
	}
	if err := k8sClient.Update(context.Background(), es); err != nil {
		h.t.Fatal(err)
	}
}

// setStatus changes the group's status as a person's `kubectl patch --subresource=status` would.
func (h *harness) setStatus(mutate func(*sqlv1alpha1.SQLDatabaseGroup)) {
	h.t.Helper()
	g := h.group("g")
	mutate(g)
	if err := k8sClient.Status().Update(context.Background(), g); err != nil {
		h.t.Fatal(err)
	}
}

// afterAbortOnProd leaves g as the prod operator (c16dc83) left BrooklynWholesale on 2026-12-18: the
// move was aborted, no address recorded, the slice empty with no note, and b does not answer.
func (h *harness) afterAbortOnProd() {
	h.t.Helper()
	h.setSlice()
	h.setStatus(func(g *sqlv1alpha1.SQLDatabaseGroup) {
		g.Status.EndpointTarget = ""
		setCond(g, CondMove, metav1.ConditionFalse, ReasonMoveAborted, "check before OFFLINE failed: source b is not observed as PRIMARY")
	})
	h.down(ipB, true)
}

func readyCond(h *harness) *metav1.Condition { return cond(h.group("g"), CondReady) }

// SC-02: a person points the empty slice back at the recorded primary's unchanged IP while it does
// not answer. The operator adopts it (records it) and never reverts it.
func TestSQLOP50ManualSlicePatchIsAdopted(t *testing.T) {
	h := newHarness(t, "")
	h.healthyB()
	h.afterAbortOnProd()
	h.reconcileN("g", 2)
	h.mustAddress("no evidence either way, nothing recorded: no address yet")
	w := &sliceWrites{}
	h.r.Client = w.client()
	h.setSlice(ipB) // the person's repair
	h.reconcile("g")
	if c := cond(h.group("g"), CondPrimaryUnobserved); c == nil || c.Reason != reasonAddressAdopted {
		t.Fatalf("PrimaryUnobserved says the address was adopted: %+v", c)
	}
	h.reconcileN("g", 3)
	h.mustAddress("after the person's patch", ipB)
	if w.emptied() {
		t.Fatalf("the person's patch was reverted: %v", w.writes)
	}
	g := h.group("g")
	if g.Status.EndpointTarget != ipB {
		t.Fatalf("status.endpointTarget adopts the slice: %q", g.Status.EndpointTarget)
	}
	if c := readyCond(h); c == nil || c.Status == metav1.ConditionFalse {
		t.Fatalf("Ready: %+v", c)
	}
	// b answers again as PRIMARY: nothing changes.
	h.down(ipB, false)
	h.reconcileN("g", 2)
	h.mustAddress("b answers", ipB)
	// A patch to an IP that is not b's current one is not adopted (no evidence it is right).
	h.down(ipB, true)
	h.setStatus(func(g *sqlv1alpha1.SQLDatabaseGroup) { g.Status.EndpointTarget = "" })
	h.setSlice("10.9.9.9")
	h.reconcileN("g", 2)
	h.mustAddress("a patch to another IP is not adopted")
}

// SC-03: status says an address is published (b unobserved, unchanged IP) while the slice is empty
// or missing: the keep path checks the slice and writes the address back. Ready is never True with
// an empty slice.
func TestSQLOP50KeepPathRepairsSlice(t *testing.T) {
	for _, tc := range []struct {
		name    string
		breakIt func(h *harness)
	}{
		{"status-only-patch", func(h *harness) { // the slice was empty, a person patched only status
			h.setSlice()
			h.setStatus(func(g *sqlv1alpha1.SQLDatabaseGroup) { g.Status.EndpointTarget = ipB })
		}},
		{"slice-emptied", func(h *harness) { h.setSlice() }},
		{"slice-deleted", func(h *harness) {
			if err := k8sClient.Delete(context.Background(), h.slice("g")); err != nil {
				h.t.Fatal(err)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, "")
			h.healthyB()
			h.down(ipB, true)
			h.reconcileN("g", 2) // b unobserved: the address is kept
			h.mustAddress("kept", ipB)
			tc.breakIt(h)
			h.reconcile("g")
			h.mustAddress("one pass after "+tc.name, ipB)
			g := h.group("g")
			if g.Status.EndpointTarget != ipB {
				t.Fatalf("endpointTarget %q", g.Status.EndpointTarget)
			}
			if es := h.slice("g"); es.Endpoints[0].TargetRef == nil || es.Endpoints[0].TargetRef.Name != instanceset.PodName(h.set, "b") {
				t.Fatalf("the address names b's pod: %+v", es.Endpoints[0])
			}
		})
	}
}

// SC-03 / SC-79 drift 2: the operator emptied the slice on evidence (its note says so) and its
// status write failed, so status still records the address. The slice is the decision: status
// follows it, the address is not written back, and Ready is not True.
func TestSQLOP50OwnWithdrawalNoteWins(t *testing.T) {
	h := newHarness(t, "")
	h.healthyB()
	es := h.slice("g")
	es.Endpoints = nil
	es.Annotations = map[string]string{AnnotationWithdrawn: "b=" + ipB}
	if err := k8sClient.Update(context.Background(), es); err != nil {
		t.Fatal(err)
	}
	h.down(ipB, true)
	h.reconcileN("g", 3)
	h.mustAddress("the operator's own withdrawal stands")
	g := h.group("g")
	if g.Status.EndpointTarget != "" {
		t.Fatalf("status follows the slice: %q", g.Status.EndpointTarget)
	}
	if c := cond(g, CondReady); c == nil || c.Status == metav1.ConditionTrue {
		t.Fatalf("Ready with an empty slice: %+v", c)
	}
}

// SC-04: the person's repair (status, then slice) lands while a pass that read the old status is
// in flight. The pass must not empty the repaired slice; after the repair the slice holds b's IP.
func TestSQLOP50RepairRacesInFlightPass(t *testing.T) {
	h := newHarness(t, "")
	h.healthyB()
	h.afterAbortOnProd()
	h.reconcileN("g", 2)
	h.mustAddress("before the repair")
	w := &sliceWrites{}
	base := w.client()
	repaired := false
	h.r.Client = interceptor.NewClient(base.(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*discoveryv1.EndpointSlice); ok && !repaired {
				// the pass has read the group (no address recorded); the person repairs now
				repaired = true
				h.setStatus(func(g *sqlv1alpha1.SQLDatabaseGroup) { g.Status.EndpointTarget = ipB })
				h.setSlice(ipB)
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
	h.reconcile("g") // the in-flight pass
	if !repaired {
		t.Fatal("the repair was not injected")
	}
	h.mustAddress("after the in-flight pass", ipB)
	h.reconcileN("g", 3)
	h.mustAddress("passes after the repair", ipB)
	if w.emptied() {
		t.Fatalf("a pass emptied the repaired slice: %v", w.writes)
	}
	if g := h.group("g"); g.Status.EndpointTarget != ipB {
		t.Fatalf("endpointTarget %q", g.Status.EndpointTarget)
	}
}

// SC-79 drift 1: a pass publishes b's address and its status write conflicts; b then stops
// answering. The next passes must not revert the published slice.
func TestSQLOP50StatusConflictAfterPublishDoesNotRevert(t *testing.T) {
	h := newHarness(t, "")
	h.healthyB()
	h.afterAbortOnProd()
	h.reconcile("g")
	h.mustAddress("before")
	h.down(ipB, false) // b answers: this pass publishes
	conflicted := false
	w := &sliceWrites{}
	base := w.client()
	h.r.Client = interceptor.NewClient(base.(client.WithWatch), interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, c client.Client, sub string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			if g, ok := obj.(*sqlv1alpha1.SQLDatabaseGroup); ok && sub == "status" && !conflicted && g.Status.EndpointTarget == ipB {
				conflicted = true
				return apierrors.NewConflict(schema.GroupResource{Group: "sql.digitaldisruptors.tech", Resource: "sqldatabasegroups"}, g.Name, nil)
			}
			return c.SubResource(sub).Patch(ctx, obj, patch, opts...)
		},
	})
	h.reconcile("g")
	if !conflicted {
		t.Fatal("no conflicting status write was injected")
	}
	h.mustAddress("published, status write lost", ipB)
	if g := h.group("g"); g.Status.EndpointTarget != "" {
		t.Fatalf("setup: the status write was not lost: %q", g.Status.EndpointTarget)
	}
	h.down(ipB, true)
	h.reconcileN("g", 4)
	h.mustAddress("b unobserved after the lost status write", ipB)
	if w.emptied() {
		t.Fatalf("the published address was reverted: %v", w.writes)
	}
}

// SC-05: after an abort (no address recorded, the move's withdrawal note on the slice) passes are
// held because b's checks fail within the member-check grace. A held pass still puts b's
// unchanged address back; it never freezes the operator's own withdrawal.
func TestSQLOP50HeldPassRestoresAbortedMoveAddress(t *testing.T) {
	h := newHarness(t, "")
	h.healthyB()
	h.cache.Grace = time.Hour // b's failing checks are within the grace: passes are held
	es := h.slice("g")
	es.Endpoints = nil
	es.Annotations = map[string]string{AnnotationWithdrawnForMove: "b=" + ipB}
	if err := k8sClient.Update(context.Background(), es); err != nil {
		t.Fatal(err)
	}
	h.setStatus(func(g *sqlv1alpha1.SQLDatabaseGroup) {
		g.Status.EndpointTarget = ""
		setCond(g, CondMove, metav1.ConditionFalse, ReasonMoveAborted, "check before OFFLINE failed")
	})
	h.down(ipB, true)
	h.reconcile("g")
	if c := cond(h.group("g"), CondMemberCheckFailing); c == nil || c.Reason != "HeldWithinGrace" {
		t.Fatalf("setup: the pass is held: %+v", c)
	}
	h.mustAddress("held pass after the abort", ipB)
	if g := h.group("g"); g.Status.EndpointTarget != ipB {
		t.Fatalf("the held pass records the address it put back: %q", g.Status.EndpointTarget)
	}
	// A held pass never withdraws: the slice is emptied by hand, b held, the address recorded.
	h.setSlice()
	h.reconcile("g")
	h.mustAddress("held pass, recorded address missing from the slice", ipB)
}

// SC-06: b stays unobserved past the grace after the prod abort: Ready never says the address is
// kept while the slice is empty.
func TestSQLOP50ReadyTextMatchesSlice(t *testing.T) {
	h := newHarness(t, "")
	h.healthyB()
	h.afterAbortOnProd()
	h.reconcileN("g", 3)
	h.mustAddress("no address recorded, none on the slice")
	c := readyCond(h)
	if c == nil || c.Status == metav1.ConditionTrue || strings.Contains(c.Message, "address is kept") || !strings.Contains(c.Message, "no address") {
		t.Fatalf("Ready must not claim an address that the slice does not hold: %+v", c)
	}
}

// SC-81: the operator loses reach to every member right after the move starts. The move aborts
// with nothing sent and the address stays on b.
func TestSQLOP50AllMembersUnobservedAfterMoveStart(t *testing.T) {
	h := newHarness(t, "")
	h.healthyMoveSetup()
	h.reconcile("g") // start
	w := &sliceWrites{}
	h.r.Client = w.client()
	n := len(h.fake.all())
	for _, ip := range []string{ipA, ipB, ipC} {
		h.down(ip, true)
	}
	h.reconcileN("g", 4)
	g := h.group("g")
	if g.Status.Transition != nil {
		t.Fatalf("the move ends: %+v", g.Status.Transition)
	}
	h.mustAddress("all members unobserved", ipB)
	if w.emptied() {
		t.Fatalf("the slice was emptied: %v", w.writes)
	}
	if extra := h.fake.all()[n:]; len(extra) != 0 {
		t.Fatalf("nothing is sent: %v", extra)
	}
}

// SC-84: the slice is deleted while b does not answer (recreated); the Service is given a selector
// (reported, no slice write); the Service is deleted (recreated by the next pass).
func TestSQLOP50ServiceAndSliceObjects(t *testing.T) {
	t.Run("selector", func(t *testing.T) {
		h := newHarness(t, "")
		h.healthyB()
		ctx := context.Background()
		svc := &corev1.Service{}
		if err := k8sClient.Get(ctx, client.ObjectKey{Namespace: h.ns, Name: ServiceName(h.group("g"))}, svc); err != nil {
			t.Fatal(err)
		}
		svc.Spec.Selector = map[string]string{"app": "x"}
		if err := k8sClient.Update(ctx, svc); err != nil {
			t.Fatal(err)
		}
		w := &sliceWrites{}
		h.r.Client = w.client()
		h.fake.mu.Lock()
		h.fake.byHost[ipB].ags[AGName(h.group("g"))].role = roleRESOLVING // evidence that would withdraw
		h.fake.mu.Unlock()
		h.reconcile("g")
		g := h.group("g")
		if c := cond(g, CondAdoption); c == nil || c.Status != metav1.ConditionTrue || !strings.Contains(c.Message, "selector") {
			t.Fatalf("AdoptionRequired names the selector: %+v", c)
		}
		if len(w.writes) != 0 {
			t.Fatalf("no slice write for a Service with a selector: %v", w.writes)
		}
	})
	t.Run("service-deleted", func(t *testing.T) {
		h := newHarness(t, "")
		h.healthyB()
		ctx := context.Background()
		svc := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: h.ns, Name: ServiceName(h.group("g"))}}
		if err := k8sClient.Delete(ctx, svc); err != nil {
			t.Fatal(err)
		}
		h.reconcile("g")
		if err := k8sClient.Get(ctx, client.ObjectKeyFromObject(svc), svc); err != nil {
			t.Fatalf("the Service is recreated in one pass: %v", err)
		}
		h.reconcile("g")
		h.mustAddress("after the Service was recreated", ipB)
	})
}

// SC-85: the slice or the Service loses the group label (a person recreated it by hand). The pass
// reports AdoptionRequired instead of failing on AlreadyExists every time, writes nothing to it,
// and refuses a planned move; once the label is back the address is written again.
func TestSQLOP50ObjectStrippedOfGroupLabel(t *testing.T) {
	for _, what := range []string{"slice", "service"} {
		t.Run(what, func(t *testing.T) {
			h := newHarness(t, "")
			h.healthyB()
			h.setPlannedMoves()
			ctx := context.Background()
			var obj client.Object
			if what == "slice" {
				obj = h.slice("g")
			} else {
				svc := &corev1.Service{}
				if err := k8sClient.Get(ctx, client.ObjectKey{Namespace: h.ns, Name: ServiceName(h.group("g"))}, svc); err != nil {
					t.Fatal(err)
				}
				obj = svc
			}
			l := obj.GetLabels()
			delete(l, LabelGroup)
			obj.SetLabels(l)
			if err := k8sClient.Update(ctx, obj); err != nil {
				t.Fatal(err)
			}
			// the operator's client in prod reads Services and slices from a cache filtered on the
			// group label: an object without it is not found there
			h.r.APIReader = k8sClient
			h.r.Client = interceptor.NewClient(k8sWatchClient, interceptor.Funcs{
				Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, o client.Object, opts ...client.GetOption) error {
					if err := c.Get(ctx, key, o, opts...); err != nil {
						return err
					}
					switch o.(type) {
					case *corev1.Service, *discoveryv1.EndpointSlice:
						if _, ok := o.GetLabels()[LabelGroup]; !ok {
							return apierrors.NewNotFound(schema.GroupResource{Resource: "x"}, key.Name)
						}
					}
					return nil
				},
			})
			h.annotate(AnnotationMovePrimaryTo, "c")
			if _, err := h.r.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Name: "g", Namespace: h.ns}}); err != nil {
				t.Fatalf("the pass fails instead of reporting: %v", err)
			}
			g := h.group("g")
			if c := cond(g, CondAdoption); c == nil || c.Status != metav1.ConditionTrue {
				t.Fatalf("AdoptionRequired: %+v", c)
			}
			if g.Status.Transition != nil {
				t.Fatalf("no planned move while the address is not ours: %+v", g.Status.Transition)
			}
			if c := cond(g, CondMove); c == nil || c.Reason != reasonRefused {
				t.Fatalf("the move is refused: %+v", c)
			}
			h.mustAddress("not written", ipB)
		})
	}
}

// SC-87: a second address in the slice's one endpoint is corrected; a second slice of the Service
// is reported.
func TestSQLOP50NeverTwoAddresses(t *testing.T) {
	t.Run("two-addresses-one-endpoint", func(t *testing.T) {
		h := newHarness(t, "")
		h.healthyB()
		h.setSlice(ipB, ipA)
		h.reconcile("g")
		h.mustAddress("corrected in one pass", ipB)
	})
	t.Run("ready-false-edit", func(t *testing.T) {
		h := newHarness(t, "")
		h.healthyB()
		es := h.slice("g")
		f := false
		es.Endpoints[0].Conditions.Ready = &f
		if err := k8sClient.Update(context.Background(), es); err != nil {
			t.Fatal(err)
		}
		h.reconcile("g")
		if r := h.slice("g").Endpoints[0].Conditions.Ready; r == nil || !*r {
			t.Fatal("a Ready=false hand edit is corrected")
		}
	})
	t.Run("foreign-slice", func(t *testing.T) {
		h := newHarness(t, "")
		h.healthyB()
		h.r.APIReader = k8sClient
		g := h.group("g")
		ready := true
		port, proto, name := int32(SQLPort), corev1.ProtocolTCP, "mssql"
		other := &discoveryv1.EndpointSlice{
			ObjectMeta:  metav1.ObjectMeta{Name: "extra", Namespace: h.ns, Labels: map[string]string{discoveryv1.LabelServiceName: ServiceName(g)}},
			AddressType: discoveryv1.AddressTypeIPv4,
			Endpoints:   []discoveryv1.Endpoint{{Addresses: []string{ipA}, Conditions: discoveryv1.EndpointConditions{Ready: &ready}}},
			Ports:       []discoveryv1.EndpointPort{{Name: &name, Port: &port, Protocol: &proto}},
		}
		if err := k8sClient.Create(context.Background(), other); err != nil {
			t.Fatal(err)
		}
		h.reconcile("g")
		g = h.group("g")
		if c := cond(g, CondAdoption); c == nil || c.Status != metav1.ConditionTrue || !strings.Contains(c.Message, "EndpointSlice extra also serves") {
			t.Fatalf("the second slice is reported: %+v", c)
		}
		h.mustAddress("own slice unchanged", ipB)
		if err := k8sClient.Get(context.Background(), client.ObjectKeyFromObject(other), other); err != nil {
			t.Fatalf("the foreign slice is not deleted: %v", err)
		}
	})
}

// SC-106: b answers PRIMARY but its database is not ONLINE/READ_WRITE: no address, and Ready says
// why; the address is back in the first pass once the database is writable.
func TestSQLOP50DatabaseNotWritableNamed(t *testing.T) {
	h := newHarness(t, "")
	h.healthyB()
	h.fake.mu.Lock()
	d := h.fake.byHost[ipB].dbs[db]
	d.State = "RECOVERING"
	h.fake.byHost[ipB].dbs[db] = d
	h.fake.mu.Unlock()
	h.reconcile("g")
	h.mustAddress("database not writable")
	if c := readyCond(h); c == nil || c.Status != metav1.ConditionFalse || !strings.Contains(c.Message, "RECOVERING") {
		t.Fatalf("Ready names the database state: %+v", c)
	}
	h.fake.mu.Lock()
	d.State = stateONLINE
	h.fake.byHost[ipB].dbs[db] = d
	h.fake.mu.Unlock()
	h.reconcile("g")
	h.mustAddress("database writable again", ipB)
}

// SC-60: the recorded primary's pod is Pending on a hostname pin: the condition names the pod's
// phase, the scheduling reason and the selector; nothing is promoted.
func TestSQLOP50NoPodIPNamesPending(t *testing.T) {
	h := newHarness(t, "")
	h.healthyB()
	h.r.APIReader = k8sClient
	ctx := context.Background()
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: instanceset.PodName(h.set, "b"), Namespace: h.ns},
		Spec: corev1.PodSpec{NodeSelector: map[string]string{"kubernetes.io/hostname": "sqlop-chaos-nowhere"},
			Containers: []corev1.Container{{Name: "mssql", Image: "x"}}},
	}
	if err := k8sClient.Create(ctx, pod); err != nil {
		t.Fatal(err)
	}
	pod.Status.Phase = corev1.PodPending
	pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: "Unschedulable",
		Message: "0/4 nodes are available: 4 node(s) didn't match Pod's node affinity/selector"}}
	if err := k8sClient.Status().Update(ctx, pod); err != nil {
		t.Fatal(err)
	}
	set := &sqlv1alpha1.SQLInstanceSet{}
	if err := k8sClient.Get(ctx, types.NamespacedName{Name: "tier1", Namespace: h.ns}, set); err != nil {
		t.Fatal(err)
	}
	for i := range set.Status.Members {
		if set.Status.Members[i].Name == "b" {
			set.Status.Members[i].PodIP = "" // the pod was re-created and is Pending
		}
	}
	if err := k8sClient.Status().Update(ctx, set); err != nil {
		t.Fatal(err)
	}
	n := len(h.fake.all())
	h.reconcileN("g", 2)
	h.mustAddress("no pod IP")
	c := cond(h.group("g"), CondPrimaryUnobserved)
	if c == nil || c.Reason != reasonNoPodIP || !strings.Contains(c.Message, "Pending") || !strings.Contains(c.Message, "Unschedulable") ||
		!strings.Contains(c.Message, "kubernetes.io/hostname=sqlop-chaos-nowhere") {
		t.Fatalf("the condition names the pending pod and its pin: %+v", c)
	}
	for _, s := range h.fake.all()[n:] {
		if strings.Contains(s, kForce) || strings.Contains(s, kFailover) {
			t.Fatalf("nothing is promoted: %v", h.fake.all()[n:])
		}
	}
}

// TODAY IN PROD (2026-12-18): with the operator scaled to 0, a person moved the group from b to c by
// hand (OFFLINE on b, FORCE on c, b's copy ASYNCHRONOUS_COMMIT, SET ROLE SECONDARY on a and b,
// RESUME) and patched status and slice to c. The operator comes back: it adopts that state calmly,
// with the address on c throughout, and sends nothing that changes a role or a copy's mode.
func TestSQLOP50AdoptManualMoveDoneWhileOperatorDown(t *testing.T) {
	for _, slowOld := range []bool{false, true} {
		name := "old-primary-answers"
		if slowOld {
			name = "old-primary-unobserved"
		}
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, "")
			h.healthyB()
			ctx := context.Background()
			ag := AGName(h.group("g"))
			srvB := instanceset.PodName(h.set, "b")
			// the person's statements, as sent by hand
			for _, s := range []struct{ host, sql string }{
				{ipB, OfflineSQL(ag)},
				{ipC, ForceFailoverSQL(ag)},
			} {
				if err := h.fake.Exec(ctx, instanceset.Target{Host: s.host}, s.sql); err != nil {
					t.Fatalf("%s: %v", s.sql, err)
				}
			}
			h.fake.setAsync(srvB, true)
			h.fake.addDB(ipC, stateONLINE)
			for _, ip := range []string{ipA, ipB} {
				if err := h.fake.Exec(ctx, instanceset.Target{Host: ip}, SetRoleSecondarySQL(ag)); err != nil {
					t.Fatalf("SET ROLE on %s: %v", ip, err)
				}
			}
			h.advance(time.Minute)
			for _, ip := range []string{ipA, ipB} {
				_ = h.fake.Exec(ctx, instanceset.Target{Host: ip}, ResumeSQL(db))
			}
			// status and slice patched to c
			h.setStatus(func(g *sqlv1alpha1.SQLDatabaseGroup) {
				g.Status.Primary, g.Status.PrimaryPod, g.Status.EndpointTarget = "c", instanceset.PodName(h.set, "c"), ipC
			})
			es := h.slice("g")
			ready := true
			es.Endpoints = []discoveryv1.Endpoint{{Addresses: []string{ipC}, Conditions: discoveryv1.EndpointConditions{Ready: &ready, Serving: &ready},
				TargetRef: &corev1.ObjectReference{Kind: "Pod", Namespace: h.ns, Name: instanceset.PodName(h.set, "c")}}}
			if err := k8sClient.Update(ctx, es); err != nil {
				t.Fatal(err)
			}
			if slowOld {
				h.down(ipB, true)
			}
			h.restart()
			w := &sliceWrites{}
			h.r.Client = w.client()
			n := len(h.fake.all())
			for i := range 8 {
				h.reconcile("g")
				h.advance(10 * time.Second)
				if a := addresses(h.slice("g")); !slices.Equal(a, []string{ipC}) {
					t.Fatalf("pass %d: slice %v, want [%s]", i, a, ipC)
				}
			}
			if w.emptied() {
				t.Fatalf("the slice was emptied: %v", w.writes)
			}
			g := h.group("g")
			if g.Status.Primary != "c" || g.Status.EndpointTarget != ipC {
				t.Fatalf("recorded primary c and its address: %q %q", g.Status.Primary, g.Status.EndpointTarget)
			}
			for _, s := range h.fake.all()[n:] {
				for _, k := range []string{kOffline, kForce, kFailover, kSetRole, kModify, kRemove, kAdd, kDropCopy} {
					if strings.HasSuffix(s, ": "+k) {
						t.Fatalf("the operator changed a role or a copy: %v", h.fake.all()[n:])
					}
				}
			}
			if h.fake.mode(srvB) != modeAsync {
				t.Fatal("b's copy stays asynchronous")
			}
			if c := cond(g, CondReady); c == nil || c.Status != metav1.ConditionTrue {
				t.Fatalf("Ready: %+v (phase %s, blocked %+v)", c, g.Status.Phase, cond(g, CondBlocked))
			}
		})
	}
}
