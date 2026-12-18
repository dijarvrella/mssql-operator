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
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/event"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/group"
)

// stepResult is step that also returns the pass's result.
func (h *harness) stepResult() ctrl.Result {
	h.t.Helper()
	res, err := h.r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Name: "move-skoolkraft", Namespace: h.ns}})
	if err != nil {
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
	return res
}

func (h *harness) groupObj() *sqlv1alpha1.SQLDatabaseGroup {
	h.t.Helper()
	g := &sqlv1alpha1.SQLDatabaseGroup{}
	if err := k8sClient.Get(context.Background(), types.NamespacedName{Name: groupName, Namespace: h.ns}, g); err != nil {
		h.t.Fatal(err)
	}
	return g
}

// SQLOP-33 hotfix 2: with the move controller's group watch filtered by
// group.IgnoreObservationOnly (and without be033fd's fast group polls), a cutover waiting on its
// group in StepGroup still advances: the step reads the group from the API server and asks for
// its own requeue (5 s) on every pass, so it needs no group event; the observation-only updates
// the predicate drops carry nothing the step reads, and the update that makes the group ready
// passes the predicate.
func TestSQLOP33CutoverWaitsOnGroupByOwnRequeue(t *testing.T) {
	h := newHarness(t, func(mv *sqlv1alpha1.SQLDatabaseMove) {
		mv.Spec.Group.Login = &sqlv1alpha1.GroupLoginSpec{Secret: sqlv1alpha1.TenantSecretRef{Namespace: "tenant-skoolkraft"}}
	})
	pairTenant(t, "tenant-skoolkraft", h.ns, "")
	h.until("ready", 40, ready)
	h.requestCutover(true)
	h.until("waiting for marker", 5, func(mv *sqlv1alpha1.SQLDatabaseMove) bool {
		return mv.Status.Cutover != nil && mv.Status.Cutover.Step == StepWaitTenantStopped
	})
	h.update(func(mv *sqlv1alpha1.SQLDatabaseMove) { mv.Spec.Cutover.TenantStopped = true })
	h.until("group created", 60, func(mv *sqlv1alpha1.SQLDatabaseMove) bool {
		return mv.Status.Cutover != nil && mv.Status.Cutover.GroupCreated
	})

	waiting := func(what string) {
		t.Helper()
		res := h.stepResult()
		mv := h.get()
		c := cond(mv, CondCutover)
		if mv.Status.Cutover == nil || mv.Status.Cutover.Step != StepGroup || c == nil || c.Reason != "WaitingForGroup" {
			t.Fatalf("%s: want StepGroup waiting for the group, got step %+v cond %+v", what, mv.Status.Cutover, c)
		}
		if res.RequeueAfter <= 0 || res.RequeueAfter > 5*time.Second {
			t.Fatalf("%s: the waiting step must poll by its own requeue (<= 5 s), got %v", what, res.RequeueAfter)
		}
	}
	waiting("after the group is created")

	// The group's own passes rewrite lastObserved: the predicate drops that update, and the
	// cutover goes on polling regardless.
	pred := group.IgnoreObservationOnly()
	g0 := h.groupObj()
	now := metav1.NewTime(time.Now().Truncate(time.Second))
	g0.Status.LastObserved = &now
	before := h.groupObj()
	if err := k8sClient.Status().Update(context.Background(), g0); err != nil {
		t.Fatal(err)
	}
	g1 := h.groupObj()
	if pred.Update(event.UpdateEvent{ObjectOld: before, ObjectNew: g1}) {
		t.Fatal("a lastObserved-only update of the group must be dropped by the move's group watch")
	}
	waiting("after an observation-only group update")
	waiting("a later pass with no group event at all")

	// The update that makes the group ready is not observation-only: it is delivered.
	h.groupHealthy()
	g2 := h.groupObj()
	if !pred.Update(event.UpdateEvent{ObjectOld: g1, ObjectNew: g2}) {
		t.Fatal("the group's readiness update must queue the move")
	}
	mv := h.until("cut over", 30, func(mv *sqlv1alpha1.SQLDatabaseMove) bool { return mv.Status.Phase == PhaseCutOver })
	if mv.Status.Cutover.GroupReadyAt == nil {
		t.Fatalf("GroupReadyAt not recorded: %+v", mv.Status.Cutover)
	}
}
