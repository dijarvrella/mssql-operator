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
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/api/equality"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
)

// ObservationOnly reports whether an update of a group changed nothing but what every pass reads
// again from the members: status.lastObserved (written by every pass that read all members) and
// the replicas' lastHardenedLSN (moves with every write of a live database). Nothing decides on
// such an update.
//
// SQLOP-33: the group controller watched its own groups without a predicate, so the status patch
// that ends every pass (lastObserved alone changes on a healthy group) queued the group again at
// once: 16 groups reconciled every ~3.3 s instead of every 30 s (production 2026-12-04, 116 of
// 127 watch events changed lastObserved only, the other 11 lastObserved and lastHardenedLSN), and
// each of those updates also queued every move that names the group.
func ObservationOnly(oldG, newG *sqlv1alpha1.SQLDatabaseGroup) bool {
	if oldG == nil || newG == nil {
		return false
	}
	return equality.Semantic.DeepEqual(withoutObservation(oldG), withoutObservation(newG))
}

func withoutObservation(g *sqlv1alpha1.SQLDatabaseGroup) *sqlv1alpha1.SQLDatabaseGroup {
	c := g.DeepCopy()
	c.ResourceVersion = ""
	c.ManagedFields = nil
	c.Status.LastObserved = nil
	c.Status.PromotableObservedAt = nil // SQLOP-6: written by every pass that reads the primary as PRIMARY
	for i := range c.Status.Replicas {
		c.Status.Replicas[i].LastHardenedLSN = ""
	}
	return c
}

// IgnoreObservationOnly drops group update events that are ObservationOnly. Every other change
// (spec, labels, annotations such as retry, reset-chain or move-primary-to, finalizers, the
// deletion, and any other status field: a transition step, the phase, the primary, a condition)
// still queues the group (or the moves that name it) at once.
func IgnoreObservationOnly() predicate.Predicate {
	return predicate.Funcs{
		UpdateFunc: func(e event.UpdateEvent) bool {
			o, ok1 := e.ObjectOld.(*sqlv1alpha1.SQLDatabaseGroup)
			n, ok2 := e.ObjectNew.(*sqlv1alpha1.SQLDatabaseGroup)
			if !ok1 || !ok2 {
				return true
			}
			return !ObservationOnly(o, n)
		},
	}
}

// setLocks serialises, per instance set, the few parts of a pass that read other groups (or their
// seeding slot Leases) and then act on what they read: taking or driving a copy change (one seed
// onto a member at a time, maxCopiesPerMember, the volume check), choosing a bootstrap placement
// (fewest copies) and taking a seeding slot. With one worker (before SQLOP-33) no two passes ran
// at once; with --group-concurrency above 1 these sections keep that guarantee. The rest of a pass
// (member reads, steps of the group's own transition, endpoint, logins) runs in parallel.
type setLocks struct {
	m sync.Map // "namespace/set" -> *sync.Mutex
}

// lockSet takes the lock of the group's instance set for the rest of the section and returns its
// release. A pass that already holds it (a section that calls another) gets a no-op release.
func (r *Reconciler) lockSet(st *state) func() {
	if st.setLocked {
		return func() {}
	}
	v, _ := r.sets.m.LoadOrStore(st.g.Namespace+"/"+st.g.Spec.InstanceSet, &sync.Mutex{})
	mu := v.(*sync.Mutex)
	mu.Lock()
	st.setLocked = true
	return func() {
		st.setLocked = false
		mu.Unlock()
	}
}

// cutoverPoll is how often a group is read while a cutover or rollback waits on it, and
// cutoverAfterStatement how soon after a pass of such a group that sent a statement.
const (
	cutoverPoll           = 2 * time.Second
	cutoverAfterStatement = 250 * time.Millisecond
)

// cutoverWaiting says whether a move that names the group is cutting over or rolling back (its
// tenant is stopped or about to be): the move's StepGroup waits for this group to read Healthy,
// Ready, Protected and every member joined and SYNCHRONIZED. Before SQLOP-33 the group's own
// status patch (lastObserved) queued the next pass at once, so a member's SYNCHRONIZED was seen
// within seconds; with that self-trigger gone a not-Healthy group would wait its 10 s requeue.
// So for such a group every pass reads its members fresh (no cached snapshot) and the next pass
// comes within cutoverPoll. The phases are the move's (internal/move/names.go; move imports this
// package, not the other way round). A list error reads as false: the normal requeue applies.
func (r *Reconciler) cutoverWaiting(ctx context.Context, g *sqlv1alpha1.SQLDatabaseGroup) bool {
	list := &sqlv1alpha1.SQLDatabaseMoveList{}
	rd := r.Moves
	if rd == nil {
		rd = r.reader()
	}
	if err := rd.List(ctx, list, client.InNamespace(g.Namespace)); err != nil {
		return false
	}
	for i := range list.Items {
		if mv := &list.Items[i]; mv.Spec.Group.Name == g.Name && MoveUrgent(mv) {
			return true
		}
	}
	return false
}

// cutoverRequeue: while a move's cutover or rollback waits on the group (the tenant is stopped),
// the group is read again every cutoverPoll whatever the pass asked for, and at once
// (cutoverAfterStatement) after a pass that sent a statement: its effect is read next.
func cutoverRequeue(st *state, out ctrl.Result, err error) ctrl.Result {
	if st == nil || !st.cutover || err != nil || out.RequeueAfter == 0 {
		return out
	}
	limit := cutoverPoll
	if st.statements > 0 {
		limit = cutoverAfterStatement
	}
	out.RequeueAfter = min(out.RequeueAfter, limit)
	return out
}

// MoveUrgent says whether a move is in, or about to start, the part of its life its tenant waits
// for: a requested or running cutover, a requested or running rollback (also after CutOver).
// Finished moves (CutOver without a rollback, RolledBack, Finalized) are not urgent. The move
// controller queues urgent moves first (move.Urgent) and this controller polls their groups.
func MoveUrgent(mv *sqlv1alpha1.SQLDatabaseMove) bool {
	if mv == nil {
		return false
	}
	switch mv.Status.Phase {
	case "CuttingOver", "RollingBack":
		return true
	case "CutOver":
		return mv.Spec.Rollback.Requested || mv.Status.Rollback != nil
	case "RolledBack", "Finalized":
		return false
	}
	return mv.Spec.Cutover.Requested || mv.Spec.Rollback.Requested || mv.Status.Cutover != nil || mv.Status.Rollback != nil
}
