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

// SQLOP-50 (issue #90), area queue-resync: the group controller's queue and the end of a planned
// move. One slow member, a few groups whose status changes every pass, or an initial list queued
// at low priority must not delay another group's address repair or a move's next step; and a move
// whose new primary stops answering or loses its pod ends in a bounded, named state.

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"time"

	discoveryv1 "k8s.io/api/discovery/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/priorityqueue"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
)

// reasonPromotedPrimaryLost: Blocked (sticky) when the new primary of a planned move is not
// observed PRIMARY past the resync bound.
const reasonPromotedPrimaryLost = "PromotedPrimaryLost"

// blockedNoPrimaryRecheck is when a group Blocked because nobody is primary is read again.
const blockedNoPrimaryRecheck = 10 * time.Second

// promotedPrimaryLostText names what is known when the move's new primary is not observed PRIMARY
// past the resync bound. It carries no age or count, so a run of such passes writes it once.
func promotedPrimaryLostText(st *state, t *sqlv1alpha1.GroupTransition) string {
	seen := "does not answer the operator's checks"
	if role, ok := st.localRoles()[t.To]; ok {
		seen = fmt.Sprintf("answers as %q", nz(role, "not joined"))
	}
	if st.podIP[t.To] == "" {
		seen = "has no pod IP (its pod is gone or not scheduled)"
	}
	return fmt.Sprintf("planned move %s -> %s: %s was promoted and recorded as the primary, and for longer than %s after the promotion it is not observed as PRIMARY: it %s. "+
		"Nothing more is sent and the operator does not promote %s again. The address stays on %s only while it does not answer and still has the published IP; "+
		"it is withdrawn on evidence (another role, a new pod IP). %s",
		t.From, t.To, t.To, resyncTimeout, seen, t.From, t.To, manualRecovery(st, t.To))
}

// PriorityUrgent is the queue priority of a group whose client address or tenant waits on its next
// pass: a planned move is open or requested, a cutover waits on it, or its EndpointSlice was found
// without an address. Every other group is queued at 0, also after the initial list (whose items
// controller-runtime queues at -100 and, without Result.Priority, re-queues at -100 forever: prod
// 2026-12-08..15, 44 groups starved behind a few that changed every pass).
const PriorityUrgent = 100

// groupPriority is the queue priority of g after a pass (or of an event about it).
func groupPriority(g *sqlv1alpha1.SQLDatabaseGroup, cutover bool) int {
	if g == nil {
		return 0
	}
	if cutover || g.Status.Transition != nil {
		return PriorityUrgent
	}
	for _, k := range []string{AnnotationMovePrimaryTo, AnnotationMovePrimaryOff} {
		if _, ok := g.Annotations[k]; ok {
			return PriorityUrgent
		}
	}
	return 0
}

// withPriority sets the result's queue priority: every requeue of a group competes at its own
// priority, never at the priority of the event that first queued it.
func withPriority(out ctrl.Result, g *sqlv1alpha1.SQLDatabaseGroup, cutover bool) ctrl.Result {
	out.Priority = ptr.To(groupPriority(g, cutover))
	return out
}

// StatusOnly reports whether an update of a group changed nothing but its status (and the
// resource version): the group controller's own writes. Spec, labels, annotations, finalizers and
// the deletion are not StatusOnly.
func StatusOnly(oldG, newG *sqlv1alpha1.SQLDatabaseGroup) bool {
	if oldG == nil || newG == nil {
		return false
	}
	strip := func(g *sqlv1alpha1.SQLDatabaseGroup) *sqlv1alpha1.SQLDatabaseGroup {
		c := g.DeepCopy()
		c.ResourceVersion = ""
		c.ManagedFields = nil
		c.Status = sqlv1alpha1.SQLDatabaseGroupStatus{}
		return c
	}
	return equality.Semantic.DeepEqual(strip(oldG), strip(newG))
}

type groupQueue = workqueue.TypedRateLimitingInterface[reconcile.Request]

// enqueueGroup adds req with the given priority when a priority queue is in use.
func enqueueGroup(q groupQueue, req reconcile.Request, priority int) {
	if pq, ok := q.(priorityqueue.PriorityQueue[reconcile.Request]); ok {
		pq.AddWithOpts(priorityqueue.AddOpts{Priority: ptr.To(priority)}, req)
		return
	}
	q.Add(req)
}

// groupEvents queues a group for its own events. The group controller writes the status of a group
// only from the group's own pass, and every pass returns its own requeue: an update that changed
// the status alone does not queue the group again (SQLOP-50 SC-22: a refused move or a Blocked
// condition whose message changed every pass queued the group at once, ignoring its 30 s requeue,
// and took the only worker). Everything else is queued at once, at groupPriority, so a move
// request is served before the periodic passes of other groups (SC-23).
func groupEvents() handler.TypedEventHandler[client.Object, reconcile.Request] {
	req := func(o client.Object) reconcile.Request {
		return reconcile.Request{NamespacedName: types.NamespacedName{Namespace: o.GetNamespace(), Name: o.GetName()}}
	}
	prio := func(o client.Object) int {
		g, _ := o.(*sqlv1alpha1.SQLDatabaseGroup)
		return groupPriority(g, false)
	}
	return handler.Funcs{
		CreateFunc: func(_ context.Context, e event.CreateEvent, q groupQueue) {
			enqueueGroup(q, req(e.Object), prio(e.Object))
		},
		UpdateFunc: func(_ context.Context, e event.UpdateEvent, q groupQueue) {
			o, ok1 := e.ObjectOld.(*sqlv1alpha1.SQLDatabaseGroup)
			n, ok2 := e.ObjectNew.(*sqlv1alpha1.SQLDatabaseGroup)
			if ok1 && ok2 && StatusOnly(o, n) {
				return
			}
			enqueueGroup(q, req(e.ObjectNew), prio(e.ObjectNew))
		},
		DeleteFunc: func(_ context.Context, e event.DeleteEvent, q groupQueue) {
			enqueueGroup(q, req(e.Object), 0)
		},
		GenericFunc: func(_ context.Context, e event.GenericEvent, q groupQueue) {
			enqueueGroup(q, req(e.Object), prio(e.Object))
		},
	}
}

// sliceEvents queues the group of an EndpointSlice event; a slice that has no address (emptied by
// a person or another writer, or deleted) is urgent: the repair of a client address is not queued
// behind the periodic passes of other groups (SQLOP-50 SC-21).
func sliceEvents() handler.TypedEventHandler[client.Object, reconcile.Request] {
	add := func(o client.Object, q groupQueue, deleted bool) {
		n := o.GetLabels()[LabelGroup]
		if n == "" {
			return
		}
		p := 0
		if es, ok := o.(*discoveryv1.EndpointSlice); deleted || (ok && len(es.Endpoints) == 0) {
			p = PriorityUrgent
		}
		enqueueGroup(q, reconcile.Request{NamespacedName: types.NamespacedName{Name: n, Namespace: o.GetNamespace()}}, p)
	}
	return handler.Funcs{
		CreateFunc:  func(_ context.Context, e event.CreateEvent, q groupQueue) { add(e.Object, q, false) },
		UpdateFunc:  func(_ context.Context, e event.UpdateEvent, q groupQueue) { add(e.ObjectNew, q, false) },
		DeleteFunc:  func(_ context.Context, e event.DeleteEvent, q groupQueue) { add(e.Object, q, true) },
		GenericFunc: func(_ context.Context, e event.GenericEvent, q groupQueue) { add(e.Object, q, false) },
	}
}

// refreshMembers reads the given members fresh (bypassing the cache), all at once: a move step
// waits for the slowest member, not for the sum of every member's check (SQLOP-50 SC-21, SC-23: a
// member whose checks take ~10 s held the only worker for up to 30 s per step).
func (r *Reconciler) refreshMembers(ctx context.Context, st *state, members []string) {
	type read struct {
		m    string
		snap *MemberSnapshot
		err  error
	}
	var wg sync.WaitGroup
	out := make(chan read, len(members))
	for _, m := range members {
		t, ok := st.targets[m]
		if !ok {
			continue
		}
		r.Snapshots.Invalidate(t.Host)
		wg.Go(func() {
			snap, err := r.Snapshots.SnapshotMember(ctx, t, st.memberID(m))
			out <- read{m, snap, err}
		})
	}
	wg.Wait()
	close(out)
	for rd := range out {
		if rd.err != nil {
			delete(st.snaps, rd.m)
			continue
		}
		st.snaps[rd.m] = rd.snap
	}
}

// repairHeldEndpoint runs in a held pass (a member's check failed within the grace): when the held
// members do not include the recorded primary and the recorded primary answers as the one PRIMARY
// with a writable database, its address is published if the slice does not already hold it.
// Nothing else is decided (SQLOP-50 SC-21: a slow secondary held every pass of the groups that list
// it, so an emptied slice was not repaired until the slow member answered or its grace ran out).
func (r *Reconciler) repairHeldEndpoint(ctx context.Context, st *state) error {
	g := st.g
	rec := g.Status.Primary
	if rec == "" || g.Status.Transition != nil || slices.Contains(st.held, rec) || !st.serviceOurs {
		return nil
	}
	if _, ok := st.snaps[rec]; !ok {
		return nil
	}
	ip, keep, _, _ := st.desiredEndpoint()
	if keep || ip == "" {
		return nil // only a repair: a withdrawal waits for a pass that is not held
	}
	return r.setEndpoint(ctx, st, ip) // writes nothing when the slice already holds it
}
