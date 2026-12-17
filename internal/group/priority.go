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
	"sort"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/priorityqueue"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
)

// Queue priorities of groups with --group-move-priority (SQLOP-33). controller-runtime's queue hands
// out the highest priority that is due; without the flag every group has the same one and a
// requested move waits a whole queue cycle (60-300 s in production, 2026-12-15).
const (
	// priorityUrgent: the tenant has no address or its primary is in question, a planned move is
	// before its promotion, or a requested move may start now.
	priorityUrgent = 100
	// priorityOverdue: no pass for overdueAfter (twice the healthy requeue). Above the waiting moves and the routine passes, so
	// neither starves them; below priorityUrgent, because on a saturated queue most groups are
	// overdue and a move would wait behind all of them.
	priorityOverdue = 60
	// priorityMoveWaiting: a requested move that waits for others or was refused, and a promoted
	// move that resynchronizes with its address published.
	priorityMoveWaiting = 50

	overdueAfter = 60 * time.Second
	// longOverdue: a group still without a pass is raised to priorityUrgent and waits its turn with
	// the moves (the coordinator and the rebalancer need an observation within 2 min).
	longOverdue  = 90 * time.Second
	overdueSweep = 15 * time.Second
)

// defaultMovesPerMember is the limit of planned moves per member when --max-moves-per-member is 0
// and either several workers or the priority for moves could otherwise run many at once.
const defaultMovesPerMember = 2

var oldestPass = prometheus.NewGauge(prometheus.GaugeOpts{
	Name: "sqlop_group_oldest_pass_seconds",
	Help: "Time since the last reconcile pass of the group that waited longest (only with --group-move-priority).",
})

func init() { metrics.Registry.MustRegister(oldestPass) }

// movesPerMember is the effective limit of planned moves per member (0 = none).
func (r *Reconciler) movesPerMember() int {
	if r.MaxMovesPerMember > 0 {
		return r.MaxMovesPerMember
	}
	if r.MaxConcurrentReconciles > 1 || r.MovePriority {
		return defaultMovesPerMember
	}
	return 0
}

// moveSwitching: a planned move is open and its target is not observed PRIMARY yet: OFFLINE or
// FORCE_FAILOVER may be running on its two members. One that is Blocked past its step's bound waits
// for a person and does not count: it would hold up every other move meanwhile.
func (r *Reconciler) moveSwitching(g *sqlv1alpha1.SQLDatabaseGroup) bool {
	t := g.Status.Transition
	if t == nil || t.Kind != KindPlannedMove || (g.Status.Phase == PhaseBlocked && r.stepAge(t) > offlineTimeout) {
		return false
	}
	return t.Step != StepResync && t.Step != StepResume
}

// moveSlotFull says why no move between from and to may start now ("" = it may): each member takes
// part in at most movesPerMember switching moves. The caller holds the set lock until its own
// transition is recorded, and the count is read from the API server, so it is exact with several
// workers and survives a restart.
func (r *Reconciler) moveSlotFull(ctx context.Context, st *state, from, to string) (string, error) {
	limit := r.movesPerMember()
	if limit <= 0 {
		return "", nil
	}
	list := &sqlv1alpha1.SQLDatabaseGroupList{}
	if err := r.reader().List(ctx, list, client.InNamespace(st.g.Namespace)); err != nil {
		return "", err
	}
	n := map[string]int{}
	for i := range list.Items {
		o := &list.Items[i]
		if o.Name != st.g.Name && o.Spec.InstanceSet == st.g.Spec.InstanceSet && r.moveSwitching(o) {
			n[o.Status.Transition.From]++
			n[o.Status.Transition.To]++
		}
	}
	for _, m := range []string{from, to} {
		if n[m] >= limit {
			// no counts or names: the text must not change from pass to pass
			return "member " + m + " takes part in as many planned moves as allowed (--max-moves-per-member); this one starts after them", nil
		}
	}
	return "", nil
}

// moveAsked: the group carries a move request that is not done.
func moveAsked(g *sqlv1alpha1.SQLDatabaseGroup) bool {
	to, off := g.Annotations[AnnotationMovePrimaryTo], g.Annotations[AnnotationMovePrimaryOff]
	return (to != "" && to != g.Status.Primary) || (off != "" && off == g.Status.Primary)
}

// addressInQuestion: a bootstrapped group whose clients have no address, or whose recorded primary
// is not observed or does not report PRIMARY.
func addressInQuestion(g *sqlv1alpha1.SQLDatabaseGroup) bool {
	if g.Status.AvailabilityGroupName == "" || g.Status.Phase == PhaseInvalid ||
		meta.IsStatusConditionTrue(g.Status.Conditions, CondConflict) || meta.IsStatusConditionTrue(g.Status.Conditions, CondAdoption) {
		return false // not bootstrapped, or the operator publishes no address for it
	}
	if g.Status.EndpointTarget == "" || meta.IsStatusConditionTrue(g.Status.Conditions, CondPrimaryUnobserved) {
		return true
	}
	for _, rs := range g.Status.Replicas {
		if rs.Member == g.Status.Primary && rs.Role != "" && rs.Role != rolePRIMARY {
			return true
		}
	}
	return false
}

// priorityOf is the queue priority of g after a pass, or on an event.
func (r *Reconciler) priorityOf(ctx context.Context, g *sqlv1alpha1.SQLDatabaseGroup) int {
	t := g.Status.Transition
	switch {
	case addressInQuestion(g):
		return priorityUrgent
	case t != nil && t.Kind == KindPlannedMove:
		if r.moveSwitching(g) {
			return priorityUrgent
		}
		return priorityMoveWaiting
	case moveAsked(g):
		if c := findCond(g, CondMove); c != nil && (c.Reason == reasonRefused || c.Reason == reasonMoveWaiting) {
			return priorityMoveWaiting
		}
		if r.nextToMove(ctx, g) {
			return priorityUrgent
		}
		return priorityMoveWaiting
	}
	return 0
}

// nextToMove: g is among the spec.failover.maxParallelRoleChanges moves of its set that are open or
// asked first (by name), so 23 requests at once do not put 23 groups ahead of everything else.
func (r *Reconciler) nextToMove(ctx context.Context, g *sqlv1alpha1.SQLDatabaseGroup) bool {
	rd := r.Groups
	if rd == nil {
		rd = r.reader()
	}
	set := &sqlv1alpha1.SQLInstanceSet{}
	if err := rd.Get(ctx, types.NamespacedName{Namespace: g.Namespace, Name: g.Spec.InstanceSet}, set); err != nil {
		return false
	}
	limit := int(set.Spec.Failover.MaxParallelRoleChanges)
	if limit <= 0 {
		limit = 8
	}
	list := &sqlv1alpha1.SQLDatabaseGroupList{}
	if err := rd.List(ctx, list, client.InNamespace(g.Namespace)); err != nil {
		return false
	}
	var asked []string
	for i := range list.Items {
		o := &list.Items[i]
		if o.Name == g.Name || o.Spec.InstanceSet != g.Spec.InstanceSet {
			continue
		}
		if r.moveSwitching(o) {
			limit--
			continue
		}
		c := findCond(o, CondMove)
		if o.Status.Transition == nil && moveAsked(o) && (c == nil || (c.Reason != reasonRefused && c.Reason != reasonMoveWaiting)) {
			asked = append(asked, o.Name)
		}
	}
	sort.Strings(asked)
	return sort.SearchStrings(asked, g.Name) < limit
}

// waitingMoves are the first two groups (by name) whose move waits for a member that the finished
// move of was used; a pass of each decides again. More would only wait again.
func (r *Reconciler) waitingMoves(ctx context.Context, was *sqlv1alpha1.SQLDatabaseGroup) []*sqlv1alpha1.SQLDatabaseGroup {
	list := &sqlv1alpha1.SQLDatabaseGroupList{}
	if err := r.Groups.List(ctx, list, client.InNamespace(was.Namespace)); err != nil {
		return nil
	}
	used := []string{was.Status.Transition.From, was.Status.Transition.To}
	var out []*sqlv1alpha1.SQLDatabaseGroup
	for i := range list.Items {
		g := &list.Items[i]
		if c := findCond(g, CondMove); c == nil || c.Reason != reasonMoveWaiting || !moveAsked(g) || g.Spec.InstanceSet != was.Spec.InstanceSet {
			continue
		}
		if contains(used, g.Status.Primary) || contains(used, g.Annotations[AnnotationMovePrimaryTo]) {
			out = append(out, g)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out[:min(len(out), 2)]
}

// passLog is when each group's last pass ended (start: when this process started to look).
type passLog struct {
	mu    sync.Mutex
	start time.Time
	last  map[types.NamespacedName]time.Time
}

// since is the time since k's last pass (or since the log started).
func (p *passLog) since(k types.NamespacedName, now time.Time) time.Duration {
	p.mu.Lock()
	defer p.mu.Unlock()
	if at, ok := p.last[k]; ok {
		return now.Sub(at)
	}
	return now.Sub(p.start)
}

func (p *passLog) done(k types.NamespacedName, now time.Time) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.last == nil {
		p.last = map[types.NamespacedName]time.Time{}
	}
	p.last[k] = now
}

// overdue returns the groups without a pass for at least after, and the longest time without one.
// Groups that no longer exist are forgotten.
func (p *passLog) overdue(groups []types.NamespacedName, now time.Time, after time.Duration) ([]types.NamespacedName, time.Duration) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.start.IsZero() {
		p.start = now
	}
	var out []types.NamespacedName
	var oldest time.Duration
	keep := make(map[types.NamespacedName]time.Time, len(groups))
	for _, k := range groups {
		at, ok := p.last[k]
		if ok {
			keep[k] = at
		} else {
			at = p.start
		}
		age := now.Sub(at)
		oldest = max(oldest, age)
		if age >= after {
			out = append(out, k)
		}
	}
	p.last = keep
	return out, oldest
}

// sweepOverdue queues the groups without a pass for overdueAfter ahead of routine work. It also
// covers groups no pass has reached since the operator started: they wait at the initial list's
// priority (-100), below every group that had its first pass and is requeued at 0.
func (r *Reconciler) sweepOverdue(ctx context.Context, out chan<- event.GenericEvent) error {
	tick := time.NewTicker(overdueSweep)
	defer tick.Stop()
	for {
		list := &sqlv1alpha1.SQLDatabaseGroupList{}
		if err := r.Groups.List(ctx, list); err == nil {
			keys := make([]types.NamespacedName, 0, len(list.Items))
			for i := range list.Items {
				keys = append(keys, client.ObjectKeyFromObject(&list.Items[i]))
			}
			now := time.Now()
			late, oldest := r.passes.overdue(keys, now, overdueAfter)
			oldestPass.Set(oldest.Seconds())
			for _, k := range late {
				g := &sqlv1alpha1.SQLDatabaseGroup{}
				g.Namespace, g.Name = k.Namespace, k.Name
				if r.passes.since(k, now) >= longOverdue {
					g.Annotations = map[string]string{annotationLongOverdue: "true"} // only on this event's copy
				}
				select {
				case out <- event.GenericEvent{Object: g}:
				case <-ctx.Done():
					return nil
				}
			}
		}
		select {
		case <-tick.C:
		case <-ctx.Done():
			return nil
		}
	}
}

type groupQueue = workqueue.TypedRateLimitingInterface[reconcile.Request]

func addAt(q groupQueue, o client.Object, prio int) {
	req := reconcile.Request{NamespacedName: client.ObjectKeyFromObject(o)}
	if pq, ok := q.(priorityqueue.PriorityQueue[reconcile.Request]); ok {
		pq.AddWithOpts(priorityqueue.AddOpts{Priority: ptr.To(prio)}, req)
		return
	}
	q.Add(req)
}

// moveEvents raises a group whose move request was set or changed, and, when the operator starts,
// every group whose state asks for it (For's own handler queues it as before; the higher wins). A
// move that stops switching raises the next waiting ones.
func (r *Reconciler) moveEvents() handler.EventHandler {
	raise := func(ctx context.Context, o client.Object, q groupQueue) {
		if g, ok := o.(*sqlv1alpha1.SQLDatabaseGroup); ok {
			if p := r.priorityOf(ctx, g); p > 0 {
				addAt(q, g, p)
			}
		}
	}
	return handler.Funcs{
		CreateFunc: func(ctx context.Context, e event.CreateEvent, q groupQueue) { raise(ctx, e.Object, q) },
		UpdateFunc: func(ctx context.Context, e event.UpdateEvent, q groupQueue) {
			o, n := e.ObjectOld.GetAnnotations(), e.ObjectNew.GetAnnotations()
			for _, k := range []string{AnnotationMovePrimaryTo, AnnotationMovePrimaryOff} {
				if g, ok := e.ObjectNew.(*sqlv1alpha1.SQLDatabaseGroup); ok && n[k] != "" && n[k] != o[k] {
					g = g.DeepCopy()
					meta.RemoveStatusCondition(&g.Status.Conditions, CondMove) // the outcome of an earlier request
					raise(ctx, g, q)
					return
				}
			}
			was, ok1 := e.ObjectOld.(*sqlv1alpha1.SQLDatabaseGroup)
			is, ok2 := e.ObjectNew.(*sqlv1alpha1.SQLDatabaseGroup)
			if ok1 && ok2 && r.moveSwitching(was) && !r.moveSwitching(is) {
				for _, g := range r.waitingMoves(ctx, was) {
					addAt(q, g, priorityUrgent)
				}
			}
		},
	}
}

// annotationLongOverdue marks the sweep's event of a group past longOverdue (never written to a
// group).
const annotationLongOverdue = "sqlop.internal/long-overdue"

func overdueEvents() handler.EventHandler {
	return handler.Funcs{GenericFunc: func(_ context.Context, e event.GenericEvent, q groupQueue) {
		p := priorityOverdue
		if e.Object.GetAnnotations()[annotationLongOverdue] != "" {
			p = priorityUrgent
		}
		addAt(q, e.Object, p)
	}}
}

// withPriority sets the priority of the pass's requeue on every return path: nil would keep the one
// the group was taken with, so a finished move would stay ahead for good.
func (r *Reconciler) withPriority(ctx context.Context, g *sqlv1alpha1.SQLDatabaseGroup, out ctrl.Result) ctrl.Result {
	if !r.MovePriority || g.Name == "" { // "": the group is gone
		return out
	}
	r.passes.done(client.ObjectKeyFromObject(g), time.Now())
	out.Priority = ptr.To(r.priorityOf(ctx, g))
	return out
}
