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

// Gates of a planned move's start (SQLOP-50, issue #90): what a move request must pass before the
// transition is recorded, what happens after an abort, and how long a step has run when another
// operator process recorded it. Every gate here only refuses or waits: none sends SQL.

import (
	"context"
	"fmt"
	"maps"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

const (
	// CondMoveAborted: True when the group's last planned move was aborted, at its
	// lastTransitionTime. Reason RequestPending: the request annotations of that move were not
	// removed yet (the patch failed); they are the consumed request, never a new one, and are
	// removed on the next pass instead of starting the same move again (SC-11). Reason Aborted:
	// removed. A new request waits moveRetryBackoff after the abort; the planner waits
	// rebalanceAbortPause. False once a later move completes.
	CondMoveAborted = "MoveAborted"
	// reasonRequestPending: see CondMoveAborted.
	reasonRequestPending = "RequestPending"
	// reasonMoveWaiting: a requested move waits (set-wide limit, backoff after an abort, the
	// source not observed); the request stays and is taken once the wait ends.
	reasonMoveWaiting = "Waiting"

	// moveRetryBackoff: after an aborted planned move, a new request of the same group waits this
	// long (SC-09: a person or a script re-requesting every 30 s).
	moveRetryBackoff = 5 * time.Minute
	// rebalanceAbortPause: after any aborted planned move of a set, the planner requests no primary
	// move in that set for this long, and none of that group (SC-09, SC-10).
	rebalanceAbortPause = 30 * time.Minute
	// moveStableFor: a planned move does not start while the member check of its source or target
	// failed less than this long ago (SC-08, SC-09: a flapping member answers one check, the move
	// starts, the next check fails and the move aborts).
	moveStableFor = 30 * time.Second
	// defaultMaxParallelRoleChanges is spec.failover.maxParallelRoleChanges when unset.
	defaultMaxParallelRoleChanges = 8
)

// abortConds marks an aborted move in the abort's own locked write. The condition is set False
// first so that lastTransitionTime is this abort's time even when the previous abort left it True.
func abortConds(now time.Time, msg string, pending bool) []metav1.Condition {
	reason := ReasonMoveAborted
	if pending {
		reason = reasonRequestPending
	}
	at := metav1.NewTime(now)
	return []metav1.Condition{
		{Type: CondMoveAborted, Status: metav1.ConditionFalse, Reason: "Rearmed", LastTransitionTime: at},
		{Type: CondMoveAborted, Status: metav1.ConditionTrue, Reason: reason, Message: msg, LastTransitionTime: at},
	}
}

// lastAbort returns when the group's last planned move was aborted (zero: not aborted, or a later
// move completed) and whether its request annotations are still the consumed ones.
func lastAbort(g *sqlv1alpha1.SQLDatabaseGroup) (time.Time, bool) {
	c := findCond(g, CondMoveAborted)
	if c == nil || c.Status != metav1.ConditionTrue {
		return time.Time{}, false
	}
	return c.LastTransitionTime.Time, c.Reason == reasonRequestPending
}

func moveAnnotationKeys(g *sqlv1alpha1.SQLDatabaseGroup) []string {
	var keys []string
	for _, k := range []string{AnnotationMovePrimaryTo, AnnotationMovePrimaryOff} {
		if _, ok := g.Annotations[k]; ok {
			keys = append(keys, k)
		}
	}
	return keys
}

// moveBackoff runs before a request is considered. The request annotations an abort could not
// remove are removed now and start nothing (SC-11); a new request within moveRetryBackoff of the
// abort waits, with the annotation kept (SC-09). done=true ends the pass's move handling.
func (r *Reconciler) moveBackoff(ctx context.Context, st *state) (time.Duration, bool) {
	g := st.g
	at, pending := lastAbort(g)
	if at.IsZero() {
		return 0, false
	}
	keys := moveAnnotationKeys(g)
	if pending {
		c := findCond(g, CondMoveAborted)
		if len(keys) > 0 {
			msg := fmt.Sprintf("the request (%s) belongs to the planned move aborted at %s and is not taken again; it is removed. Re-request to try again",
				annotationText(g, keys), at.UTC().Format(time.RFC3339))
			if err := r.dropMoveAnnotations(ctx, st, keys...); err != nil {
				msg = fmt.Sprintf("the request (%s) belongs to the planned move aborted at %s and is not taken again; removing it failed (%v), retried on the next pass",
					annotationText(g, keys), at.UTC().Format(time.RFC3339), err)
				if prev := findCond(st.orig, CondMove); prev == nil || prev.Message != msg {
					r.event(g, corev1.EventTypeWarning, "MoveRequestNotRemoved", msg)
				}
				setCond(g, CondMove, metav1.ConditionFalse, ReasonMoveAborted, msg)
				return 30 * time.Second, true
			}
			r.event(g, corev1.EventTypeNormal, "MoveRequestRemoved", msg)
		}
		setCond(g, CondMoveAborted, metav1.ConditionTrue, ReasonMoveAborted, c.Message)
		return time.Second, true
	}
	if len(keys) == 0 {
		return 0, false
	}
	if wait := moveRetryBackoff - r.now().Sub(at); wait > 0 {
		msg := fmt.Sprintf("the last planned move of this group was aborted at %s; the request (%s) waits until %s (%s after an abort) and is then taken",
			at.UTC().Format(time.RFC3339), annotationText(g, keys), at.Add(moveRetryBackoff).UTC().Format(time.RFC3339), moveRetryBackoff)
		r.moveWaits(st, msg)
		return min(wait, 30*time.Second), true
	}
	return 0, false
}

func annotationText(g *sqlv1alpha1.SQLDatabaseGroup, keys []string) string {
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, k+"="+g.Annotations[k])
	}
	return strings.Join(parts, ", ")
}

// moveWaits reports a request that is kept and taken later (a Warning event when the message is new).
func (r *Reconciler) moveWaits(st *state, msg string) {
	if c := findCond(st.orig, CondMove); c == nil || c.Message != msg {
		r.event(st.g, corev1.EventTypeWarning, "MoveWaiting", msg)
	}
	setCond(st.g, CondMove, metav1.ConditionFalse, reasonMoveWaiting, msg)
}

// moveRequestUnobserved reports a pending move request while the recorded primary cannot be read
// (SC-08 variant A: nothing was written, and nothing said why the move did not start).
func (r *Reconciler) moveRequestUnobserved(st *state) {
	g := st.g
	keys := moveAnnotationKeys(g)
	if len(keys) == 0 || g.Status.Transition != nil {
		return
	}
	r.moveWaits(st, fmt.Sprintf("the recorded primary %s is not observed (its member checks fail); the request (%s) is not started and the address is left as it is. It is taken once %s answers as PRIMARY",
		g.Status.Primary, annotationText(g, keys), g.Status.Primary))
}

// selfMove refuses a request to move the primary to the member that already is the primary
// (SC-99): removed with a Warning, instead of silently.
func (r *Reconciler) selfMove(ctx context.Context, st *state) (time.Duration, bool, error) {
	g := st.g
	to := g.Annotations[AnnotationMovePrimaryTo]
	if to == "" || g.Status.Primary == "" || to != g.Status.Primary {
		return 0, false, nil
	}
	msg := fmt.Sprintf("member %s is already the primary; the request %s=%s is removed", to, AnnotationMovePrimaryTo, to)
	r.event(g, corev1.EventTypeWarning, "MoveRefused", msg)
	setCond(g, CondMove, metav1.ConditionFalse, reasonRefused, msg)
	return 30 * time.Second, true, r.dropMoveAnnotations(ctx, st, AnnotationMovePrimaryTo)
}

// recentlyFailed names the members among ms whose member check failed less than moveStableFor ago
// (a member that answers now and then is not a member a move can rely on). "" means none.
func (r *Reconciler) recentlyFailed(st *state, ms ...string) string {
	if r.Snapshots == nil {
		return ""
	}
	var out []string
	for _, m := range ms {
		if ago, ok := r.Snapshots.LastFailed(st.memberID(m), st.podIP[m]); ok && ago < moveStableFor {
			out = append(out, fmt.Sprintf("the member check of %s failed %s ago (a move needs %s of answered checks)", m, ago.Round(time.Second), moveStableFor))
		}
	}
	return strings.Join(out, "; ")
}

// freshStart reads the source and the target again, bypassing the cache, and checks the move on
// that reading (SC-08, SC-16: the start decided on a snapshot up to the cache's TTL old). "" means
// ready.
func (r *Reconciler) freshStart(ctx context.Context, st *state, from, to string) string {
	var failed []string
	for _, m := range []string{from, to} {
		t, ok := st.targets[m]
		if !ok {
			failed = append(failed, m+" has no address")
			continue
		}
		r.Snapshots.Invalidate(t.Host)
		snap, err := r.Snapshots.SnapshotMember(ctx, t, st.memberID(m))
		if err != nil {
			delete(st.snaps, m)
			failed = append(failed, fmt.Sprintf("%s did not answer a fresh check (%v)", m, err))
			continue
		}
		st.snaps[m] = snap
	}
	if len(failed) > 0 {
		return strings.Join(failed, "; ")
	}
	if msg := st.targetReady(from, to); msg != "" {
		return "on a fresh reading: " + msg
	}
	return r.checksFailing(st, from, to)
}

// moveSlots waits a move while the set already runs spec.failover.maxParallelRoleChanges planned
// moves (SC-82, SC-10: moves requested by annotation were not limited at all). Called with the
// set's lock held, so that the count and the start are one step for this process. "" means a slot
// is free.
func (r *Reconciler) moveSlots(ctx context.Context, st *state) string {
	limit := int(st.set.Spec.Failover.MaxParallelRoleChanges)
	if limit <= 0 {
		limit = defaultMaxParallelRoleChanges
	}
	list := &sqlv1alpha1.SQLDatabaseGroupList{}
	if err := r.reader().List(ctx, list, client.InNamespace(st.g.Namespace)); err != nil {
		return "the groups of the set cannot be listed (" + err.Error() + "); the move waits"
	}
	var open []string
	for i := range list.Items {
		o := &list.Items[i]
		if o.Name == st.g.Name || o.Spec.InstanceSet != st.set.Name {
			continue
		}
		if t := o.Status.Transition; t != nil && t.Kind == KindPlannedMove {
			open = append(open, fmt.Sprintf("%s (%s -> %s)", o.Name, t.From, t.To))
		}
	}
	if len(open) < limit {
		return ""
	}
	return fmt.Sprintf("%d planned moves are open in instance set %s (spec.failover.maxParallelRoleChanges=%d): %s; this request waits for one to end",
		len(open), st.set.Name, limit, strings.Join(open, ", "))
}

// memberVerdict is the slow-member detector's verdict of m (SQLOP-48, status.memberHealth); ""
// when the detector does not report it.
func memberVerdict(set *sqlv1alpha1.SQLInstanceSet, m string) string {
	if set == nil {
		return ""
	}
	for _, h := range set.Status.MemberHealth {
		if h.Name == m {
			return h.Verdict
		}
	}
	return ""
}

const (
	verdictSlow    = "Slow"
	verdictSuspect = "Suspect"
	verdictHealthy = "Healthy"
)

// slowTarget refuses a member the detector judged Slow as a new primary (SC-15, SC-101): its log
// disk would then stall every commit of the group. "" means not slow.
func slowTarget(set *sqlv1alpha1.SQLInstanceSet, m string) string {
	if memberVerdict(set, m) != verdictSlow {
		return ""
	}
	return fmt.Sprintf("member %s is Slow (status.memberHealth: its log disk is slow); a primary is not moved onto it", m)
}

// dropMoveAnnotations removes move request annotations with the optimistic lock: a value written
// after this pass read the group (a person's new request) is not removed with the old one (SC-98).
func (r *Reconciler) dropMoveAnnotations(ctx context.Context, st *state, keys ...string) error {
	if len(keys) == 0 {
		return nil
	}
	g := st.g
	cp := g.DeepCopy()
	for _, k := range keys {
		delete(cp.Annotations, k)
	}
	decide(ctx)
	if err := r.Patch(ctx, cp, client.MergeFromWithOptions(g, client.MergeFromWithOptimisticLock{})); err != nil {
		return err
	}
	for _, o := range []*sqlv1alpha1.SQLDatabaseGroup{st.orig, st.g} {
		o.Annotations = maps.Clone(cp.Annotations)
		o.ResourceVersion = cp.ResourceVersion
	}
	return nil
}

// droppedRequest reports a move-primary-to request that names another member than the one the
// finished move made primary: it arrived during the move (SC-98, SC-100) and is removed with the
// move's request, never silently.
func (r *Reconciler) droppedRequest(st *state, primary string) {
	g := st.g
	to := g.Annotations[AnnotationMovePrimaryTo]
	t := g.Status.Transition
	if to == "" || to == primary || (t != nil && to == t.To) {
		return
	}
	r.event(g, corev1.EventTypeWarning, "MoveRequestDropped", fmt.Sprintf(
		"the request %s=%s does not match the planned move that just ended (primary now %s) and is removed with it; re-request to move the primary to %s",
		AnnotationMovePrimaryTo, to, primary, to))
}

// stepClock measures a step's age on this process's clock when another process recorded it
// (SC-96): StepStartedAt was written with that process's clock, and a takeover by a process whose
// clock runs ahead read every step as timed out at once.
type stepClock struct {
	mu    sync.Mutex
	start time.Time
	seen  map[string]time.Time
}

// age is min(wall age, time since this process first saw the step) for a step recorded before
// this process started; the wall age for a step recorded since (this process recorded it: one
// leader at a time). Never negative.
func (c *stepClock) age(key string, started, now time.Time) time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.start.IsZero() {
		c.start = now
	}
	wall := max(now.Sub(started), 0)
	if !started.Before(c.start) {
		return wall
	}
	if c.seen == nil {
		c.seen = map[string]time.Time{}
	}
	first, ok := c.seen[key]
	if !ok {
		first = now
		c.seen[key] = now
		if len(c.seen) > 4096 {
			for k := range c.seen { // bounded: an old step's entry only shortens a wait
				delete(c.seen, k)
				break
			}
			c.seen[key] = now
		}
	}
	return min(wall, max(now.Sub(first), 0))
}

// touch records when this process began (its first pass), once.
func (c *stepClock) touch(now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.start.IsZero() {
		c.start = now
	}
}

func stepKey(g *sqlv1alpha1.SQLDatabaseGroup, t *sqlv1alpha1.GroupTransition, started time.Time) string {
	return fmt.Sprintf("%s|%d|%s|%s", g.UID, t.Generation, t.Step, started.UTC().Format(time.RFC3339Nano))
}

// moveOffTarget filters move-off candidates: synchronous (never an asynchronous copy, SC-16) and
// not judged Slow or Suspect by the detector (SC-101).
func moveOffTarget(st *state, ri ReplicaInfo, m string) bool {
	if ri.async() {
		return false
	}
	v := memberVerdict(st.set, m)
	return v != verdictSlow && v != verdictSuspect && instanceset.Placeable(st.set, m)
}
