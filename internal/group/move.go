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
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

// Planned move steps (design 3.5). Each step is recorded before it runs.
const (
	StepEmptyEndpoint = "EmptyEndpoint"
	StepOffline       = "OldPrimaryOffline"
	StepPromote       = "Promote"
	StepOldSecondary  = "OldToSecondary"
	// StepResync drives every other replica to SYNCHRONIZED as seen from the new primary; the move
	// is Done only then (SQLOP-8 findings 14.1 item 2).
	StepResync = "Resynchronize"
	// StepResume is the former final step; a transition recorded with it by an older operator is
	// treated as StepResync.
	StepResume = "Resume"
)

// StandardNoGuarantee says plainly why Standard mode refuses planned moves.
const StandardNoGuarantee = "Standard edition: SQL Server refuses REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT there (msg 41199), " +
	"so the commit rule does not exist and the design's no-data-loss guarantee does not hold on Standard: a move or a " +
	"failover can lose acknowledged writes; planned moves are refused (docs/design/07-editions.md)"

// resyncTimeout bounds how long the remedies are sent after promotion; afterwards the move stays in
// StepResync with a condition and only checks (a replica may still come back by itself).
const resyncTimeout = 2 * time.Minute

// maxStepsPerReconcile bounds how many consecutive move steps one reconcile runs (each persisted
// before its statement, each verified from a fresh read).
const maxStepsPerReconcile = 8

// ReasonMoveAborted marks a planned move that was aborted or ended without completing; it is not
// retried by itself: the request annotations are removed and the coordinator does not ask again
// until a person re-requests.
const ReasonMoveAborted = "Aborted"

// offlineTimeout bounds each step of a planned move, measured from the step's own start.
const offlineTimeout = 60 * time.Second

// moveRequest returns the requested target ("" none) and the reason, from the annotations.
func moveRequest(st *state) (string, string) {
	g := st.g
	if to := g.Annotations[AnnotationMovePrimaryTo]; to != "" && to != g.Status.Primary {
		return to, "requested by annotation " + AnnotationMovePrimaryTo
	}
	if off := g.Annotations[AnnotationMovePrimaryOff]; off != "" && off == g.Status.Primary {
		// Prefer the preferred primary, then any synchronized secondary.
		sec := st.secondaryStates()
		if p := g.Spec.Placement.PreferredPrimary; p != off && synchronized(sec[p]) && moveOffTarget(st, sec[p], p) {
			return p, "member " + off + " is being restarted"
		}
		for _, m := range st.members {
			if m != off && synchronized(sec[m]) && moveOffTarget(st, sec[m], m) {
				return m, "member " + off + " is being restarted"
			}
		}
		return "-", "no synchronized secondary to move the primary of member " + off + " to"
	}
	return "", ""
}

func (r *Reconciler) clearMoveAnnotations(ctx context.Context, st *state) error {
	g := st.g
	keys := []string{}
	if _, ok := g.Annotations[AnnotationMovePrimaryTo]; ok {
		keys = append(keys, AnnotationMovePrimaryTo)
	}
	if off, ok := g.Annotations[AnnotationMovePrimaryOff]; ok && off != g.Status.Primary {
		keys = append(keys, AnnotationMovePrimaryOff)
	}
	return r.dropMoveAnnotations(ctx, st, keys...)
}

// dropAnnotations removes annotations and carries the new resourceVersion into st.orig and st.g,
// so the status patches that follow keep their optimistic lock without a false conflict.
func (r *Reconciler) dropAnnotations(ctx context.Context, st *state, keys ...string) error {
	if len(keys) == 0 {
		return nil
	}
	g := st.g
	cp := g.DeepCopy()
	for _, k := range keys {
		delete(cp.Annotations, k)
	}
	decide(ctx) // a write decided from the snapshots: never from a stale view (SQLOP-33)
	if err := r.Patch(ctx, cp, client.MergeFrom(g)); err != nil {
		return err
	}
	for _, o := range []*sqlv1alpha1.SQLDatabaseGroup{st.orig, st.g} {
		o.Annotations = maps.Clone(cp.Annotations)
		o.ResourceVersion = cp.ResourceVersion
	}
	return nil
}

// plannedMovesAllowed: the set enables planned moves AND the operator runs with
// --allow-planned-moves (the move has not run on real SQL Server yet: T01, T03).
func (r *Reconciler) plannedMovesAllowed(set *sqlv1alpha1.SQLInstanceSet) (bool, string) {
	if instanceset.Edition(set).IsStandard() {
		return false, StandardNoGuarantee
	}
	if !set.Spec.Failover.PlannedMoves {
		return false, "planned moves are disabled (SQLInstanceSet spec.failover.plannedMoves=false)"
	}
	if !r.AllowPlannedMoves {
		return false, instanceset.PlannedMovesRefusedMessage
	}
	return true, ""
}

// targetReady checks, from the current observation, everything a planned move needs before
// OFFLINE: the source answers and is PRIMARY, the target is a placement member whose endpoint is
// configured, the primary sees it connected, SYNCHRONIZED and not suspended, REQUIRED >= 1 is in
// effect on the primary, and both report the same sequence number. "" means ready.
func (st *state) targetReady(from, to string) string {
	fs := st.snaps[from]
	if fs == nil || fs.Groups[st.ag] == nil || fs.Groups[st.ag].LocalRole != rolePRIMARY {
		return fmt.Sprintf("source %s is not observed as PRIMARY", from)
	}
	if !contains(st.members, to) || to == from {
		return fmt.Sprintf("member %s is not another placement member", to)
	}
	if !st.configured[to] {
		return fmt.Sprintf("member %s is not reachable and configured (instance set)", to)
	}
	if !instanceset.Placeable(st.set, to) {
		return fmt.Sprintf("member %s is %s; a primary moves only to an Active member (design 18)", to, phaseText(st.set, to))
	}
	ri := st.secondaryStates()[to]
	if ri.async() {
		// SC-16: an asynchronous copy (set by a person, or by the slow-member mitigation) may lack
		// acknowledged commits; it is never promoted, whatever its synchronization state reads.
		return fmt.Sprintf("member %s is an ASYNCHRONOUS_COMMIT copy (availability mode on the primary): it may lack acknowledged commits and is never a move target", to)
	}
	if !synchronized(ri) {
		return fmt.Sprintf("member %s is not a connected, SYNCHRONIZED, not suspended secondary (role %q, %q, %q, suspended %v)",
			to, ri.Role, ri.Connected, ri.SyncState, ri.Suspended)
	}
	if msg := slowTarget(st.set, to); msg != "" {
		return msg
	}
	if fs.Groups[st.ag].Required < 1 {
		return "REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT is 0 on the primary: a planned move needs at least 1"
	}
	ts := st.snaps[to]
	if ts == nil || ts.Groups[st.ag] == nil || ts.Groups[st.ag].Sequence != fs.Groups[st.ag].Sequence {
		toSeq := ""
		if ts != nil && ts.Groups[st.ag] != nil {
			toSeq = ts.Groups[st.ag].Sequence
		}
		return fmt.Sprintf("sequence numbers differ (source %q, target %q)", fs.Groups[st.ag].Sequence, toSeq)
	}
	return ""
}

// candidates are the other connected, SYNCHRONIZED secondaries besides the target: copies that may
// hold every commit and that the target must not be behind.
func (st *state) candidates(from, to string) []string {
	var out []string
	sec := st.secondaryStates()
	for _, m := range st.members {
		if m != from && m != to && synchronized(sec[m]) {
			out = append(out, m)
		}
	}
	return out
}

// primaryViewLSNs formats the primary's view of every replica's last hardened LSN.
func (st *state) primaryViewLSNs(from string) string {
	parts := []string{}
	if fs := st.snaps[from]; fs != nil && fs.Groups[st.ag] != nil {
		gi := fs.Groups[st.ag]
		for _, m := range st.members {
			if ri, ok := gi.Replicas[instanceset.PodName(st.set, m)]; ok {
				parts = append(parts, fmt.Sprintf("%s=%s(%s)", m, ri.LastHardened, ri.SyncState))
			}
		}
	}
	return strings.Join(parts, " ")
}

// refresh re-reads the members' snapshots, bypassing the 5 s cache: the move decides on what the
// members say now.
func (r *Reconciler) refresh(ctx context.Context, st *state) {
	for _, m := range st.members {
		t, ok := st.targets[m]
		if !ok {
			continue
		}
		r.Snapshots.Invalidate(t.Host)
		snap, err := r.Snapshots.SnapshotMember(ctx, t, st.memberID(m))
		if err != nil {
			delete(st.snaps, m)
			continue
		}
		st.snaps[m] = snap
	}
}

// maybeStartMove starts a planned move when one is requested and allowed.
func (r *Reconciler) maybeStartMove(ctx context.Context, st *state) (time.Duration, error) {
	g := st.g
	if d, done := r.moveBackoff(ctx, st); done {
		return d, nil
	}
	if d, done, err := r.selfMove(ctx, st); done {
		return d, err
	}
	to, why := moveRequest(st)
	if to == "" {
		// An aborted or degraded move stays visible until the next request.
		if c := findCond(g, CondMove); c == nil || (c.Reason != ReasonMoveAborted && c.Reason != "DoneDegraded" && c.Reason != ReasonWritesRefused) {
			setCond(g, CondMove, metav1.ConditionFalse, "None", "")
		}
		return 0, r.clearMoveAnnotations(ctx, st)
	}
	refuse := func(msg string) time.Duration {
		if c := findCond(st.orig, CondMove); c == nil || c.Message != msg {
			r.event(g, corev1.EventTypeWarning, "MoveRefused", msg)
		}
		setCond(g, CondMove, metav1.ConditionFalse, reasonRefused, msg)
		return 30 * time.Second
	}
	if ok, msg := r.plannedMovesAllowed(st.set); !ok {
		return refuse(msg + ": " + why), nil
	}
	if c := st.copyChange(); c != nil {
		return refuse(fmt.Sprintf("a copy change (%s, step %s) is open; a planned move waits until it ends: %s", copyLabel(c), c.Step, why)), nil
	}
	if to == "-" {
		return refuse(why), nil
	}
	if c := findCond(g, CondResyncIncomplete); c != nil && c.Status == metav1.ConditionTrue {
		return refuse("the last planned move ended degraded (ResyncIncomplete: " + c.Message + "); planned moves of this group are refused until every replica is SYNCHRONIZED"), nil
	}
	old := g.Status.Primary
	if msg := st.targetReady(old, to); msg != "" {
		return refuse(msg + "; not moving"), nil
	}
	if msg := r.checksFailing(st, old, to); msg != "" {
		return refuse(msg + "; not moving"), nil
	}
	if msg := r.recentlyFailed(st, old, to); msg != "" {
		return refuse(msg + "; not moving"), nil
	}
	if msg := r.freshStart(ctx, st, old, to); msg != "" {
		return refuse(msg + "; not moving"), nil
	}
	unlock := r.lockSet(st)
	defer unlock()
	if msg := r.moveSlots(ctx, st); msg != "" {
		r.moveWaits(st, msg)
		return 10 * time.Second, nil
	}
	if err := r.bump(ctx, st, sqlv1alpha1.GroupTransition{Kind: KindPlannedMove, From: old, To: to, Step: StepEmptyEndpoint, Reason: why}); err != nil {
		return 0, err
	}
	setCond(g, CondMove, metav1.ConditionTrue, "Started", fmt.Sprintf("%s -> %s: %s", old, to, why))
	setCond(g, CondEpochChanged, metav1.ConditionFalse, "OperatorMove", "")
	r.event(g, corev1.EventTypeNormal, "PlannedMoveStarted", fmt.Sprintf("%s -> %s: %s", old, to, why))
	return time.Second, nil
}

// checksFailing names the members among ms whose member checks are failing: in this pass (held
// or past the grace) or in the shared cache's latest check of that member (another group's pass,
// or the background check, may have seen it fail after the snapshot this pass used). A planned
// move neither starts nor withdraws the address then (SQLOP-49). "" means none.
func (r *Reconciler) checksFailing(st *state, ms ...string) string {
	var out []string
	for _, m := range ms {
		if slices.Contains(st.held, m) || slices.Contains(st.failingPast, m) {
			out = append(out, fmt.Sprintf("the member check of %s failed in this pass", m))
			continue
		}
		if r.Snapshots == nil {
			continue
		}
		if failing, d, _, known := r.Snapshots.CheckState(st.memberID(m), st.podIP[m]); known && failing {
			out = append(out, fmt.Sprintf("the member checks of %s are failing (for %s)", m, d.Round(time.Second)))
		}
	}
	return strings.Join(out, "; ")
}

// restoreAddress puts the client address back on the source of an aborted planned move, in the
// pass of the abort and before the abort is recorded (SQLOP-49): to the source's current pod IP
// when the source is observed PRIMARY now, or when it still has the IP the address was withdrawn
// from (or the one recorded), whether or not it answered in this pass. A source with no pod IP or
// with a new IP that does not answer gets no address here: syncEndpoint applies the usual rule
// (published once it answers as PRIMARY).
func (r *Reconciler) restoreAddress(ctx context.Context, st *state, from string) error {
	ip := st.podIP[from]
	if ip == "" || !st.serviceOurs {
		return nil
	}
	if st.localRoles()[from] != rolePRIMARY && ip != st.g.Status.EndpointTarget {
		es := &discoveryv1.EndpointSlice{}
		if err := r.Get(ctx, types.NamespacedName{Name: EndpointSliceName(st.g), Namespace: st.g.Namespace}, es); err != nil {
			return client.IgnoreNotFound(err)
		}
		if m, wip, _ := strings.Cut(es.Annotations[AnnotationWithdrawnForMove], "="); m != from || wip != ip {
			return nil
		}
	}
	st.endpointPod = instanceset.PodName(st.set, from)
	return r.setEndpoint(ctx, st, ip)
}

func contains(list []string, s string) bool { return slices.Contains(list, s) }

func findCond(g *sqlv1alpha1.SQLDatabaseGroup, typ string) *metav1.Condition {
	for i := range g.Status.Conditions {
		if g.Status.Conditions[i].Type == typ {
			return &g.Status.Conditions[i]
		}
	}
	return nil
}

// stepAge is the time since the current step was recorded. A step recorded by another operator
// process (before this one started) is measured from when this process first saw it when that is
// shorter: its StepStartedAt is that process's clock (SC-96).
func (r *Reconciler) stepAge(g *sqlv1alpha1.SQLDatabaseGroup, t *sqlv1alpha1.GroupTransition) time.Duration {
	var started time.Time
	switch {
	case t.StepStartedAt != nil:
		started = t.StepStartedAt.Time
	case t.StartedAt != nil:
		started = t.StartedAt.Time
	default:
		return 0
	}
	return r.steps.age(stepKey(g, t, started), started, r.now())
}

// endMove clears the transition and records the outcome in the same locked write, then drops the
// request annotations. aborted marks a move that a person must re-request (not retried by itself).
func (r *Reconciler) endMove(ctx context.Context, st *state, primary, reason, msg string, aborted bool) (time.Duration, error) {
	g := st.g
	c := metav1.Condition{Type: CondMove, Status: metav1.ConditionFalse, Reason: reason, Message: msg}
	conds := []metav1.Condition{c}
	keys := moveAnnotationKeys(g)
	switch {
	case aborted:
		// The abort and the fact that its request is consumed are one locked write (SC-11): if the
		// annotations cannot be removed below, the next pass removes them and starts nothing.
		conds = append(conds, abortConds(r.now(), msg, len(keys) > 0)...)
	case findCond(g, CondMoveAborted) != nil:
		conds = append(conds, metav1.Condition{Type: CondMoveAborted, Status: metav1.ConditionFalse, Reason: "MoveCompleted",
			Message: "a later planned move completed"})
	}
	if !aborted {
		r.droppedRequest(st, primary)
	}
	g.Status.Primary, g.Status.PrimaryPod = primary, instanceset.PodName(st.set, primary)
	if err := r.persistTransition(ctx, st, nil, conds...); err != nil {
		return 0, err
	}
	if aborted {
		r.event(g, corev1.EventTypeWarning, "PlannedMove"+reason, msg)
		if err := r.dropMoveAnnotations(ctx, st, keys...); err != nil {
			// Not a pass error: the address was put back before the abort was recorded, and the
			// rest of the pass (the endpoint) must still run. The next pass removes them.
			r.event(g, corev1.EventTypeWarning, "MoveRequestNotRemoved", fmt.Sprintf(
				"the request (%s) of the aborted move could not be removed (%v); it is not taken again and is removed on the next pass", annotationText(g, keys), err))
			return time.Second, nil
		}
		if len(keys) > 0 {
			setCond(g, CondMoveAborted, metav1.ConditionTrue, ReasonMoveAborted, msg)
		}
		return time.Second, nil
	}
	r.event(g, corev1.EventTypeNormal, "PlannedMove"+reason, msg)
	return time.Second, r.clearMoveAnnotations(ctx, st)
}

// continueMove runs the next step of a recorded planned move. Every step is recorded before it
// runs, every decision is taken from the members' observed roles (never from a statement's error),
// every step can be resumed from what the members report, and every timeout counts from the
// step's own start. A state in which nobody may be primary raises a Blocked condition that stays
// until exactly one member is observed PRIMARY.
func (r *Reconciler) continueMove(ctx context.Context, st *state) (time.Duration, error) {
	// Consecutive steps run in one reconcile as long as each one advances the recorded step at once
	// (its statement took effect on the fresh read): the SQL statements take tens of milliseconds,
	// and waiting a reconcile between them was the whole client outage of a move (SQLOP-8 T01: 6.3 s
	// with no address published). Every step is still persisted before its statement.
	var d time.Duration
	var err error
	limit := maxStepsPerReconcile
	if r.StepsPerReconcile > 0 {
		limit = r.StepsPerReconcile
	}
	for range limit {
		before := st.g.Status.Transition
		if before == nil || before.Kind != KindPlannedMove {
			return d, err
		}
		step := before.Step
		d, err = r.moveStep(ctx, st)
		after := st.g.Status.Transition
		if err != nil || after == nil || after.Step == step || st.g.Status.Phase == PhaseBlocked {
			return d, err
		}
	}
	return d, err
}

// moveStep runs one step of a recorded planned move (see continueMove): the address withdrawal and
// the check before OFFLINE, the steps up to the promotion (offlineforce.go) and the
// re-synchronization of every other replica (ladder.go).
func (r *Reconciler) moveStep(ctx context.Context, st *state) (time.Duration, error) {
	g := st.g
	t := *g.Status.Transition
	from, to := t.From, t.To
	r.refresh(ctx, st)
	mv := &moveRun{ctx: ctx, r: r, st: st, t: &t, age: r.stepAge(g, &t), roles: st.localRoles()}
	mv.allowed, mv.gateMsg = r.plannedMovesAllowed(st.set)

	// Two members report PRIMARY: nothing is sent here; the next pass of drive withdraws the
	// address and either demotes the one the generation proves stale or blocks.
	if len(st.primaries()) > 1 {
		return time.Second, nil
	}
	// Someone (a person) made another member primary while the move was past its promoting
	// statement: the move ends with that primary; RESOLVING members are handled by the join path.
	if prims := st.primaries(); (t.Step == StepPromote || t.Step == StepOldSecondary || t.Step == StepResync || t.Step == StepResume) && len(prims) == 1 && prims[0] != to {
		return r.endMove(ctx, st, prims[0], ReasonMoveAborted,
			fmt.Sprintf("member %s is PRIMARY instead of the target %s; the move %s -> %s ended without completing", prims[0], to, from, to), true)
	}

	switch t.Step {
	case StepEmptyEndpoint:
		// Every check that can abort the move runs before the address is withdrawn (SQLOP-49: prod
		// 2026-12-18 withdrew it, then found the source unobserved and aborted with no address).
		if !mv.allowed {
			return mv.abort(mv.gateMsg)
		}
		if msg := st.targetReady(from, to); msg != "" {
			return mv.abort("check before OFFLINE failed: " + msg + "; nothing was sent, the address stays on " + from)
		}
		if msg := r.checksFailing(st, from, to); msg != "" {
			return mv.abort("check before OFFLINE failed: " + msg + "; nothing was sent, the address stays on " + from)
		}
		if err := r.withdrawForMove(ctx, st, from); err != nil {
			return 0, err
		}
		if r.crashAt != nil && r.crashAt("move:withdrawn") {
			st.crashed = true
			return 0, nil
		}
		return offlineBegin(ctx, mv)
	case StepResync, StepResume:
		return r.resync(ctx, st, &t, mv.age)
	}
	if d, ok, err := offlineForceStep(ctx, mv); ok {
		return d, err
	}
	return r.block(st, "PlannedMoveStalled", "unknown planned move step "+t.Step+"; "+manualRecovery(st, ""))
}

// promote decides, after the old primary has been observed out of PRIMARY, whether the target may
// be promoted, then records Promote and sends FORCE_FAILOVER_ALLOW_DATA_LOSS. next is nil when the
// step is already Promote (resend).
//
// The rule (design 3.5, as built): the protection is (1) the fresh check immediately before every
// OFFLINE that the target is a connected, SYNCHRONIZED, not suspended secondary with REQUIRED >= 1
// and the same sequence number, and (2) a secondary-to-secondary comparison now: the target's own
// last_hardened_lsn must not be lower than that of any other copy that was SYNCHRONIZED at the
// check (t.Candidates). The old primary's values are NOT part of the decision: on a
// synchronous-commit primary last_hardened_lsn is documented as the minimum across the
// secondaries, not its own end of log, and its value on a replica that has just gone RESOLVING is
// undocumented. Its end_of_log_lsn and last_hardened_lsn are recorded as evidence only; NULL is
// recorded as NULL and never blocks the move by itself.
func (r *Reconciler) promote(ctx context.Context, st *state, t *sqlv1alpha1.GroupTransition, age time.Duration, next func(string) error) (time.Duration, error) {
	from, to := t.From, t.To
	local := func(m string) (ReplicaInfo, bool) {
		if s := st.snaps[m]; s != nil && s.Groups[st.ag] != nil {
			return s.Groups[st.ag].Local(), true
		}
		return ReplicaInfo{}, false
	}
	null := func(v string) string {
		if v == "" {
			return "NULL"
		}
		return v
	}
	fromRow, _ := local(from)
	toRow, toOK := local(to)
	after := fmt.Sprintf("after OFFLINE: old primary %s end_of_log_lsn=%s last_hardened_lsn=%s (evidence only); target %s last_hardened_lsn=%s",
		from, null(fromRow.EndOfLog), null(fromRow.LastHardened), to, null(toRow.LastHardened))
	var problems []string
	if !toOK || toRow.LastHardened == "" {
		problems = append(problems, "the target's own last_hardened_lsn cannot be read")
	}
	for _, c := range t.Candidates {
		if c == to || c == from {
			continue
		}
		row, ok := local(c)
		after += fmt.Sprintf("; candidate %s last_hardened_lsn=%s", c, null(row.LastHardened))
		switch {
		case !ok || row.LastHardened == "":
			problems = append(problems, fmt.Sprintf("candidate %s (SYNCHRONIZED at the check) cannot be compared", c))
		case toRow.LastHardened != "" && CompareLSN(row.LastHardened, toRow.LastHardened) > 0:
			problems = append(problems, fmt.Sprintf("candidate %s is ahead (%s > %s)", c, row.LastHardened, toRow.LastHardened))
		}
	}
	if len(problems) > 0 {
		if age <= offlineTimeout {
			return 2 * time.Second, nil // the target may still receive the last log blocks
		}
		return r.block(st, "TargetBehind", fmt.Sprintf(
			"target %s is not promoted: %s. Promoting it could lose committed transactions. %s. %s",
			to, strings.Join(problems, "; "), after, manualRecovery(st, "")))
	}
	if next != nil {
		// the fork point: what the promoted copy holds; a returned old primary holding log beyond
		// it holds transactions the new primary does not have (review item 8)
		st.g.Status.ForkLSN = toRow.LastHardened
		st.historyEnd(from, toRow.LastHardened) // the old primary's own fork
		t.Evidence += "; " + after
		if err := next(StepPromote); err != nil {
			return 0, err
		}
	}
	r.event(st.g, corev1.EventTypeNormal, "PlannedMovePromote", after)
	if err := r.exec(ctx, st, to, ForceFailoverSQL(st.ag)); err == nil {
		st.promoteSent(to)
	}
	return time.Second, nil
}

// enterResync records the target as the primary (it is observed PRIMARY) and the step
// Resynchronize, with an empty ladder: every other replica is then brought back and verified from
// the new primary's view (resync).
func (r *Reconciler) enterResync(ctx context.Context, st *state, to string) (time.Duration, error) {
	t := *st.g.Status.Transition
	t.Step = StepResync
	t.StepStartedAt = nil
	t.SettledSince = nil
	st.observe(&t, to+" observed PRIMARY", r.now())
	st.g.Status.Resync = nil // the ladder starts afresh for the new primary
	st.g.Status.Primary, st.g.Status.PrimaryPod = to, instanceset.PodName(st.set, to)
	st.historyStart(to)
	if err := r.persistTransition(ctx, st, &t); err != nil {
		return 0, err
	}
	return time.Second, nil
}

// followerState is what the new primary shows of another replica.
func (st *state) followerState(primary, m string) (ReplicaInfo, bool) {
	snap := st.snaps[primary]
	if snap == nil || snap.Groups[st.ag] == nil {
		return ReplicaInfo{}, false
	}
	ri, ok := snap.Groups[st.ag].Replicas[instanceset.PodName(st.set, m)]
	return ri, ok
}

// resyncExit is "" when, on the new primary, every other placement replica is connected,
// SYNCHRONIZED and not suspended (the exit condition proven on real SQL Server); otherwise what is
// still missing.
func (st *state) resyncExit(primary string) string {
	var missing []string
	for _, m := range st.members {
		if r := st.ownRecovering(m); r != "" {
			// every member's own database out of RECOVERING (review item 3): the primary's rows can
			// look fine while a member is still recovering (run 44239666531)
			missing = append(missing, m+": "+r)
			continue
		}
		if m == primary {
			continue
		}
		ri, ok := st.followerState(primary, m)
		switch {
		case !ok:
			missing = append(missing, m+": not seen by the primary")
		case !synchronized(ri):
			missing = append(missing, fmt.Sprintf("%s: %s/%s suspended=%v", m, ri.Connected, ri.SyncState, ri.Suspended))
		}
	}
	return strings.Join(missing, "; ")
}

// ownRecovering is "" when member m's own database is readable and not RECOVERING.
func (st *state) ownRecovering(m string) string {
	s := st.snaps[m]
	if s == nil {
		return "its own row cannot be read"
	}
	if gi := s.Groups[st.ag]; gi != nil && gi.Local().DBState == stateRECOVERING {
		return "its own database is RECOVERING"
	}
	if d, ok := s.Databases[st.g.Spec.DatabaseName]; ok && d.State == stateRECOVERING {
		return "its own database is RECOVERING"
	}
	return ""
}

// phaseText names a member's phase for messages.
func phaseText(set *sqlv1alpha1.SQLInstanceSet, m string) string {
	if instanceset.IsJoining(set, m) {
		return "Joining (it has not passed the add-member gate)"
	}
	if p := instanceset.PhaseOf(set, m); p != "" {
		return string(p)
	}
	return "not Active (asked to drain, or not listed by the accepted spec)"
}
