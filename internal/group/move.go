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
	"sort"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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
		if p := g.Spec.Placement.PreferredPrimary; p != off && synchronized(sec[p]) && instanceset.Placeable(st.set, p) {
			return p, "member " + off + " is being restarted"
		}
		for _, m := range st.members {
			if m != off && synchronized(sec[m]) && instanceset.Placeable(st.set, m) {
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
	return r.dropAnnotations(ctx, st, keys...)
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
	if !synchronized(ri) {
		return fmt.Sprintf("member %s is not a connected, SYNCHRONIZED, not suspended secondary (role %q, %q, %q, suspended %v)",
			to, ri.Role, ri.Connected, ri.SyncState, ri.Suspended)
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
		snap, err := r.readMember(ctx, st, m, t)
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
	to, why := moveRequest(st)
	if to == "" {
		// An aborted or degraded move stays visible until the next request.
		if c := findCond(g, CondMove); c == nil || (c.Reason != ReasonMoveAborted && c.Reason != "DoneDegraded" && c.Reason != ReasonWritesRefused) {
			setCond(g, CondMove, metav1.ConditionFalse, "None", "")
		}
		return 0, r.clearMoveAnnotations(ctx, st)
	}
	refuse := func(msg string) (time.Duration, error) {
		if c := findCond(st.orig, CondMove); c == nil || c.Message != msg {
			r.event(g, corev1.EventTypeWarning, "MoveRefused", msg)
		}
		setCond(g, CondMove, metav1.ConditionFalse, reasonRefused, msg)
		return 30 * time.Second, nil
	}
	if ok, msg := r.plannedMovesAllowed(st.set); !ok {
		return refuse(msg + ": " + why)
	}
	if c := st.copyChange(); c != nil {
		return refuse(fmt.Sprintf("a copy change (%s, step %s) is open; a planned move waits until it ends: %s", copyLabel(c), c.Step, why))
	}
	if to == "-" {
		return refuse(why)
	}
	if c := findCond(g, CondResyncIncomplete); c != nil && c.Status == metav1.ConditionTrue {
		return refuse("the last planned move ended degraded (ResyncIncomplete: " + c.Message + "); planned moves of this group are refused until every replica is SYNCHRONIZED")
	}
	old := g.Status.Primary
	if msg := st.targetReady(old, to); msg != "" {
		return refuse(msg + "; not moving")
	}
	if err := r.bump(ctx, st, sqlv1alpha1.GroupTransition{Kind: KindPlannedMove, From: old, To: to, Step: StepEmptyEndpoint, Reason: why}); err != nil {
		return 0, err
	}
	setCond(g, CondMove, metav1.ConditionTrue, "Started", fmt.Sprintf("%s -> %s: %s", old, to, why))
	setCond(g, CondEpochChanged, metav1.ConditionFalse, "OperatorMove", "")
	r.event(g, corev1.EventTypeNormal, "PlannedMoveStarted", fmt.Sprintf("%s -> %s: %s", old, to, why))
	return time.Second, nil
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

// stepAge is the time since the current step was recorded.
func (r *Reconciler) stepAge(t *sqlv1alpha1.GroupTransition) time.Duration {
	switch {
	case t.StepStartedAt != nil:
		return r.now().Sub(t.StepStartedAt.Time)
	case t.StartedAt != nil:
		return r.now().Sub(t.StartedAt.Time)
	}
	return 0
}

// endMove clears the transition and records the outcome in the same locked write, then drops the
// request annotations. aborted marks a move that a person must re-request (not retried by itself).
func (r *Reconciler) endMove(ctx context.Context, st *state, primary, reason, msg string, aborted bool) (time.Duration, error) {
	g := st.g
	g.Status.Primary, g.Status.PrimaryPod = primary, instanceset.PodName(st.set, primary)
	c := metav1.Condition{Type: CondMove, Status: metav1.ConditionFalse, Reason: reason, Message: msg}
	if err := r.persistTransition(ctx, st, nil, c); err != nil {
		return 0, err
	}
	if aborted {
		r.event(g, corev1.EventTypeWarning, "PlannedMove"+reason, msg)
		var keys []string
		for _, k := range []string{AnnotationMovePrimaryTo, AnnotationMovePrimaryOff} {
			if _, ok := g.Annotations[k]; ok {
				keys = append(keys, k)
			}
		}
		return time.Second, r.dropAnnotations(ctx, st, keys...)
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
		if !isMove(before) {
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
	mv := &moveRun{ctx: ctx, r: r, st: st, t: &t, age: r.stepAge(&t), roles: st.localRoles()}
	mv.allowed, mv.gateMsg = r.plannedMovesAllowed(st.set)
	if t.Kind == KindFailover {
		if t.Step == StepFailoverDecided {
			// the decision was recorded and the pass ended before FORCE_FAILOVER: nothing was sent
			return r.endFailoverUnsent(ctx, st, fmt.Sprintf("automatic failover %s -> %s was decided but no FORCE_FAILOVER was sent (the pass ended before it, or the last check before it refused); it is re-planned from what the members report", from, to))
		}
		// review M2: a failover step's timeouts count only once the group itself has had
		// failoverMinStepPasses passes on the step (a starved queue is not the group's failure)
		if n := r.stepPasses(st, &t); n < failoverMinStepPasses && mv.age > offlineTimeout {
			mv.age = offlineTimeout
		}
	}

	// Two members report PRIMARY: nothing is sent here; the next pass of drive withdraws the
	// address and either demotes the one the generation proves stale or blocks.
	if len(st.primaries()) > 1 {
		return time.Second, nil
	}
	// Someone (a person) made another member primary while the move was past its promoting
	// statement: the move ends with that primary; RESOLVING members are handled by the join path.
	if prims := st.primaries(); (t.Step == StepPromote || t.Step == StepOldSecondary || t.Step == StepResync || t.Step == StepResume) && len(prims) == 1 && prims[0] != to {
		if t.Kind == KindFailover {
			// Review of 54340ff, finding 2: FORCE may have taken effect on the target (it cannot be
			// read, or is read before FORCE completes) while the old primary, only paused, comes back
			// still PRIMARY. Ending the failover with that member would throw away the record that
			// proves the target legitimate; the stale-primary recovery needs it once the target is
			// read PRIMARY again. So the transition stays: at Promote the step itself waits (no
			// resend while the evidence does not hold) and blocks after offlineTimeout; later steps
			// wait the same time and then block. A person decides.
			if t.Step == StepPromote {
				d, _, err := offlineForceStep(ctx, mv)
				return d, err
			}
			msg := fmt.Sprintf("member %s is PRIMARY instead of the target %s of the automatic failover %s -> %s (FORCE_FAILOVER_ALLOW_DATA_LOSS was sent to %s); the failover is kept, nothing is sent", prims[0], to, from, to, to)
			if mv.age <= offlineTimeout {
				r.setFailoverCond(st.g, CondAutomaticFailover, metav1.ConditionTrue, "FailingOver", msg, time.Time{})
				return 2 * time.Second, nil
			}
			return r.block(st, "PlannedMoveStalled", msg+"; "+manualRecovery(st, to))
		}
		return r.endMove(ctx, st, prims[0], ReasonMoveAborted,
			fmt.Sprintf("member %s is PRIMARY instead of the target %s; the move %s -> %s ended without completing", prims[0], to, from, to), true)
	}

	switch t.Step {
	case StepEmptyEndpoint:
		if !mv.allowed {
			return mv.abort(mv.gateMsg)
		}
		if err := r.setEndpoint(ctx, st, ""); err != nil {
			return 0, err
		}
		if msg := st.targetReady(from, to); msg != "" {
			return mv.abort("check before OFFLINE failed: " + msg + "; nothing was sent, the address returns to " + from)
		}
		return offlineBegin(ctx, mv)
	case StepResync, StepResume:
		if t.Kind == KindFailover {
			// review of 54340ff, finding 1: a member that joined the new primary keeps the fork
			// check from holding it back later (its log beyond the fork came from the new primary)
			if j := st.failoverJoined(&t, to); len(j) > 0 {
				t.Joined = append(slices.Clone(t.Joined), j...)
				sort.Strings(t.Joined)
				if err := r.persistTransition(ctx, st, &t); err != nil {
					return 0, err
				}
			}
			// the remaining replicas join the new primary at once (failover.go)
			r.failoverSetRoles(ctx, st, &t, to)
		}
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
	if t.Kind == KindFailover {
		// SQLOP-6: read again right before the statement; FORCE_FAILOVER is never sent to an
		// asynchronous copy
		if why := st.notSynchronousCommit(to); why != "" {
			problems = append(problems, why)
		} else if why := st.noSynchronousPartner(to); why != "" {
			problems = append(problems, why)
		}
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
	if t.Kind == KindFailover {
		r.releaseBudget(st, to) // the target is PRIMARY: its failover slot is free again
	}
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
