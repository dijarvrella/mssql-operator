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
	StepResume        = "Resume"
)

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
		if p := g.Spec.Placement.PreferredPrimary; p != off && synchronized(sec[p]) {
			return p, "member " + off + " is being restarted"
		}
		for _, m := range st.members {
			if m != off && synchronized(sec[m]) {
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
		snap, err := r.Snapshots.Snapshot(ctx, t)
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
		// An aborted move stays visible until the next request (a person re-requests it).
		if c := findCond(g, CondMove); c == nil || c.Reason != ReasonMoveAborted {
			setCond(g, CondMove, metav1.ConditionFalse, "None", "")
		}
		return 0, r.clearMoveAnnotations(ctx, st)
	}
	refuse := func(msg string) (time.Duration, error) {
		if c := findCond(st.orig, CondMove); c == nil || c.Message != msg {
			r.event(g, corev1.EventTypeWarning, "MoveRefused", msg)
		}
		setCond(g, CondMove, metav1.ConditionFalse, "Refused", msg)
		return 30 * time.Second, nil
	}
	if ok, msg := r.plannedMovesAllowed(st.set); !ok {
		return refuse(msg + ": " + why)
	}
	if to == "-" {
		return refuse(why)
	}
	old := g.Status.Primary
	if msg := st.targetReady(old, to); msg != "" {
		return refuse(msg + "; not moving")
	}
	if err := r.bump(ctx, st, sqlv1alpha1.GroupTransition{Kind: KindPlannedMove, From: old, To: to, Step: StepEmptyEndpoint, Reason: why}); err != nil {
		return 0, err
	}
	setCond(g, CondMove, metav1.ConditionTrue, "Started", fmt.Sprintf("%s -> %s: %s", old, to, why))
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
	g := st.g
	t := *g.Status.Transition
	from, to := t.From, t.To
	r.refresh(ctx, st)
	roles := st.localRoles()
	age := r.stepAge(&t)
	next := func(step string) error {
		t.Step = step
		t.StepStartedAt = nil
		return r.persistTransition(ctx, st, &t)
	}
	// abort is only used while nothing changed roles: before OFFLINE was sent, or with the source
	// observed PRIMARY.
	abort := func(msg string) (time.Duration, error) {
		if _, err := r.endMove(ctx, st, from, ReasonMoveAborted, msg, true); err != nil {
			return 0, err
		}
		return r.block(st, "PlannedMoveAborted", msg)
	}
	allowed, gateMsg := r.plannedMovesAllowed(st.set)

	// Someone (a person) made another member primary while the move was past OFFLINE: the move
	// ends with that primary; RESOLVING members are handled by the join path.
	if prims := st.primaries(); (t.Step == StepPromote || t.Step == StepOldSecondary) && len(prims) == 1 && prims[0] != to {
		return r.endMove(ctx, st, prims[0], ReasonMoveAborted,
			fmt.Sprintf("member %s is PRIMARY instead of the target %s; the move %s -> %s ended without completing", prims[0], to, from, to), true)
	}

	switch t.Step {
	case StepEmptyEndpoint:
		if !allowed {
			return abort(gateMsg)
		}
		if err := r.setEndpoint(ctx, st, ""); err != nil {
			return 0, err
		}
		if msg := st.targetReady(from, to); msg != "" {
			return abort("check before OFFLINE failed: " + msg + "; nothing was sent, the address returns to " + from)
		}
		t.Candidates = st.candidates(from, to)
		t.Evidence = "before OFFLINE (primary's view of last_hardened_lsn): " + st.primaryViewLSNs(from)
		if err := next(StepOffline); err != nil {
			return 0, err
		}
		r.event(g, corev1.EventTypeNormal, "PlannedMoveOffline", t.Evidence)
		_ = r.exec(ctx, st, from, OfflineSQL(st.ag))
		return time.Second, nil

	case StepOffline:
		switch roles[from] {
		case rolePRIMARY:
			// OFFLINE not in effect (or not sent: a restart between record and send). Nothing
			// changed roles, so aborting is safe; otherwise check the target again and resend.
			if !allowed {
				return abort(gateMsg)
			}
			if age > offlineTimeout {
				return abort(fmt.Sprintf("%s is still PRIMARY %s after OFFLINE was recorded; nothing was promoted, the address returns to %s", from, offlineTimeout, from))
			}
			if msg := st.targetReady(from, to); msg != "" {
				return abort("check before OFFLINE failed: " + msg + "; " + from + " is still PRIMARY, nothing was promoted")
			}
			t.Candidates = st.candidates(from, to)
			_ = r.exec(ctx, st, from, OfflineSQL(st.ag))
			return 2 * time.Second, nil
		case roleRESOLVING, roleSECONDARY:
			return r.promote(ctx, st, &t, age, next)
		default:
			if age > offlineTimeout {
				return r.block(st, "OldPrimaryUnobserved", fmt.Sprintf(
					"OFFLINE was sent to %s for %s %s ago and %s can no longer be read, so it is not known whether OFFLINE took effect; nothing is promoted. %s",
					from, st.ag, age.Round(time.Second), from, manualRecovery(st, "")))
			}
			return 5 * time.Second, nil
		}

	case StepPromote:
		if roles[to] == rolePRIMARY {
			if err := next(StepOldSecondary); err != nil {
				return 0, err
			}
			return r.demoteOld(ctx, st, to)
		}
		if age > offlineTimeout {
			return r.block(st, "PlannedMoveStalled", fmt.Sprintf(
				"FORCE_FAILOVER_ALLOW_DATA_LOSS was sent to %s %s ago and %s is not PRIMARY (observed %q); OFFLINE was sent to %s; nothing more is sent. %s",
				to, age.Round(time.Second), to, roles[to], from, manualRecovery(st, to)))
		}
		// Not PRIMARY yet: check the LSNs again and resend (FORCE on a non-primary replica).
		return r.promote(ctx, st, &t, age, nil)

	case StepOldSecondary:
		return r.demoteOld(ctx, st, to)

	case StepResume:
		return r.endMove(ctx, st, to, "Done", fmt.Sprintf("%s -> %s; %s", from, to, t.Evidence), false)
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
		t.Evidence += "; " + after
		if err := next(StepPromote); err != nil {
			return 0, err
		}
	}
	r.event(st.g, corev1.EventTypeNormal, "PlannedMovePromote", after)
	_ = r.exec(ctx, st, to, ForceFailoverSQL(st.ag))
	return time.Second, nil
}

// demoteOld moves every observed RESOLVING non-target member to SECONDARY, then resumes data
// movement and records Resume. Unobserved members are left to the join path when they return.
func (r *Reconciler) demoteOld(ctx context.Context, st *state, to string) (time.Duration, error) {
	roles := st.localRoles()
	for _, m := range st.members {
		if m != to && roles[m] == roleRESOLVING {
			_ = r.exec(ctx, st, m, SetRoleSecondarySQL(st.ag))
			return 2 * time.Second, nil // judged on the next observation
		}
	}
	for _, m := range st.members {
		if m != to && roles[m] == roleSECONDARY {
			_ = r.exec(ctx, st, m, ResumeSQL(st.g.Spec.DatabaseName))
		}
	}
	t := *st.g.Status.Transition
	t.Step = StepResume
	t.StepStartedAt = nil
	if err := r.persistTransition(ctx, st, &t); err != nil {
		return 0, err
	}
	return time.Second, nil
}
