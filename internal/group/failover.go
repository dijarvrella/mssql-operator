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
	"slices"
	"sort"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

// Automatic failover (SQLOP-6, docs/design/03-correctness.md 3.6a). The minimum that is safe for
// three synchronous replicas with REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT = 1 on CLUSTER_TYPE =
// EXTERNAL: when the recorded primary is lost (it does not answer and every other member that
// answers reports itself disconnected from a primary) or restarted in place (it answers RESOLVING
// and nobody is PRIMARY), the operator promotes the copy that was SYNCHRONIZED on the old primary
// at its last observation and has the highest own last_hardened_lsn, with the planned move's
// proven steps from FORCE_FAILOVER on (promote, the remaining replicas' SET ROLE, the gated RESUME
// ladder, the address once one secondary is SYNCHRONIZED). Acts only with --allow-automatic-failover
// and SQLInstanceSet spec.failover.automatic.

// KindFailover is an automatic failover the operator started: it runs the planned move's steps
// from Promote on.
const KindFailover = "Failover"

// Conditions of automatic failover.
const (
	// CondAutomaticFailover says whether automatic failover is active for the group and, when a
	// trigger holds, what it waits for or why it does not act.
	CondAutomaticFailover = "AutomaticFailover"
	// CondFailoverSuspect is True while a trigger holds; its lastTransitionTime is when it started
	// (the confirmation window counts from it).
	CondFailoverSuspect = "FailoverSuspect"
)

// Triggers.
const (
	TriggerPrimaryLost      = "PrimaryLost"
	TriggerRestartedInPlace = "RestartedInPlace"
)

const (
	// FailoverConfirm is how long a trigger must hold before anything is sent (two reads at least).
	FailoverConfirm = 5 * time.Second
	// failoverResyncTimeout bounds a failover's resynchronization before it ends Done-degraded: the
	// old primary has to restart and recover before it can be resynchronized.
	failoverResyncTimeout = 5 * time.Minute
	// failoverSetRoleEvery spaces the SET (ROLE = SECONDARY) sent to a replica that has not joined
	// the new primary yet (41104 is expected for some seconds).
	failoverSetRoleEvery = 5 * time.Second
)

// AutomaticFailoverRefusedMessage explains spec.failover.automatic=true without the operator flag.
const AutomaticFailoverRefusedMessage = instanceset.AutomaticFailoverRefusedMessage

// isMove: a transition that changes the primary with the move's steps (planned or automatic).
func isMove(t *sqlv1alpha1.GroupTransition) bool {
	return t != nil && (t.Kind == KindPlannedMove || t.Kind == KindFailover)
}

// resyncBound is how long a move's resynchronization may take before it ends without Done.
func resyncBound(t *sqlv1alpha1.GroupTransition) time.Duration {
	if t != nil && t.Kind == KindFailover {
		return failoverResyncTimeout
	}
	return resyncTimeout
}

// failoverGate is "" when automatic failover is active for the group; otherwise the reason and
// the message of condition AutomaticFailover=False.
func (r *Reconciler) failoverGate(st *state) (string, string) {
	set := st.set
	switch {
	case set.Spec.Failover.Automatic != nil && !*set.Spec.Failover.Automatic:
		return "DisabledBySpec", "spec.failover.automatic is false: a lost primary waits for a person (docs/design/13-deployment-notes.md 13.4)"
	case !r.AllowAutomaticFailover:
		return "RefusedWithoutFlag", AutomaticFailoverRefusedMessage
	case instanceset.Edition(set).IsStandard():
		return "NotSupported", "Standard edition: no REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT (msg 41199), so no promotion can be proven lossless; a person decides"
	case len(st.members) != 3:
		return "NotSupported", fmt.Sprintf("automatic failover is built for three replicas; this group has %d (two replicas need REMOVE REPLICA after a forced failover, design 14 C12); a person decides", len(st.members))
	}
	return "", ""
}

// failoverActive: automatic failover is on for the group's set (flag and spec), whatever the
// group's own shape.
func (r *Reconciler) failoverActive(set *sqlv1alpha1.SQLInstanceSet) bool {
	return r.AllowAutomaticFailover && (set.Spec.Failover.Automatic == nil || *set.Spec.Failover.Automatic) &&
		!instanceset.Edition(set).IsStandard()
}

// failoverTrigger returns the trigger that holds now ("" none) and a description (also why there
// is none when the primary is in question).
func (st *state) failoverTrigger() (string, string) {
	g := st.g
	rec := g.Status.Primary
	if rec == "" || g.Status.AvailabilityGroupName == "" || len(st.primaries()) > 0 {
		return "", ""
	}
	if snap := st.snaps[rec]; snap != nil {
		gi := snap.Groups[st.ag]
		if gi == nil || (gi.LocalRole != roleRESOLVING && gi.LocalRole != roleSECONDARY) {
			return "", ""
		}
		return TriggerRestartedInPlace, fmt.Sprintf("the recorded primary %s answers with role %s for %s and no member reports PRIMARY", rec, gi.LocalRole, st.ag)
	}
	var seen, unread []string
	for _, m := range st.members {
		if m == rec {
			continue
		}
		snap := st.snaps[m]
		if snap == nil || snap.Groups[st.ag] == nil {
			unread = append(unread, m)
			continue
		}
		l := snap.Groups[st.ag].Local()
		if l.Connected == connCONNECTED {
			return "", fmt.Sprintf("the recorded primary %s does not answer the operator, but %s still reports itself CONNECTED to a primary: the primary may still commit, the problem may be the operator's path to it; no failover", rec, m)
		}
		seen = append(seen, fmt.Sprintf("%s=%s/%s", m, nz(snap.Groups[st.ag].LocalRole, "-"), nz(l.Connected, "-")))
	}
	if len(seen) == 0 {
		return "", fmt.Sprintf("the recorded primary %s does not answer and no other member answers either: the operator may be the isolated one; no failover", rec)
	}
	d := fmt.Sprintf("the recorded primary %s does not answer the operator and every member that answers reports itself disconnected from a primary (%s)", rec, strings.Join(seen, ", "))
	if len(unread) > 0 {
		d += "; not read: " + strings.Join(unread, ", ")
	}
	return TriggerPrimaryLost, d
}

// failoverTarget chooses the copy to promote: among the copies the old primary itself last showed
// CONNECTED, SYNCHRONIZED and not suspended with REQUIRED >= 1 (status.replicas[].promotable, kept
// while the primary cannot be read), all of which must answer now, on an epoch not above the one
// recorded, the one with the highest own last_hardened_lsn (tie: the preferred primary, then the
// name). why is "" when target is set; blocked marks a state a person must look at (not a wait).
func (r *Reconciler) failoverTarget(st *state) (target string, others []string, evidence, why string, blocked bool) {
	g := st.g
	rec := g.Status.Primary
	var promotable []string
	for _, rs := range st.orig.Status.Replicas {
		if rs.Promotable && rs.Member != rec && slices.Contains(st.members, rs.Member) {
			promotable = append(promotable, rs.Member)
		}
	}
	sort.Strings(promotable)
	if len(promotable) == 0 {
		return "", nil, "", fmt.Sprintf("no copy was SYNCHRONIZED on %s with REQUIRED >= 1 at its last observation (status.replicas[].promotable), so none provably holds every acknowledged write", rec), true
	}
	known, ok := epoch(g.Status.SequenceNumber)
	if !ok {
		return "", nil, "", "the recorded primary's sequence number is unknown, so a role change by someone else cannot be ruled out", true
	}
	lsns := map[string]string{}
	var parts []string
	for _, m := range promotable {
		snap := st.snaps[m]
		if snap == nil || snap.Groups[st.ag] == nil {
			return "", nil, "", fmt.Sprintf("promotable copy %s cannot be read: it may be the most advanced, so nothing is promoted until it answers", m), false
		}
		gi := snap.Groups[st.ag]
		if e, ok := epoch(gi.Sequence); !ok || e > known {
			return "", nil, "", fmt.Sprintf("copy %s reports sequence_number %s, an epoch above the recorded %s: someone else changed roles; a person decides", m, nz(gi.Sequence, "unknown"), g.Status.SequenceNumber), true
		}
		l := gi.LocalHardenedLSN()
		if l == "" {
			return "", nil, "", fmt.Sprintf("the own last_hardened_lsn of promotable copy %s cannot be read; nothing is compared or promoted", m), false
		}
		lsns[m] = l
		parts = append(parts, fmt.Sprintf("%s=%s", m, l))
	}
	evidence = "promotable copies' own last_hardened_lsn: " + strings.Join(parts, " ")
	best := ""
	for _, m := range promotable {
		switch {
		case best == "":
			best = m
		case CompareLSN(lsns[m], lsns[best]) > 0:
			best = m
		case CompareLSN(lsns[m], lsns[best]) == 0 && m == g.Spec.Placement.PreferredPrimary:
			best = m
		}
	}
	if !instanceset.Placeable(st.set, best) {
		return "", nil, evidence, fmt.Sprintf("the most advanced copy %s is on a member that is %s; a person decides", best, phaseText(st.set, best)), true
	}
	if msg := resourceGovernorReady(st, best); msg != "" {
		return "", nil, evidence, "the most advanced copy cannot take the primary: " + msg, false
	}
	for _, m := range promotable {
		if m != best {
			others = append(others, m)
		}
	}
	return best, others, evidence, "", false
}

// setFailoverCond writes a failover condition with the operator's clock as the transition time
// (the confirmation window is measured on it).
func (r *Reconciler) setFailoverCond(g *sqlv1alpha1.SQLDatabaseGroup, typ string, s metav1.ConditionStatus, reason, msg string) {
	apimeta.SetStatusCondition(&g.Status.Conditions, metav1.Condition{Type: typ, Status: s, Reason: reason, Message: msg,
		ObservedGeneration: g.Generation, LastTransitionTime: metav1.NewTime(r.now())})
}

// failoverBypassesHold: a held recorded primary (its checks fail, within the member-check grace)
// is not waited for when automatic failover is active and the peers' evidence already holds: a
// slow primary is still connected to its secondaries, a lost one is not.
func (r *Reconciler) failoverBypassesHold(st *state) bool {
	if reason, _ := r.failoverGate(st); reason != "" || !slices.Contains(st.held, st.g.Status.Primary) {
		return false
	}
	trig, _ := st.failoverTrigger()
	return trig == TriggerPrimaryLost
}

// automaticFailover runs where the group has no primary. done=false leaves the pass to the manual
// path (Blocked NoPrimary or PrimaryUnobserved, which name the statements).
func (r *Reconciler) automaticFailover(ctx context.Context, st *state) (time.Duration, bool, error) {
	g := st.g
	reason, msg := r.failoverGate(st)
	trig, detail := st.failoverTrigger()
	if reason != "" {
		r.setFailoverCond(g, CondAutomaticFailover, metav1.ConditionFalse, reason, msg)
		r.setFailoverCond(g, CondFailoverSuspect, metav1.ConditionFalse, "None", "")
		return 0, false, nil
	}
	if trig == "" {
		r.setFailoverCond(g, CondAutomaticFailover, metav1.ConditionTrue, "Armed", nz(detail, "active; no trigger holds"))
		r.setFailoverCond(g, CondFailoverSuspect, metav1.ConditionFalse, "None", detail)
		return 0, false, nil
	}
	since := r.now()
	if c := findCond(st.orig, CondFailoverSuspect); c != nil && c.Status == metav1.ConditionTrue && c.Reason == trig {
		since = c.LastTransitionTime.Time
		apimeta.SetStatusCondition(&g.Status.Conditions, *c) // keep its start
	} else {
		r.setFailoverCond(g, CondFailoverSuspect, metav1.ConditionTrue, trig, detail)
	}
	target, others, evidence, why, blocked := r.failoverTarget(st)
	if why != "" {
		rsn := "Waiting"
		if blocked {
			rsn = "NeedsPerson"
		}
		r.setFailoverCond(g, CondAutomaticFailover, metav1.ConditionTrue, rsn, fmt.Sprintf("%s: %s. Not promoting: %s", trig, detail, why))
		return 0, false, nil
	}
	if age := r.now().Sub(since); age < FailoverConfirm {
		r.setFailoverCond(g, CondAutomaticFailover, metav1.ConditionTrue, "Confirming", fmt.Sprintf("%s for %s (confirmation %s): %s; target %s (%s)",
			trig, age.Round(time.Second), FailoverConfirm, detail, target, evidence))
		return min(2*time.Second, FailoverConfirm-age+100*time.Millisecond), true, nil
	}
	old := g.Status.Primary
	t := sqlv1alpha1.GroupTransition{Kind: KindFailover, From: old, To: target, Step: StepPromote, Candidates: others,
		Reason: fmt.Sprintf("automatic failover (%s): %s", trig, detail), Evidence: evidence}
	if err := r.bump(ctx, st, t); err != nil {
		return 0, true, err // a conflict: someone else wrote; nothing is sent
	}
	text := fmt.Sprintf("%s -> %s (%s): %s; %s", old, target, trig, detail, evidence)
	r.setFailoverCond(g, CondAutomaticFailover, metav1.ConditionTrue, "FailingOver", text)
	r.setFailoverCond(g, CondFailoverSuspect, metav1.ConditionFalse, "FailoverStarted", "")
	setCond(g, CondMove, metav1.ConditionTrue, "AutomaticFailover", text)
	setCond(g, CondEpochChanged, metav1.ConditionFalse, "OperatorFailover", "")
	r.event(g, corev1.EventTypeWarning, "AutomaticFailoverStarted", text)
	if err := r.setEndpoint(ctx, st, ""); err != nil {
		return 0, true, err
	}
	cur := *g.Status.Transition
	next := func(step string) error {
		cur.Step = step
		st.observe(&cur, "promotion decided", r.now())
		return r.persistTransition(ctx, st, &cur)
	}
	d, err := r.promote(ctx, st, &cur, 0, next)
	return d, true, err
}

// failoverSetRoles sends, during an automatic failover once the target is PRIMARY, SET (ROLE =
// SECONDARY) to every other member that answers and has not joined the new primary: RESOLVING
// (a restarted old primary, a secondary that lost its primary), or SECONDARY while the new primary
// does not show it CONNECTED. This attaches the remaining secondary to the new primary at once
// (PR #28 FN1-FN9: then an isolated old primary acknowledged nothing). On a secondary whose primary
// is alive SET ROLE changes nothing (run 44243390929). Spaced by failoverSetRoleEvery per member.
func (r *Reconciler) failoverSetRoles(ctx context.Context, st *state, t *sqlv1alpha1.GroupTransition, to string) {
	for _, m := range st.members {
		if m == to {
			continue
		}
		snap := st.snaps[m]
		if snap == nil || snap.Groups[st.ag] == nil {
			continue
		}
		role := snap.Groups[st.ag].LocalRole
		ri, seen := st.followerState(to, m)
		joined := seen && ri.Connected == connCONNECTED
		if role != roleRESOLVING && (role != roleSECONDARY || joined) {
			continue
		}
		key := st.g.Namespace + "/" + st.g.Name + "/" + m
		r.setRoleMu.Lock()
		if r.setRoleAt == nil {
			r.setRoleAt = map[string]time.Time{}
		}
		last, ok := r.setRoleAt[key]
		due := !ok || r.now().Sub(last) >= failoverSetRoleEvery || r.now().Before(last)
		if due {
			r.setRoleAt[key] = r.now()
		}
		r.setRoleMu.Unlock()
		if !due {
			continue
		}
		err := r.exec(ctx, st, m, SetRoleSecondarySQL(st.ag))
		res := "accepted"
		if err != nil {
			res = "refused: " + err.Error()
		}
		if t != nil {
			st.observe(t, fmt.Sprintf("SET (ROLE = SECONDARY) on %s (own role %s, %s seen by %s): %s", m, role, nz(ri.Connected, "not"), to, res), r.now())
		}
	}
}
