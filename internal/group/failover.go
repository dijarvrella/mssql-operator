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
	"k8s.io/apimachinery/pkg/types"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

// Automatic failover (SQLOP-6, docs/design/03-correctness.md 3.6a). The minimum that is safe for
// three synchronous replicas with REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT = 1 on CLUSTER_TYPE =
// EXTERNAL: when the recorded primary is lost (it does not answer and BOTH other members answer and
// report themselves DISCONNECTED or RESOLVING) or restarted in place (it answers RESOLVING, nobody is
// PRIMARY, and both others report the same), the operator promotes the most advanced copy, provided
// it is one the old primary itself confirmed SYNCHRONIZED (with REQUIRED >= 1) recently and no other
// copy is ahead of it. It decides on a fresh read (not the snapshot cache), records the decision
// (generation + 1) before any statement, reads again before FORCE_FAILOVER, then runs the planned
// move's proven steps from FORCE_FAILOVER on. Acts only with --allow-automatic-failover and
// SQLInstanceSet spec.failover.automaticOptIn (and spec.failover.automatic not false).

// KindFailover is an automatic failover the operator started: it runs the planned move's steps
// from Promote on.
const KindFailover = "Failover"

// StepFailoverDecided is a failover's first recorded step: the decision is persisted, nothing is
// sent yet. A pass that finds it (the previous one ended before FORCE) ends the failover and
// re-plans from what the members report.
const StepFailoverDecided = "FailoverDecided"

// Conditions of automatic failover.
const (
	// CondAutomaticFailover says whether automatic failover is active for the group and, when a
	// trigger holds, what it waits for or why it does not act.
	CondAutomaticFailover = "AutomaticFailover"
	// CondFailoverSuspect is True while a trigger holds; its lastTransitionTime is when it started.
	// The confirmation window itself is kept in the operator's memory and restarts after any pass
	// that sees a primary or a gap of failoverSuspectGap between passes that see the trigger.
	CondFailoverSuspect = "FailoverSuspect"
)

// Reasons of condition AutomaticFailover while it is active.
const (
	failoverWaiting     = "Waiting"
	failoverNeedsPerson = "NeedsPerson"
	failoverArmed       = "Armed"
)

// Triggers.
const (
	TriggerPrimaryLost      = "PrimaryLost"
	TriggerRestartedInPlace = "RestartedInPlace"
)

const (
	// FailoverConfirm is how long a trigger must hold before anything is sent (two reads at least).
	FailoverConfirm = 5 * time.Second
	// failoverSuspectGap: a trigger seen again after a longer gap starts a new confirmation window.
	failoverSuspectGap = 30 * time.Second
	// promotableMaxAge bounds how old the old primary's last confirmation of replicas[].promotable
	// may be when a failover is decided (review B1): older flags are not evidence. It must cover
	// detection (the peers' session timeout, a hung primary's reads) and confirmation: run
	// 47415174159 (case F, a paused primary) needed about 75 s with 90 s.
	promotableMaxAge = 2 * time.Minute
	// failoverReadBound bounds each member's read of the failover's fresh reads (review M1): a
	// member that does not answer in it counts as not read (a hung primary must not stall the
	// decision for the 10 s read bound twice; run 47415174159).
	failoverReadBound = 4 * time.Second
	// failoverFailingWait: how long a pass waits for the member in question when its last check
	// failed. Not used by the decision's own fresh reads (refreshFailover).
	failoverFailingWait = 500 * time.Millisecond
	// failoverHeldRecheck: a held recorded primary is checked again this soon while automatic
	// failover is active (heldRecheck is 10 s), so the peers' evidence is seen promptly.
	failoverHeldRecheck = 2 * time.Second
	// FailoverWaitBound: a group without a primary that automatic failover cannot fix escalates to
	// Blocked after this long (review M5).
	FailoverWaitBound = 3 * time.Minute
	// failoverResyncTimeout bounds a failover's resynchronization before it ends Done-degraded: the
	// old primary has to restart and recover before it can be resynchronized.
	failoverResyncTimeout = 5 * time.Minute
	// failoverSetRoleEvery spaces the SET (ROLE = SECONDARY) sent to a replica that has not joined
	// the new primary yet (41104 is expected for some seconds).
	failoverSetRoleEvery = 5 * time.Second
	// DefaultFailoverBudgetPerMember is how many failovers may be between their decision and the
	// target observed PRIMARY at once per target member (--failover-budget-per-member).
	DefaultFailoverBudgetPerMember = 4
	// failoverBudgetHold frees a budget slot whose failover was not seen to finish.
	failoverBudgetHold = 2 * time.Minute
	// failoverMinStepPasses: a failover step's timeout counts only after this many passes of the
	// group on the step (review M2: a queue that starves the group is not the group's failure).
	failoverMinStepPasses = 10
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
	case !set.Spec.Failover.AutomaticOptIn:
		return "NotOptedIn", instanceset.AutomaticFailoverNotOptedInMessage
	case !r.AllowAutomaticFailover:
		return "RefusedWithoutFlag", AutomaticFailoverRefusedMessage
	case len(set.Spec.Failover.AutomaticGroups) > 0 && !slices.Contains(set.Spec.Failover.AutomaticGroups, st.g.Name):
		return "NotInAutomaticGroups", fmt.Sprintf("the set's spec.failover.automaticGroups does not list %s: a lost primary waits for a person (the printed steps)", st.g.Name)
	case instanceset.Edition(set).IsStandard():
		return "NotSupported", "Standard edition: no REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT (msg 41199), so no promotion can be proven lossless; a person decides"
	case st.copyChange() != nil || len(st.extra) > 0:
		// a copy change's source or target is a replica outside the recorded three: the trigger
		// cannot see whether it is still connected to the primary (review of a895bdf, finding 2)
		return failoverCopyChange, "a copy change is in progress (a replica outside the recorded members may still be connected to the primary): a lost primary waits for a person"
	case len(st.members) != 3:
		return "NotSupported", fmt.Sprintf("automatic failover is built for three replicas; this group has %d (two replicas need REMOVE REPLICA after a forced failover, design 14 C12); a person decides", len(st.members))
	}
	return "", ""
}

// failoverTrigger returns the trigger that holds now ("" none) and a description (also why there
// is none when the primary is in question). Review B3: both other members must be read and each
// must report itself DISCONNECTED or RESOLVING; a member that cannot be read, reports CONNECTED, or
// reports no connected state is no evidence, so nothing triggers.
func (st *state) failoverTrigger() (string, string) {
	g := st.g
	rec := g.Status.Primary
	if rec == "" || g.Status.AvailabilityGroupName == "" || len(st.primaries()) > 0 {
		return "", ""
	}
	seen := make([]string, 0, len(st.members))
	for _, m := range st.members {
		if m == rec {
			continue
		}
		snap := st.snaps[m]
		if snap == nil || snap.Groups[st.ag] == nil {
			return "", fmt.Sprintf("the recorded primary %s is not PRIMARY or not read, and member %s cannot be read (or does not report %s): without both other members' own view the primary may still commit; no failover", rec, m, st.ag)
		}
		gi := snap.Groups[st.ag]
		l := gi.Local()
		switch {
		case l.Connected == connCONNECTED:
			return "", fmt.Sprintf("the recorded primary %s is not PRIMARY or not read, but %s still reports itself CONNECTED to a primary: the primary may still commit, the problem may be the operator's path to it; no failover", rec, m)
		case gi.LocalRole == roleRESOLVING, l.Connected == connDISCONNECTED:
		default:
			return "", fmt.Sprintf("member %s reports role %s and connected state %q for %s: not evidence that the primary is lost; no failover", m, nz(gi.LocalRole, "-"), l.Connected, st.ag)
		}
		seen = append(seen, fmt.Sprintf("%s=%s/%s", m, nz(gi.LocalRole, "-"), nz(l.Connected, "-")))
	}
	if snap := st.snaps[rec]; snap != nil {
		gi := snap.Groups[st.ag]
		if gi == nil || (gi.LocalRole != roleRESOLVING && gi.LocalRole != roleSECONDARY) {
			return "", ""
		}
		return TriggerRestartedInPlace, fmt.Sprintf("the recorded primary %s answers with role %s for %s, no member reports PRIMARY and both others report themselves disconnected (%s)",
			rec, gi.LocalRole, st.ag, strings.Join(seen, ", "))
	}
	return TriggerPrimaryLost, fmt.Sprintf("the recorded primary %s does not answer the operator and both other members report themselves disconnected from a primary (%s)", rec, strings.Join(seen, ", "))
}

// failoverChoice is failoverTarget's result.
type failoverChoice struct {
	target string
	// others are every other non-recorded member (re-checked by promote: the target must not be
	// behind any of them).
	others   []string
	lsn      string
	evidence string
	// why is "" when target is set; blocked marks a state a person must look at (not a wait).
	why     string
	blocked bool
}

// failoverTarget chooses the copy to promote (review B1). Every member other than the recorded
// primary must answer with its own last_hardened_lsn, on an epoch not above the one recorded. The
// target is the most advanced copy (tie: the preferred primary, then the name) among those the old
// primary itself last showed CONNECTED, SYNCHRONIZED and not suspended with REQUIRED >= 1
// (status.replicas[].promotable, confirmed at most promotableMaxAge ago), that can take the primary
// (Active, Resource Governor ready). A copy that was not confirmed but is ahead of it refuses the
// failover (the flags are stale; a person decides).
func (r *Reconciler) failoverTarget(st *state) failoverChoice {
	g := st.g
	rec := g.Status.Primary
	promotable := map[string]bool{}
	for _, rs := range st.orig.Status.Replicas {
		if rs.Promotable && rs.Member != rec && slices.Contains(st.members, rs.Member) {
			promotable[rs.Member] = true
		}
	}
	modes := st.dropNotSynchronous(promotable)
	if len(promotable) == 0 {
		return failoverChoice{why: fmt.Sprintf("no copy was SYNCHRONIZED on %s with REQUIRED >= 1 at its last observation (status.replicas[].promotable), so none provably holds every acknowledged write%s", rec, modes), blocked: true}
	}
	at := st.orig.Status.PromotableObservedAt
	if at == nil {
		return failoverChoice{why: fmt.Sprintf("it is not recorded when %s last confirmed which copies are SYNCHRONIZED (status.promotableObservedAt), so the flags are no evidence", rec), blocked: true}
	}
	if age := r.now().Sub(at.Time); age > promotableMaxAge {
		return failoverChoice{why: fmt.Sprintf("%s last confirmed which copies are SYNCHRONIZED %s ago (at %s), more than %s: the copies may have changed since", rec, age.Round(time.Second), at.UTC().Format(time.RFC3339), promotableMaxAge), blocked: true}
	}
	known, ok := epoch(g.Status.SequenceNumber)
	if !ok {
		return failoverChoice{why: "the recorded primary's sequence number is unknown, so a role change by someone else cannot be ruled out", blocked: true}
	}
	others := make([]string, 0, len(st.members))
	lsns := map[string]string{}
	parts := make([]string, 0, len(st.members))
	for _, m := range st.members {
		if m == rec {
			continue
		}
		others = append(others, m)
		snap := st.snaps[m]
		if snap == nil || snap.Groups[st.ag] == nil {
			return failoverChoice{why: fmt.Sprintf("copy %s cannot be read: it may be the most advanced, so nothing is promoted until it answers", m)}
		}
		gi := snap.Groups[st.ag]
		if e, ok := epoch(gi.Sequence); !ok || e > known {
			return failoverChoice{why: fmt.Sprintf("copy %s reports sequence_number %s, an epoch above the recorded %s: someone else changed roles; a person decides", m, nz(gi.Sequence, "unknown"), g.Status.SequenceNumber), blocked: true}
		}
		l := gi.LocalHardenedLSN()
		if l == "" {
			return failoverChoice{why: fmt.Sprintf("the own last_hardened_lsn of copy %s cannot be read; nothing is compared or promoted", m)}
		}
		lsns[m] = l
		mark := ""
		if promotable[m] {
			mark = " (promotable)"
		}
		parts = append(parts, fmt.Sprintf("%s=%s%s", m, l, mark))
	}
	sort.Strings(others)
	evidence := fmt.Sprintf("own last_hardened_lsn: %s; promotable confirmed by %s at %s", strings.Join(parts, " "), rec, at.UTC().Format(time.RFC3339)) + modes
	best := ""
	for _, m := range others {
		if promotable[m] && (best == "" || CompareLSN(lsns[m], lsns[best]) > 0) {
			best = m
		}
	}
	if best == "" {
		return failoverChoice{evidence: evidence, why: "no promotable copy is among the members that answered" + modes, blocked: true}
	}
	for _, m := range others {
		if !promotable[m] && CompareLSN(lsns[m], lsns[best]) > 0 {
			return failoverChoice{evidence: evidence, blocked: true, why: fmt.Sprintf(
				"copy %s, which %s did not confirm SYNCHRONIZED, is ahead of the most advanced promotable copy %s (%s > %s): the promotable flags are stale and promoting %s could lose acknowledged writes; a person decides%s",
				m, rec, best, lsns[m], lsns[best], best, modes)}
		}
	}
	// Among the promotable copies at the maximum LSN: the preferred primary, then the name, that
	// can take the primary (follow-up of the review: an equal copy is used when the first is not).
	var eligible, problems []string
	for _, m := range others {
		if !promotable[m] || CompareLSN(lsns[m], lsns[best]) != 0 {
			continue
		}
		switch {
		case !instanceset.Placeable(st.set, m):
			problems = append(problems, fmt.Sprintf("%s is on a member that is %s", m, phaseText(st.set, m)))
		case resourceGovernorReady(st, m) != "":
			problems = append(problems, fmt.Sprintf("%s: %s", m, resourceGovernorReady(st, m)))
		default:
			eligible = append(eligible, m)
		}
	}
	if len(eligible) == 0 {
		return failoverChoice{evidence: evidence, why: "no most advanced copy can take the primary: " + strings.Join(problems, "; "), blocked: true}
	}
	target := eligible[0]
	if p := g.Spec.Placement.PreferredPrimary; slices.Contains(eligible, p) {
		target = p
	}
	if why := st.noSynchronousPartner(target); why != "" {
		return failoverChoice{evidence: evidence, why: why, blocked: true}
	}
	var rest []string
	for _, m := range others {
		if m != target {
			rest = append(rest, m)
		}
	}
	return failoverChoice{target: target, others: rest, lsn: lsns[target], evidence: evidence}
}

// notSynchronousCommit is why copy m is not a failover target by its availability mode ("" = it may
// be one). The mode comes from the members' own reads of this pass (the decision's fresh reads, and
// again before every FORCE_FAILOVER), never from status: a copy a person just made asynchronous
// still carries the promotable flag of the pass before, and a primary does not wait for it. The
// copy itself must say SYNCHRONOUS_COMMIT, and no other member that answered may say otherwise.
func (st *state) notSynchronousCommit(m string) string {
	own := ""
	if s := st.snaps[m]; s != nil && s.Groups[st.ag] != nil {
		own = s.Groups[st.ag].Local().Mode
	}
	if own != modeSync {
		return fmt.Sprintf("%s reports its own availability mode %s", m, nz(own, "unknown"))
	}
	for _, o := range st.members {
		if ri, ok := st.followerState(o, m); ok && ri.Mode == modeAsync {
			return fmt.Sprintf("%s shows %s as %s", o, m, modeAsync)
		}
	}
	return ""
}

// noSynchronousPartner is why promoting target would not bring writes back ("" = it would): no other
// member that answers now has a synchronous-commit copy. The promoted database then never opens
// (msg 983/988, "lacks a quorum of nodes") until the lost synchronous replica reconnects or is
// removed, and the statement that makes the remaining copy synchronous hangs (real-SQL run
// 50152671653, case G: 318 s; design 14 C12 is the same state with two replicas). The outage is not
// shortened, and the old primary that returns needs a resynchronization it otherwise would not.
// A recorded primary that restarted in place and answers counts: it rejoins the promoted copy.
func (st *state) noSynchronousPartner(target string) string {
	var seen []string
	for _, m := range st.members {
		if m == target {
			continue
		}
		if st.snaps[m] == nil || st.snaps[m].Groups[st.ag] == nil {
			seen = append(seen, m+" does not answer")
			continue
		}
		why := st.notSynchronousCommit(m)
		if why == "" {
			return ""
		}
		seen = append(seen, why)
	}
	return fmt.Sprintf("promoting %s would not bring writes back: no other synchronous copy answers (%s), and the promoted database does not open without one (design 14 C12, C25). If %s answers again within %s of its last confirmation, this goes on by itself; if it is lost for good, a person decides",
		target, strings.Join(seen, "; "), st.g.Status.Primary, promotableMaxAge)
}

// dropNotSynchronous removes the copies that are not synchronous-commit from promotable and returns
// them as text for every refusal ("; " and the reasons, or ""): an asynchronous copy is named even
// when it never had the flag or lost it on an earlier pass.
func (st *state) dropNotSynchronous(promotable map[string]bool) string {
	var text strings.Builder
	for _, m := range st.members {
		if m == st.g.Status.Primary || st.snaps[m] == nil || st.snaps[m].Groups[st.ag] == nil {
			continue
		}
		if why := st.notSynchronousCommit(m); why != "" {
			text.WriteString("; " + why)
			delete(promotable, m)
		}
	}
	return text.String()
}

// setFailoverCond writes a failover condition with the given transition time (zero: the
// operator's clock).
func (r *Reconciler) setFailoverCond(g *sqlv1alpha1.SQLDatabaseGroup, typ string, s metav1.ConditionStatus, reason, msg string, at time.Time) {
	if at.IsZero() {
		at = r.now()
	}
	if c := apimeta.FindStatusCondition(g.Status.Conditions, typ); c != nil && c.Status == s && c.Reason != reason {
		apimeta.RemoveStatusCondition(&g.Status.Conditions, typ) // a new reason is a new start
	}
	apimeta.SetStatusCondition(&g.Status.Conditions, metav1.Condition{Type: typ, Status: s, Reason: reason, Message: msg,
		ObservedGeneration: g.Generation, LastTransitionTime: metav1.NewTime(at)})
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

// heldRecheckAfter is when a pass that held a member runs again: sooner while automatic failover
// is active and the held member is the recorded primary, so the peers' evidence is seen promptly.
func (r *Reconciler) heldRecheckAfter(st *state) time.Duration {
	if reason, _ := r.failoverGate(st); reason == "" && slices.Contains(st.held, st.g.Status.Primary) {
		return failoverHeldRecheck
	}
	return heldRecheck
}

// readMember reads member m's snapshot through the cache. The member in question of an automatic
// failover is not waited for as long as any other (real-SQL runs 47425454499 and 47500628220, cases
// C and F: a hung primary cost every pass 10-15 s):
//   - the old primary of a failover in progress, and the recorded primary once its last check
//     failed or the failover watch sees it lost: failoverReadBound, or failoverFailingWait when its
//     last check failed (the check goes on and its result serves the next pass);
//   - the recorded primary otherwise: until the failover watch sees it lost.
func (r *Reconciler) readMember(ctx context.Context, st *state, m string, t instanceset.Target) (*MemberSnapshot, error) {
	switch {
	case r.failoverShortRead(st, m, t.Host):
		bound := failoverReadBound
		if r.Snapshots.LastFailed(t.Host) {
			bound = failoverFailingWait
		}
		rctx, cancel := context.WithTimeoutCause(ctx, bound, errNotWaitedFor)
		defer cancel()
		return r.Snapshots.SnapshotMember(rctx, t, st.memberID(m))
	case m == st.g.Status.Primary:
		rctx, done := r.failWatch.untilLost(ctx, st.key())
		defer done()
		return r.Snapshots.SnapshotMember(rctx, t, st.memberID(m))
	}
	return r.Snapshots.SnapshotMember(ctx, t, st.memberID(m))
}

func (r *Reconciler) failoverShortRead(st *state, m, host string) bool {
	if tr := st.g.Status.Transition; tr != nil {
		return tr.Kind == KindFailover && m == tr.From
	}
	if m != st.g.Status.Primary {
		return false
	}
	if reason, _ := r.failoverGate(st); reason != "" {
		return false
	}
	failing, _, _, _ := r.Snapshots.CheckState(st.memberID(m), host)
	return failing || r.failWatch.isLost(st.key())
}

func (st *state) key() types.NamespacedName {
	return types.NamespacedName{Namespace: st.g.Namespace, Name: st.g.Name}
}

// groupKey names the group in the operator's in-memory failover state.
func (st *state) groupKey() string { return st.g.Namespace + "/" + st.g.Name }

// suspectMark is a trigger's run: when it was first and last seen.
type suspectMark struct {
	trig        string
	first, last time.Time
}

// suspectSince records that trig holds now and returns since when it has held without a gap of
// more than failoverSuspectGap (review B2: kept in memory, restarted by a gap, a new trigger, a
// pass that sees a primary, and an operator restart, so a stale start never skips the window).
func (r *Reconciler) suspectSince(st *state, trig string) time.Time {
	r.failMu.Lock()
	defer r.failMu.Unlock()
	if r.suspects == nil {
		r.suspects = map[string]*suspectMark{}
	}
	now, k := r.now(), st.groupKey()
	m := r.suspects[k]
	if m == nil || m.trig != trig || now.Sub(m.last) > failoverSuspectGap || now.Before(m.last) {
		m = &suspectMark{trig: trig, first: now}
		r.suspects[k] = m
	}
	m.last = now
	return m.first
}

// noPrimarySince records that the group has no primary while automatic failover is active and
// returns since when (in memory; reset by a pass that sees a primary or a transition).
func (r *Reconciler) noPrimarySince(st *state) time.Time {
	r.failMu.Lock()
	defer r.failMu.Unlock()
	if r.noPrimaryAt == nil {
		r.noPrimaryAt = map[string]time.Time{}
	}
	k := st.groupKey()
	at, ok := r.noPrimaryAt[k]
	if !ok || r.now().Before(at) {
		at = r.now()
		r.noPrimaryAt[k] = at
	}
	return at
}

// forgetSuspect ends the trigger's run (the no-primary time stays).
func (r *Reconciler) forgetSuspect(st *state) {
	r.failMu.Lock()
	delete(r.suspects, st.groupKey())
	r.failMu.Unlock()
	if c := findCond(st.g, CondFailoverSuspect); c != nil && c.Status == metav1.ConditionTrue {
		r.setFailoverCond(st.g, CondFailoverSuspect, metav1.ConditionFalse, "None", "", time.Time{})
	}
}

// clearFailoverSuspect: the group has a primary or a transition; every failover run restarts.
func (r *Reconciler) clearFailoverSuspect(st *state) {
	r.failMu.Lock()
	delete(r.noPrimaryAt, st.groupKey())
	r.failMu.Unlock()
	r.forgetSuspect(st)
}

// takeBudget reserves one of the target member's failover slots for this group (review M2);
// false when they are all in use.
func (r *Reconciler) takeBudget(st *state, target string) bool {
	n := r.FailoverBudgetPerMember
	if n <= 0 {
		n = DefaultFailoverBudgetPerMember
	}
	r.failMu.Lock()
	defer r.failMu.Unlock()
	if r.budget == nil {
		r.budget = map[string]map[string]time.Time{}
	}
	now, k, gk := r.now(), st.memberID(target), st.groupKey()
	slots := r.budget[k]
	if slots == nil {
		slots = map[string]time.Time{}
		r.budget[k] = slots
	}
	for o, at := range slots {
		if now.Sub(at) > failoverBudgetHold || now.Before(at) {
			delete(slots, o)
		}
	}
	if _, ok := slots[gk]; !ok && len(slots) >= n {
		return false
	}
	slots[gk] = now
	return true
}

// releaseBudget frees the group's slot on the target member.
func (r *Reconciler) releaseBudget(st *state, target string) {
	r.failMu.Lock()
	defer r.failMu.Unlock()
	delete(r.budget[st.memberID(target)], st.groupKey())
}

// stepPasses counts the group's passes on the transition's current step (in memory).
func (r *Reconciler) stepPasses(st *state, t *sqlv1alpha1.GroupTransition) int {
	r.failMu.Lock()
	defer r.failMu.Unlock()
	if r.passes == nil {
		r.passes = map[string]stepPass{}
	}
	k := st.groupKey()
	p := r.passes[k]
	if p.gen != t.Generation || p.step != t.Step {
		p = stepPass{gen: t.Generation, step: t.Step}
	}
	p.n++
	r.passes[k] = p
	return p.n
}

// stepPass is a group's pass count on one step of one transition.
type stepPass struct {
	gen  int64
	step string
	n    int
}

// nodeNotReady: with automatic failover active, a member whose pod runs on a node that is not
// Ready is not dialled (review M2: a dead node's pod IP costs a dial timeout per check); it counts
// as not read in this pass.
func (r *Reconciler) nodeNotReady(ctx context.Context, st *state, node string) bool {
	if node == "" {
		return false
	}
	if reason, _ := r.failoverGate(st); reason != "" {
		return false
	}
	n := &corev1.Node{}
	if err := r.Get(ctx, types.NamespacedName{Name: node}, n); err != nil {
		return false
	}
	for _, c := range n.Status.Conditions {
		if c.Type == corev1.NodeReady {
			return c.Status != corev1.ConditionTrue
		}
	}
	return false
}

// escalate blocks a group that has had no primary for FailoverWaitBound while automatic failover
// is active and cannot fix it (review M5): a person is paged with the readable copies.
func (r *Reconciler) escalate(st *state, since time.Time, why string) (time.Duration, bool) {
	if since.IsZero() || r.now().Sub(since) < FailoverWaitBound {
		return 0, false
	}
	msg := fmt.Sprintf("no primary for %s (since %s) and automatic failover does not act: %s. %s",
		r.now().Sub(since).Round(time.Second), since.UTC().Format(time.RFC3339), nz(why, "no trigger holds"), manualRecovery(st, ""))
	r.setFailoverCond(st.g, CondAutomaticFailover, metav1.ConditionTrue, failoverNeedsPerson, msg, time.Time{})
	d, _ := r.block(st, "FailoverWaitExpired", msg)
	return d, true
}

// refreshFailover re-reads every member at once, bypassing the cache, each read bounded by
// failoverReadBound: a member that does not answer in it is not read in this pass (review M1 with
// run 47415174159: sequential 10 s reads of a hung primary used up the promotable bound).
func (r *Reconciler) refreshFailover(ctx context.Context, st *state) {
	type res struct {
		m    string
		snap *MemberSnapshot
		err  error
	}
	out := make(chan res, len(st.members))
	n := 0
	for _, m := range st.members {
		t, ok := st.targets[m]
		if !ok {
			continue
		}
		n++
		go func(m string, t instanceset.Target) {
			var cause error
			if m == st.g.Status.Primary {
				cause = errNotWaitedFor
			}
			rctx, cancel := context.WithTimeoutCause(ctx, failoverReadBound, cause)
			defer cancel()
			r.Snapshots.Invalidate(t.Host)
			snap, err := r.Snapshots.SnapshotMember(rctx, t, st.memberID(m))
			out <- res{m: m, snap: snap, err: err}
		}(m, t)
	}
	// A read that waits for another group's read of the same host is not waited for past the bound
	// either (and a host whose last check failed is not waited for at all while its next check
	// runs): that member is not read in this pass.
	pending := map[string]bool{}
	for m := range st.targets {
		if slices.Contains(st.members, m) {
			pending[m] = true
		}
	}
	deadline := time.NewTimer(failoverReadBound + time.Second)
	defer deadline.Stop()
	for range n {
		select {
		case x := <-out:
			delete(pending, x.m)
			if x.err != nil || x.snap == nil {
				delete(st.snaps, x.m)
				continue
			}
			st.snaps[x.m] = x.snap
		case <-deadline.C:
			for m := range pending {
				delete(st.snaps, m)
			}
			return
		}
	}
}

// failoverCopyChange is the AutomaticFailover reason while a copy change is open.
const failoverCopyChange = "CopyChangeInProgress"

// failoverResendHold is why a failover's FORCE must not be sent again ("" = it may): the evidence
// of the first FORCE no longer holds on a fresh read (a member is PRIMARY, or a member other than
// the old primary cannot be read or reports itself connected to a primary).
func (r *Reconciler) failoverResendHold(ctx context.Context, st *state) string {
	r.refreshFailover(ctx, st)
	if msg := st.failoverStillLost(); msg != "" {
		return msg
	}
	if trig, why := st.failoverTrigger(); trig == "" {
		return nz(why, "the trigger no longer holds")
	}
	return ""
}

// failoverStillLost re-checks a fresh read right before FORCE (review M1): "" when no member is
// PRIMARY and no member other than the recorded primary reports itself CONNECTED.
func (st *state) failoverStillLost() string {
	rec := st.g.Status.Primary
	for _, m := range st.members {
		snap := st.snaps[m]
		if snap == nil || snap.Groups[st.ag] == nil {
			continue
		}
		gi := snap.Groups[st.ag]
		if gi.LocalRole == rolePRIMARY {
			return m + " reports PRIMARY"
		}
		if m != rec && gi.Local().Connected == connCONNECTED {
			return m + " reports itself CONNECTED to a primary"
		}
	}
	return ""
}

// endFailoverUnsent ends a failover before any FORCE_FAILOVER was sent: the transition is cleared
// (the recorded primary is unchanged) and the next pass re-plans from what the members report.
func (r *Reconciler) endFailoverUnsent(ctx context.Context, st *state, msg string) (time.Duration, error) {
	t := st.g.Status.Transition
	if t != nil {
		r.releaseBudget(st, t.To)
	}
	c := metav1.Condition{Type: CondMove, Status: metav1.ConditionFalse, Reason: "FailoverAborted", Message: msg}
	if err := r.persistTransition(ctx, st, nil, c); err != nil {
		return 0, err
	}
	r.setFailoverCond(st.g, CondAutomaticFailover, metav1.ConditionTrue, "Aborted", msg, time.Time{})
	r.event(st.g, corev1.EventTypeWarning, "AutomaticFailoverAborted", msg)
	return time.Second, nil
}

// automaticFailover runs where the group has no primary. done=false leaves the pass to the manual
// path (Blocked NoPrimary or PrimaryUnobserved, which name the statements); d > 0 then asks for
// an earlier pass than the manual path's.
func (r *Reconciler) automaticFailover(ctx context.Context, st *state) (time.Duration, bool, error) {
	g := st.g
	if reason, msg := r.failoverGate(st); reason != "" {
		r.setFailoverCond(g, CondAutomaticFailover, metav1.ConditionFalse, reason, msg, time.Time{})
		r.clearFailoverSuspect(st)
		return 0, false, nil
	}
	lost := r.noPrimarySince(st)
	trig, detail := st.failoverTrigger()
	if trig == "" {
		r.forgetSuspect(st)
		if d, done := r.escalate(st, lost, detail); done {
			return d, true, nil
		}
		r.setFailoverCond(g, CondAutomaticFailover, metav1.ConditionTrue, failoverArmed, nz(detail, "active; no trigger holds"), time.Time{})
		// the primary is in question: look again soon (the manual path's 15 s re-check delayed
		// every failover of real-SQL run 47420360340 by up to 15 s)
		return failoverHeldRecheck, false, nil
	}
	since := r.suspectSince(st, trig)
	r.setFailoverCond(g, CondFailoverSuspect, metav1.ConditionTrue, trig, detail, since)
	ch := r.failoverTarget(st)
	if ch.why != "" {
		msg := fmt.Sprintf("%s: %s. Not promoting: %s", trig, detail, ch.why)
		if ch.blocked {
			r.setFailoverCond(g, CondAutomaticFailover, metav1.ConditionTrue, failoverNeedsPerson, msg, time.Time{})
			d, err := r.block(st, "FailoverNeedsPerson", msg+". "+manualRecovery(st, ""))
			return d, true, err
		}
		if d, done := r.escalate(st, lost, msg); done {
			return d, true, nil
		}
		r.setFailoverCond(g, CondAutomaticFailover, metav1.ConditionTrue, failoverWaiting, msg, time.Time{})
		return 5 * time.Second, false, nil
	}
	if age := r.now().Sub(since); age < FailoverConfirm {
		r.setFailoverCond(g, CondAutomaticFailover, metav1.ConditionTrue, "Confirming", fmt.Sprintf("%s for %s (confirmation %s): %s; target %s (%s)",
			trig, age.Round(time.Second), FailoverConfirm, detail, ch.target, ch.evidence), time.Time{})
		return min(2*time.Second, FailoverConfirm-age+100*time.Millisecond), true, nil
	}
	// Review M1: decide on what the members say now, not on the snapshot cache.
	r.refreshFailover(ctx, st)
	if t2, d2 := st.failoverTrigger(); t2 != trig {
		r.forgetSuspect(st)
		r.setFailoverCond(g, CondAutomaticFailover, metav1.ConditionTrue, failoverArmed, "a fresh read before promoting no longer shows "+trig+": "+nz(d2, "a primary is back"), time.Time{})
		return time.Second, true, nil
	}
	fresh := r.failoverTarget(st)
	if fresh.why != "" || fresh.target != ch.target {
		r.setFailoverCond(g, CondAutomaticFailover, metav1.ConditionTrue, failoverWaiting, fmt.Sprintf("a fresh read before promoting changed the choice (%s -> %s): %s",
			ch.target, nz(fresh.target, "none"), nz(fresh.why, fresh.evidence)), time.Time{})
		return 2 * time.Second, true, nil
	}
	ch = fresh
	if !r.takeBudget(st, ch.target) {
		r.setFailoverCond(g, CondAutomaticFailover, metav1.ConditionTrue, failoverWaiting, fmt.Sprintf(
			"%s: target %s already has the maximum of failovers in progress (--failover-budget-per-member); waiting for a slot", trig, ch.target), time.Time{})
		return 2 * time.Second, false, nil
	}
	old := g.Status.Primary
	// the fork point is recorded with the decision (follow-up of the review): a pass that ends
	// before FORCE leaves the target's position, not an older one
	g.Status.ForkLSN = ch.lsn
	t := sqlv1alpha1.GroupTransition{Kind: KindFailover, From: old, To: ch.target, Step: StepFailoverDecided, Candidates: ch.others,
		Reason: fmt.Sprintf("automatic failover (%s): %s", trig, detail), Evidence: ch.evidence}
	if err := r.bump(ctx, st, t); err != nil {
		r.releaseBudget(st, ch.target)
		return 0, true, err // a conflict: someone else wrote; nothing is sent
	}
	r.forgetSuspect(st)
	if r.crashAt != nil && r.crashAt("failover:decided") {
		st.crashed = true // a simulated process stop between the decision and FORCE
		return time.Second, true, nil
	}
	// Review M1: once more right before FORCE_FAILOVER.
	r.refreshFailover(ctx, st)
	if msg := st.failoverStillLost(); msg != "" {
		d, err := r.endFailoverUnsent(ctx, st, fmt.Sprintf("automatic failover %s -> %s ended before FORCE_FAILOVER: a fresh read after the decision shows %s", old, ch.target, msg))
		return d, true, err
	}
	text := fmt.Sprintf("%s -> %s (%s): %s; %s", old, ch.target, trig, detail, ch.evidence)
	r.setFailoverCond(g, CondAutomaticFailover, metav1.ConditionTrue, "FailingOver", text, time.Time{})
	r.setFailoverCond(g, CondFailoverSuspect, metav1.ConditionFalse, "FailoverStarted", "", time.Time{})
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
	if _, err := r.promote(ctx, st, &cur, 0, next); err != nil {
		return 0, true, err
	}
	// Review M1: the remaining replicas are sent SET ROLE in the same pass once the target is
	// PRIMARY (Promote -> Resynchronize; a decision promote did not act on ends here too).
	d, err := r.continueMove(ctx, st)
	return d, true, err
}

// failoverForkHold is why SET (ROLE = SECONDARY) must not go to member m during an automatic
// failover ("" = it may): its own last_hardened_lsn is beyond the fork (the promoted copy's
// position before FORCE) or either is unknown, so SET ROLE could discard log only it holds
// (review B1; the same rule as a returned stale primary, stale.go).
func (st *state) failoverForkHold(m string) string {
	t := st.g.Status.Transition
	if t == nil || t.Kind != KindFailover {
		return ""
	}
	own := ""
	if s := st.snaps[m]; s != nil && s.Groups[st.ag] != nil {
		own = s.Groups[st.ag].LocalHardenedLSN()
	}
	if slices.Contains(t.Joined, m) {
		return "" // it joined the new primary in this failover: its log beyond the fork is the new primary's
	}
	fork := st.g.Status.ForkLSN
	if fork != "" && own != "" && CompareLSN(own, fork) <= 0 {
		return ""
	}
	return fmt.Sprintf("%s (own last_hardened_lsn %s, fork %s)", m, nz(own, sqlNULL), nz(fork, "unknown"))
}

// failoverJoined are the members not yet in t.Joined that the new primary to (read PRIMARY) shows
// CONNECTED while they read themselves SECONDARY: they joined the new primary in this failover.
func (st *state) failoverJoined(t *sqlv1alpha1.GroupTransition, to string) []string {
	if t.Kind != KindFailover || st.localRoles()[to] != rolePRIMARY {
		return nil
	}
	var out []string
	for _, m := range st.members {
		if m == to || slices.Contains(t.Joined, m) {
			continue
		}
		snap := st.snaps[m]
		if snap == nil || snap.Groups[st.ag] == nil || snap.Groups[st.ag].LocalRole != roleSECONDARY {
			continue
		}
		if ri, seen := st.followerState(to, m); seen && ri.Connected == connCONNECTED {
			out = append(out, m)
		}
	}
	return out
}

// failoverSetRoles sends, during an automatic failover once the target is PRIMARY, SET (ROLE =
// SECONDARY) to every other member that answers and has not joined the new primary: RESOLVING
// (a restarted old primary, a secondary that lost its primary), or SECONDARY while the new primary
// does not show it CONNECTED. This attaches the remaining secondary to the new primary at once
// (PR #28 FN1-FN9: then an isolated old primary acknowledged nothing). On a secondary whose primary
// is alive SET ROLE changes nothing (run 44243390929). Spaced by failoverSetRoleEvery per member.
// Review B1: never on a member whose own last_hardened_lsn is beyond the fork (or unknown): SET
// ROLE would discard that log, so a person decides (as for a returned stale primary, stale.go).
func (r *Reconciler) failoverSetRoles(ctx context.Context, st *state, t *sqlv1alpha1.GroupTransition, to string) {
	var beyond []string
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
		if why := st.failoverForkHold(m); why != "" {
			beyond = append(beyond, why)
			continue
		}
		key := st.groupKey() + "/" + m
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
	if len(beyond) > 0 {
		r.setFailoverCond(st.g, CondAutomaticFailover, metav1.ConditionTrue, "MemberBeyondFork", fmt.Sprintf(
			"SET (ROLE = SECONDARY) is not sent to %s: it holds (or may hold) log beyond the fork, which SET ROLE would discard. A person saves what is needed from it, then runs on it: %s",
			strings.Join(beyond, "; "), strings.ReplaceAll(SetRoleSecondarySQL(st.ag), "\n", " ")), time.Time{})
	}
}
