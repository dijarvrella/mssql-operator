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

// SQLOP-50 (issue #90), area failover-roles: the catalog scenarios SC-26, SC-31, SC-32, SC-34,
// SC-35, SC-36, SC-38, SC-42, SC-43, SC-44, SC-45, SC-58, SC-69, SC-76, SC-78 replayed on the
// envtest harness, plus the adoption of the state a person left in prod on 2026-12-18.

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/event"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

// person runs a statement on a member as a person would (sqlcmd), outside the operator.
func (h *harness) person(host, batch string) {
	h.t.Helper()
	if err := h.fake.Exec(context.Background(), instanceset.Target{Host: host}, batch); err != nil {
		h.t.Fatalf("a person's statement on %s failed: %v", host, err)
	}
}

func (h *harness) role(host, ag string) string {
	h.fake.mu.Lock()
	defer h.fake.mu.Unlock()
	if a := h.fake.byHost[host].ags[ag]; a != nil {
		return a.role
	}
	return ""
}

// primariesNow counts the members whose own role is PRIMARY in the fake.
func (h *harness) primariesNow(ag string) []string {
	var out []string
	for _, ip := range []string{ipA, ipB, ipC} {
		if h.role(ip, ag) == rolePRIMARY {
			out = append(out, ip)
		}
	}
	return out
}

// toStep runs passes of one step each until the move records step (or fails the test).
func (h *harness) toStep(step string) {
	h.t.Helper()
	for range 12 {
		if tr := h.group("g").Status.Transition; tr != nil && tr.Kind == KindPlannedMove && tr.Step == step {
			return
		}
		h.reconcile("g")
	}
	h.t.Fatalf("the move did not reach step %s: %+v", step, h.group("g").Status.Transition)
}

func countKind(log []string, host, k string) int {
	n := 0
	for _, l := range log {
		if l == host+": "+k {
			n++
		}
	}
	return n
}

// SC-42: FORCE was sent to the target c, c stops answering, and a person forces the old primary b
// back. While c may be PRIMARY, b's address is never published and the move is not ended; once c
// answers (not PRIMARY), the move ends with b and b is published.
func TestSQLOP50SC42TargetUnobservedOtherPrimaryNotPublished(t *testing.T) {
	h := newHarness(t, "")
	h.healthyMoveSetup() // b primary, move to c requested
	ag := AGName(h.group("g"))
	h.fake.mu.Lock()
	h.fake.ignoreNext[kForce] = 1000 // every FORCE is accepted and has no effect
	h.fake.mu.Unlock()
	h.r.StepsPerReconcile = 1
	h.toStep(StepPromote)
	h.reconcile("g") // FORCE sent (no effect), c still SECONDARY
	if h.role(ipC, ag) == rolePRIMARY {
		t.Fatalf("setup: c is not PRIMARY yet")
	}
	h.down(ipC, true)
	h.fake.mu.Lock()
	h.fake.ignoreNext[kForce] = 0 // c is cut off: no FORCE reaches it from here on
	h.fake.mu.Unlock()
	h.person(ipB, ForceFailoverSQL(ag)) // a person forces b back
	w := &sliceWrites{}
	h.r.Client = w.client()
	h.reconcileN("g", 3)
	g := h.group("g")
	if g.Status.Transition == nil || g.Status.Transition.Step != StepPromote {
		t.Fatalf("the move is not ended while c may be PRIMARY: %+v %+v", g.Status.Transition, cond(g, CondMove))
	}
	if !blocked(g, reasonPrimaryClaimedMidMove) {
		t.Fatalf("Blocked %s expected: %+v", reasonPrimaryClaimedMidMove, cond(g, CondBlocked))
	}
	h.mustAddress("c unobserved, b PRIMARY")
	w.mu.Lock()
	for _, a := range w.writes {
		if slices.Contains(a, ipB) {
			t.Fatalf("b's address was published while c may be PRIMARY: %v", w.writes)
		}
	}
	w.mu.Unlock()
	h.down(ipC, false) // c answers: SECONDARY (the FORCE had no effect)
	h.reconcileN("g", 2)
	g = h.group("g")
	if c := cond(g, CondMove); g.Status.Transition != nil || c == nil || c.Reason != ReasonMoveAborted || g.Status.Primary != "b" {
		t.Fatalf("the move ends with b once c answers: %+v %+v %s", g.Status.Transition, c, g.Status.Primary)
	}
	h.mustAddress("c answered SECONDARY", ipB)
}

// SC-43: OFFLINE took effect on b (RESOLVING) and a person forces a. The move ends naming a and
// never forces its target c: never two PRIMARY.
func TestSQLOP50SC43PersonForcesThirdMemberAtOffline(t *testing.T) {
	h := newHarness(t, "")
	h.healthyMoveSetup()
	ag := AGName(h.group("g"))
	h.r.StepsPerReconcile = 1
	h.toStep(StepOffline) // the pass that records OFFLINE also sends it
	if h.role(ipB, ag) != roleRESOLVING {
		t.Fatalf("setup: b RESOLVING after OFFLINE, got %s", h.role(ipB, ag))
	}
	before := len(h.fake.all())
	h.person(ipA, ForceFailoverSQL(ag))
	h.reconcileN("g", 3)
	if n := countKind(h.fake.all()[before:], ipC, kForce); n != 0 {
		t.Fatalf("no FORCE to the target once a is PRIMARY: %v", h.fake.all()[before:])
	}
	if p := h.primariesNow(ag); len(p) != 1 || p[0] != ipA {
		t.Fatalf("only a is PRIMARY: %v", p)
	}
	g := h.group("g")
	if c := cond(g, CondMove); g.Status.Transition != nil || c == nil || c.Reason != ReasonMoveAborted || !strings.Contains(c.Message, "member a is PRIMARY") {
		t.Fatalf("the move is aborted naming a: %+v %+v", g.Status.Transition, c)
	}
	h.mustAddress("a is the only PRIMARY", ipA)
}

// SC-76: the abort's first durable write is followed by a process stop. The next process (b
// answering again) does not start the aborted move again: no OFFLINE is ever sent to b.
func TestSQLOP50SC76StopInsideAbortDoesNotRestartTheMove(t *testing.T) {
	h := newHarness(t, "")
	h.healthyMoveSetup()
	h.reconcile("g") // start (EmptyEndpoint recorded)
	h.down(ipB, true)
	hit := false
	h.r.crashAt = func(p string) bool {
		if p == "move:abortAnnotationsDropped" && !hit {
			hit = true
			return true
		}
		return false
	}
	h.reconcile("g") // the abort pass stops after its first write
	if !hit {
		t.Fatalf("the abort did not stop after its first durable write (the request annotation removed first)")
	}
	h.restart()
	h.down(ipB, false)
	h.reconcileN("g", 6)
	if n := countKind(h.fake.all(), ipB, kOffline); n != 0 {
		t.Fatalf("the aborted move started again: OFFLINE sent to b %d times: %v", n, h.fake.all())
	}
	g := h.group("g")
	if c := cond(g, CondMove); g.Status.Transition != nil || c == nil || c.Reason != ReasonMoveAborted {
		t.Fatalf("the abort completes: %+v %+v", g.Status.Transition, c)
	}
	h.mustAddress("after the abort", ipB)
}

// SC-35: OFFLINE does not take effect in time (slow log, a blocking session), the move aborts and
// the address returns to b; then the OFFLINE lands late. The group is re-read every few seconds
// after such an abort, and the late OFFLINE withdraws the address and blocks at once.
func TestSQLOP50SC35LateOfflineAfterAbortIsSeenWithinSeconds(t *testing.T) {
	h := newHarness(t, "")
	h.healthyMoveSetup()
	ag := AGName(h.group("g"))
	h.fake.mu.Lock()
	h.fake.ignoreNext[kOffline] = 100 // OFFLINE accepted, not in effect
	h.fake.mu.Unlock()
	h.r.StepsPerReconcile = 1
	h.toStep(StepOffline)
	h.advance(offlineTimeout + 5*time.Second)
	h.reconcile("g") // b still PRIMARY past the step's bound: abort, address back on b
	g := h.group("g")
	if c := cond(g, CondMove); g.Status.Transition != nil || c == nil || c.Reason != ReasonMoveAborted {
		t.Fatalf("setup: the move aborts: %+v %+v", g.Status.Transition, c)
	}
	h.mustAddress("aborted", ipB)
	for i := range 3 {
		h.advance(blockedRecheck)
		if res := h.reconcile("g"); res.RequeueAfter > blockedRecheck {
			t.Fatalf("pass %d after an abort that followed OFFLINE: requeue %s, want <= %s (a late OFFLINE is seen within seconds)", i, res.RequeueAfter, blockedRecheck)
		}
	}
	h.fake.mu.Lock()
	h.fake.ignoreNext[kOffline] = 0
	h.fake.mu.Unlock()
	h.person(ipB, OfflineSQL(ag)) // the late OFFLINE lands
	h.reconcile("g")
	g = h.group("g")
	h.mustAddress("late OFFLINE")
	if c := cond(g, CondBlocked); c == nil || c.Status != metav1.ConditionTrue || c.Reason != "NoPrimary" {
		t.Fatalf("Blocked NoPrimary at once: %+v", c)
	}
	if n := countKind(h.fake.all(), ipC, kForce); n != 0 {
		t.Fatalf("no FORCE after the abort: %v", h.fake.all())
	}
}

// SC-45 and SC-26: the recorded primary b is unreadable and a person forces a: the address is
// withdrawn, Blocked PrimaryClaimedElsewhere, re-read every few seconds. b answers still PRIMARY:
// TwoPrimaries with both sequence numbers and log positions, re-read every few seconds. A person
// demotes b: a is accepted and published in the next pass.
func TestSQLOP50SC45PersonForcesStandbyWhilePrimarySlow(t *testing.T) {
	h := newHarness(t, "")
	ag := h.healthyThree() // b primary
	h.mustAddress("setup", ipB)
	h.down(ipB, true)
	h.person(ipA, ForceFailoverSQL(ag))
	res := h.reconcile("g")
	g := h.group("g")
	if !blocked(g, "PrimaryClaimedElsewhere") {
		t.Fatalf("Blocked PrimaryClaimedElsewhere: %+v", cond(g, CondBlocked))
	}
	h.mustAddress("b unreadable, a claims PRIMARY")
	if res.RequeueAfter > blockedRecheck {
		t.Fatalf("a primary question is re-read within %s, got %s", blockedRecheck, res.RequeueAfter)
	}
	h.down(ipB, false) // b answers, still PRIMARY
	res = h.reconcile("g")
	g = h.group("g")
	c := cond(g, CondBlocked)
	if !blocked(g, reasonTwoPrimaries) || !strings.Contains(c.Message, "sequence_number") || !strings.Contains(c.Message, "last_hardened_lsn") {
		t.Fatalf("Blocked TwoPrimaries naming both sequence numbers and log positions: %+v", c)
	}
	if res.RequeueAfter > blockedRecheck {
		t.Fatalf("two PRIMARY are re-read within %s, got %s", blockedRecheck, res.RequeueAfter)
	}
	h.mustAddress("two PRIMARY")
	n := len(h.fake.all())
	h.person(ipB, OfflineSQL(ag))
	h.advance(20 * time.Second)
	h.person(ipB, SetRoleSecondarySQL(ag))
	h.reconcile("g")
	g = h.group("g")
	if g.Status.Primary != "a" {
		t.Fatalf("a is accepted once b answers SECONDARY: %+v", g.Status)
	}
	h.mustAddress("b SECONDARY", ipA)
	for _, l := range h.fake.all()[n+2:] {
		if strings.HasSuffix(l, kForce) || strings.HasSuffix(l, kOffline) || strings.HasSuffix(l, kFailover) {
			t.Fatalf("the operator sent no role statement: %v", h.fake.all()[n:])
		}
	}
}

// SC-36: OFFLINE was recorded (no effect yet) and the source b stops answering past the step's
// bound: Blocked OldPrimaryUnobserved, nothing promoted, re-read every few seconds. b answers,
// still PRIMARY: the move aborts and b's address is back in that pass.
func TestSQLOP50SC36SourceUnreadableAfterOffline(t *testing.T) {
	h := newHarness(t, "")
	h.healthyMoveSetup()
	h.fake.mu.Lock()
	h.fake.ignoreNext[kOffline] = 100
	h.fake.mu.Unlock()
	h.r.StepsPerReconcile = 1
	h.toStep(StepOffline)
	h.down(ipB, true)
	h.advance(offlineTimeout + time.Second)
	res := h.reconcile("g")
	g := h.group("g")
	if !blocked(g, "OldPrimaryUnobserved") {
		t.Fatalf("Blocked OldPrimaryUnobserved: %+v", cond(g, CondBlocked))
	}
	if res.RequeueAfter > blockedRecheck {
		t.Fatalf("re-read within %s, got %s", blockedRecheck, res.RequeueAfter)
	}
	if countKind(h.fake.all(), ipC, kForce) != 0 {
		t.Fatalf("nothing promoted while b's role is unknown: %v", h.fake.all())
	}
	h.down(ipB, false)
	h.reconcile("g")
	g = h.group("g")
	if c := cond(g, CondMove); g.Status.Transition != nil || c == nil || c.Reason != ReasonMoveAborted {
		t.Fatalf("b answers PRIMARY: the move aborts: %+v %+v", g.Status.Transition, c)
	}
	h.mustAddress("b answers PRIMARY", ipB)
}

// SC-38: after OFFLINE, the third copy a (SYNCHRONIZED at the check) cannot be read: nothing is
// promoted, Blocked TargetBehind after the wait, re-read every few seconds; once a answers and c
// is not behind, c is promoted and published.
func TestSQLOP50SC38ThirdCopyUnreadableAtPromote(t *testing.T) {
	h := newHarness(t, "")
	h.healthyMoveSetup()
	ag := AGName(h.group("g"))
	h.r.StepsPerReconcile = 1
	h.toStep(StepOffline)
	h.down(ipA, true)
	h.reconcile("g")
	h.advance(offlineTimeout + time.Second)
	res := h.reconcile("g")
	g := h.group("g")
	if !blocked(g, "TargetBehind") || countKind(h.fake.all(), ipC, kForce) != 0 {
		t.Fatalf("Blocked TargetBehind, no FORCE: %+v %v", cond(g, CondBlocked), h.fake.all())
	}
	if res.RequeueAfter > blockedRecheck {
		t.Fatalf("re-read within %s, got %s", blockedRecheck, res.RequeueAfter)
	}
	h.down(ipA, false)
	h.r.StepsPerReconcile = 0
	h.reconcile("g")
	if h.role(ipC, ag) != rolePRIMARY {
		t.Fatalf("c promoted in the first pass after a answers: %v", h.fake.all())
	}
	h.tick = 3 * time.Second // the move's re-synchronization waits (RESUME after recovery)
	h.reconcileN("g", 10)
	h.mustAddress("c promoted", ipC)
}

// SC-32: OFFLINE took effect, then the operator was gone for 70 s (leader change) and candidate a
// cannot be read in the new leader's first pass. The new leader waits for a (its own wait), it
// does not block at once because the step's age passed while no operator ran; once a answers, c is
// promoted.
func TestSQLOP50SC32LeaderOutageDoesNotUseUpTheWait(t *testing.T) {
	h := newHarness(t, "")
	h.healthyMoveSetup()
	ag := AGName(h.group("g"))
	h.r.StepsPerReconcile = 1
	h.toStep(StepOffline)
	h.down(ipA, true)
	h.advance(70 * time.Second)
	h.restart()
	h.r.StepsPerReconcile = 1
	h.reconcile("g")
	g := h.group("g")
	if c := cond(g, CondBlocked); c != nil && c.Status == metav1.ConditionTrue {
		t.Fatalf("the new leader's first pass does not block on time it did not run: %+v", c)
	}
	h.down(ipA, false)
	h.r.StepsPerReconcile = 0
	h.reconcileN("g", 4)
	if h.role(ipC, ag) != rolePRIMARY {
		t.Fatalf("c is promoted once a answers: %v %+v", h.fake.all(), h.group("g").Status.Transition)
	}
}

// SC-31: the step Promote was recorded and the leader stopped before its FORCE took effect (here:
// accepted without effect); the next leader takes over 70 s later. It checks the LSNs again and
// sends FORCE to the recorded target (only to it) instead of a sticky PlannedMoveStalled.
func TestSQLOP50SC31LeaderStopAtPromoteResendsForce(t *testing.T) {
	h := newHarness(t, "")
	h.healthyMoveSetup()
	ag := AGName(h.group("g"))
	h.fake.mu.Lock()
	h.fake.ignoreNext[kForce] = 1
	h.fake.mu.Unlock()
	h.r.StepsPerReconcile = 1
	h.toStep(StepPromote)
	h.advance(70 * time.Second)
	h.restart()
	h.reconcileN("g", 4)
	if h.role(ipC, ag) != rolePRIMARY {
		t.Fatalf("the new leader resends FORCE to c: %v %+v", h.fake.all(), cond(h.group("g"), CondBlocked))
	}
	if countKind(h.fake.all(), ipA, kForce) != 0 || countKind(h.fake.all(), ipB, kForce) != 0 {
		t.Fatalf("FORCE only ever to the recorded target: %v", h.fake.all())
	}
	if p := h.primariesNow(ag); len(p) != 1 {
		t.Fatalf("one PRIMARY: %v", p)
	}
}

// SC-69: FORCE took effect but its client returned an error (timeout). The move goes on, and the
// epoch change is the operator's own promotion: no UnexpectedEpochChange, history kept.
func TestSQLOP50SC69ForceErrorAfterEffectIsOwnPromotion(t *testing.T) {
	h := newHarness(t, "")
	h.healthyMoveSetup()
	if !h.group("g").Status.PrimaryHistoryKnown {
		t.Fatalf("setup: history known")
	}
	h.r.Exec = execFunc(func(ctx context.Context, tg instanceset.Target, batch string) error {
		err := h.fake.Exec(ctx, tg, batch)
		if kind(batch) == kForce {
			return errors.New("read tcp: i/o timeout") // took effect; the client gave up
		}
		return err
	})
	h.tick = 2 * time.Second
	h.reconcileN("g", 20)
	g := h.group("g")
	if g.Status.Primary != "c" || g.Status.Transition != nil {
		t.Fatalf("setup: the move completes: %s %+v", g.Status.Primary, g.Status.Transition)
	}
	if c := cond(g, CondEpochChanged); c != nil && c.Reason == "UnexpectedEpochChange" {
		t.Fatalf("the operator's own FORCE is not an unexpected epoch change: %+v", c)
	}
	if !g.Status.PrimaryHistoryKnown {
		t.Fatalf("the primary history stays known: %s", g.Status.PrimaryHistoryLost)
	}
}

// SC-69 (messages): a stalled promotion's Blocked text does not change from pass to pass (it
// held the age, so every pass rewrote the status and emitted an Event).
func TestSQLOP50SC69StalledMessageIsStable(t *testing.T) {
	h := newHarness(t, "")
	h.healthyMoveSetup()
	h.fake.mu.Lock()
	h.fake.ignoreNext[kForce] = 1000 // c never becomes PRIMARY
	h.fake.mu.Unlock()
	h.r.StepsPerReconcile = 1
	h.toStep(StepPromote)
	h.advance(offlineTimeout + time.Second)
	h.reconcileN("g", 2)
	first := cond(h.group("g"), CondBlocked)
	if first == nil || first.Reason != "PlannedMoveStalled" {
		t.Fatalf("setup: PlannedMoveStalled: %+v", first)
	}
	h.advance(13 * time.Second)
	h.reconcile("g")
	if c := cond(h.group("g"), CondBlocked); c.Message != first.Message {
		t.Fatalf("the Blocked message changes between passes:\n%s\n%s", first.Message, c.Message)
	}
}

// SC-78 and SC-34: two operator instances at step Promote, the target not PRIMARY yet. The second
// instance read the group before the first resent FORCE; its own resend is preceded by a locked
// write that conflicts, so it sends nothing.
func TestSQLOP50SC78SecondInstanceDoesNotResend(t *testing.T) {
	h := newHarness(t, "")
	h.healthyMoveSetup()
	h.fake.mu.Lock()
	h.fake.ignoreNext[kForce] = 1000
	h.fake.mu.Unlock()
	h.r.StepsPerReconcile = 1
	h.toStep(StepPromote)
	h.reconcile("g") // the first FORCE (no effect)
	first := h.r
	h.restart() // a second instance (own memory, same cluster)
	second := h.r
	second.StepsPerReconcile = 1
	h.advance(moveResendEvery + time.Second)
	before := countKind(h.fake.all(), ipC, kForce)
	ran := false
	second.beforeDrive = func(*state) {
		if ran {
			return
		}
		ran = true
		h.r = first
		h.reconcile("g") // the first instance resends in between (with its locked write)
		h.r = second
	}
	h.reconcile("g")
	if !ran {
		t.Fatalf("setup: the hook ran")
	}
	if n := countKind(h.fake.all(), ipC, kForce) - before; n != 1 {
		t.Fatalf("exactly one FORCE resent by the two instances, got %d: %v", n, h.fake.all())
	}
}

// SC-34: a statement is not sent when the fence refuses (this process lost the leader lease).
func TestSQLOP50SC34FenceRefusesStatements(t *testing.T) {
	h := newHarness(t, "")
	h.healthyMoveSetup()
	before := len(h.fake.all())
	h.r.Fence = func(context.Context) error { return errors.New("lease held by another pod") }
	h.reconcileN("g", 4)
	if extra := h.fake.all()[before:]; len(extra) != 0 {
		t.Fatalf("nothing is sent without the lease: %v", extra)
	}
	h.mustAddress("fenced", ipB)
}

// LeaseFence: only the holder of a lease that has not expired passes.
func TestSQLOP50LeaseFence(t *testing.T) {
	h := newHarness(t, "")
	ctx := context.Background()
	now := time.Now()
	l := &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Name: "lock", Namespace: h.ns},
		Spec: coordinationv1.LeaseSpec{HolderIdentity: ptr.To("pod-a_1234"), LeaseDurationSeconds: ptr.To(int32(15)), RenewTime: &metav1.MicroTime{Time: now}}}
	if err := k8sClient.Create(ctx, l); err != nil {
		t.Fatal(err)
	}
	clock := func() time.Time { return now.Add(time.Second) }
	if err := LeaseFence(k8sClient, h.ns, "lock", "pod-a", clock)(ctx); err != nil {
		t.Fatalf("the holder passes: %v", err)
	}
	if err := LeaseFence(k8sClient, h.ns, "lock", "pod-b", clock)(ctx); err == nil {
		t.Fatalf("another pod is refused")
	}
	if err := LeaseFence(k8sClient, h.ns, "lock", "pod", clock)(ctx); err == nil {
		t.Fatalf("a hostname prefix of the holder is refused")
	}
	late := func() time.Time { return now.Add(time.Minute) }
	if err := LeaseFence(k8sClient, h.ns, "lock", "pod-a", late)(ctx); err == nil {
		t.Fatalf("an expired lease is refused")
	}
	if err := LeaseFence(k8sClient, h.ns, "missing", "pod-a", clock)(ctx); err == nil {
		t.Fatalf("a lease that cannot be read is refused")
	}
}

// SC-26: a role or epoch change seen in a member snapshot enqueues the group; a failed check does
// not count as a change.
func TestSQLOP50SC26RoleWatchEnqueuesOnRoleChange(t *testing.T) {
	h := newHarness(t, "")
	ag := h.healthyThree()
	h.cache.TTL = time.Hour
	w := &roleWatch{cache: h.cache, reader: k8sClient, out: make(chan event.GenericEvent, 8)}
	if got := w.changed(); len(got) != 0 {
		t.Fatalf("the first sight of the members is no change: %v", got)
	}
	if got := w.changed(); len(got) != 0 {
		t.Fatalf("nothing changed: %v", got)
	}
	// a person runs FORCE_FAILOVER on a: a's next snapshot shows PRIMARY under a new epoch
	h.person(ipA, ForceFailoverSQL(ag))
	h.cache.Invalidate(ipA)
	if _, err := h.cache.Snapshot(context.Background(), instanceset.Target{Host: ipA}); err != nil {
		t.Fatal(err)
	}
	got := w.changed()
	if !slices.Equal(got, []string{ag}) {
		t.Fatalf("the change of a's role is seen: %v", got)
	}
	w.out = make(chan event.GenericEvent, 1024) // groups of other tests share the AG name: enqueued too, harmless
	w.enqueue(context.Background(), got)
	found := false
	for len(w.out) > 0 {
		e := <-w.out
		found = found || (e.Object.GetName() == "g" && e.Object.GetNamespace() == h.ns)
	}
	if !found {
		t.Fatalf("the group is enqueued")
	}
	// a failed check is not a change
	h.down(ipB, true)
	h.cache.Invalidate(ipB)
	_, _ = h.cache.Snapshot(context.Background(), instanceset.Target{Host: ipB})
	if got := w.changed(); len(got) != 0 {
		t.Fatalf("a failed check is no role change: %v", got)
	}
}

// SC-58: a returned stale primary whose SET ROLE keeps failing with 41104. Once the retries are
// used up, SET ROLE is tried at most once per 10 minutes, and the Blocked text names both
// sequence numbers.
func TestSQLOP50SC58Bounded41104Retries(t *testing.T) {
	h := newHarness(t, "")
	h.tick = 3 * time.Second
	h.r.AllowAutomaticResync = true
	ag := h.healthyThree()
	h.setPlannedMoves()
	oldSeq := h.fake.byHost[ipB].ags[ag].seq
	h.annotate(AnnotationMovePrimaryTo, "c")
	h.reconcileN("g", 30)
	if g := h.group("g"); g.Status.Primary != "c" {
		t.Fatalf("setup: moved to c: %+v", g.Status)
	}
	h.fake.mu.Lock()
	b := h.fake.byHost[ipB].ags[ag]
	b.role, b.seq = rolePRIMARY, oldSeq // b returns, still PRIMARY under the old epoch, nothing beyond the fork
	h.fake.mu.Unlock()
	h.reconcileN("g", 3)
	if tr := h.group("g").Status.Transition; tr == nil || tr.Kind != KindDemoteStale {
		t.Fatalf("setup: the stale primary is being demoted: %+v", tr)
	}
	h.fake.mu.Lock()
	h.fake.setRoleRefusedUntil[ipB] = h.now.Add(10 * time.Hour) // 41104 for hours
	h.fake.mu.Unlock()
	h.reconcileN("g", 40) // 2 minutes: the retries are used up
	if g := h.group("g"); !blocked(g, "StaleDemotionStalled") {
		t.Fatalf("setup: Blocked StaleDemotionStalled: %+v", cond(g, CondBlocked))
	}
	start := countKind(h.fake.all(), ipB, kSetRole)
	h.tick = 10 * time.Second
	h.reconcileN("g", 60) // 10 minutes
	if n := countKind(h.fake.all(), ipB, kSetRole) - start; n > 1 {
		t.Fatalf("SET ROLE at most once per 10 minutes after the stall, got %d", n)
	}
	g := h.group("g")
	if c := cond(g, CondBlocked); !blocked(g, "StaleDemotionStalled") || !strings.Contains(c.Message, "sequence_number") {
		t.Fatalf("Blocked StaleDemotionStalled naming both sequence numbers: %+v", c)
	}
}

// Prod 2026-12-18: with the operator scaled to 0, a person moved the primary of c-led groups to
// b by hand (c's copy set ASYNCHRONOUS_COMMIT, OFFLINE on c, LSN check, FORCE on b, SET ROLE
// SECONDARY on a and c, RESUME) and patched status and slice to b. The operator comes back: it
// adopts that state, sends no statement, keeps b's address in every write and leaves c
// asynchronous.
func TestSQLOP50AdoptManualMoveOfDecember18(t *testing.T) {
	for _, resync := range []bool{false, true} {
		name := "resync-off"
		if resync {
			name = "resync-on"
		}
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, "")
			h.fake.addDB(ipC, stateONLINE)
			h.newGroup("g", "c", nil)
			h.reconcileN("g", 8)
			g := h.group("g")
			if g.Status.Primary != "c" || g.Status.Phase != PhaseHealthy {
				t.Fatalf("setup: %s %s", g.Status.Primary, g.Status.Phase)
			}
			ag := AGName(g)
			srvC := instanceset.PodName(h.set, "c")
			// the operator is at 0 replicas from here on; a person acts
			h.fake.setAsync(srvC, true)
			h.person(ipC, OfflineSQL(ag))
			h.person(ipB, ForceFailoverSQL(ag))
			h.advance(20 * time.Second)
			h.person(ipA, SetRoleSecondarySQL(ag))
			h.person(ipC, SetRoleSecondarySQL(ag))
			h.advance(10 * time.Second)
			h.person(ipA, ResumeSQL(db))
			h.person(ipC, ResumeSQL(db))
			h.advance(10 * time.Second)
			// status and slice patched to b by hand
			g = h.group("g")
			g.Status.Primary, g.Status.PrimaryPod, g.Status.EndpointTarget = "b", instanceset.PodName(h.set, "b"), ipB
			if err := k8sClient.Status().Update(context.Background(), g); err != nil {
				t.Fatal(err)
			}
			es := h.slice("g")
			es.Endpoints[0].Addresses = []string{ipB}
			es.Endpoints[0].TargetRef.Name = instanceset.PodName(h.set, "b")
			if err := k8sClient.Update(context.Background(), es); err != nil {
				t.Fatal(err)
			}
			before := len(h.fake.all())
			h.restart()
			h.r.AllowAutomaticResync = resync
			w := &sliceWrites{}
			h.r.Client = w.client()
			h.tick = 5 * time.Second
			h.reconcileN("g", 12)
			for _, l := range h.fake.all()[before:] {
				for _, k := range []string{kForce, kOffline, kFailover, kSetRole, kModify, kRemove, kAdd, kDropCopy, kDropGrp, "REQUIRED"} {
					if strings.HasSuffix(l, ": "+k) {
						t.Fatalf("the operator sends no %s when it adopts the manual move: %v", k, h.fake.all()[before:])
					}
				}
			}
			w.mu.Lock()
			for _, a := range w.writes {
				if !slices.Equal(a, []string{ipB}) {
					t.Fatalf("the slice is only ever written with b's address: %v", w.writes)
				}
			}
			w.mu.Unlock()
			h.mustAddress("adopted", ipB)
			g = h.group("g")
			if g.Status.Primary != "b" || g.Status.Transition != nil {
				t.Fatalf("b stays the recorded primary, nothing started: %+v", g.Status)
			}
			if c := cond(g, CondBlocked); c != nil && c.Status == metav1.ConditionTrue {
				t.Fatalf("not Blocked: %+v", c)
			}
			if !h.fake.async[srvC] {
				t.Fatalf("c stays asynchronous")
			}
		})
	}
}

var _ = types.NamespacedName{}
var _ = discoveryv1.EndpointSlice{}
var _ sqlv1alpha1.GroupTransition
