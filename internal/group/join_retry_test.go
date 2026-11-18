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

// Run 44322899497 (T01 on real SQL Server): the JOIN on b returned sql error 41180 after 8.7 s
// although b joined (its error log: RESOLVING_NORMAL -> SECONDARY_NORMAL, then seeding started),
// and the operator blocked JoinFailed on the single error. A JOIN error is not fatal by itself.

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

// sawBlocked reconciles n times and reports any Blocked condition seen.
func (h *harness) reconcileWatchBlocked(n int) []string {
	var seen []string
	for range n {
		h.reconcile("g")
		if c := cond(h.group("g"), CondBlocked); c != nil && c.Status == metav1.ConditionTrue {
			seen = append(seen, c.Reason+": "+c.Message)
		}
	}
	return seen
}

// A JOIN that takes effect and still returns 41180: the member's own view shows it joined, the
// error is an event, there is no second JOIN, the group gets Healthy and is never Blocked.
func TestJoinErrorButJoinedContinues(t *testing.T) {
	h := newHarness(t, "")
	h.fake.addDB(ipB, stateONLINE)
	h.fake.joinErrJoined[instanceset.PodName(h.set, "a")] = 1
	h.newGroup("g", "b", nil)
	if blocked := h.reconcileWatchBlocked(10); len(blocked) > 0 {
		t.Fatalf("never Blocked: %v", blocked)
	}
	g := h.group("g")
	if g.Status.Phase != PhaseHealthy || len(g.Status.JoinAttempts) != 0 {
		t.Fatalf("Healthy, no join attempts left: %s %+v", g.Status.Phase, g.Status.JoinAttempts)
	}
	if n := countOf(h.fake.kinds(ipA), kJoin); n != 1 {
		t.Fatalf("exactly one JOIN on a: %d", n)
	}
	if !strings.Contains(h.rec.all(), "JoinErrorButJoined") {
		t.Fatalf("the error is recorded as an event: %s", h.rec.all())
	}
}

// A JOIN that returns 41180 without effect is retried after the backoff (the member read again
// first) and the group gets Healthy; it is not Blocked meanwhile.
func TestJoinErrorNotJoinedIsRetried(t *testing.T) {
	h := newHarness(t, "")
	h.tick = 3 * time.Second
	h.fake.addDB(ipB, stateONLINE)
	h.fake.joinErrNotJoined[instanceset.PodName(h.set, "a")] = 2
	h.newGroup("g", "b", nil)
	if blocked := h.reconcileWatchBlocked(30); len(blocked) > 0 {
		t.Fatalf("not Blocked while retries remain: %v", blocked)
	}
	g := h.group("g")
	if g.Status.Phase != PhaseHealthy || len(g.Status.JoinAttempts) != 0 {
		t.Fatalf("Healthy after the retries: %s %+v", g.Status.Phase, g.Status.JoinAttempts)
	}
	if n := countOf(h.fake.kinds(ipA), kJoin); n != 3 {
		t.Fatalf("two failed JOINs and one that took effect: %d", n)
	}
}

// A JOIN that keeps failing without effect blocks only after the last attempt, with the last error
// and both views; the attempts are spaced by the backoff.
func TestJoinErrorBlocksAfterTheBound(t *testing.T) {
	h := newHarness(t, "")
	h.tick = 3 * time.Second
	h.fake.addDB(ipB, stateONLINE)
	h.fake.joinErrNotJoined[instanceset.PodName(h.set, "a")] = -1
	h.newGroup("g", "b", nil)
	var first string
	for range 60 {
		h.reconcile("g")
		if c := cond(h.group("g"), CondBlocked); c != nil && c.Status == metav1.ConditionTrue {
			first = c.Reason + ": " + c.Message
			break
		}
	}
	if !strings.HasPrefix(first, "JoinFailed") || !strings.Contains(first, "failed 4 time(s)") || !strings.Contains(first, "41180") ||
		!strings.Contains(first, "own view") || !strings.Contains(first, "the primary") || !strings.Contains(first, "next attempt at") {
		t.Fatalf("JoinFailed after the bound with the last error and both views: %q", first)
	}
	if n := countOf(h.fake.kinds(ipA), kJoin); n != maxJoinAttempts {
		t.Fatalf("%d JOINs before Blocked: %d", maxJoinAttempts, n)
	}
}

// Unit: the backoff grows and is capped at 10 minutes.
func TestJoinBackoff(t *testing.T) {
	want := []time.Duration{5 * time.Second, 15 * time.Second, 45 * time.Second, 90 * time.Second, 3 * time.Minute, 6 * time.Minute, 10 * time.Minute, 10 * time.Minute}
	for i, w := range want {
		if got := joinBackoff(int32(i + 1)); got != w {
			t.Fatalf("after failure %d: %s, want %s", i+1, got, w)
		}
	}
	if joinBackoff(100) != joinBackoffCap {
		t.Fatalf("capped: %s", joinBackoff(100))
	}
}

// Review of PR #37, point 3 (D2): Blocked JoinFailed after four failures, then a JOIN that
// succeeds: the Blocked condition clears AND the phase goes back to what the replicas show; the
// retries after the fourth failure are spaced by the growing interval, one generation per JOIN sent.
func TestJoinFailedThenJoinedPhaseRecovers(t *testing.T) {
	h := newHarness(t, "")
	h.tick = 10 * time.Second
	h.fake.addDB(ipB, stateONLINE)
	h.fake.joinErrNotJoined[instanceset.PodName(h.set, "a")] = 4
	h.newGroup("g", "b", nil)
	sawBlocked := false
	for range 80 {
		h.reconcile("g")
		g := h.group("g")
		if c := cond(g, CondBlocked); c != nil && c.Status == metav1.ConditionTrue && c.Reason == "JoinFailed" {
			sawBlocked = true
			if g.Status.Phase != PhaseBlocked {
				t.Fatalf("while Blocked the phase says so: %s", g.Status.Phase)
			}
		}
		if sawBlocked && g.Status.Phase == PhaseHealthy {
			break
		}
	}
	g := h.group("g")
	if !sawBlocked {
		t.Fatalf("setup: JoinFailed after four failures")
	}
	if c := cond(g, CondBlocked); g.Status.Phase != PhaseHealthy || c == nil || c.Status != metav1.ConditionFalse {
		t.Fatalf("after the join the phase follows the replicas (D2): phase %s, Blocked %+v", g.Status.Phase, c)
	}
	if n := countOf(h.fake.kinds(ipA), kJoin); n != 5 {
		t.Fatalf("four failed JOINs and the fifth that took effect: %d", n)
	}
}

// Review of PR #37, point 2: while a failed JOIN waits out its backoff the member holds no seeding
// slot and the group no seed Lease (the tenant's log backups run); the attempt that is sent takes
// the slot again.
func TestJoinBackoffHoldsNoSlotOrLease(t *testing.T) {
	h := newHarness(t, "")
	h.fake.addDB(ipB, stateONLINE)
	h.fake.joinErrNotJoined[instanceset.PodName(h.set, "a")] = 1
	h.newGroup("g", "b", func(g *sqlv1alpha1.SQLDatabaseGroup) { g.Spec.Placement.Members = []string{"a", "b"} })
	for range 8 {
		h.reconcile("g")
		if countOf(h.fake.kinds(ipA), kJoin) == 1 {
			break
		}
	}
	if countOf(h.fake.kinds(ipA), kJoin) != 1 || len(h.group("g").Status.JoinAttempts) != 1 {
		t.Fatalf("setup: one failed JOIN on a: %v %+v", h.fake.kinds(ipA), h.group("g").Status.JoinAttempts)
	}
	h.reconcile("g") // within the backoff (frozen clock)
	h.assertNoSeedHold(t)
	h.now = h.now.Add(10 * time.Second)
	h.reconcileN("g", 6)
	if countOf(h.fake.kinds(ipA), kJoin) != 2 || h.group("g").Status.Phase != PhaseHealthy {
		t.Fatalf("the retry joins: %v %s", h.fake.kinds(ipA), h.group("g").Status.Phase)
	}
}

// Review of PR #37, point 1: a member holding another group of the same name (another group_id)
// is reported as such, by name and both ids, and nothing is sent to it.
func TestForeignSameNamedGroupIsReported(t *testing.T) {
	h := newHarness(t, "")
	ag := h.healthyThree()
	h.fake.mu.Lock()
	h.fake.byHost[ipA].ags[ag].groupID = "11111111-2222-3333-4444-555555555555"
	h.fake.mu.Unlock()
	n := len(h.fake.kinds(ipA))
	h.reconcileN("g", 3)
	c := cond(h.group("g"), CondBlocked)
	if c == nil || c.Status != metav1.ConditionTrue || c.Reason != reasonForeignGroup ||
		!strings.Contains(c.Message, "11111111-2222-3333-4444-555555555555") || !strings.Contains(c.Message, "does not drop it") {
		t.Fatalf("ForeignGroupSameName with both ids: %+v", c)
	}
	if len(h.fake.kinds(ipA)) != n {
		t.Fatalf("nothing is sent to a: %v", h.fake.kinds(ipA)[n:])
	}
}

// Review of PR #37, point 1: a JOIN that created the local replica but left it RESOLVING (never
// connected) and returned an error is "joined but not connected", not plain "joined"; no second JOIN.
func TestJoinErrorResolvingIsJoinedNotConnected(t *testing.T) {
	h := newHarness(t, "")
	h.fake.addDB(ipB, stateONLINE)
	h.fake.joinErrResolving[instanceset.PodName(h.set, "a")] = 1
	h.newGroup("g", "b", nil)
	h.reconcileN("g", 6)
	if !strings.Contains(h.rec.all(), "joined but not connected") {
		t.Fatalf("the event says joined but not connected: %s", h.rec.all())
	}
	if n := countOf(h.fake.kinds(ipA), kJoin); n != 1 {
		t.Fatalf("no second JOIN on a member that is joined: %d", n)
	}
}

// Review of PR #38 (delta): a Lease API error while releasing the slot after a failed JOIN must not
// lose the failure record: the record is saved first, the next pass waits out the backoff, and
// exactly one JOIN is sent meanwhile.
func TestSlotReleaseErrorKeepsTheJoinFailure(t *testing.T) {
	h := newHarness(t, "")
	h.fake.addDB(ipB, stateONLINE)
	h.fake.joinErrNotJoined[instanceset.PodName(h.set, "a")] = 1
	// From the (failing) JOIN on a, listing Leases fails: syncSeeding in joinFailed fails. The
	// fake's onExec hook runs only for accepted statements, so its statement log is the trigger.
	var armed atomic.Bool
	armed.Store(true)
	h.r.Client = interceptor.NewClient(k8sWatchClient, interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if _, ok := list.(*coordinationv1.LeaseList); ok && armed.Load() && countOf(h.fake.kinds(ipA), kJoin) >= 1 {
				return errors.New("injected Lease API error")
			}
			return c.List(ctx, list, opts...)
		},
	})
	h.newGroup("g", "b", func(g *sqlv1alpha1.SQLDatabaseGroup) { g.Spec.Placement.Members = []string{"a", "b"} })
	var lastErr error
	for range 10 {
		_, lastErr = h.r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Name: "g", Namespace: h.ns}})
		if countOf(h.fake.kinds(ipA), kJoin) == 1 {
			break
		}
	}
	if countOf(h.fake.kinds(ipA), kJoin) != 1 || lastErr == nil || !strings.Contains(lastErr.Error(), "injected Lease API error") {
		t.Fatalf("setup: one failed JOIN, the slot release fails: joins %d, err %v", countOf(h.fake.kinds(ipA), kJoin), lastErr)
	}
	if a := h.group("g").Status.JoinAttempts; len(a) != 1 || a[0].Member != "a" || a[0].Attempts != 1 {
		t.Fatalf("the failure record is saved although the slot release failed: %+v", a)
	}
	armed.Store(false)
	h.reconcileN("g", 3) // frozen clock: within the 5 s backoff
	if n := countOf(h.fake.kinds(ipA), kJoin); n != 1 {
		t.Fatalf("the next passes wait out the backoff: %d JOINs", n)
	}
	h.assertNoSeedHold(t)
}

// Review of PR #38 (delta): a member whose JOIN errored (slot released) and took effect a moment
// later is being seeded: it gets a seeding slot again, and the seed Lease.
func TestErroredJoinThatTookEffectGetsItsSlotBack(t *testing.T) {
	h := newHarness(t, "")
	h.fake.addDB(ipB, stateONLINE)
	h.fake.joinErrNotJoined[instanceset.PodName(h.set, "a")] = 1
	h.newGroup("g", "b", func(g *sqlv1alpha1.SQLDatabaseGroup) { g.Spec.Placement.Members = []string{"a", "b"} })
	for range 10 {
		h.reconcile("g")
		if countOf(h.fake.kinds(ipA), kJoin) == 1 {
			break
		}
	}
	h.reconcile("g")
	if h.slots("a") != 0 {
		t.Fatalf("setup: the failed JOIN's slot is released")
	}
	// the JOIN takes effect a moment later (SQL Server finished it after returning the error):
	// a is joined and being seeded
	h.fake.seedDone = false
	if err := h.fake.Exec(context.Background(), instanceset.Target{Host: ipA}, JoinSQL(AGName(h.group("g")))); err != nil {
		t.Fatalf("setup: the JOIN takes effect: %v", err)
	}
	h.reconcileN("g", 2)
	if h.slots("a") != 1 {
		t.Fatalf("a being seeded gets its seeding slot back")
	}
	g := h.group("g")
	if err := k8sClient.Get(context.Background(), types.NamespacedName{Name: SeedLeaseName(g), Namespace: h.ns}, &coordinationv1.Lease{}); err != nil {
		t.Fatalf("the seed Lease is held while a is seeded: %v", err)
	}
	if n := countOf(h.fake.kinds(ipA), kJoin); n != 2 { // the injected one above and the operator's failed one
		t.Fatalf("the operator sent no second JOIN: %d", n)
	}
}

// Review of PR #38 (delta 2): a member whose seeding reads "unclear" (an open row toward it, its
// own view unreadable) holds the seed Lease for at most maxLeaseHold per stretch, creates no slot,
// is named in a condition with until when; at the limit the Lease is released with a warning event
// and not re-taken in the same stretch; a clear reading ends the stretch and a new one holds again.
func TestUnclearSeedingHoldIsBounded(t *testing.T) {
	h := newHarness(t, "")
	h.fake.addDB(ipB, stateONLINE)
	h.newGroup("g", "b", func(g *sqlv1alpha1.SQLDatabaseGroup) { g.Spec.Placement.Members = []string{"a", "b"} })
	h.reconcileN("g", 8)
	if g := h.group("g"); g.Status.Phase != PhaseHealthy {
		t.Fatalf("setup: Healthy: %s", g.Status.Phase)
	}
	h.reconcileN("g", 2)
	h.assertNoSeedHold(t)
	seedLease := func() bool {
		err := k8sClient.Get(context.Background(), types.NamespacedName{Name: SeedLeaseName(h.group("g")), Namespace: h.ns}, &coordinationv1.Lease{})
		return err == nil
	}
	h.fake.mu.Lock()
	h.fake.openRows = map[string]map[string]string{instanceset.PodName(h.set, "b"): {instanceset.PodName(h.set, "a"): "SEEDING"}}
	h.fake.mu.Unlock()
	h.down(ipA, true) // a unreadable: its own view cannot be read -> unclear
	start := h.now
	h.reconcileN("g", 2)
	g := h.group("g")
	if !seedLease() || h.slots("a") != 0 {
		t.Fatalf("unclear: the seed Lease is held, no slot is created: lease %v slots %d", seedLease(), h.slots("a"))
	}
	if c := cond(g, CondSeedingUnclear); c == nil || c.Reason != "Holding" || !strings.Contains(c.Message, "a reads unclear") ||
		!strings.Contains(c.Message, start.Add(maxLeaseHold).UTC().Format(time.RFC3339)) {
		t.Fatalf("SeedingUnclear Holding names a and until when: %+v", c)
	}
	h.now = start.Add(maxLeaseHold + time.Minute)
	h.reconcileN("g", 2)
	g = h.group("g")
	if seedLease() {
		t.Fatalf("released at the limit")
	}
	if c := cond(g, CondSeedingUnclear); c == nil || c.Reason != "HoldReleased" || !strings.Contains(c.Message, "transferred bytes") {
		t.Fatalf("SeedingUnclear HoldReleased says what to check: %+v", c)
	}
	if !strings.Contains(h.rec.all(), "SeedingUnclearReleased") {
		t.Fatalf("a warning event at the release: %s", h.rec.all())
	}
	h.now = h.now.Add(10 * time.Minute)
	h.reconcileN("g", 2)
	if seedLease() || h.slots("a") != 0 {
		t.Fatalf("nothing re-takes the Lease or a slot in the same stretch")
	}
	h.down(ipA, false) // a clear reading: joined on both views -> the stretch ends
	h.reconcileN("g", 2)
	if g = h.group("g"); len(g.Status.SeedingUnclear) != 0 {
		t.Fatalf("a clear reading ends the stretch: %+v", g.Status.SeedingUnclear)
	}
	h.down(ipA, true) // a new stretch holds again
	h.reconcileN("g", 2)
	if !seedLease() {
		t.Fatalf("a new stretch holds the seed Lease again")
	}
}
