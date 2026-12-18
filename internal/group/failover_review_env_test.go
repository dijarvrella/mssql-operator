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
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

// SQLOP-6 review of PR #72 (B1-B3, M1, M2, M5, M6): each test covers a behaviour the review found
// wrong on e07ba55 (written against the analysis of that code; not run against it).

func (h *harness) promotable() map[string]bool {
	out := map[string]bool{}
	for _, rs := range h.group("g").Status.Replicas {
		out[rs.Member] = rs.Promotable
	}
	return out
}

func (h *harness) setFake(change func(c *fakeCluster)) {
	h.fake.mu.Lock()
	defer h.fake.mu.Unlock()
	change(h.fake)
}

// B1 (a): the old primary's last word says a promotable and c not; afterwards c catches up and a
// drops while b keeps committing with c alone (REQUIRED = 1 allows it); then b dies before the
// operator reads it again. Promoting a would lose what only c holds: nothing is promoted.
func TestEnvAutomaticFailoverNonPromotableCopyAhead(t *testing.T) {
	h, ag := failoverHarness(t, true)
	srvA, srvC := instanceset.PodName(h.set, "a"), instanceset.PodName(h.set, "c")
	h.setFake(func(c *fakeCluster) { c.disconnect[srvC] = true })
	h.reconcile("g")
	if p := h.promotable(); !p["a"] || p["c"] {
		t.Fatalf("setup: promotable %v, want a only", p)
	}
	h.setFake(func(c *fakeCluster) {
		c.disconnect[srvC] = false
		c.disconnect[srvA] = true
	})
	h.fake.write(ag, 20) // acknowledged with c only
	h.setFake(func(c *fakeCluster) {
		c.byHost[ipB].down = true
		c.disconnect[srvA] = false
	})
	g := h.runFor(30, nil)
	if f := h.forces(); len(f) != 0 {
		t.Fatalf("promoted although non-promotable copy c is ahead (acknowledged writes lost): %v", f)
	}
	if c := cond(g, CondAutomaticFailover); c == nil || c.Reason != failoverNeedsPerson || !strings.Contains(c.Message, "copy c") {
		t.Fatalf("AutomaticFailover %+v", c)
	}
}

// B1 (b): the operator cannot read the primary for longer than promotableMaxAge while both
// secondaries still report CONNECTED (it may still commit); the promotable flags of before are no
// evidence when it then dies.
func TestEnvAutomaticFailoverStalePromotableFlags(t *testing.T) {
	h, _ := failoverHarness(t, true)
	h.setFake(func(c *fakeCluster) { c.opCut = map[string]bool{ipB: true} })
	h.runFor(130, nil)
	if f := h.forces(); len(f) != 0 {
		t.Fatalf("promoted while the secondaries still see the primary: %v", f)
	}
	h.setFake(func(c *fakeCluster) {
		c.opCut = nil
		c.byHost[ipB].down = true
	})
	g := h.runFor(30, nil)
	if f := h.forces(); len(f) != 0 {
		t.Fatalf("promoted on promotable flags not confirmed by the primary for over %s: %v", promotableMaxAge, f)
	}
	if c := cond(g, CondAutomaticFailover); c == nil || c.Reason != failoverNeedsPerson {
		t.Fatalf("AutomaticFailover %+v", c)
	}
}

// B1: a restarted old primary that holds log beyond the fork is not sent SET ROLE (it would
// discard that log); a person decides.
func TestEnvAutomaticFailoverNoSetRoleBeyondFork(t *testing.T) {
	h, ag := failoverHarness(t, true)
	h.setFake(func(c *fakeCluster) { c.byHost[ipB].down = true })
	h.runFor(60, func(g *sqlv1alpha1.SQLDatabaseGroup) bool { return g.Status.Primary == "a" })
	h.setFake(func(c *fakeCluster) {
		c.byHost[ipB].down = false
		c.byHost[ipB].ags[ag].role = roleRESOLVING
		c.byHost[ipB].ags[ag].lsn += 5 // hardened locally, never acknowledged
	})
	g := h.runFor(30, nil)
	if slices.Contains(h.fake.kinds(ipB), kSetRole) {
		t.Fatalf("SET ROLE sent to a member beyond the fork: %v", h.fake.kinds(ipB))
	}
	if c := cond(g, CondAutomaticFailover); c == nil || c.Reason != "MemberBeyondFork" {
		t.Fatalf("AutomaticFailover %+v", c)
	}
}

// B2: a short loss, the primary back, then a second loss: the second waits a full confirmation
// window of its own.
func TestEnvAutomaticFailoverSuspectRestartsAfterBlip(t *testing.T) {
	h, _ := failoverHarness(t, true)
	h.setFake(func(c *fakeCluster) { c.byHost[ipB].down = true })
	h.runFor(2, nil)
	if f := h.forces(); len(f) != 0 {
		t.Fatalf("promoted within the confirmation window: %v", f)
	}
	h.setFake(func(c *fakeCluster) { c.byHost[ipB].down = false })
	g := h.runFor(6, nil)
	if c := cond(g, CondFailoverSuspect); c != nil && c.Status == metav1.ConditionTrue {
		t.Fatalf("FailoverSuspect still True with the primary back: %+v", c)
	}
	h.setFake(func(c *fakeCluster) { c.byHost[ipB].down = true })
	h.runFor(3, nil)
	if f := h.forces(); len(f) != 0 {
		t.Fatalf("second loss promoted after 3 s, before its own confirmation window: %v", f)
	}
	g = h.runFor(30, func(g *sqlv1alpha1.SQLDatabaseGroup) bool { return g.Status.Primary == "a" })
	if g.Status.Primary != "a" || len(h.forces()) != 1 {
		t.Fatalf("no promotion after the window: primary %q forces %v", g.Status.Primary, h.forces())
	}
}

// B3: partition {b (primary), c} | {operator, a}, c not promotable at the last word. a reports
// DISCONNECTED, c cannot be read: b may still commit with c, so nothing triggers.
func TestEnvAutomaticFailoverNeedsBothPeersRead(t *testing.T) {
	h, ag := failoverHarness(t, true)
	srvA, srvC := instanceset.PodName(h.set, "a"), instanceset.PodName(h.set, "c")
	h.setFake(func(c *fakeCluster) { c.disconnect[srvC] = true })
	h.reconcile("g")
	h.setFake(func(c *fakeCluster) {
		c.disconnect[srvC] = false
		c.disconnect[srvA] = true
		c.opCut = map[string]bool{ipB: true, ipC: true}
	})
	h.fake.write(ag, 10) // b commits with c
	g := h.runFor(40, nil)
	if f := h.forces(); len(f) != 0 {
		t.Fatalf("promoted with member c unread (b may still commit with it): %v", f)
	}
	if c := cond(g, CondFailoverSuspect); c != nil && c.Status == metav1.ConditionTrue {
		t.Fatalf("FailoverSuspect %+v", c)
	}
	if c := cond(g, CondAutomaticFailover); c == nil || !strings.Contains(c.Message, "c cannot be read") {
		t.Fatalf("AutomaticFailover %+v", c)
	}
}

// M1: the decision is taken on a fresh read. With the production snapshot cache a primary that
// came back within the TTL still looks lost in the cache; nothing is promoted.
func TestEnvAutomaticFailoverFreshReadBeforeForce(t *testing.T) {
	h, _ := failoverHarness(t, true)
	h.cache.Now = func() time.Time { return h.now }
	h.cache.TTL = 10 * time.Second
	for _, ip := range []string{ipA, ipB, ipC} {
		h.cache.Invalidate(ip)
	}
	h.setFake(func(c *fakeCluster) { c.byHost[ipB].down = true })
	h.runFor(3, nil)
	h.setFake(func(c *fakeCluster) { c.byHost[ipB].down = false }) // back; the cache does not know yet
	g := h.runFor(12, nil)
	if f := h.forces(); len(f) != 0 {
		t.Fatalf("promoted on cached snapshots while the primary was back: %v", f)
	}
	if g.Status.Primary != "b" {
		t.Fatalf("primary %q", g.Status.Primary)
	}
}

// M5: no trigger can hold (c cannot be read) and no primary: after FailoverWaitBound the group is
// Blocked so a person is paged.
func TestEnvAutomaticFailoverEscalatesWithoutPrimary(t *testing.T) {
	h, _ := failoverHarness(t, true)
	h.setFake(func(c *fakeCluster) {
		c.byHost[ipB].down = true
		c.byHost[ipC].down = true
	})
	g := h.runFor(int(FailoverWaitBound/time.Second)+20, func(g *sqlv1alpha1.SQLDatabaseGroup) bool { return g.Status.Phase == PhaseBlocked })
	if c := cond(g, CondBlocked); g.Status.Phase != PhaseBlocked || c == nil || c.Reason != "FailoverWaitExpired" {
		t.Fatalf("phase %q Blocked %+v", g.Status.Phase, c)
	}
	if f := h.forces(); len(f) != 0 {
		t.Fatalf("promoted: %v", f)
	}
}

// M6: the operator flag alone arms no set: without spec.failover.automaticOptIn nothing is promoted.
func TestEnvAutomaticFailoverNeedsOptIn(t *testing.T) {
	h, _ := failoverHarness(t, true)
	h.updateSet(func(set *sqlv1alpha1.SQLInstanceSet) { set.Spec.Failover.AutomaticOptIn = false })
	h.setFake(func(c *fakeCluster) { c.byHost[ipB].down = true })
	g := h.runFor(30, nil)
	if f := h.forces(); len(f) != 0 {
		t.Fatalf("promoted without the per-set opt-in: %v", f)
	}
	if c := cond(g, CondAutomaticFailover); c == nil || c.Status != metav1.ConditionFalse || c.Reason != "NotOptedIn" {
		t.Fatalf("AutomaticFailover %+v", c)
	}
}

// spec.failover.automaticGroups narrows the opt-in: a group it does not list is not promoted
// (NotInAutomaticGroups); once listed, the same loss is failed over.
func TestEnvAutomaticFailoverOnlyListedGroups(t *testing.T) {
	h, _ := failoverHarness(t, true)
	h.updateSet(func(set *sqlv1alpha1.SQLInstanceSet) { set.Spec.Failover.AutomaticGroups = []string{"other"} })
	h.setFake(func(c *fakeCluster) { c.byHost[ipB].down = true })
	g := h.runFor(30, nil)
	if f := h.forces(); len(f) != 0 {
		t.Fatalf("promoted a group automaticGroups does not list: %v", f)
	}
	if c := cond(g, CondAutomaticFailover); c == nil || c.Status != metav1.ConditionFalse || c.Reason != "NotInAutomaticGroups" {
		t.Fatalf("AutomaticFailover %+v", c)
	}
	h.updateSet(func(set *sqlv1alpha1.SQLInstanceSet) { set.Spec.Failover.AutomaticGroups = []string{"other", "g"} })
	g = h.runFor(60, func(g *sqlv1alpha1.SQLDatabaseGroup) bool { return g.Status.Primary != "b" && g.Status.Primary != "" })
	if g.Status.Primary == "b" || len(h.forces()) != 1 {
		t.Fatalf("listed group not failed over: primary %q forces %v", g.Status.Primary, h.forces())
	}
}

// Follow-up: a decision recorded but no FORCE sent (process stop between them) ends at the next
// pass and is re-planned; exactly one FORCE in the end.
func TestEnvAutomaticFailoverDecidedNotSentIsReplanned(t *testing.T) {
	h, _ := failoverHarness(t, true)
	crashed := false
	h.r.crashAt = func(p string) bool {
		if p == "failover:decided" && !crashed {
			crashed = true
			return true
		}
		return false
	}
	h.setFake(func(c *fakeCluster) { c.byHost[ipB].down = true })
	g := h.runFor(10, func(g *sqlv1alpha1.SQLDatabaseGroup) bool { return crashed })
	if !crashed || g.Status.Transition == nil || g.Status.Transition.Step != StepFailoverDecided {
		t.Fatalf("setup: crashed %v transition %+v", crashed, g.Status.Transition)
	}
	if f := h.forces(); len(f) != 0 {
		t.Fatalf("FORCE before the crash point: %v", f)
	}
	h.reconcile("g")
	g = h.group("g")
	if c := cond(g, CondMove); g.Status.Transition != nil || c == nil || c.Reason != "FailoverAborted" {
		t.Fatalf("not ended: transition %+v Move %+v", g.Status.Transition, c)
	}
	g = h.runFor(60, func(g *sqlv1alpha1.SQLDatabaseGroup) bool { return g.Status.Primary == "a" })
	if g.Status.Primary != "a" || !slices.Equal(h.forces(), []string{ipA + ":" + kForce}) {
		t.Fatalf("primary %q forces %v", g.Status.Primary, h.forces())
	}
}

// M2: a member whose node is not Ready is not dialled while automatic failover is active.
func TestEnvAutomaticFailoverSkipsNotReadyNode(t *testing.T) {
	h, _ := failoverHarness(t, true)
	ctx := context.Background()
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("node-b-%s", h.ns)}}
	if err := k8sClient.Create(ctx, node); err != nil {
		t.Fatal(err)
	}
	node.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionUnknown, Reason: "NodeStatusUnknown"}}
	if err := k8sClient.Status().Update(ctx, node); err != nil {
		t.Fatal(err)
	}
	set := &sqlv1alpha1.SQLInstanceSet{}
	if err := k8sClient.Get(ctx, types.NamespacedName{Name: "tier1", Namespace: h.ns}, set); err != nil {
		t.Fatal(err)
	}
	for i := range set.Status.Members {
		if set.Status.Members[i].Name == "b" {
			set.Status.Members[i].Node = node.Name
		}
	}
	if err := k8sClient.Status().Update(ctx, set); err != nil {
		t.Fatal(err)
	}
	h.fake.mu.Lock()
	before := h.fake.snapsByHost[ipB]
	h.fake.mu.Unlock()
	h.runFor(5, nil)
	h.fake.mu.Lock()
	after := h.fake.snapsByHost[ipB]
	h.fake.mu.Unlock()
	if after != before {
		t.Fatalf("member b on a NotReady node was dialled %d times", after-before)
	}
	if f := h.forces(); len(f) != 0 {
		t.Fatalf("promoted although a and c still see b: %v", f)
	}
}

// M2: the failover budget per target member.
func TestFailoverBudgetPerMember(t *testing.T) {
	now := time.Date(2026, 12, 4, 0, 0, 0, 0, time.UTC)
	r := &Reconciler{FailoverBudgetPerMember: 2, Now: func() time.Time { return now }}
	set := &sqlv1alpha1.SQLInstanceSet{ObjectMeta: metav1.ObjectMeta{Name: "s", Namespace: "ns"}}
	st := func(name string) *state {
		return &state{g: &sqlv1alpha1.SQLDatabaseGroup{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns"}}, set: set}
	}
	g1, g2, g3 := st("g1"), st("g2"), st("g3")
	if !r.takeBudget(g1, "a") || !r.takeBudget(g2, "a") {
		t.Fatal("first two slots refused")
	}
	if r.takeBudget(g3, "a") {
		t.Fatal("third failover onto a allowed with a budget of 2")
	}
	if !r.takeBudget(g3, "c") {
		t.Fatal("the budget is per target member")
	}
	if !r.takeBudget(g1, "a") {
		t.Fatal("a group keeps its own slot")
	}
	r.releaseBudget(g1, "a")
	if !r.takeBudget(g3, "a") {
		t.Fatal("released slot not reused")
	}
	now = now.Add(failoverBudgetHold + time.Second)
	if !r.takeBudget(g1, "a") {
		t.Fatal("expired slots not freed")
	}
}

// SQLOP-33 runs four group workers at once: many groups whose primary is on one lost member decide
// their failovers concurrently, onto the same target. The per-member budget holds under that race:
// exactly the budget's number of distinct groups get a slot.
func TestFailoverBudgetConcurrentGroups(t *testing.T) {
	now := time.Date(2026, 12, 5, 0, 0, 0, 0, time.UTC)
	r := &Reconciler{FailoverBudgetPerMember: 4, Now: func() time.Time { return now }}
	set := &sqlv1alpha1.SQLInstanceSet{ObjectMeta: metav1.ObjectMeta{Name: "s", Namespace: "ns"}}
	var got atomic.Int32
	var wg sync.WaitGroup
	for i := range 30 {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			st := &state{g: &sqlv1alpha1.SQLDatabaseGroup{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("g%d", i), Namespace: "ns"}}, set: set}
			r.suspectSince(st, TriggerPrimaryLost)
			r.noPrimarySince(st)
			if r.takeBudget(st, "a") {
				got.Add(1)
			}
			r.clearFailoverSuspect(st)
		}(i)
	}
	wg.Wait()
	if n := got.Load(); n != 4 {
		t.Fatalf("%d of 30 concurrent failovers onto a got a slot, want 4", n)
	}
}

// Real-SQL run 47420360340 (case F): the remaining replicas' resynchronization after each failover
// counted as remedy cycles, so the fourth failover within the hour found them "flapping" and the
// new primary never got a SYNCHRONIZED secondary (writes refused). A move's own resynchronization
// is not a flap.
func TestEnvAutomaticFailoverResyncIsNotAFlap(t *testing.T) {
	h, ag := failoverHarness(t, true)
	ctx := context.Background()
	g := h.group("g")
	g.Status.ResyncCycles = []sqlv1alpha1.ReplicaCycles{{Member: "b", Starts: []metav1.Time{
		metav1.NewTime(h.now.Add(-30 * time.Minute)), metav1.NewTime(h.now.Add(-20 * time.Minute)), metav1.NewTime(h.now.Add(-10 * time.Minute)),
	}}}
	if err := k8sClient.Status().Update(ctx, g); err != nil {
		t.Fatal(err)
	}
	h.setFake(func(c *fakeCluster) { c.byHost[ipB].down = true })
	g = h.runFor(60, func(g *sqlv1alpha1.SQLDatabaseGroup) bool { return g.Status.Primary == "a" })
	if g.Status.Primary != "a" {
		t.Fatalf("not failed over: %+v", g.Status.Conditions)
	}
	h.setFake(func(c *fakeCluster) {
		c.byHost[ipB].down = false
		c.byHost[ipB].ags[ag].role = roleRESOLVING
	})
	flapped := false
	g = h.runFor(200, func(g *sqlv1alpha1.SQLDatabaseGroup) bool {
		if c := cond(g, CondResyncFlapping); c != nil && c.Status == metav1.ConditionTrue {
			flapped = true
		}
		return g.Status.Transition == nil && g.Status.Phase == PhaseHealthy
	})
	if flapped {
		t.Fatalf("the failover's resynchronization of b counted as flapping: %+v", cond(g, CondResyncFlapping))
	}
	if g.Status.Transition != nil || g.Status.Phase != PhaseHealthy {
		t.Fatalf("not converged: phase %q transition %+v conditions %+v", g.Status.Phase, g.Status.Transition, g.Status.Conditions)
	}
}
