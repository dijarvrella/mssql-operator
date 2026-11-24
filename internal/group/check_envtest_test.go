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
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// SQLOP-21: on dev a CPU-throttled primary failed one member check now and then (9.8, 8.1, 6.6 s)
// between successes, and each failure flipped the group to PrimaryUnobserved / Protected=False for
// a pass although every copy stayed SYNCHRONIZED. With the grace, a pass in which a member that
// answered before fails its check holds: nothing is decided, no condition changes. Only checks that
// have failed for the whole grace report the primary unobserved; one success clears it.
func TestMemberCheckGraceHoldsTheGroup(t *testing.T) {
	h := newHarness(t, "")
	h.healthyThree()
	h.cache.Grace = 60 * time.Second
	h.cache.Now = func() time.Time { return h.now }
	for _, ip := range []string{ipA, ipB, ipC} {
		h.cache.Invalidate(ip) // the entries were stamped with the wall clock
	}
	h.tick = time.Second
	g := h.group("g")
	if c := cond(g, CondPrimaryUnobserved); c == nil || c.Status != metav1.ConditionFalse {
		t.Fatalf("setup: PrimaryUnobserved %+v", c)
	}
	protected := cond(g, CondProtected).DeepCopy()
	n := len(h.fake.all())

	h.down(ipB, true)
	for i := range 3 {
		res := h.reconcile("g")
		if res.RequeueAfter != heldRecheck {
			t.Fatalf("held pass %d: requeue %s, want %s", i+1, res.RequeueAfter, heldRecheck)
		}
		g = h.group("g")
		if c := cond(g, CondPrimaryUnobserved); c.Status != metav1.ConditionFalse {
			t.Fatalf("within the grace (pass %d): PrimaryUnobserved %+v", i+1, c)
		}
		if c := cond(g, CondProtected); c.Status != protected.Status || c.Reason != protected.Reason {
			t.Fatalf("within the grace (pass %d): Protected changed to %+v", i+1, c)
		}
		if g.Status.Phase != PhaseHealthy {
			t.Fatalf("within the grace (pass %d): phase %s", i+1, g.Status.Phase)
		}
		h.now = h.now.Add(20 * time.Second)
	}
	if len(h.fake.all()) != n {
		t.Fatalf("statements sent while held: %v", h.fake.all()[n:])
	}
	// The checks have now failed for more than 60 s: reported, as before the grace existed.
	h.reconcile("g")
	if c := cond(h.group("g"), CondPrimaryUnobserved); c == nil || c.Status != metav1.ConditionTrue {
		t.Fatalf("after the grace: PrimaryUnobserved %+v", c)
	}
	h.down(ipB, false)
	h.reconcile("g")
	if c := cond(h.group("g"), CondPrimaryUnobserved); c.Status != metav1.ConditionFalse {
		t.Fatalf("cleared when b answers: %+v", c)
	}
}

// graceHarness: a healthy three-member group (primary b) with the member check grace on and the
// cache on the harness clock.
func graceHarness(t *testing.T) (*harness, string) {
	h := newHarness(t, "")
	ag := h.healthyThree()
	h.cache.Grace = 60 * time.Second
	h.cache.Now = func() time.Time { return h.now }
	for _, ip := range []string{ipA, ipB, ipC} {
		h.cache.Invalidate(ip)
	}
	h.tick = time.Second
	h.reconcile("g") // a success of every member on the harness clock
	if a := addresses(h.slice("g")); len(a) != 1 || a[0] != ipB {
		t.Fatalf("setup: address %v", a)
	}
	return h, ag
}

// Review of #51 (major): a held member never delays what the members that answered already show.
// Two of them claim PRIMARY while the third is slow: the address is emptied in that pass.
func TestMemberCheckGraceNeverHoldsTwoPrimaries(t *testing.T) {
	h, ag := graceHarness(t)
	h.down(ipC, true) // c is slow: held
	h.fake.mu.Lock()
	h.fake.byHost[ipA].ags[ag].role = rolePRIMARY // a and b claim PRIMARY
	h.fake.mu.Unlock()
	h.reconcile("g")
	g := h.group("g")
	if c := cond(g, CondBlocked); c == nil || c.Reason != reasonTwoPrimaries {
		t.Fatalf("TwoPrimaries expected: %+v", c)
	}
	if a := addresses(h.slice("g")); len(a) != 0 {
		t.Fatalf("the address must be emptied at once: %v", a)
	}
}

// Review of #51 (major): the recorded primary b answers SECONDARY and a answers PRIMARY while c is
// slow: the primary change is handled in that pass (the old address is not kept for the grace).
func TestMemberCheckGraceNeverHoldsAPrimaryChange(t *testing.T) {
	h, ag := graceHarness(t)
	h.down(ipC, true)
	h.fake.mu.Lock()
	h.fake.byHost[ipB].ags[ag].role = roleSECONDARY
	h.fake.byHost[ipA].ags[ag].role = rolePRIMARY
	h.fake.mu.Unlock()
	h.reconcile("g")
	// Not held: the change is handled in this pass (a accepted, or the claim refused), and the
	// old primary's address is not kept.
	if g := h.group("g"); g.Status.Primary == "b" && !blocked(g, "PrimaryClaimedElsewhere") {
		t.Fatalf("the primary change was not handled in this pass: primary %s, Blocked %+v", g.Status.Primary, cond(g, CondBlocked))
	}
	if a := addresses(h.slice("g")); len(a) == 1 && a[0] == ipB {
		t.Fatalf("the old primary's address is still published: %v", a)
	}
}

// The recorded primary answers and is not PRIMARY, nobody else answers PRIMARY, a third member is
// slow: positive evidence, the address is withdrawn in that pass.
func TestMemberCheckGraceNeverHoldsARecordedPrimaryThatStepped(t *testing.T) {
	h, ag := graceHarness(t)
	h.down(ipC, true)
	h.fake.mu.Lock()
	h.fake.byHost[ipB].ags[ag].role = roleRESOLVING
	h.fake.mu.Unlock()
	h.reconcile("g")
	if a := addresses(h.slice("g")); len(a) != 0 {
		t.Fatalf("the address must be withdrawn: %v", a)
	}
}
