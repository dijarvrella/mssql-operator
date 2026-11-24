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
