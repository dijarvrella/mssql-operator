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
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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
	h.fake.joinErrJoined[ipToServer(h, ipA)] = 1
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
	h.fake.joinErrNotJoined[ipToServer(h, ipA)] = 2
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
	h.fake.joinErrNotJoined[ipToServer(h, ipA)] = -1
	h.newGroup("g", "b", nil)
	var first string
	for range 60 {
		h.reconcile("g")
		if c := cond(h.group("g"), CondBlocked); c != nil && c.Status == metav1.ConditionTrue {
			first = c.Reason + ": " + c.Message
			break
		}
	}
	if !strings.HasPrefix(first, "JoinFailed") || !strings.Contains(first, "failed 4 times") || !strings.Contains(first, "41180") ||
		!strings.Contains(first, "own view") || !strings.Contains(first, "the primary") {
		t.Fatalf("JoinFailed after the bound with the last error and both views: %q", first)
	}
	if n := countOf(h.fake.kinds(ipA), kJoin); n != maxJoinAttempts {
		t.Fatalf("%d JOINs before Blocked: %d", maxJoinAttempts, n)
	}
}

// Unit: the backoff grows and is bounded.
func TestJoinBackoff(t *testing.T) {
	if joinBackoff(1) != 5*time.Second || joinBackoff(2) != 15*time.Second || joinBackoff(3) != 45*time.Second || joinBackoff(9) != 45*time.Second {
		t.Fatalf("backoff: %s %s %s %s", joinBackoff(1), joinBackoff(2), joinBackoff(3), joinBackoff(9))
	}
}

func ipToServer(h *harness, ip string) string { return h.fake.byHost[ip].server }
