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

// Regression tests for round 2 of the PR #13 review (N1-N4). The first three are adapted from the
// reviewer's reproductions.

import (
	"context"
	"slices"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

const (
	saysNobody   = "Nobody is primary"
	saysMayStill = "may still be PRIMARY"
	saysFirst    = "BEFORE any FORCE_FAILOVER_ALLOW_DATA_LOSS"
)

func blockedMsg(t *testing.T, h *harness, reason string) string {
	t.Helper()
	g := h.group("g")
	if !blocked(g, reason) {
		t.Fatalf("Blocked %s expected: %+v", reason, cond(g, CondBlocked))
	}
	return cond(g, CondBlocked).Message
}

// N1: the primary's pod is rescheduled to a new IP and does not answer yet: the old IP is withdrawn.
func TestRev2StalePodIPKeptAfterReschedule(t *testing.T) {
	h := newHarness(t, "")
	h.fake.addDB(ipB, stateONLINE)
	h.newGroup("g", "b", nil)
	h.reconcileN("g", 8)
	h.setMember("b", func(ms *sqlv1alpha1.MemberStatus) { ms.PodIP = "10.2.0.99" }) // new pod, not answering yet
	h.reconcileN("g", 2)
	if a := addresses(h.slice("g")); len(a) != 0 {
		t.Fatalf("the old pod IP must be withdrawn: %v", a)
	}
	c := cond(h.group("g"), CondPrimaryUnobserved)
	if c == nil || c.Status != metav1.ConditionTrue || c.Reason != "PodIPChanged" || !strings.Contains(c.Message, "10.2.0.99") {
		t.Fatalf("PrimaryUnobserved/PodIPChanged expected: %+v", c)
	}
	// The new pod answers as PRIMARY: the new IP is published.
	h.fake.mu.Lock()
	h.fake.byHost["10.2.0.99"] = h.fake.byHost[ipB]
	h.fake.mu.Unlock()
	h.reconcileN("g", 2)
	if a := addresses(h.slice("g")); !slices.Equal(a, []string{"10.2.0.99"}) {
		t.Fatalf("the new IP is published once b answers as PRIMARY: %v", a)
	}
}

// N1: no pod (no IP) for the recorded primary withdraws the address too.
func TestRev2NoPodIPWithdraws(t *testing.T) {
	h := newHarness(t, "")
	h.fake.addDB(ipB, stateONLINE)
	h.newGroup("g", "b", nil)
	h.reconcileN("g", 8)
	h.setMember("b", func(ms *sqlv1alpha1.MemberStatus) { ms.PodIP = "" })
	h.reconcile("g")
	if a := addresses(h.slice("g")); len(a) != 0 {
		t.Fatalf("no pod: address withdrawn, got %v", a)
	}
}

// N2: one failed CREATE does not wedge the group; it is retried and the name is recorded only
// once the group is observed.
func TestRev2CreateFailureWedges(t *testing.T) {
	h := newHarness(t, "")
	h.fake.addDB(ipB, stateONLINE)
	h.newGroup("g", "b", nil)
	h.fake.failOn = "CREATE AVAILABILITY GROUP"
	h.reconcileN("g", 2)
	g := h.group("g")
	if g.Status.AvailabilityGroupName != "" || !blocked(g, "CreateFailed") || !strings.Contains(cond(g, CondBlocked).Message, "injected failure") {
		t.Fatalf("CreateFailed with the SQL error and nothing recorded expected: %q %+v", g.Status.AvailabilityGroupName, cond(g, CondBlocked))
	}
	h.fake.failOn = ""
	h.reconcileN("g", 8)
	g = h.group("g")
	if blocked(g, "GroupMissing") || g.Status.AvailabilityGroupName == "" || g.Status.Phase != PhaseHealthy {
		t.Fatalf("retried and healthy expected: phase %s name %q %+v", g.Status.Phase, g.Status.AvailabilityGroupName, cond(g, CondBlocked))
	}
}

// N2: GroupMissing stays for the real case: observed once, gone later.
func TestRev2GroupMissingAfterItExisted(t *testing.T) {
	h := newHarness(t, "")
	h.fake.addDB(ipB, stateONLINE)
	h.newGroup("g", "b", nil)
	h.reconcileN("g", 8)
	ag := AGName(h.group("g"))
	h.fake.mu.Lock()
	for _, m := range h.fake.byHost {
		delete(m.ags, ag)
	}
	h.fake.mu.Unlock()
	h.reconcileN("g", 2)
	if !blocked(h.group("g"), "GroupMissing") {
		t.Fatalf("GroupMissing expected: %+v", cond(h.group("g"), CondBlocked))
	}
	if slices.Contains(h.fake.kinds(ipB)[1:], "CREATE") {
		t.Fatalf("never re-created")
	}
}

// N3 (reviewer): OFFLINE never took effect and b became unreachable: the text must not tell a
// person to promote another copy before b is confirmed not PRIMARY or stopped.
func TestRev2ManualStepWhenOldUnobserved(t *testing.T) {
	h := newHarness(t, "")
	h.healthyMoveSetup()
	h.fake.failOn = " OFFLINE;"
	h.reconcileN("g", 2)
	h.fake.failOn = ""
	h.down(ipB, true)
	h.now = h.now.Add(10 * offlineTimeout)
	h.reconcileN("g", 3)
	msg := blockedMsg(t, h, "OldPrimaryUnobserved")
	if strings.Contains(msg, saysNobody) || !strings.Contains(msg, "b cannot be read") || !strings.Contains(msg, saysMayStill) || !strings.Contains(msg, saysFirst) {
		t.Fatalf("wording must name b as possibly PRIMARY and require confirming/stopping it first: %s", msg)
	}
	if strings.Index(msg, saysFirst) > strings.Index(msg, "FORCE_FAILOVER_ALLOW_DATA_LOSS;") {
		t.Fatalf("the confirm/stop step must come before the promotion statement: %s", msg)
	}
}

// N3: NoPrimary with every member observed says "Nobody is primary" and names the most advanced copy.
func TestRev2NoPrimaryAllObservedWording(t *testing.T) {
	h := newHarness(t, "")
	h.fake.addDB(ipB, stateONLINE)
	h.newGroup("g", "b", nil)
	h.reconcileN("g", 8)
	ag := AGName(h.group("g"))
	h.fake.mu.Lock()
	h.fake.byHost[ipB].ags[ag].role = roleRESOLVING
	h.fake.byHost[ipA].ags[ag].lsn += 3 // a is the most advanced readable copy
	h.fake.mu.Unlock()
	h.reconcileN("g", 2)
	msg := blockedMsg(t, h, "NoPrimary")
	if !strings.Contains(msg, saysNobody) || strings.Contains(msg, saysMayStill) || !strings.Contains(msg, "on a (the highest") {
		t.Fatalf("all observed: 'Nobody is primary' and target a expected: %s", msg)
	}
}

// N3: NoPrimary with one member unobserved never says "Nobody is primary".
func TestRev2NoPrimaryOneUnobservedWording(t *testing.T) {
	h := newHarness(t, "")
	h.fake.addDB(ipB, stateONLINE)
	h.newGroup("g", "b", nil)
	h.reconcileN("g", 8)
	ag := AGName(h.group("g"))
	h.fake.mu.Lock()
	h.fake.byHost[ipB].ags[ag].role = roleRESOLVING
	h.fake.mu.Unlock()
	h.down(ipC, true)
	h.reconcileN("g", 2)
	msg := blockedMsg(t, h, "NoPrimary")
	if strings.Contains(msg, saysNobody) || !strings.Contains(msg, "c cannot be read") || !strings.Contains(msg, saysFirst) || !strings.Contains(msg, "not read: c") {
		t.Fatalf("c unobserved must be named first: %s", msg)
	}
}

// N3: TargetBehind (candidate a ahead of target c, all observed): the text names a, never c.
func TestRev2TargetBehindWording(t *testing.T) {
	h := newHarness(t, "")
	h.r.StepsPerReconcile = 1 // observe each step of the move
	h.healthyMoveSetup()
	h.reconcileN("g", 2) // OFFLINE
	ag := AGName(h.group("g"))
	h.fake.mu.Lock()
	h.fake.byHost[ipA].ags[ag].lsn += 7
	h.fake.mu.Unlock()
	h.now = h.now.Add(2 * offlineTimeout)
	h.reconcileN("g", 2)
	msg := blockedMsg(t, h, "TargetBehind")
	if !strings.Contains(msg, saysNobody) || !strings.Contains(msg, "on a (the highest") || strings.Contains(msg, "on c (") {
		t.Fatalf("the named target must be a (ahead), never c (behind): %s", msg)
	}
	if slices.Contains(h.fake.kinds(ipC), kForce) {
		t.Fatalf("no promotion")
	}
}

// N3: PlannedMoveStalled names the target only when it is not behind a readable copy; with a
// member unobserved the confirm-first wording applies.
func TestRev2StalledWording(t *testing.T) {
	h := newHarness(t, "")
	h.healthyMoveSetup()
	h.fake.failOn = "FORCE_FAILOVER"
	h.reconcileN("g", 4)
	h.now = h.now.Add(2 * offlineTimeout)
	h.reconcileN("g", 2)
	msg := blockedMsg(t, h, "PlannedMoveStalled")
	if !strings.Contains(msg, saysNobody) || !strings.Contains(msg, "on c (the highest") {
		t.Fatalf("all observed, c not behind: c named: %s", msg)
	}
	h.down(ipA, true)
	h.reconcileN("g", 2)
	msg = blockedMsg(t, h, "PlannedMoveStalled")
	if strings.Contains(msg, saysNobody) || !strings.Contains(msg, "a cannot be read") || !strings.Contains(msg, saysFirst) {
		t.Fatalf("a unobserved: confirm-first wording expected: %s", msg)
	}
}

// N4: the old primary's own values are evidence only; NULL from it does not block the promotion.
func TestRev2OldPrimaryNullLSNDoesNotStrand(t *testing.T) {
	h := newHarness(t, "")
	h.tick = 3e9              // 3 s: the ladder's rungs time out in real time
	h.r.StepsPerReconcile = 1 // observe each step of the move
	h.healthyMoveSetup()
	h.reconcileN("g", 2) // OFFLINE: b RESOLVING
	ag := AGName(h.group("g"))
	h.fake.mu.Lock()
	h.fake.byHost[ipB].ags[ag].lsn = 0 // reported as a value the decision must not rest on
	h.fake.mu.Unlock()
	h.fake.nullLocalLSN = map[string]bool{instanceset.PodName(h.set, "b"): true}
	h.reconcile("g") // Promote recorded with the evidence
	if tr := h.group("g").Status.Transition; tr == nil || !strings.Contains(tr.Evidence, "end_of_log_lsn=NULL") {
		t.Fatalf("the old primary's NULL is recorded as evidence: %+v", tr)
	}
	h.reconcileN("g", 8)
	g := h.group("g")
	if g.Status.Primary != "c" || g.Status.Transition != nil {
		t.Fatalf("NULL from the old primary must not strand the move: %+v %+v", g.Status, cond(g, CondBlocked))
	}
}

// N4: a target with a lower last_hardened_lsn than the old primary's (documented as a minimum on a
// synchronous-commit primary) is still promoted when it is not behind any other secondary.
func TestRev2OldPrimaryLSNIsEvidenceOnly(t *testing.T) {
	h := newHarness(t, "")
	h.healthyMoveSetup()
	h.reconcileN("g", 2)
	ag := AGName(h.group("g"))
	h.fake.mu.Lock()
	h.fake.byHost[ipB].ags[ag].lsn += 100
	h.fake.mu.Unlock()
	h.reconcileN("g", 8)
	if g := h.group("g"); g.Status.Primary != "c" {
		t.Fatalf("the old primary's value is not part of the decision: %+v %+v", g.Status.Transition, cond(g, CondBlocked))
	}
}

var _ = context.Background
