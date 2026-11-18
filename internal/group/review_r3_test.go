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

// PR #27 round-3 findings (SQLOP-6 resync follow-up). The first tests are plain unit tests; the
// rest use envtest.

import (
	"context"
	"net"
	"slices"
	"strings"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

// Item 2 (round 3) and point 3 (follow-up 2): msg 4326 by position only for a member whose primary
// history is known and that never was primary, or is at or below its OWN recorded fork.
func TestAccept4326ByPosition(t *testing.T) {
	for _, c := range []struct {
		name              string
		pos, last         string
		known, wasPrimary bool
		fork              string
		want              bool
	}{
		{"never primary, file before the copy", "1000", "900", true, false, "", true},
		{"never primary, file at the copy", "1000", "1000", true, false, "", true},
		{"never primary, file beyond the copy", "1000", "1100", true, false, "", false},
		{"old primary, file below its fork", "1100", "900", true, true, "1000", true},
		{"old primary, file at its fork", "1100", "1000", true, true, "1000", true},
		{"old primary, file beyond its fork (same range on another fork)", "1100", "1050", true, true, "1000", false},
		{"former primary, fork unknown (a manual failover)", "1100", "900", true, true, "", false},
		{"history unknown (a group from before this version)", "1100", "900", false, false, "", false},
		{"position unknown", "", "900", true, false, "", false},
	} {
		if got, _ := accept4326ByPosition(c.pos, c.last, c.known, c.wasPrimary, c.fork); got != c.want {
			t.Errorf("%s: %v, want %v", c.name, got, c.want)
		}
	}
}

// Point 3: the primary history per member: a planned move records the old primary's own fork; a
// change the operator did not make (a manual failover) records the previous primary with fork
// unknown; a later promotion does not overwrite an earlier member's fork.
func TestPrimaryHistoryPerMember(t *testing.T) {
	st := unitState(t) // b is the primary
	st.g.Status.PrimaryHistoryKnown = true
	st.g.Status.Primary = "b"
	st.historyStart("b")
	// a planned move b -> c at fork 1000
	st.historyEnd("b", "1000")
	st.historyStart("c")
	// a person fails over c -> a by hand: observed only
	for _, m := range []string{"a", "b", "c"} {
		st.snaps[m].Groups[st.ag].LocalRole = roleSECONDARY
	}
	st.snaps["a"].Groups[st.ag].LocalRole = rolePRIMARY
	st.g.Status.Primary = "a"
	st.observePrimary()
	if known, was, fork := st.memberHistory("b"); !known || !was || fork != "1000" {
		t.Fatalf("b keeps its own fork 1000: %v %v %q", known, was, fork)
	}
	if _, was, fork := st.memberHistory("c"); !was || fork != "" {
		t.Fatalf("c, replaced by a manual failover, is a former primary with fork unknown: %v %q", was, fork)
	}
	if _, was, _ := st.memberHistory("a"); was {
		t.Fatalf("a is the current primary, not a former one")
	}
	st.g.Status.PrimaryHistoryKnown = false
	if known, _, _ := st.memberHistory("a"); known {
		t.Fatalf("a group from before this version: history unknown")
	}
}

// Item 1: the decision id binds the member, the transition's generation, the fork LSN, the stale
// primary's last hardened LSN and when it was read.
func TestStaleDecisionIDIsBoundToTheEvidence(t *testing.T) {
	at := metav1.NewTime(time.Date(2026, 11, 18, 3, 0, 0, 0, time.UTC))
	base := staleDecisionID("b", 7, "1000", "1050", &at)
	if base != staleDecisionID("b", 7, "1000", "1050", &at) {
		t.Fatalf("deterministic")
	}
	later := metav1.NewTime(at.Add(time.Second))
	for name, other := range map[string]string{
		"member":     staleDecisionID("a", 7, "1000", "1050", &at),
		"generation": staleDecisionID("b", 8, "1000", "1050", &at),
		"fork":       staleDecisionID("b", 7, "1001", "1050", &at),
		"stale LSN":  staleDecisionID("b", 7, "1000", "1051", &at),
		"time":       staleDecisionID("b", 7, "1000", "1050", &later),
	} {
		if other == base {
			t.Errorf("a different %s gives the same id", name)
		}
	}
}

// Item 3: the attempt-clock pause does not move the seed Lease's start (its maximum is wall-clock).
func TestPauseClockDoesNotMoveTheLease(t *testing.T) {
	st := unitState(t)
	t0 := time.Date(2026, 11, 18, 3, 0, 0, 0, time.UTC)
	start, lease := metav1.NewTime(t0), metav1.NewTime(t0)
	st.g.Status.Resync = []sqlv1alpha1.ReplicaRemedy{{Member: "a", Rung: RungRejoinRest, RungStartedAt: &start, LeaseSince: &lease}}
	snap := st.snaps["a"]
	delete(st.snaps, "a")
	st.pauseClock(0, metav1.NewTime(t0.Add(time.Minute)))
	st.snaps["a"] = snap
	st.pauseClock(0, metav1.NewTime(t0.Add(41*time.Minute)))
	if got := st.g.Status.Resync[0].LeaseSince.Time; !got.Equal(t0) {
		t.Fatalf("the Lease start must not move: %s", got)
	}
	if got := st.g.Status.Resync[0].RungStartedAt.Time; !got.Equal(t0.Add(40 * time.Minute)) {
		t.Fatalf("the attempt clock still pauses: %s", got)
	}
}

// Item 4: a rejoin in flight while its flag is off is reported with its real state: rung, the
// replica already removed (one synchronous copy fewer), and a stopped reason as a condition.
func TestRejoinWhileOffReportsItsRealState(t *testing.T) {
	st := unitState(t)
	start := metav1.NewTime(time.Date(2026, 11, 18, 3, 0, 0, 0, time.UTC))
	delete(st.snaps["b"].Groups[st.ag].Replicas, instanceset.PodName(st.set, "a")) // removed from the group
	st.g.Status.Resync = []sqlv1alpha1.ReplicaRemedy{{Member: "a", Rung: RungRejoinRest, RungStartedAt: &start}}
	lr := &ladderResult{}
	st.rejoinWhileOff("b", 0, lr)
	if len(lr.wouldDo) != 1 || !strings.Contains(lr.wouldDo[0], "REMOVE REPLICA is done") || !strings.Contains(lr.wouldDo[0], "one synchronous copy fewer") || !strings.Contains(lr.wouldDo[0], RungRejoinRest) {
		t.Fatalf("real state reported: %v", lr.wouldDo)
	}
	if lr.needReason != "RejoinInFlightFlagOff" {
		t.Fatalf("raised as a condition: %q", lr.needReason)
	}
	st.g.Status.Resync[0].Stopped, st.g.Status.Resync[0].StoppedMessage = reasonCopyAheadOrDiverged, "copy ahead"
	lr = &ladderResult{}
	st.rejoinWhileOff("b", 0, lr)
	if lr.needReason != reasonCopyAheadOrDiverged || !lr.blocking {
		t.Fatalf("the stopped reason is raised (Blocked): %q %v", lr.needReason, lr.blocking)
	}
}

// Item 5: one deadline for the whole connect-and-login phase: a server that sends a byte every
// 300 ms (each read well under the cap) cannot stretch the login past LoginCap.
func TestLoginIsOneDeadline(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer func() { _ = c.Close() }()
				// a TDS PRELOGIN response header announcing a long packet, then one byte at a time
				_, _ = c.Write([]byte{0x04, 0x01, 0x10, 0x00, 0x00, 0x00, 0x01, 0x00})
				for range 100 {
					time.Sleep(300 * time.Millisecond)
					if _, err := c.Write([]byte{0x00}); err != nil {
						return
					}
				}
			}(c)
		}
	}()
	old := LoginCap
	LoginCap = time.Second
	defer func() { LoginCap = old }()
	tg := instanceset.Target{Host: "127.0.0.1", Port: ln.Addr().(*net.TCPAddr).Port, User: "sa", Password: "p"}
	start := time.Now()
	err = (&Pool{}).ExecWithin(context.Background(), tg, "SELECT 1;", 10*time.Minute)
	if err == nil {
		t.Fatalf("a dribbling server must fail the login")
	}
	if took := time.Since(start); took > 4*time.Second {
		t.Fatalf("login took %s; one LoginCap deadline (1 s here) must end it", took)
	}
}

// Item 3 (envtest): the seed Lease held for a rejoin's restore is released after its wall-clock
// maximum, the rejoin stops with a named condition that says what a person checks, nothing continues
// silently, and resume-rejoin=<member> resumes it with the restore set rebuilt.
func TestSeedLeaseExpiryStopsTheRejoin(t *testing.T) {
	h := newHarness(t, "")
	h.tick = 3 * time.Second
	h.r.AllowAutomaticResync, h.r.AllowAutomaticRejoin = true, true
	h.updateSet(func(s *sqlv1alpha1.SQLInstanceSet) { s.Spec.RejoinBackupDisk = testRejoinDisk })
	h.healthyThree()
	h.optInRejoin()
	h.setPlannedMoves()
	h.fake.setRoleIneffective[instanceset.PodName(h.set, "a")] = -1
	gate := make(chan struct{})
	h.fake.mu.Lock()
	h.fake.restoreGate = gate // the RESTORE runs (in its background job) until released
	h.fake.mu.Unlock()
	h.annotate(AnnotationMovePrimaryTo, "c")
	for range 120 {
		h.reconcile("g")
		if i := remedyOfA(h.group("g")); i != nil && i.Rung == RungRejoinRest && i.LeaseSince != nil {
			break
		}
	}
	rem := remedyOfA(h.group("g"))
	if rem == nil || rem.Rung != RungRejoinRest || rem.LeaseSince == nil {
		close(gate)
		t.Fatalf("setup: a rejoin in its restore holding the Lease: %+v", rem)
	}
	h.now = rem.LeaseSince.Add(maxLeaseHold + time.Minute)
	h.reconcileN("g", 2)
	close(gate)
	for range 200 { // the RESTORE job (released now) logs its statement; wait for it
		if countOf(h.fake.kinds(ipA), kRestore) >= 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	g := h.group("g")
	rem = remedyOfA(g)
	if rem == nil || rem.Stopped != reasonSeedLeaseExpired || rem.LeaseSince != nil {
		t.Fatalf("stopped and the Lease released: %+v", rem)
	}
	if c := cond(g, CondBlocked); c == nil || c.Reason != reasonSeedLeaseExpired || !strings.Contains(c.Message, "checks msdb") {
		t.Fatalf("a named condition with what a person checks: %+v", c)
	}
	l := &coordinationv1.Lease{}
	if err := k8sClient.Get(context.Background(), types.NamespacedName{Name: SeedLeaseName(g), Namespace: h.ns}, l); err == nil && h.r.leaseValid(l) {
		t.Fatalf("the seed Lease is released")
	}
	n := len(h.fake.all())
	h.reconcileN("g", 4)
	for _, s := range h.fake.all()[n:] {
		if !strings.HasSuffix(s, "QUERY") {
			t.Fatalf("nothing continues silently: %v", h.fake.all()[n:])
		}
	}
	// the member name is not the key: refused and removed
	h.annotate(AnnotationResumeRejoin, "a")
	h.reconcile("g")
	g = h.group("g")
	if c := cond(g, CondResumeRefused); c == nil || c.Status != metav1.ConditionTrue {
		t.Fatalf("resume-rejoin=<member> refused: %+v", c)
	}
	if _, still := g.Annotations[AnnotationResumeRejoin]; still {
		t.Fatalf("the refused annotation is removed")
	}
	id := remedyOfA(g).StopID
	if id == "" || !strings.Contains(remedyOfA(g).StoppedMessage, id) {
		t.Fatalf("the stop publishes its id: %+v", remedyOfA(g))
	}
	h.annotate(AnnotationResumeRejoin, id)
	h.reconcileN("g", 60)
	if ri := h.primaryView(ipC, "a"); !synchronized(ri) {
		t.Fatalf("resumed and SYNCHRONIZED: %+v %+v", ri, remedyOfA(h.group("g")))
	}
}

// remedyOfA is member a's remedy (nil when none).
func remedyOfA(g *sqlv1alpha1.SQLDatabaseGroup) *sqlv1alpha1.ReplicaRemedy {
	for i := range g.Status.Resync {
		if g.Status.Resync[i].Member == "a" {
			return &g.Status.Resync[i]
		}
	}
	return nil
}

// Item 4 (envtest): the rejoin flag switched off mid-rejoin: nothing is sent, and its real state is
// reported (rung, the replica already removed) as a condition.
func TestRejoinFlagOffMidRejoin(t *testing.T) {
	h := newHarness(t, "")
	h.tick = 3 * time.Second
	h.r.AllowAutomaticResync, h.r.AllowAutomaticRejoin = true, true
	h.updateSet(func(s *sqlv1alpha1.SQLInstanceSet) { s.Spec.RejoinBackupDisk = testRejoinDisk })
	h.healthyThree()
	h.optInRejoin()
	h.setPlannedMoves()
	h.fake.setRoleIneffective[instanceset.PodName(h.set, "a")] = -1
	h.annotate(AnnotationMovePrimaryTo, "c")
	for range 120 {
		h.reconcile("g")
		if i := remedyOfA(h.group("g")); i != nil && isRejoin(i.Rung) && i.Rung != RungRejoinRemove {
			break
		}
	}
	if i := remedyOfA(h.group("g")); i == nil || !isRejoin(i.Rung) || i.Rung == RungRejoinRemove {
		t.Fatalf("setup: a rejoin past REMOVE REPLICA: %+v", i)
	}
	h.r.AllowAutomaticRejoin = false
	n := len(h.fake.kinds(ipA)) + len(h.fake.kinds(ipC))
	h.reconcileN("g", 6)
	if m := len(h.fake.kinds(ipA)) + len(h.fake.kinds(ipC)); m != n {
		t.Fatalf("nothing sent with the flag off: a=%v c=%v", h.fake.kinds(ipA), h.fake.kinds(ipC))
	}
	g := h.group("g")
	if c := cond(g, CondAutomaticRemedyOff); c == nil || !strings.Contains(c.Message, "REMOVE REPLICA is done") {
		t.Fatalf("the real state is reported: %+v", c)
	}
	if c := cond(g, CondResyncNeedsRejoin); c == nil || c.Status != metav1.ConditionTrue || c.Reason != "RejoinInFlightFlagOff" {
		t.Fatalf("raised as a condition: %+v", c)
	}
}

// Item 1 (envtest): a discard-stale-writes annotation set before any StaleHoldsBeyondFork is
// refused, removed and never honoured later.
func TestDiscardAnnotationSetInAdvanceIsRefused(t *testing.T) {
	h := newHarness(t, "")
	h.healthyThree()
	h.annotate(AnnotationDiscardStaleWrites, "b")
	h.reconcile("g")
	g := h.group("g")
	if c := cond(g, CondStaleDecisionRefused); c == nil || c.Status != metav1.ConditionTrue || !strings.Contains(c.Message, "no StaleHoldsBeyondFork decision is pending") {
		t.Fatalf("refused: %+v", c)
	}
	if _, still := g.Annotations[AnnotationDiscardStaleWrites]; still {
		t.Fatalf("removed")
	}
}

// Point 1: resume-rejoin set while nothing is stopped is refused, removed and never honoured later.
func TestResumeAnnotationWithNothingStoppedIsRefused(t *testing.T) {
	h := newHarness(t, "")
	h.healthyThree()
	h.annotate(AnnotationResumeRejoin, "0123456789abcdef")
	h.reconcile("g")
	g := h.group("g")
	if c := cond(g, CondResumeRefused); c == nil || c.Status != metav1.ConditionTrue {
		t.Fatalf("refused: %+v", c)
	}
	if _, still := g.Annotations[AnnotationResumeRejoin]; still {
		t.Fatalf("removed")
	}
}

// Point 1: resuming a CopyAheadOrDiverged stop re-runs the same RESTORE with the same check: with the
// cause still there it stops again (a new id), it never skips the file.
func TestResumeAfterCopyAheadReRunsTheCheck(t *testing.T) {
	h := newHarness(t, "")
	h.tick = 3 * time.Second
	h.r.AllowAutomaticResync, h.r.AllowAutomaticRejoin = true, true
	h.updateSet(func(s *sqlv1alpha1.SQLInstanceSet) { s.Spec.RejoinBackupDisk = testRejoinDisk })
	h.healthyThree()
	h.optInRejoin()
	h.setPlannedMoves()
	h.fake.setRoleIneffective[instanceset.PodName(h.set, "a")] = -1
	h.fake.keptAhead[instanceset.PodName(h.set, "a")] = true
	h.annotate(AnnotationMovePrimaryTo, "c")
	h.reconcileN("g", 100)
	rem := remedyOfA(h.group("g"))
	if rem == nil || rem.Stopped != reasonCopyAheadOrDiverged || rem.StopID == "" {
		t.Fatalf("setup: stopped CopyAheadOrDiverged: %+v", rem)
	}
	first, restores := rem.StopID, countOf(h.fake.kinds(ipA), kRestore)
	h.annotate(AnnotationResumeRejoin, first)
	h.reconcileN("g", 10)
	rem = remedyOfA(h.group("g"))
	if countOf(h.fake.kinds(ipA), kRestore) <= restores {
		t.Fatalf("the same RESTORE is re-run: %v", h.fake.kinds(ipA))
	}
	if rem == nil || rem.Stopped != reasonCopyAheadOrDiverged || rem.StopID == first {
		t.Fatalf("the cause is still there: stopped again under a new id: %+v", rem)
	}
	if slices.Contains(h.fake.kinds(ipC), kAdd) {
		t.Fatalf("the file is never skipped: no ADD REPLICA: %v", h.fake.kinds(ipC))
	}
}

// Point 2: the honoured stale decision is recorded (locked) before its SET ROLE; a crash on either
// side of that write neither loses the decision nor calls it refused.
func TestStaleDecisionSurvivesACrash(t *testing.T) {
	for _, point := range []string{"beforeStaleDecisionSaved", "afterStaleDecisionSaved", "afterStaleSetRole"} {
		t.Run(point, func(t *testing.T) {
			h := newHarness(t, "")
			h.tick = 3 * time.Second
			h.r.AllowAutomaticResync = true
			ag := h.healthyThree()
			h.setPlannedMoves()
			oldSeq := h.fake.byHost[ipB].ags[ag].seq
			h.annotate(AnnotationMovePrimaryTo, "c")
			h.reconcileN("g", 30)
			b := h.fake.byHost[ipB].ags[ag]
			b.role, b.seq, b.lsn = rolePRIMARY, oldSeq, b.lsn+50
			h.reconcileN("g", 12)
			id := h.group("g").Status.Transition.StaleDecisionID
			if id == "" {
				t.Fatalf("setup: the decision id is published")
			}
			crashed := false
			h.r.crashAt = func(p string) bool {
				if p == point && !crashed {
					crashed = true
					return true
				}
				return false
			}
			h.annotate(AnnotationDiscardStaleWrites, id)
			h.reconcileN("g", 3)
			if !crashed {
				t.Fatalf("the crash point %s was not reached", point)
			}
			if point == "afterStaleDecisionSaved" {
				// the process stopped after the write and before the statement; the annotation
				// is gone too (removed by a person, or lost): the recorded decision still decides
				g := h.group("g")
				if g.Status.StaleDecisionID != id {
					t.Fatalf("the decision is recorded before the SET ROLE: %+v", g.Status)
				}
				if _, ok := g.Annotations[AnnotationDiscardStaleWrites]; ok {
					delete(g.Annotations, AnnotationDiscardStaleWrites)
					if err := k8sClient.Update(context.Background(), g); err != nil {
						t.Fatal(err)
					}
				}
			}
			h.reconcileN("g", 14)
			g := h.group("g")
			if g.Status.StaleDecisionID != id || !strings.Contains(g.Status.StaleDecision, id) {
				t.Fatalf("the decision is recorded: %q %q", g.Status.StaleDecisionID, g.Status.StaleDecision)
			}
			if c := cond(g, CondStaleDecisionRefused); c != nil && c.Status == metav1.ConditionTrue {
				t.Fatalf("an honoured decision is never called refused: %+v", c)
			}
			if _, still := g.Annotations[AnnotationDiscardStaleWrites]; still {
				t.Fatalf("the annotation is removed after use")
			}
			if countOf(h.fake.kinds(ipB), kSetRole) < 2 {
				t.Fatalf("the SET ROLE is sent: %v", h.fake.kinds(ipB))
			}
		})
	}
}
