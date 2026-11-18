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
	"strings"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

// Item 2: msg 4326 by position. A member that was never primary: accepted when the file ends at or
// before the copy. A former primary (its copy may have forked at the fork LSN): accepted by position
// only up to the fork; beyond it, or with the fork unknown, never (only restore history).
func TestAccept4326ByPosition(t *testing.T) {
	for _, c := range []struct {
		name          string
		pos, last     string
		formerPrimary bool
		fork          string
		want          bool
	}{
		{"never primary, file before the copy", "1000", "900", false, "", true},
		{"never primary, file at the copy", "1000", "1000", false, "", true},
		{"never primary, file beyond the copy", "1000", "1100", false, "", false},
		{"old primary, file below the fork", "1100", "900", true, "1000", true},
		{"old primary, file at the fork", "1100", "1000", true, "1000", true},
		{"old primary, file beyond the fork (same range on another fork)", "1100", "1050", true, "1000", false},
		{"old primary, fork unknown", "1100", "900", true, "", false},
		{"position unknown", "", "900", false, "", false},
	} {
		if got, _ := accept4326ByPosition(c.pos, c.last, c.formerPrimary, c.fork); got != c.want {
			t.Errorf("%s: %v, want %v", c.name, got, c.want)
		}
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
	h.annotate(AnnotationResumeRejoin, "a")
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
