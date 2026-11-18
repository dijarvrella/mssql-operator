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

// PR #27 re-review at 01e4dd4: decisions D1, D2 and items 1-9. The first tests are plain unit
// tests (no API server); the rest use envtest.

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

// ---- unit tests ----

func unitState(t *testing.T) *state {
	t.Helper()
	set := &sqlv1alpha1.SQLInstanceSet{ObjectMeta: metav1.ObjectMeta{Name: "tier1", Namespace: "ns"}}
	g := &sqlv1alpha1.SQLDatabaseGroup{ObjectMeta: metav1.ObjectMeta{Name: "g", Namespace: "ns"}, Spec: sqlv1alpha1.SQLDatabaseGroupSpec{DatabaseName: db}}
	st := &state{orig: g.DeepCopy(), g: g, set: set, ag: "AG_X", members: []string{"a", "b", "c"}, snaps: map[string]*MemberSnapshot{}}
	for _, m := range st.members {
		gi := &GroupInfo{Name: st.ag, LocalRole: roleSECONDARY, Replicas: map[string]ReplicaInfo{
			instanceset.PodName(set, m): {Server: instanceset.PodName(set, m), IsLocal: true, Role: roleSECONDARY, DBState: stateONLINE},
		}}
		st.snaps[m] = &MemberSnapshot{Groups: map[string]*GroupInfo{st.ag: gi}, Databases: map[string]DatabaseInfo{db: {Name: db, State: stateONLINE}}}
	}
	p := st.snaps["b"].Groups[st.ag]
	p.LocalRole = rolePRIMARY
	for _, m := range []string{"a", "c"} {
		p.Replicas[instanceset.PodName(set, m)] = ReplicaInfo{Server: instanceset.PodName(set, m), Role: roleSECONDARY, Connected: connCONNECTED, SyncState: stateSYNCED}
	}
	return st
}

// Item 3: Done needs every member's own database out of RECOVERING, not only the primary's rows.
func TestExitNeedsEveryOwnDatabaseOutOfRecovery(t *testing.T) {
	st := unitState(t)
	if m := st.resyncExit("b"); m != "" {
		t.Fatalf("all SYNCHRONIZED and none recovering: exit holds, got %q", m)
	}
	l := st.snaps["a"].Groups[st.ag].Replicas[instanceset.PodName(st.set, "a")]
	l.DBState = stateRECOVERING
	st.snaps["a"].Groups[st.ag].Replicas[instanceset.PodName(st.set, "a")] = l
	if m := st.resyncExit("b"); !strings.Contains(m, "a: its own database is RECOVERING") {
		t.Fatalf("a RECOVERING on its own row while the primary shows it SYNCHRONIZED: exit must not hold, got %q", m)
	}
	delete(st.snaps, "c")
	if m := st.resyncExit("b"); !strings.Contains(m, "c: its own row cannot be read") {
		t.Fatalf("an unreadable member: exit must not hold, got %q", m)
	}
}

// D2: only SUSPEND_FROM_PARTNER is eligible; SUSPEND_FROM_USER, SUSPEND_FROM_RESTART and any other
// reason are reported only.
func TestSuspendReasonDecides(t *testing.T) {
	for reason, want := range map[string]int{
		suspendFromPartner:   rcSuspended,
		suspendFromUser:      rcSuspendedOther,
		suspendFromRestart:   rcSuspendedOther,
		"SUSPEND_FROM_REDO":  rcSuspendedOther,
		"SUSPEND_FROM_APPLY": rcSuspendedOther,
		"SUSPEND_FROM_XTP":   rcSuspendedOther,
		"":                   rcSuspendedOther,
	} {
		st := unitState(t)
		pod := instanceset.PodName(st.set, "a")
		ri := st.snaps["b"].Groups[st.ag].Replicas[pod]
		ri.Suspended, ri.SyncState, ri.SuspendReason = true, syncNOT, reason
		st.snaps["b"].Groups[st.ag].Replicas[pod] = ri
		if got, _ := st.replicaCase("b", "a", "", false); got != want {
			t.Fatalf("reason %q: case %d, want %d", reason, got, want)
		}
	}
}

// Item 4: time a member cannot be read does not count against its attempts.
func TestAttemptClockPausesWhileUnreadable(t *testing.T) {
	st := unitState(t)
	t0 := time.Date(2026, 11, 18, 3, 0, 0, 0, time.UTC)
	start := metav1.NewTime(t0)
	st.g.Status.Resync = []sqlv1alpha1.ReplicaRemedy{{Member: "a", Rung: RungAwait, RungStartedAt: &start}}
	snap := st.snaps["a"]
	delete(st.snaps, "a")
	if !st.pauseClock(0, metav1.NewTime(t0.Add(30*time.Second))) || st.g.Status.Resync[0].PausedSince == nil {
		t.Fatalf("unreadable: the clock pauses")
	}
	st.snaps["a"] = snap
	if !st.pauseClock(0, metav1.NewTime(t0.Add(10*time.Minute+30*time.Second))) {
		t.Fatalf("readable again: the clock resumes")
	}
	if got := st.g.Status.Resync[0].RungStartedAt.Time; !got.Equal(t0.Add(10 * time.Minute)) {
		t.Fatalf("the 10 minutes unreadable do not count: rung start %s, want %s", got, t0.Add(10*time.Minute))
	}
}

// Item 5: remedy cycles are kept after a remedy is cleared and counted in a window.
func TestRemedyCyclesAreCountedInAWindow(t *testing.T) {
	st := unitState(t)
	t0 := time.Date(2026, 11, 18, 3, 0, 0, 0, time.UTC)
	for i := range 3 {
		st.startCycle("a", t0.Add(time.Duration(i)*10*time.Minute), time.Hour)
	}
	if n := st.recentCycles("a", t0.Add(25*time.Minute), time.Hour); n != 3 {
		t.Fatalf("3 cycles within the hour, got %d", n)
	}
	if n := st.recentCycles("a", t0.Add(115*time.Minute), time.Hour); n != 0 {
		t.Fatalf("none left after the window, got %d", n)
	}
	st.startCycle("a", t0.Add(3*time.Hour), time.Hour)
	if c := st.g.Status.ResyncCycles[0]; len(c.Starts) != 1 {
		t.Fatalf("old starts are dropped: %v", c.Starts)
	}
}

// Item 1: a job is tracked by ID; an ID this process does not know is "lost".
func TestJobRunnerTracksAndLoses(t *testing.T) {
	j := &jobRunner{}
	release := make(chan struct{})
	j.start("x", func() error { <-release; return nil })
	if known, done, _ := j.get("x"); !known || done {
		t.Fatalf("running: known and not done")
	}
	close(release)
	deadline := time.Now().Add(2 * time.Second)
	for {
		if _, done, _ := j.get("x"); done {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the job never finished")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if known, _, _ := j.get("after-a-restart"); known {
		t.Fatalf("an unknown ID is lost")
	}
}

// Item 1: the long statement's connection bounds connect and login by LoginCap on the connection
// itself, whatever the statement's own bound.
func TestLongStatementLoginIsBounded(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	go func() {
		var held []net.Conn
		defer func() {
			for _, c := range held {
				_ = c.Close()
			}
		}()
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			held = append(held, c) // accept and never answer
		}
	}()
	old := LoginCap
	LoginCap = time.Second
	defer func() { LoginCap = old }()
	p := &Pool{}
	tg := instanceset.Target{Host: "127.0.0.1", Port: ln.Addr().(*net.TCPAddr).Port, User: "sa", Password: "p"}
	start := time.Now()
	err = p.ExecWithin(context.Background(), tg, "RESTORE LOG [x] FROM DISK = N'/x' WITH NORECOVERY;", 10*time.Minute)
	if err == nil {
		t.Fatalf("a silent server must fail")
	}
	if took := time.Since(start); took > 5*time.Second {
		t.Fatalf("login took %s; LoginCap (1 s here) must end it, not the statement's 10 min bound", took)
	}
}

// ---- envtest ----

// D1: with the flags off the operator sends nothing for a suspended replica in normal operation and
// reports what it would send (condition and event).
func TestFlagsOffSendNothingAndReport(t *testing.T) {
	h := newHarness(t, "")
	h.tick = 3 * time.Second
	ag := h.healthyThree()
	a := h.fake.byHost[ipA].ags[ag]
	a.suspended, a.needsRole = true, true
	gen := h.group("g").Status.Generation
	n := len(h.fake.kinds(ipA))
	h.reconcileN("g", 10)
	g := h.group("g")
	if sent := h.fake.kinds(ipA)[n:]; len(sent) != 0 || g.Status.Generation != gen {
		t.Fatalf("flags off: nothing sent (%v), no generation (%d -> %d)", sent, gen, g.Status.Generation)
	}
	c := cond(g, CondAutomaticRemedyOff)
	if c == nil || c.Status != metav1.ConditionTrue || !strings.Contains(c.Message, "would send SET (ROLE = SECONDARY)") || !strings.Contains(c.Message, suspendFromPartner) {
		t.Fatalf("the condition says what it would send: %+v", c)
	}
	if !strings.Contains(h.rec.all(), "ReportOnly") {
		t.Fatalf("an event: %v", h.rec.all())
	}
}

// D1: a provable stale primary is not demoted with the flag off: Blocked, the address withdrawn,
// nothing sent, the would-do in the message.
func TestStaleDemotionNeedsTheFlag(t *testing.T) {
	h := newHarness(t, "")
	h.tick = 3 * time.Second
	ag := h.healthyThree()
	h.setPlannedMoves()
	oldSeq := h.fake.byHost[ipB].ags[ag].seq
	h.annotate(AnnotationMovePrimaryTo, "c")
	h.reconcileN("g", 30)
	b := h.fake.byHost[ipB].ags[ag]
	b.role, b.seq = rolePRIMARY, oldSeq
	n := len(h.fake.kinds(ipB))
	h.reconcileN("g", 3)
	g := h.group("g")
	if c := cond(g, CondBlocked); c == nil || c.Reason != reasonTwoPrimaries || !strings.Contains(c.Message, "Automatic demotion is off") {
		t.Fatalf("Blocked with the would-do: %+v", c)
	}
	if sent := h.fake.kinds(ipB)[n:]; len(sent) != 0 {
		t.Fatalf("nothing sent to the stale primary: %v", sent)
	}
	if a := addresses(h.slice("g")); len(a) != 0 {
		t.Fatalf("address withdrawn: %v", a)
	}
}

// D2: SUSPEND_FROM_USER and SUSPEND_FROM_RESTART are never resumed, even with the flag on.
func TestDeliberateSuspensionIsNeverResumed(t *testing.T) {
	for _, reason := range []string{suspendFromUser, suspendFromRestart, "SUSPEND_FROM_REDO"} {
		t.Run(reason, func(t *testing.T) {
			h := newHarness(t, "")
			h.tick = 3 * time.Second
			h.r.AllowAutomaticResync = true
			h.r.AllowAutomaticRejoin = true
			ag := h.healthyThree()
			h.optInRejoin()
			a := h.fake.byHost[ipA].ags[ag]
			a.suspended, a.suspendReason = true, reason
			n := len(h.fake.kinds(ipA))
			h.reconcileN("g", 40)
			if sent := h.fake.kinds(ipA)[n:]; len(sent) != 0 {
				t.Fatalf("%s: nothing sent: %v", reason, sent)
			}
			if slices.Contains(h.fake.kinds(ipB), kRemove) {
				t.Fatalf("%s: never a rejoin", reason)
			}
			if c := cond(h.group("g"), CondReplicaSuspendedNotResumed); c == nil || !strings.Contains(c.Message, reason) {
				t.Fatalf("%s: reported: %+v", reason, c)
			}
		})
	}
}

// Item 1: a RESTORE running in one group's background job does not delay another group's
// reconcile or its address publication.
func TestBackgroundJobDoesNotDelayAnotherGroup(t *testing.T) {
	h := newHarness(t, "")
	h.healthyThree()
	h.fake.addDBNamed("OMS_Gtwo")
	h.newGroup("g2", "b", func(g *sqlv1alpha1.SQLDatabaseGroup) { g.Spec.DatabaseName = "OMS_Gtwo" })
	gate := make(chan struct{})
	h.fake.mu.Lock()
	h.fake.restoreGate = gate
	h.fake.mu.Unlock()
	defer close(gate)
	st := &state{targets: map[string]instanceset.Target{"a": {Host: ipA}}}
	h.r.startJob(st, "g/a/restore-0", "a", RestoreLogSQL("AG_OMS_SkoolKraft", db, "DISK = N'/x.trn'"), time.Minute)
	start := time.Now()
	h.reconcileN("g2", 8)
	if took := time.Since(start); took > 20*time.Second {
		t.Fatalf("another group's reconciles took %s while a RESTORE job waits", took)
	}
	if a := addresses(h.slice("g2")); len(a) != 1 {
		t.Fatalf("g2's address published while g's RESTORE runs: %v", a)
	}
	if known, done, _ := h.r.jobRunner().get("g/a/restore-0"); !known || done {
		t.Fatalf("the job still runs")
	}
}

// Two members are never rejoined at once.
func TestTwoMembersAreNeverRejoinedAtOnce(t *testing.T) {
	h := newHarness(t, "")
	h.tick = 3 * time.Second
	h.r.AllowAutomaticResync, h.r.AllowAutomaticRejoin = true, true
	h.updateSet(func(s *sqlv1alpha1.SQLInstanceSet) { s.Spec.RejoinBackupDisk = testRejoinDisk })
	h.fake.addDB(ipB, stateONLINE)
	zero := int32(0)
	h.newGroup("g", "b", func(g *sqlv1alpha1.SQLDatabaseGroup) {
		g.Spec.RequiredSynchronizedSecondaries = &zero // writable with no synchronized secondary
		g.Spec.Resync.AutomaticRejoin = &yes
	})
	h.reconcileN("g", 8)
	ag := AGName(h.group("g"))
	for _, ip := range []string{ipA, ipC} {
		a := h.fake.byHost[ip].ags[ag]
		a.suspended, a.needsRole = true, true
	}
	h.fake.setRoleIneffective[instanceset.PodName(h.set, "a")] = -1
	h.fake.setRoleIneffective[instanceset.PodName(h.set, "c")] = -1
	worst := 0
	h.fake.onExec = func(host, kind string) {
		g := &sqlv1alpha1.SQLDatabaseGroup{}
		_ = k8sClient.Get(context.Background(), types.NamespacedName{Name: "g", Namespace: h.ns}, g)
		n := 0
		for _, r := range g.Status.Resync {
			if isRejoin(r.Rung) {
				n++
			}
		}
		worst = max(worst, n)
	}
	h.reconcileN("g", 120)
	h.fake.onExec = nil
	if worst > 1 {
		t.Fatalf("%d members in a rejoin at once", worst)
	}
	if !slices.Contains(h.fake.kinds(ipB), kRemove) {
		t.Fatalf("one of them is rejoined: %v", h.fake.all())
	}
}

// Item 5: more than the flap limit of remedy cycles in the window stops automatic action.
func TestFlapLimitStopsAutomaticAction(t *testing.T) {
	h := newHarness(t, "")
	h.tick = 3 * time.Second
	h.r.AllowAutomaticResync = true
	ag := h.healthyThree()
	for cycle := range 4 {
		a := h.fake.byHost[ipA].ags[ag]
		a.suspended, a.needsRole = true, true
		n := countOf(h.fake.kinds(ipA), kSetRole)
		h.reconcileN("g", 8)
		sent := countOf(h.fake.kinds(ipA), kSetRole) - n
		if cycle < 3 && sent == 0 {
			t.Fatalf("cycle %d: remedied", cycle+1)
		}
		if cycle == 3 && sent != 0 {
			t.Fatalf("cycle 4 within the hour: automatic action stopped, got %d SET ROLE", sent)
		}
	}
	if c := cond(h.group("g"), CondResyncFlapping); c == nil || c.Status != metav1.ConditionTrue {
		t.Fatalf("ResyncFlapping: %+v", c)
	}
}

// Item 6: msg 4326 is accepted as "already applied" only from the member's restore history; a copy
// ahead of (or diverged from) the chain blocks the rejoin, named as such.
func TestCopyAheadOfTheChainBlocksTheRejoin(t *testing.T) {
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
	c := cond(h.group("g"), CondBlocked)
	if c == nil || c.Reason != reasonCopyAheadOrDiverged || !strings.Contains(c.Message, "4326") {
		g := h.group("g")
		t.Fatalf("Blocked CopyAheadOrDiverged: %+v\nmove %+v\nresync %+v\nlog %v", c, cond(g, CondMove), g.Status.Resync, h.fake.all())
	}
	if slices.Contains(h.fake.kinds(ipC), kAdd) {
		t.Fatalf("not re-added after an unconfirmed 4326: %v", h.fake.kinds(ipC))
	}
}

// Item 7: a resend of REMOVE REPLICA is preceded by a locked status write with a new generation,
// exactly like the first send.
func TestResendIsPrecededByALockedWrite(t *testing.T) {
	h := newHarness(t, "")
	h.tick = 3 * time.Second
	h.r.AllowAutomaticResync, h.r.AllowAutomaticRejoin = true, true
	h.updateSet(func(s *sqlv1alpha1.SQLInstanceSet) { s.Spec.RejoinBackupDisk = testRejoinDisk })
	h.healthyThree()
	h.optInRejoin()
	h.setPlannedMoves()
	h.fake.setRoleIneffective[instanceset.PodName(h.set, "a")] = -1
	h.fake.ignoreNext[kRemove] = 1 // the first REMOVE REPLICA has no effect
	h.annotate(AnnotationMovePrimaryTo, "c")
	var gens []int64
	h.fake.onExec = func(host, kind string) {
		if kind != kRemove {
			return
		}
		g := &sqlv1alpha1.SQLDatabaseGroup{}
		_ = k8sClient.Get(context.Background(), types.NamespacedName{Name: "g", Namespace: h.ns}, g)
		gens = append(gens, g.Status.Generation)
	}
	h.reconcileN("g", 100)
	h.fake.onExec = nil
	if len(gens) < 1 || countOf(h.fake.kinds(ipC), kRemove) < 2 {
		g := h.group("g")
		t.Fatalf("REMOVE REPLICA resent: %v\nmove %+v\nconds %+v\nresync %+v\nlog %v", h.fake.kinds(ipC), cond(g, CondMove), g.Status.Conditions, g.Status.Resync, h.fake.all())
	}
	// the resend runs under a newer generation than the first send (a locked write before it)
	if len(gens) < 2 || gens[1] <= gens[0] {
		t.Fatalf("generations at the first send and the resend: %v", gens)
	}
}

// Item 8: a returned stale primary that holds log beyond the fork is taken OFFLINE but not SET ROLE
// until a person records the instruction.
func TestStalePrimaryBeyondTheForkWaitsForAPerson(t *testing.T) {
	h := newHarness(t, "")
	h.tick = 3 * time.Second
	h.r.AllowAutomaticResync = true
	ag := h.healthyThree()
	h.setPlannedMoves()
	oldSeq := h.fake.byHost[ipB].ags[ag].seq
	h.annotate(AnnotationMovePrimaryTo, "c")
	h.reconcileN("g", 30)
	if g := h.group("g"); g.Status.ForkLSN == "" {
		t.Fatalf("the fork LSN is recorded at FORCE")
	}
	b := h.fake.byHost[ipB].ags[ag]
	b.role, b.seq, b.lsn = rolePRIMARY, oldSeq, b.lsn+50 // it acknowledged writes after the fork
	h.reconcileN("g", 12)
	g := h.group("g")
	if c := cond(g, CondBlocked); c == nil || c.Reason != "StaleHoldsBeyondFork" || !strings.Contains(c.Message, "last_hardened_lsn=") {
		t.Fatalf("Blocked StaleHoldsBeyondFork with the positions: %+v", c)
	}
	kb := h.fake.kinds(ipB)
	last := -1 // the stale primary's OFFLINE is the last OFFLINE sent to b
	for i, k := range kb {
		if k == kOffline {
			last = i
		}
	}
	if last < 0 || slices.Contains(kb[last:], kSetRole) {
		t.Fatalf("OFFLINE sent to the stale primary, no SET ROLE after it: %v", kb)
	}
	// review r3 item 1: the member name is not the decision; only the published id is honoured
	h.annotate(AnnotationDiscardStaleWrites, "b")
	h.reconcileN("g", 3)
	g = h.group("g")
	if c := cond(g, CondStaleDecisionRefused); c == nil || c.Status != metav1.ConditionTrue {
		t.Fatalf("a value that is not the published id is refused: %+v", c)
	}
	if _, still := g.Annotations[AnnotationDiscardStaleWrites]; still {
		t.Fatalf("the refused annotation is removed")
	}
	if kb2 := h.fake.kinds(ipB); countOf(kb2, kSetRole) != countOf(kb, kSetRole) {
		t.Fatalf("no SET ROLE on a refused value: %v", kb2)
	}
	id := g.Status.Transition.StaleDecisionID
	if id == "" || !strings.Contains(cond(g, CondBlocked).Message, id) {
		t.Fatalf("the decision id is published with the evidence: %q %+v", id, cond(g, CondBlocked))
	}
	h.annotate(AnnotationDiscardStaleWrites, id)
	h.reconcileN("g", 14)
	if kb2 := h.fake.kinds(ipB); countOf(kb2, kSetRole) <= countOf(kb, kSetRole) {
		t.Fatalf("SET ROLE after the person's instruction: %v", kb2)
	}
	g = h.group("g")
	if !strings.Contains(g.Status.StaleDecision, id) || !strings.Contains(g.Status.StaleDecision, "honoured at") {
		t.Fatalf("the decision is recorded in status: %q", g.Status.StaleDecision)
	}
	if _, still := g.Annotations[AnnotationDiscardStaleWrites]; still {
		t.Fatalf("the honoured annotation is removed after use")
	}
}

// Item 2: a rejoin waiting for a person (a chain gap) holds no seed Lease.
func TestRemedyWaitingForAPersonHoldsNoLease(t *testing.T) {
	h := newHarness(t, "")
	h.tick = 3 * time.Second
	h.r.AllowAutomaticResync, h.r.AllowAutomaticRejoin = true, true
	h.updateSet(func(s *sqlv1alpha1.SQLInstanceSet) { s.Spec.RejoinBackupDisk = testRejoinDisk })
	ag := h.healthyThree()
	h.optInRejoin()
	h.setPlannedMoves()
	h.fake.setRoleIneffective[instanceset.PodName(h.set, "a")] = -1
	h.annotate(AnnotationMovePrimaryTo, "c")
	h.reconcileN("g", 3)
	h.fake.write(ag, 10)
	h.fake.regularLogBackup(ag, "/backup/lost.trn")
	h.fake.mu.Lock()
	h.fake.history[instanceset.PodName(h.set, "c")] = nil
	h.fake.mu.Unlock()
	h.reconcileN("g", 100)
	if c := cond(h.group("g"), CondBlocked); c == nil || c.Reason != reasonRestoreChainGap {
		t.Fatalf("setup: RestoreChainGap expected: %+v", c)
	}
	l := &coordinationv1.Lease{}
	err := k8sClient.Get(context.Background(), types.NamespacedName{Name: SeedLeaseName(h.group("g")), Namespace: h.ns}, l)
	if err == nil && h.r.leaseValid(l) {
		t.Fatalf("a remedy waiting for a person must not hold the seed Lease")
	}
}
