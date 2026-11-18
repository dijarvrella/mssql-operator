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
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

// Review F1 probe (reviewer's test, kept as a regression): a healthy group (no move) whose
// secondary c is merely DISCONNECTED as seen from the primary must not get SET ROLE / RESUME or
// generation bumps on every pass.
func TestReviewerDisconnectedSecondaryRemedyLoop(t *testing.T) {
	h := newHarness(t, "")
	h.fake.addDB(ipB, stateONLINE)
	h.newGroup("g", "b", nil)
	h.reconcileN("g", 8)
	g0 := h.group("g")
	if g0.Status.Primary != "b" {
		t.Fatalf("setup: primary %s", g0.Status.Primary)
	}
	h.fake.mu.Lock()
	h.fake.disconnect[instanceset.PodName(h.set, "c")] = true
	h.fake.mu.Unlock()
	start := len(h.fake.kinds(ipC))
	for range 12 {
		h.reconcile("g")
		h.now = h.now.Add(6 * time.Second)
	}
	g := h.group("g")
	sent := h.fake.kinds(ipC)[start:]
	if len(sent) != 0 || g.Status.Generation != g0.Status.Generation || g.Status.Transition != nil {
		t.Fatalf("a disconnected secondary is reported, not acted on: statements %v, generation %d -> %d, transition %+v",
			sent, g0.Status.Generation, g.Status.Generation, g.Status.Transition)
	}
	c := cond(g, CondReplicaDisconnected)
	if c == nil || c.Status != metav1.ConditionTrue || !strings.Contains(c.Message, "c (") || !strings.Contains(c.Message, "since") {
		t.Fatalf("ReplicaDisconnected with since-when: %+v", c)
	}
}

// Review F1: a member whose endpoint is down is a secondary of every group; across 85 groups that
// must produce zero statements and zero generation bumps (the coordinator would otherwise see 85
// groups in a transition and refuse the very restart that fixes the member).
func TestDisconnectedSecondaryAcross85Groups(t *testing.T) {
	h := newHarness(t, "")
	const n = 85
	// Setup only (it proves nothing): every group seeds at once and the bootstrap passes run on 8
	// workers, reconciling only the groups not Healthy yet. With the bound of 5 and one reconcile at
	// a time over all 85 groups every round, the setup took most of the test's 293 s on the
	// one-CPU runner. The proof below runs with the bound of 5, one reconcile at a time.
	h.updateSet(func(s *sqlv1alpha1.SQLInstanceSet) { s.Spec.Seeding.MaxConcurrentPerInstance = n })
	began := time.Now()
	names := make([]string, 0, n)
	for i := range n {
		name := fmt.Sprintf("g%02d", i)
		dbName := fmt.Sprintf("OMS_T%02d", i)
		h.fake.addDBNamed(dbName)
		h.newGroup(name, "b", func(g *sqlv1alpha1.SQLDatabaseGroup) { g.Spec.DatabaseName = dbName })
		names = append(names, name)
	}
	pending := slices.Clone(names)
	rounds := 0
	for ; len(pending) > 0; rounds++ {
		if rounds > 60 {
			t.Fatalf("setup: not Healthy after %d rounds: %v", rounds, h.phases(pending))
		}
		h.reconcileAll(pending, 8)
		var still []string
		for name, phase := range h.phases(pending) {
			if phase != PhaseHealthy {
				still = append(still, name)
			}
		}
		slices.Sort(still)
		pending = still
	}
	h.reconcileAll(names, 8) // one settle round for all: whatever a Healthy group still finishes, it finishes here
	h.updateSet(func(s *sqlv1alpha1.SQLInstanceSet) { s.Spec.Seeding.MaxConcurrentPerInstance = 5 })
	t.Logf("setup: %d groups Healthy in %d rounds, %s", n, rounds, time.Since(began).Round(time.Millisecond))
	began = time.Now()
	defer func() {
		t.Logf("proof: 4 serial rounds over %d groups, %s", n, time.Since(began).Round(time.Millisecond))
	}()
	gens := map[string]int64{}
	for _, name := range names {
		gens[name] = h.group(name).Status.Generation
	}
	h.fake.mu.Lock()
	h.fake.disconnect[instanceset.PodName(h.set, "c")] = true
	h.fake.mu.Unlock()
	before := len(h.fake.all())
	for range 4 {
		for _, name := range names {
			h.reconcile(name)
		}
		h.now = h.now.Add(6 * time.Second)
	}
	if sent := h.fake.all()[before:]; len(sent) != 0 {
		t.Fatalf("zero statements expected, got %d: %v", len(sent), sent[:min(10, len(sent))])
	}
	for _, name := range names {
		g := h.group(name)
		if g.Status.Generation != gens[name] || g.Status.Transition != nil {
			t.Fatalf("%s: generation %d -> %d, transition %+v", name, gens[name], g.Status.Generation, g.Status.Transition)
		}
	}
}

// Review F1: in normal operation (with --allow-automatic-resync) a CONNECTED secondary the primary
// shows SUSPEND_FROM_PARTNER gets bounded attempts: one SET ROLE, then one gated RESUME per attempt
// (len(resumeWaits) of them), no generation bump, then a condition naming the manual rejoin.
func TestSteadyRemedyIsBounded(t *testing.T) {
	h := newHarness(t, "")
	h.r.AllowAutomaticResync = true // --allow-automatic-resync
	h.tick = 3 * time.Second
	ag := h.healthyThree()
	gen := h.group("g").Status.Generation
	a := h.fake.byHost[ipA].ags[ag]
	a.suspended, a.needsRole, a.needsWait = true, true, true
	h.fake.setRoleIneffective[instanceset.PodName(h.set, "a")] = -1
	h.reconcileN("g", 60)
	g := h.group("g")
	if ka := h.fake.kinds(ipA); countOf(ka, kSetRole) != 1 || countOf(ka, kResume) != len(h.r.resumeWaits()) {
		t.Fatalf("one SET ROLE and exactly %d gated RESUME attempts: %v", len(h.r.resumeWaits()), ka)
	}
	if g.Status.Generation != gen || g.Status.Transition != nil {
		t.Fatalf("no generation and no transition for SET ROLE / RESUME: %d -> %d %+v", gen, g.Status.Generation, g.Status.Transition)
	}
	if i := slices.IndexFunc(g.Status.Resync, func(x sqlv1alpha1.ReplicaRemedy) bool { return x.Member == "a" }); i < 0 ||
		len(g.Status.Resync[i].History) < len(h.r.resumeWaits()) || !strings.Contains(g.Status.Resync[i].History[0], "b reports") {
		t.Fatalf("each attempt recorded with what the primary reported: %+v", g.Status.Resync)
	}
	c := cond(g, CondResyncNeedsRejoin)
	if c == nil || c.Status != metav1.ConditionTrue || !strings.Contains(c.Message, "REMOVE REPLICA") || !strings.Contains(c.Message, "RESTORE LOG") {
		t.Fatalf("ResyncNeedsRejoin with the manual rejoin: %+v", c)
	}
	if g.Status.Phase == PhaseBlocked {
		t.Fatalf("not Blocked: %+v", cond(g, CondBlocked))
	}
}

func TestSteadyRemedySkipsSeedingReplica(t *testing.T) {
	h := newHarness(t, "")
	h.fake.addDB(ipB, stateONLINE)
	h.fake.seedDone = false
	h.newGroup("g", "b", nil)
	h.reconcileN("g", 8)
	n := countOf(h.fake.kinds(ipA), kSetRole) + countOf(h.fake.kinds(ipC), kSetRole)
	h.reconcileN("g", 6)
	if m := countOf(h.fake.kinds(ipA), kSetRole) + countOf(h.fake.kinds(ipC), kSetRole); m != n {
		t.Fatalf("nothing is sent to a replica that is seeding: %v", h.fake.all())
	}
}

// Review F3: every detach / drop / restore carries its own guard in the same batch, and the guard
// refuses on a PRIMARY and on a writable database.
func TestDetachStatementsCarryTheirGuard(t *testing.T) {
	for name, b := range map[string]string{
		"drop group":  DropGroupSQL("AG_X", "OMS_X"),
		"drop copy":   DropCopySQL("AG_X", "OMS_X"),
		"restore log": RestoreLogSQL("AG_X", "OMS_X", "DISK = N'/x/y.trn'"),
		"attach":      RejoinDatabaseSQL("AG_X", "OMS_X"),
	} {
		wi := strings.Index(b, "THROW 50002")
		act := strings.LastIndex(b, "DROP ")
		if r := strings.Index(b, "RESTORE LOG"); r > act {
			act = r
		}
		if a := strings.Index(b, "SET HADR AVAILABILITY GROUP"); a > act {
			act = a
		}
		if !strings.Contains(b, "THROW 50001") || wi < 0 || act < wi || !strings.Contains(b, "rs.role_desc = N'PRIMARY'") || !strings.Contains(b, "N'READ_WRITE'") {
			t.Fatalf("%s: guard missing or after the statement:\n%s", name, b)
		}
	}
	h := newHarness(t, "")
	ag := h.healthyThree()
	err := h.fake.Exec(context.Background(), instanceset.Target{Host: ipB}, DropGroupSQL(ag, db))
	if err == nil || !strings.Contains(err.Error(), "50001") || h.fake.byHost[ipB].ags[ag] == nil {
		t.Fatalf("the guard refuses on the PRIMARY and nothing is dropped: %v", err)
	}
}

// The restore set (run 44238752070): every regular log backup from the one that contains the
// replica's position onward, then the COPY_ONLY tail; never skipped across a gap.
func TestRestoreSet(t *testing.T) {
	tail := "DISK = N'/r/tail.trn'"
	b := func(first, last string, copyOnly bool, dev string) LogBackup {
		return LogBackup{FirstLSN: first, LastLSN: last, CopyOnly: copyOnly, Devices: []string{dev}}
	}
	cases := []struct {
		name    string
		from    string
		backups []LogBackup
		want    []string
		gap     bool
	}{
		{"tail only", "1000", []LogBackup{b("500", "1101", true, tail)}, []string{tail}, false},
		{"regular after the position", "1000", []LogBackup{b("500", "1050", false, "DISK = N'/r/1.trn'"), b("1050", "1101", true, tail)},
			[]string{"DISK = N'/r/1.trn'", tail}, false},
		{"older regular not needed", "1000", []LogBackup{b("100", "900", false, "DISK = N'/r/0.trn'"), b("900", "1050", false, "DISK = N'/r/1.trn'"), b("1050", "1101", true, tail)},
			[]string{"DISK = N'/r/1.trn'", tail}, false},
		{"gap", "1000", []LogBackup{b("1020", "1050", false, "DISK = N'/r/2.trn'"), b("1050", "1101", true, tail)}, nil, true},
		{"tail missing", "1000", []LogBackup{b("900", "1050", false, "DISK = N'/r/1.trn'")}, nil, true},
	}
	for _, c := range cases {
		set, gap := restoreSet(c.from, c.backups, tail)
		if (gap != "") != c.gap {
			t.Fatalf("%s: gap %q", c.name, gap)
		}
		got := make([]string, 0, len(set))
		for _, x := range set {
			got = append(got, x.From())
		}
		if !c.gap && strings.Join(got, "|") != strings.Join(c.want, "|") {
			t.Fatalf("%s: got %v want %v", c.name, got, c.want)
		}
	}
}

// A regular log backup ran after the replica's position (once on the old primary before the move,
// once on the new primary after it): the rejoin restores the regular chain from msdb of both
// members, then the COPY_ONLY tail; without the history the replica's copy could not be rolled
// forward (msg 4305).
func TestRejoinRestoresTheRegularChainThenTheTail(t *testing.T) {
	h := newHarness(t, "")
	h.r.AllowAutomaticResync = true // --allow-automatic-resync
	h.r.AllowAutomaticRejoin = true // --allow-automatic-rejoin (plus the group opt-in, h.optInRejoin)
	h.tick = 3 * time.Second
	h.updateSet(func(s *sqlv1alpha1.SQLInstanceSet) { s.Spec.RejoinBackupDisk = testRejoinDisk })
	ag := h.healthyThree()
	h.optInRejoin()
	h.fake.regularLogBackup(ag, "/backup/before-move.trn") // on b, the primary then
	h.setPlannedMoves()
	h.fake.setRoleIneffective[instanceset.PodName(h.set, "a")] = -1
	h.annotate(AnnotationMovePrimaryTo, "c")
	h.reconcileN("g", 3)
	h.fake.write(ag, 10)                                  // a is suspended: it does not receive this log
	h.fake.regularLogBackup(ag, "/backup/after-move.trn") // on c
	h.reconcileN("g", 80)
	if ri := h.primaryView(ipC, "a"); !synchronized(ri) {
		t.Fatalf("a SYNCHRONIZED after the rejoin: %+v %+v %+v", ri, cond(h.group("g"), CondResyncNeedsRejoin), cond(h.group("g"), CondBlocked))
	}
	if n := countOf(h.fake.kinds(ipA), kRestore); n < 2 {
		t.Fatalf("the regular backup after the position, then the tail: %d restores: %v", n, h.fake.kinds(ipA))
	}
}

// A gap in the chain (a regular log backup missing from every msdb): the rejoin stops Blocked with
// a condition naming the gap; nothing is restored or skipped.
func TestRejoinStopsAtAChainGap(t *testing.T) {
	h := newHarness(t, "")
	h.r.AllowAutomaticResync = true // --allow-automatic-resync
	h.r.AllowAutomaticRejoin = true // --allow-automatic-rejoin (plus the group opt-in, h.optInRejoin)
	h.tick = 3 * time.Second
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
	h.fake.history[instanceset.PodName(h.set, "c")] = nil // that backup is in no msdb
	h.fake.mu.Unlock()
	h.reconcileN("g", 80)
	g := h.group("g")
	c := cond(g, CondBlocked)
	if c == nil || c.Status != metav1.ConditionTrue || c.Reason != reasonRestoreChainGap || !strings.Contains(c.Message, "gap") {
		t.Fatalf("Blocked RestoreChainGap expected: %+v\nresync %+v\nconds %+v\nlog %v", c, g.Status.Resync, g.Status.Conditions, h.fake.all())
	}
	if countOf(h.fake.kinds(ipA), kRestore) != 0 {
		t.Fatalf("nothing restored across a gap: %v", h.fake.kinds(ipA))
	}
}

// Run 44239666531, the exact sequence: after FORCE the old primary b gets SET ROLE (ok in 1 ms) and
// is then RECOVERING, not suspended on either view, so RESUME is a no-op; about 20 s later, with no
// statement from anyone, it finishes recovery and the new primary suspends it. The move must not be
// Done meanwhile: it waits, remedies, and is Done only after every replica held SYNCHRONIZED for the
// settle interval, with writes accepted.
func TestRun44239666531RecoveringOldPrimaryIsNotDone(t *testing.T) {
	h := newHarness(t, "")
	h.tick = 3 * time.Second
	ag := h.healthyThree()
	h.setPlannedMoves()
	h.fake.recoverFor = 20 * time.Second
	h.r.ResyncSettle = 0 // the default settle interval (DefaultResyncSettle, 30 s)
	h.annotate(AnnotationMovePrimaryTo, "c")
	sawSuspendedB := false
	for range 60 {
		h.reconcile("g")
		if ri := h.primaryView(ipC, "b"); ri.Suspended {
			sawSuspendedB = true
		}
		g := h.group("g")
		if g.Status.Transition == nil && g.Status.Primary == "c" {
			for _, m := range []string{"a", "b"} {
				if ri := h.primaryView(ipC, m); !synchronized(ri) {
					t.Fatalf("Done while %s is %+v on the new primary", m, ri)
				}
			}
			if c := cond(g, CondMove); c == nil || c.Reason != "Done" {
				t.Fatalf("PlannedMove Done expected: %+v", c)
			}
			break
		}
	}
	g := h.group("g")
	if g.Status.Transition != nil {
		t.Fatalf("the move must end Done after the remedy: %+v %+v", g.Status.Transition, cond(g, CondMove))
	}
	if !sawSuspendedB {
		t.Fatalf("the fake must have suspended b when its recovery ended")
	}
	if countOf(h.fake.kinds(ipB), kResume) < 1 {
		t.Fatalf("b resumed after its recovery: %v", h.fake.kinds(ipB))
	}
	if err := h.fake.tryWrite(ag); err != nil {
		t.Fatalf("writes accepted after Done: %v", err)
	}
	if len(g.Status.Replicas) == 0 || g.Status.Replicas[1].OwnView == "" {
		t.Fatalf("both views recorded per replica: %+v", g.Status.Replicas)
	}
}

// No secondary can be resynchronized within the bound: "primary up, writes refused" (988) is not
// Done-degraded: the move ends WritesRefused, the group is Blocked with the manual options, the
// address stays published (documented choice) and REQUIRED is never lowered by the operator.
func TestWritesRefusedIsNotDoneDegraded(t *testing.T) {
	h := newHarness(t, "")
	h.r.AllowAutomaticResync = true // --allow-automatic-resync
	h.tick = 3 * time.Second
	h.healthyThree()
	h.setPlannedMoves()
	h.fake.setRoleIneffective[instanceset.PodName(h.set, "a")] = -1
	h.fake.setRoleIneffective[instanceset.PodName(h.set, "b")] = -1
	h.annotate(AnnotationMovePrimaryTo, "c")
	n := len(h.fake.all())
	h.reconcileN("g", 60)
	g := h.group("g")
	if c := cond(g, CondMove); c == nil || c.Reason != ReasonWritesRefused {
		t.Fatalf("PlannedMove WritesRefused (not Done): %+v", c)
	}
	c := cond(g, CondBlocked)
	if c == nil || c.Status != metav1.ConditionTrue || c.Reason != ReasonWritesRefused ||
		!strings.Contains(c.Message, "REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT = 0") || !strings.Contains(c.Message, "never lowers") {
		t.Fatalf("Blocked WritesRefused with the manual options: %+v", c)
	}
	if a := addresses(h.slice("g")); len(a) != 1 || a[0] != ipC {
		t.Fatalf("the address stays published (reads work, the application sees 988): %v", a)
	}
	for _, s := range h.fake.all()[n:] {
		if strings.HasSuffix(s, ": REQUIRED") {
			t.Fatalf("the operator never lowers REQUIRED by itself: %v", h.fake.all()[n:])
		}
	}
	if wc := cond(g, CondWritesBlocked); wc == nil || wc.Status != metav1.ConditionTrue {
		t.Fatalf("WritesBlocked: %+v", wc)
	}
}

// After Done the controller keeps observing: both secondaries become suspended later (as in run
// 44239666531): WritesBlocked at once, and the ladder runs on them.
func TestSuspensionAfterDoneRaisesWritesBlockedAndRemedies(t *testing.T) {
	h := newHarness(t, "")
	h.r.AllowAutomaticResync = true // --allow-automatic-resync
	h.tick = 3 * time.Second
	ag := h.healthyThree()
	for _, ip := range []string{ipA, ipC} {
		a := h.fake.byHost[ip].ags[ag]
		a.suspended, a.needsRole, a.needsWait = true, true, true
	}
	h.reconcile("g")
	g := h.group("g")
	if c := cond(g, CondWritesBlocked); c == nil || c.Status != metav1.ConditionTrue {
		t.Fatalf("WritesBlocked at once: %+v", c)
	}
	for _, rs := range g.Status.Replicas {
		if rs.Member != "b" && !strings.Contains(rs.PrimaryView, "SUSPEND_FROM_PARTNER") {
			t.Fatalf("the primary's view recorded: %+v", rs)
		}
	}
	h.reconcileN("g", 8)
	if g = h.group("g"); g.Status.Phase != PhaseHealthy {
		t.Fatalf("remedied: %s %+v", g.Status.Phase, g.Status.Conditions)
	}
}

// An epoch change on the primary that no operator step made is reported.
func TestUnexpectedEpochChangeIsReported(t *testing.T) {
	h := newHarness(t, "")
	ag := h.healthyThree()
	h.fake.byHost[ipB].ags[ag].seq += 1 << 32
	h.reconcile("g")
	if c := cond(h.group("g"), CondEpochChanged); c == nil || c.Status != metav1.ConditionTrue {
		t.Fatalf("EpochChanged expected: %+v", c)
	}
}

// Runs 44244193150 and 44246701128: the old back-to-back order (SET ROLE on the old primary, then RESUME on it and on
// the third replica at once) leaves both unsynchronized against a fake that behaves as measured;
// so it cannot come back. The replica's own row says not suspended; only the primary's row is the
// truth. SET ROLE, a wait, RESUME brings each back.
func TestBackToBackOrderFailsAgainstTheFake(t *testing.T) {
	h := newHarness(t, "")
	ag := h.healthyThree()
	ctx := context.Background()
	f := h.fake
	for _, s := range []struct {
		ip, batch string
	}{
		{ipB, OfflineSQL(ag)}, {ipC, ForceFailoverSQL(ag)},
		{ipB, SetRoleSecondarySQL(ag)}, {ipB, ResumeSQL(db)}, {ipA, ResumeSQL(db)},
	} {
		if err := f.Exec(ctx, instanceset.Target{Host: s.ip}, s.batch); err != nil {
			t.Fatal(err)
		}
	}
	for _, m := range []string{"a", "b"} {
		if ri := h.primaryView(ipC, m); synchronized(ri) {
			t.Fatalf("back to back must not resynchronize %s: %+v", m, ri)
		}
	}
	own, _ := f.Snapshot(ctx, instanceset.Target{Host: ipA})
	if own.Groups[ag].Local().Suspended {
		t.Fatalf("the replica's own row must say not suspended (it lies)")
	}
	for _, ip := range []string{ipA, ipB} {
		_ = f.Exec(ctx, instanceset.Target{Host: ip}, SetRoleSecondarySQL(ag))
	}
	// a fixed short wait (shorter than the recovery) fails too: the RESUME is lost
	h.now = h.now.Add(f.recoverFor / 2)
	for _, ip := range []string{ipA, ipB} {
		_ = f.Exec(ctx, instanceset.Target{Host: ip}, ResumeSQL(db))
	}
	for _, m := range []string{"a", "b"} {
		if ri := h.primaryView(ipC, m); synchronized(ri) {
			t.Fatalf("a RESUME during recovery must be lost for %s: %+v", m, ri)
		}
	}
	// after the recovery ended and the primary suspended them, a RESUME works
	h.now = h.now.Add(f.recoverFor)
	for _, ip := range []string{ipA, ipB} {
		_ = f.Exec(ctx, instanceset.Target{Host: ip}, ResumeSQL(db))
	}
	for _, m := range []string{"a", "b"} {
		if ri := h.primaryView(ipC, m); !synchronized(ri) {
			t.Fatalf("SET ROLE, end of recovery, RESUME must resynchronize %s: %+v", m, ri)
		}
	}
}

// Run 44246701128: on a database whose recovery after SET ROLE takes longer (4.5 s there), the gated
// ladder still resynchronizes every replica: RESUME only after the end of recovery and the
// primary's suspension, each verified from the primary; and every RESUME is recorded.
func TestGatedResumeWithALongRecovery(t *testing.T) {
	h := newHarness(t, "")
	h.tick = time.Second
	ag := h.healthyThree()
	h.setPlannedMoves()
	h.fake.recoverFor = 4500 * time.Millisecond
	type ev struct {
		host, kind string
		at         time.Time
	}
	var evs []ev
	h.fake.onExec = func(host, kind string) { evs = append(evs, ev{host, kind, h.now}) }
	h.annotate(AnnotationMovePrimaryTo, "c")
	h.reconcileN("g", 40)
	h.fake.onExec = nil
	g := h.group("g")
	if g.Status.Transition != nil || g.Status.Primary != "c" {
		t.Fatalf("Done expected: %+v %+v", g.Status.Transition, cond(g, CondMove))
	}
	for _, ip := range []string{ipA, ipB} {
		var set, res time.Time
		for _, e := range evs {
			if e.host == ip && e.kind == kSetRole && set.IsZero() {
				set = e.at
			}
			if e.host == ip && e.kind == kResume && res.IsZero() && !set.IsZero() {
				res = e.at
			}
		}
		if res.Sub(set) < h.fake.recoverFor {
			t.Fatalf("%s: RESUME %s after SET ROLE, before the end of its recovery (%s): %v", ip, res.Sub(set), h.fake.recoverFor, evs)
		}
	}
	if err := h.fake.tryWrite(ag); err != nil {
		t.Fatalf("writes accepted: %v", err)
	}
}

// reconcileAll reconciles each named group once on the given number of workers (setup only: the
// operator runs one reconcile at a time).
func (h *harness) reconcileAll(names []string, workers int) {
	h.t.Helper()
	work := make(chan string)
	errs := make(chan error, len(names))
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			for name := range work {
				if _, err := h.r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Name: name, Namespace: h.ns}}); err != nil {
					errs <- fmt.Errorf("%s: %w", name, err)
				}
			}
		})
	}
	for _, name := range names {
		work <- name
	}
	close(work)
	wg.Wait()
	close(errs)
	for err := range errs {
		h.t.Fatal(err)
	}
}

// phases reads the named groups' phases with one List.
func (h *harness) phases(names []string) map[string]string {
	h.t.Helper()
	list := &sqlv1alpha1.SQLDatabaseGroupList{}
	if err := k8sClient.List(context.Background(), list, client.InNamespace(h.ns)); err != nil {
		h.t.Fatal(err)
	}
	out := map[string]string{}
	for i := range list.Items {
		if slices.Contains(names, list.Items[i].Name) {
			out[list.Items[i].Name] = list.Items[i].Status.Phase
		}
	}
	for _, name := range names {
		if _, ok := out[name]; !ok {
			out[name] = "(missing)"
		}
	}
	return out
}
