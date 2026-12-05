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

package move

// SQLOP-32 (#75): on production 2026-12-04 the move's space query deadlocked a differential
// restore on sqlop-prod-b-0 (the restore was the victim, 1205), the next four tries of that
// differential failed with 3136 and member b went Blocked with a message that nested itself.

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/capacity"
	"github.com/dijarvrella/mssql-operator/internal/group"
)

const diffB = ipB + " RESTORE DATABASE [" + tdb + "] FROM DISK = N'" + diskPfx + "diff_1.bak'"

func deadlock() error {
	return &SQLError{Number: 1205, Numbers: []int32{1205, 3013}, Message: "Transaction (Process ID 97) was deadlocked on lock resources with another process and has been chosen as the deadlock victim. Rerun the transaction."}
}

func member(mv *sqlv1alpha1.SQLDatabaseMove, m string) sqlv1alpha1.MoveMemberStatus {
	for _, ms := range mv.Status.Members {
		if ms.Member == m {
			return ms
		}
	}
	return sqlv1alpha1.MoveMemberStatus{}
}

// (a) The space query passes no file of a database that is not ONLINE to sys.dm_os_volume_stats,
// reads the file list in a statement of its own, and runs LOW with a lock timeout.
func TestSpaceQueryCannotDeadlockARestore(t *testing.T) {
	for _, want := range []string{"SET DEADLOCK_PRIORITY LOW;", "SET LOCK_TIMEOUT 5000;", "WHERE d.state = 0", "FROM @f f CROSS APPLY sys.dm_os_volume_stats(f.database_id, f.file_id)"} {
		if !strings.Contains(spaceSQL, want) {
			t.Fatalf("spaceSQL lacks %q:\n%s", want, spaceSQL)
		}
	}
	if strings.Count(spaceSQL, "dm_os_volume_stats") != 1 || strings.Contains(spaceSQL, "master_files mf CROSS APPLY") {
		t.Fatalf("sys.dm_os_volume_stats must be applied only to the ONLINE files read before:\n%s", spaceSQL)
	}
	// The file list is complete (INSERT ... ;) before the volume statement starts.
	if strings.Index(spaceSQL, "INSERT INTO @f") > strings.Index(spaceSQL, "CROSS APPLY") {
		t.Fatal("the file list must be read in a statement before the volume statement")
	}
}

// (a) Every RESTORE of a member's copy runs with DEADLOCK_PRIORITY HIGH: see
// TestDeadlockPriorityOnSourceStateChangesAndMemberRestores (full, differential, log and tail).

// (b) A restore chosen as a deadlock victim (here a log on member c) is retried and not counted
// as a failure; the member reaches the source as if nothing happened.
func TestDeadlockVictimRestoreIsRetriedNotCounted(t *testing.T) {
	h := newHarness(t, nil)
	h.fake.noBreak = true // the victim rolled back cleanly: the copy can continue
	h.fake.failNext(ipC+" RESTORE LOG ["+tdb+"] FROM DISK = N'"+diskPfx+"log_2.trn'", deadlock(), deadlock(), deadlock())
	for range 60 {
		h.step()
		mv := h.get()
		b := member(mv, "c")
		if b.Failures != 0 || b.State == MemberBlocked {
			t.Fatalf("a deadlock victim was counted as a failure: %+v", b)
		}
		if ready(mv) {
			break
		}
	}
	mv := h.get()
	if !ready(mv) {
		t.Fatalf("not ready: %+v", mv.Status.Members)
	}
	if b := member(mv, "c"); b.Deadlocks != 0 || b.FirstError != "" || b.LastError != "" {
		t.Fatalf("success must clear the deadlock count and errors: %+v", b)
	}
	ev := h.rec.all()
	if strings.Count(ev, "RestoreDeadlocked") != 3 || strings.Contains(ev, "RestoreFailed") || strings.Contains(ev, "MemberChainReset") {
		t.Fatalf("events:\n%s", ev)
	}
}

// (b) The deadlock retries are capped: beyond maxDeadlockRetries in a row a 1205 counts as a
// failure, and maxMemberFailures of them block the member.
func TestDeadlockRetriesAreCapped(t *testing.T) {
	h := newHarness(t, nil)
	h.fake.noBreak = true
	errs := make([]error, maxDeadlockRetries+maxMemberFailures+5)
	for i := range errs {
		errs[i] = deadlock()
	}
	h.fake.failNext(diffB, errs...)
	mv := h.until("b blocked", 200, func(mv *sqlv1alpha1.SQLDatabaseMove) bool { return member(mv, "b").State == MemberBlocked })
	b := member(mv, "b")
	if b.Deadlocks != maxDeadlockRetries || b.Failures != maxMemberFailures {
		t.Fatalf("deadlocks %d failures %d, want %d and %d", b.Deadlocks, b.Failures, maxDeadlockRetries, maxMemberFailures)
	}
	if !strings.Contains(b.Message, "1205") || strings.Count(b.Message, "restores failed in a row") != 1 {
		t.Fatalf("message: %s", b.Message)
	}
}

// (c) The production sequence: the differential is the deadlock victim and leaves the copy
// broken, the retry fails with 3136. Member b alone restarts from the full (over the move's own
// copy) and then follows; a and c are untouched and nothing is Blocked.
func TestBrokenDifferentialRestartsOnlyThatMemberFromTheFull(t *testing.T) {
	h := newHarness(t, nil)
	h.fake.failNext(diffB, deadlock())
	for range 80 {
		h.step()
		mv := h.get()
		if c := cond(mv, CondBlocked); c != nil && c.Status == metav1.ConditionTrue {
			t.Fatalf("blocked: %s", c.Message)
		}
		if ready(mv) {
			break
		}
	}
	mv := h.get()
	if !ready(mv) {
		t.Fatalf("not ready: %+v", mv.Status.Members)
	}
	ev := h.rec.all()
	if strings.Count(ev, "MemberChainReset") != 1 || !strings.Contains(ev, "MemberChainReset Reconcile b: ") || !strings.Contains(ev, "3136") {
		t.Fatalf("want exactly one reset, of member b, after the 3136:\n%s", ev)
	}
	fulls := func(host string) (n int, replace int) {
		for _, s := range h.fake.execs(host) {
			if strings.Contains(s, "full_1.bak") {
				n++
				if strings.Contains(s, "REPLACE") {
					replace++
				}
			}
		}
		return
	}
	if n, rep := fulls(ipB); n != 2 || rep != 1 {
		t.Fatalf("member b: %d full restores (%d with REPLACE), want 2 (1)", n, rep)
	}
	for _, host := range []string{ipA, ipC} {
		if n, _ := fulls(host); n != 1 {
			t.Fatalf("member %s restored the full %d times; only b may restart", host, n)
		}
	}
	b := member(mv, "b")
	if b.AutoResets != 0 || b.Failures != 0 || b.Deadlocks != 0 || b.State != MemberFollowing {
		t.Fatalf("member b after catching up: %+v", b)
	}
	for _, m := range []string{"a", "c"} {
		if ms := member(mv, m); ms.AutoResets != 0 || ms.RestoresConfirmed != 4 {
			t.Fatalf("member %s touched: %+v", m, ms)
		}
	}
}

// (c) A 3136 without an earlier failed attempt is not a reset (nothing says the move broke the
// copy); it counts as a failure as before.
func TestBrokenChainErrorWithoutEarlierFailureIsNotAReset(t *testing.T) {
	h := newHarness(t, nil)
	h.fake.noBreak = true
	h.fake.failNext(diffB, &SQLError{Number: 3136, Numbers: []int32{3136, 3013}, Message: "not restored to the correct earlier state"})
	h.until("ready", 60, ready)
	if strings.Contains(h.rec.all(), "MemberChainReset") {
		t.Fatalf("reset without an earlier failure:\n%s", h.rec.all())
	}
}

// (c) The reset happens only before the cutover, only on the move's own RESTORING copy outside a
// group, and is capped.
func TestAutoResetGuards(t *testing.T) {
	r := &Reconciler{Recorder: &recorder{}}
	tdbOK := &TargetDB{Exists: true, State: stateRESTORING}
	fresh := func() *sqlv1alpha1.MoveMemberStatus {
		return &sqlv1alpha1.MoveMemberStatus{Member: "b", State: MemberRestoring, Failures: 2, Deadlocks: 1, LastError: "differential x failed: sql error 3136",
			FirstError: "differential x failed: sql error 1205", LastApplied: &sqlv1alpha1.MoveBackupRef{LastLSN: "10"}}
	}
	for _, tc := range []struct {
		name  string
		mv    func(*sqlv1alpha1.SQLDatabaseMove)
		owned bool
		tdb   *TargetDB
		ms    func(*sqlv1alpha1.MoveMemberStatus)
		want  bool
	}{
		{name: "pre-seed, own copy", owned: true, tdb: tdbOK, want: true},
		{name: "cutover started", mv: func(mv *sqlv1alpha1.SQLDatabaseMove) { mv.Status.Cutover = &sqlv1alpha1.MoveCutoverStatus{} }, owned: true, tdb: tdbOK},
		{name: "rollback", mv: func(mv *sqlv1alpha1.SQLDatabaseMove) { mv.Status.Rollback = &sqlv1alpha1.MoveRollbackStatus{} }, owned: true, tdb: tdbOK},
		{name: "not the move's copy", owned: false, tdb: tdbOK},
		{name: "online", owned: true, tdb: &TargetDB{Exists: true, State: stateONLINE}},
		{name: "in a group", owned: true, tdb: &TargetDB{Exists: true, State: stateRESTORING, InGroup: true}},
		{name: "cap reached", owned: true, tdb: tdbOK, ms: func(ms *sqlv1alpha1.MoveMemberStatus) { ms.AutoResets = maxAutoResets }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mv := &sqlv1alpha1.SQLDatabaseMove{}
			if tc.mv != nil {
				tc.mv(mv)
			}
			ms := fresh()
			if tc.ms != nil {
				tc.ms(ms)
			}
			before := *ms
			got := r.autoReset(&state{mv: mv, now: time.Now()}, "b", ms, tc.owned, tc.tdb)
			if got != tc.want {
				t.Fatalf("autoReset = %v, want %v", got, tc.want)
			}
			if !tc.want {
				if ms.State != before.State || ms.LastApplied == nil || ms.Failures != before.Failures || ms.AutoResets != before.AutoResets {
					t.Fatalf("member changed although not reset: %+v", ms)
				}
				return
			}
			if ms.State != MemberReset || ms.LastApplied != nil || ms.Failures != 0 || ms.Deadlocks != 0 || ms.AutoResets != 1 || ms.FirstError != "" || !strings.Contains(ms.Message, "3136") {
				t.Fatalf("after reset: %+v", ms)
			}
		})
	}
}

// (c) A reset member that waits for a restore slot stays Reset: the old chain on its copy is never
// continued while it waits (before, the slot wait set it Pending and the next pass sent the
// member's next log).
func TestResetMemberWaitingForASlotStaysReset(t *testing.T) {
	h := newHarness(t, nil)
	h.until("ready", 40, ready)
	ctx := context.Background()
	leases := make([]*coordinationv1.Lease, 0, 2)
	for i := range 2 {
		hold := fmt.Sprintf("group-%d", i)
		d := int32(3600)
		now := metav1.NewMicroTime(h.clock())
		l := &coordinationv1.Lease{
			ObjectMeta: metav1.ObjectMeta{Name: group.SeedSlotLeaseName("tier1", "b", i), Namespace: h.ns},
			Spec:       coordinationv1.LeaseSpec{HolderIdentity: &hold, LeaseDurationSeconds: &d, AcquireTime: &now, RenewTime: &now},
		}
		if err := k8sClient.Create(ctx, l); err != nil {
			t.Fatal(err)
		}
		leases = append(leases, l)
	}
	h.update(func(mv *sqlv1alpha1.SQLDatabaseMove) {
		mv.Annotations = map[string]string{AnnotationResetChain: "1"}
	})
	n := len(h.fake.execs(ipB))
	h.write(5)
	h.fake.takeBackup(srcHost, TypeLog, diskPfx+"log_4.trn", h.clock())
	h.tick(2 * time.Minute)
	for range 6 {
		h.step()
		if b := member(h.get(), "b"); b.State != MemberReset {
			t.Fatalf("b left Reset while its slots are taken: %+v", b)
		}
	}
	if got := h.fake.execs(ipB)[n:]; len(got) != 0 {
		t.Fatalf("statements sent to b while it waits to restart from the full: %v", got)
	}
	for _, l := range leases {
		if err := k8sClient.Delete(ctx, l); err != nil {
			t.Fatal(err)
		}
	}
	h.until("b restarted from the full", 40, func(mv *sqlv1alpha1.SQLDatabaseMove) bool {
		got := h.fake.execs(ipB)[n:]
		return len(got) > 0 && strings.Contains(got[0], "full_1.bak") && strings.Contains(got[0], "REPLACE")
	})
}

// (d) The Blocked message keeps the first real error, names the newest, never nests itself and
// does not change from one pass to the next.
func TestBlockedMessageKeepsFirstErrorAndNeverNests(t *testing.T) {
	h := newHarness(t, nil)
	h.fake.noBreak = true
	h.fake.failNext(diffB, &SQLError{Number: 50001, Message: "the first real error"})
	h.fake.mu.Lock()
	h.fake.failOnce[diffB] = append(h.fake.failOnce[diffB], func() []error {
		out := make([]error, 0, 20)
		for range 20 {
			out = append(out, &SQLError{Number: 50002, Message: "a later error"})
		}
		return out
	}()...)
	h.fake.mu.Unlock()
	mv := h.until("b blocked", 80, func(mv *sqlv1alpha1.SQLDatabaseMove) bool { return member(mv, "b").State == MemberBlocked })
	first := member(mv, "b").Message
	for range 5 {
		h.step()
	}
	mv = h.get()
	b := member(mv, "b")
	if b.Message != first {
		t.Fatalf("the message changed between passes:\n%s\n%s", first, b.Message)
	}
	if strings.Count(b.Message, "restores failed in a row") != 1 || strings.Count(b.Message, "first:") != 1 || strings.Count(b.Message, "last:") != 1 {
		t.Fatalf("nested or incomplete message: %s", b.Message)
	}
	if !strings.Contains(b.Message, "first: differential "+diskPfx+"diff_1.bak failed: sql error 50001: the first real error") ||
		!strings.Contains(b.Message, "last: differential "+diskPfx+"diff_1.bak failed: sql error 50002: a later error") {
		t.Fatalf("message: %s", b.Message)
	}
	if b.FirstError == "" || b.LastError == "" || !strings.Contains(cond(mv, CondBlocked).Message, "50001") {
		t.Fatalf("status: %+v, condition %s", b, cond(mv, CondBlocked).Message)
	}
}

// (d) blockedMessage is built from its own fields only.
func TestBlockedMessageIsIdempotent(t *testing.T) {
	ms := &sqlv1alpha1.MoveMemberStatus{Failures: 5, FirstError: "e1", LastError: "e5"}
	for range 3 {
		ms.Message = blockedMessage(ms)
	}
	want := "5 restores failed in a row (first: e1; last: e5); set annotation " + AnnotationRetry + " to a new value to try again"
	if ms.Message != want {
		t.Fatalf("got %q", ms.Message)
	}
	ms.FirstError = "e5"
	if got := blockedMessage(ms); strings.Contains(got, "first:") {
		t.Fatalf("same first and last error named twice: %s", got)
	}
}

func TestBrokenChainErrorClass(t *testing.T) {
	for _, n := range []int32{3136, 3117, 4305, 4326} {
		if !brokenChainError(&SQLError{Number: n, Numbers: []int32{n, 3013}}) {
			t.Fatalf("%d is a broken-chain error", n)
		}
	}
	for _, n := range []int32{1205, 3201, 3257, 50000} {
		if brokenChainError(&SQLError{Number: n, Numbers: []int32{n, 3013}}) {
			t.Fatalf("%d is not a broken-chain error", n)
		}
	}
}

// fullB matches member b's full restores.
const fullB = ipB + " RESTORE DATABASE [" + tdb + "] FROM DISK = N'" + diskPfx + "full_1.bak'"

// countOnB counts the statements sent to member b that contain substr.
func countOnB(f *fakeSQL, substr string) int {
	n := 0
	for _, s := range f.execs(ipB) {
		if strings.Contains(s, substr) {
			n++
		}
	}
	return n
}

// Review of #76, finding 1: the auto reset's full is refused for space (InsufficientSpace). The
// member is Blocked with that reason, and on every later pass it goes back to the full: the old
// chain is never continued, no further reset is used up, and once the space is there the full
// restores WITH REPLACE, needing only what it grows over the copy's own files (6 GiB free is
// enough for the 1.5 GiB copy plus the 5 GiB reserve only because REPLACE reuses its files).
func TestAutoResetThenInsufficientSpaceNeverContinuesTheOldChain(t *testing.T) {
	h := newHarness(t, nil)
	h.fake.failNext(diffB, deadlock())
	h.fake.after = func(host, stmt string) {
		if host == ipB && strings.Contains(stmt, "full_1.bak") {
			h.fake.host(ipB).free = 1 << 30 // after b's first full: too little for any full
		}
	}
	mv := h.until("b blocked for space", 40, func(mv *sqlv1alpha1.SQLDatabaseMove) bool {
		b := member(mv, "b")
		return b.State == MemberBlocked && strings.Contains(b.Message, "InsufficientSpace")
	})
	b := member(mv, "b")
	if !b.RestartFromFull || b.AutoResets != 1 || b.LastApplied != nil {
		t.Fatalf("after the reset and the refused full: %+v", b)
	}
	if c := cond(mv, CondBlocked); c == nil || c.Status != metav1.ConditionTrue || !strings.Contains(c.Message, "InsufficientSpace") {
		t.Fatalf("the space problem must show in condition Blocked: %+v", c)
	}
	diffs, logs := countOnB(h.fake, "diff_1.bak"), countOnB(h.fake, "RESTORE LOG")
	for range 8 {
		h.step()
		b := member(h.get(), "b")
		if !b.RestartFromFull || b.AutoResets != 1 || b.LastApplied != nil || b.State == MemberFollowing {
			t.Fatalf("the old chain came back: %+v", b)
		}
	}
	if countOnB(h.fake, "diff_1.bak") != diffs || countOnB(h.fake, "RESTORE LOG") != logs {
		t.Fatalf("the old chain was continued on b: %v", h.fake.execs(ipB))
	}
	h.fake.mu.Lock()
	h.fake.after = nil
	h.fake.host(ipB).free = 6 << 30
	h.fake.mu.Unlock()
	mv = h.until("ready again", 40, ready)
	b = member(mv, "b")
	if b.RestartFromFull || b.State != MemberFollowing || countOnB(h.fake, "REPLACE") != 1 {
		t.Fatalf("b after the space came back: %+v; statements %v", b, h.fake.execs(ipB))
	}
}

// Finding 1 (fix B): REPLACE needs only the growth over the copy's own files at the same paths;
// files at other paths, or an unreadable copy (nil), count in full.
func TestBudgetCreditsTheReplacedCopy(t *testing.T) {
	files := []FileInfo{{LogicalName: "data", Type: "D", FileID: 1, Size: 10 << 30}, {LogicalName: "log", Type: "L", FileID: 2, Size: 2 << 30}}
	moves, err := MoveClauses("OMS_X", files, "/d/", "/l/")
	if err != nil {
		t.Fatal(err)
	}
	sp := &Space{DataFree: 8 << 30, LogFree: 8 << 30, SameVolume: true}
	if need, why := budget(sp, files, moves, nil, 0, 5); why == "" || need != 12<<30 {
		t.Fatalf("without a copy: need %d, why %q", need, why)
	}
	same := map[string]int64{strings.ToLower(moves[0].To): 10 << 30, strings.ToLower(moves[1].To): 1 << 30}
	if need, why := budget(sp, files, moves, same, 0, 5); why != "" || need != 1<<30 {
		t.Fatalf("over the own copy: need %d, why %q", need, why)
	}
	elsewhere := map[string]int64{"/other/oms_x_data.mdf": 10 << 30}
	if need, _ := budget(sp, files, moves, elsewhere, 0, 5); need != 12<<30 {
		t.Fatalf("files at other paths must not be credited: need %d", need)
	}
}

// Finding 1 (fix B): an unreadable copy is counted in full (InsufficientSpace, not a guess).
func TestReplaceBudgetWithUnreadableCopyIsConservative(t *testing.T) {
	h := newHarness(t, nil)
	h.until("ready", 40, ready)
	h.fake.mu.Lock()
	h.fake.copyFilesErr = &SQLError{Number: 1222, Message: "Lock request time out period exceeded."}
	h.fake.host(ipB).free = 6 << 30
	h.fake.mu.Unlock()
	h.update(func(mv *sqlv1alpha1.SQLDatabaseMove) { mv.Annotations = map[string]string{AnnotationResetChain: "1"} })
	mv := h.until("b blocked for space", 20, func(mv *sqlv1alpha1.SQLDatabaseMove) bool {
		return strings.Contains(member(mv, "b").Message, "InsufficientSpace")
	})
	if b := member(mv, "b"); !b.RestartFromFull {
		t.Fatalf("%+v", b)
	}
	h.fake.mu.Lock()
	h.fake.copyFilesErr = nil
	h.fake.mu.Unlock()
	h.until("ready again", 40, ready)
}

// Review of #76, finding 2: a full that keeps failing is capped like the chain's restores.
// Deadlocks count against the deadlock cap first; then maxMemberFailures failures block the member
// and no further RESTORE is sent until the retry annotation.
func TestFullRestoreFailuresAreCapped(t *testing.T) {
	h := newHarness(t, nil)
	errs := make([]error, 0, 22)
	errs = append(errs, deadlock(), deadlock())
	for range 20 {
		errs = append(errs, &SQLError{Number: 3183, Numbers: []int32{3183, 3013}, Message: "RESTORE detected an error on page (1:42)"})
	}
	h.fake.failNext(fullB, errs...)
	mv := h.until("b blocked", 80, func(mv *sqlv1alpha1.SQLDatabaseMove) bool { return member(mv, "b").State == MemberBlocked })
	b := member(mv, "b")
	if b.Deadlocks != 2 || b.Failures != maxMemberFailures {
		t.Fatalf("deadlocks %d failures %d: %+v", b.Deadlocks, b.Failures, b)
	}
	if !strings.Contains(b.Message, "first: ") || !strings.Contains(b.Message, "1205") || !strings.Contains(b.Message, "3183") {
		t.Fatalf("message: %s", b.Message)
	}
	sent := countOnB(h.fake, "full_1.bak")
	if sent != 2+maxMemberFailures {
		t.Fatalf("%d full restores sent to b, want %d", sent, 2+maxMemberFailures)
	}
	for range 6 {
		h.step()
	}
	if n := countOnB(h.fake, "full_1.bak"); n != sent {
		t.Fatalf("full restores kept being sent while blocked: %d after %d", n, sent)
	}
	if c := cond(h.get(), CondBlocked); c == nil || c.Status != metav1.ConditionTrue {
		t.Fatalf("not blocked: %+v", c)
	}
	// With the fault gone, the retry annotation lets it try again.
	h.fake.mu.Lock()
	h.fake.failOnce[fullB] = nil
	h.fake.mu.Unlock()
	h.update(func(mv *sqlv1alpha1.SQLDatabaseMove) { mv.Annotations = map[string]string{AnnotationRetry: "1"} })
	h.until("ready after the retry", 60, ready)
}

// Review of #76, finding 4: the capacity sample and the group's volume read never apply
// sys.dm_os_volume_stats to a database that is not ONLINE, and run LOW with a lock timeout.
func TestCapacityAndVolumeQueriesSkipRestoringDatabases(t *testing.T) {
	for name, q := range map[string]string{"capacity.SampleSQL": capacity.SampleSQL, "group.VolumeSQL": group.VolumeSQL} {
		for _, want := range []string{"SET DEADLOCK_PRIORITY LOW;", "SET LOCK_TIMEOUT 5000;"} {
			if !strings.Contains(q, want) {
				t.Fatalf("%s lacks %q", name, want)
			}
		}
		if strings.Contains(q, "master_files mf CROSS APPLY") || strings.Contains(q, "master_files AS f CROSS APPLY") {
			t.Fatalf("%s applies sys.dm_os_volume_stats to every file:\n%s", name, q)
		}
	}
	if !strings.Contains(capacity.SampleSQL, "d.state = 0") || !strings.Contains(capacity.SampleSQL, "FROM @f f CROSS APPLY sys.dm_os_volume_stats") {
		t.Fatalf("capacity.SampleSQL:\n%s", capacity.SampleSQL)
	}
	if !strings.Contains(group.VolumeSQL, "sys.dm_os_volume_stats(1, 1)") {
		t.Fatalf("group.VolumeSQL:\n%s", group.VolumeSQL)
	}
}

// Re-review of #76, follow-up 1: RESTORE FILELISTONLY failing (the backup store unreachable for a
// while) is not a failed restore: the member is retried every pass, never Blocked, no failure is
// counted, and it restores once the file list reads again.
func TestFileListFailuresDoNotBlockTheMember(t *testing.T) {
	h := newHarness(t, nil)
	h.fake.mu.Lock()
	h.fake.fileListFails = map[string]int{ipB: 2*maxMemberFailures + 2}
	h.fake.mu.Unlock()
	for range 2*maxMemberFailures + 2 {
		h.step()
		b := member(h.get(), "b")
		if b.State == MemberBlocked || b.Failures != 0 {
			t.Fatalf("a file-list failure blocked or counted: %+v", b)
		}
	}
	if b := member(h.get(), "b"); !strings.Contains(b.Message, "RESTORE FILELISTONLY failed") {
		t.Fatalf("the file-list failure is not reported: %+v", b)
	}
	h.until("ready once the file list reads", 60, ready)
}

// Re-review of #76, follow-up 2: a member an earlier operator version left in State=Reset (no
// restartFromFull) whose full is then refused for space never continues the old chain, and its
// full goes out once the space is there.
func TestLegacyResetMemberRefusedForSpaceNeverContinuesTheOldChain(t *testing.T) {
	h := newHarness(t, nil)
	h.until("ready", 40, ready)
	mv := h.get()
	for i := range mv.Status.Members {
		if mv.Status.Members[i].Member == "b" {
			m := &mv.Status.Members[i]
			m.State, m.LastApplied, m.Failures, m.Message, m.RestartFromFull = MemberReset, nil, 0, "", false
		}
	}
	if err := k8sClient.Status().Update(context.Background(), mv); err != nil {
		t.Fatal(err)
	}
	h.fake.mu.Lock()
	h.fake.host(ipB).free = 1 << 30
	h.fake.mu.Unlock()
	h.write(5)
	h.fake.takeBackup(srcHost, TypeLog, diskPfx+"log_4.trn", h.clock())
	h.tick(2 * time.Minute)
	logs, fulls := countOnB(h.fake, "RESTORE LOG"), countOnB(h.fake, "full_1.bak")
	for range 8 {
		h.step()
		if b := member(h.get(), "b"); b.State == MemberFollowing || b.LastApplied != nil {
			t.Fatalf("the old chain came back: %+v", b)
		}
	}
	if b := member(h.get(), "b"); b.State != MemberBlocked || !strings.Contains(b.Message, "InsufficientSpace") || !b.RestartFromFull {
		t.Fatalf("b: %+v", b)
	}
	if countOnB(h.fake, "RESTORE LOG") != logs || countOnB(h.fake, "full_1.bak") != fulls {
		t.Fatalf("statements sent to b while its full is refused: %v", h.fake.execs(ipB))
	}
	h.fake.mu.Lock()
	h.fake.host(ipB).free = 100 << 30
	h.fake.mu.Unlock()
	h.until("ready again", 40, ready)
	if n := countOnB(h.fake, "full_1.bak"); n != fulls+1 {
		t.Fatalf("full restores sent to b after the space came back: %d, want 1", n-fulls)
	}
}
