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
