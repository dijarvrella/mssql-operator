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

import (
	"context"
	"errors"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
)

// sourceRecoveries returns the RESTORE ... WITH RECOVERY statements sent to the source.
func sourceRecoveries(f *fakeSQL) []string {
	var out []string
	for _, s := range sourceWrites(f) {
		if strings.HasPrefix(s, "RESTORE DATABASE") && strings.Contains(s, "WITH RECOVERY") {
			out = append(out, s)
		}
	}
	return out
}

// Review 2 of #51 (blocker): the status lost recoverSentTo, the record holds it, and the member it
// was sent to cannot be read. The requested rollback takes the record's facts and never recovers
// the source while that member may hold a writable copy with post-publish writes.
func TestRollbackNeverRecoversTheSourceBesideAnUnreadableRecoveredMember(t *testing.T) {
	h := newHarness(t, nil)
	h.until("ready", 40, ready)
	h.requestCutover(true)
	h.update(func(mv *sqlv1alpha1.SQLDatabaseMove) { mv.Spec.Cutover.TenantStopped = true })
	h.until("recovered", 60, func(mv *sqlv1alpha1.SQLDatabaseMove) bool {
		c := mv.Status.Cutover
		return c != nil && c.RecoveredAt != nil && c.RecoverSentTo == "b"
	})
	// The group the cutover may already have created is gone (a person deleted it), so the rollback
	// meets the member question itself.
	_ = k8sClient.Delete(context.Background(), &sqlv1alpha1.SQLDatabaseGroup{ObjectMeta: metav1.ObjectMeta{Name: groupName, Namespace: h.ns}})
	// The status loses the recovery (an edit, a restore of the object); the record keeps it.
	mv := h.get()
	mv.Status.Cutover.RecoverSentTo = ""
	if err := k8sClient.Status().Update(context.Background(), mv); err != nil {
		t.Fatal(err)
	}
	h.fake.mu.Lock()
	h.fake.failRead[ipB] = errors.New("connection failed")
	h.fake.mu.Unlock()
	h.update(func(mv *sqlv1alpha1.SQLDatabaseMove) {
		mv.Spec.Rollback = sqlv1alpha1.MoveRollbackSpec{Requested: true, AllowSourceRecovery: true, Reason: "review 2 of #51"}
	})
	for range 15 {
		h.step()
	}
	mv = h.get()
	if n := sourceRecoveries(h.fake); len(n) != 0 {
		t.Fatalf("the source was recovered while the recovered member b could not be read: %v", n)
	}
	if d := h.fake.db(srcHost); d.state != stateRESTORING {
		t.Fatalf("the source is %s, want RESTORING", d.state)
	}
	if mv.Status.Cutover.RecoverSentTo != "b" || !strings.Contains(h.rec.all(), "StatusRestoredFromRecord") {
		t.Fatalf("the record's RECOVER must be restored into the status: %q", mv.Status.Cutover.RecoverSentTo)
	}
	c := cond(mv, CondBlocked)
	if c == nil || c.Status != "True" || !strings.Contains(c.Message, "b cannot be read") {
		t.Fatalf("a condition must name the unreadable member: %+v", c)
	}
}

// Review 2 of #51 (major), proven: the failed attempt's transition did take effect (the source is
// RESTORING, its redo start LSN is the file's last LSN, msdb shows nothing later): the file is the
// tail and the cutover completes with one tail statement.
func TestOrphanedTailProvenByTheSourceIsTheTail(t *testing.T) {
	h := newHarness(t, nil)
	h.until("ready", 40, ready)
	h.fake.mu.Lock()
	h.fake.orphanTail, h.fake.orphanRestoring = 1, true
	h.fake.mu.Unlock()
	h.requestCutover(true)
	h.update(func(mv *sqlv1alpha1.SQLDatabaseMove) { mv.Spec.Cutover.TenantStopped = true })
	h.untilNoMismatch("group created", 80, func(mv *sqlv1alpha1.SQLDatabaseMove) bool {
		return mv.Status.Cutover != nil && mv.Status.Cutover.GroupCreated
	})
	h.step()
	h.groupHealthy()
	mv := h.untilNoMismatch("cut over", 40, func(mv *sqlv1alpha1.SQLDatabaseMove) bool { return mv.Status.Phase == PhaseCutOver })
	if c := mv.Status.Cutover; c.TailAttempt != 1 || !strings.HasSuffix(c.TailURL, "_1.trn") || c.Tail == nil {
		t.Fatalf("the proven file must be the tail: attempt %d, %s %+v", c.TailAttempt, c.TailURL, c.Tail)
	}
	if n := len(tailStatements(h.fake)); n != 1 {
		t.Fatalf("tail statements %d, want 1", n)
	}
}

// Review 2 of #51 (major), not proven: after the failed attempt someone else took a NORECOVERY log
// backup; the source is RESTORING beyond the orphaned file. The file is part of the chain, not
// the tail: the cutover holds (TailOutcomeUnknown), no second tail, nothing recovered.
func TestOrphanedTailNotProvenWhenALaterBackupExists(t *testing.T) {
	h := newHarness(t, nil)
	h.until("ready", 40, ready)
	h.fake.mu.Lock()
	h.fake.orphanTail, h.fake.foreignTail = 1, diskPfx+"someone-else.trn"
	h.fake.mu.Unlock()
	h.requestCutover(true)
	h.update(func(mv *sqlv1alpha1.SQLDatabaseMove) { mv.Spec.Cutover.TenantStopped = true })
	mv := h.untilNoMismatch("held", 40, func(mv *sqlv1alpha1.SQLDatabaseMove) bool {
		c := cond(mv, CondBlocked)
		return c != nil && c.Reason == ReasonTailOutcomeUnknown
	})
	// Either proof fails: the later backup ends the known chain beyond the file, or the source's
	// redo start LSN is not the file's.
	if m := cond(mv, CondBlocked).Message; !strings.Contains(m, "redo start LSN") && !strings.Contains(m, "later log backup") &&
		!strings.Contains(m, "does not continue the chain") {
		t.Fatalf("the message must say what is not proven: %s", m)
	}
	if mv.Status.Cutover.Tail != nil || mv.Status.Cutover.Step != StepTailLogBackup {
		t.Fatalf("no tail may be taken as proven: step %s tail %+v", mv.Status.Cutover.Step, mv.Status.Cutover.Tail)
	}
	for range 5 {
		h.step()
	}
	if n := len(tailStatements(h.fake)); n != 1 {
		t.Fatalf("tail statements %d, want 1", n)
	}
	for _, host := range []string{ipA, ipB, ipC} {
		for _, s := range h.fake.execs(host) {
			if strings.Contains(s, "WITH RECOVERY") {
				t.Fatalf("%s recovered: %s", host, s)
			}
		}
	}
}

// Review 2 of #51 (minor): no file at the failed attempt's device while a BACKUP of the database
// is still running on the source (an operator restart mid-statement) is not absence: the cutover
// waits, then retries once the BACKUP has ended.
func TestAbsentTailWhileABackupRunsWaits(t *testing.T) {
	h := newHarness(t, nil)
	h.until("ready", 40, ready)
	h.fake.mu.Lock()
	h.fake.failTail, h.fake.backupRunning = 1, true
	h.fake.mu.Unlock()
	h.requestCutover(true)
	h.update(func(mv *sqlv1alpha1.SQLDatabaseMove) { mv.Spec.Cutover.TenantStopped = true })
	h.untilNoMismatch("waiting for the BACKUP", 40, func(mv *sqlv1alpha1.SQLDatabaseMove) bool {
		c := cond(mv, CondBlocked)
		return c != nil && c.Reason == "TailBackupRunning"
	})
	if rec := h.record(); len(rec.TailExamined) != 0 {
		t.Fatalf("the device must not be recorded as examined while a BACKUP runs: %v", rec.TailExamined)
	}
	h.fake.mu.Lock()
	h.fake.backupRunning = false
	h.fake.mu.Unlock()
	h.untilNoMismatch("retried", 20, func(mv *sqlv1alpha1.SQLDatabaseMove) bool {
		return mv.Status.Cutover != nil && mv.Status.Cutover.TailAttempt == 2
	})
}

// Review 2 of #51 (minor): DEADLOCK_PRIORITY HIGH leads REMOVE DATABASE and the tail batch on the
// source. SQLOP-32: it also leads every RESTORE of a member's copy (full, differential, log; the
// pre-seed and the cutover's tail) and the recovery of the preferred primary, and nothing else
// sent to a member.
func TestDeadlockPriorityOnSourceStateChangesAndMemberRestores(t *testing.T) {
	h := newHarness(t, nil)
	h.until("ready", 40, ready)
	h.requestCutover(true)
	h.update(func(mv *sqlv1alpha1.SQLDatabaseMove) { mv.Spec.Cutover.TenantStopped = true })
	h.until("tail applied", 60, func(mv *sqlv1alpha1.SQLDatabaseMove) bool {
		return mv.Status.Cutover != nil && mv.Status.Cutover.TailAppliedAt != nil
	})
	h.fake.mu.Lock()
	defer h.fake.mu.Unlock()
	var remove, tail bool
	kinds := map[string]bool{}
	for _, c := range h.fake.calls {
		high := strings.HasPrefix(c.Guard, DeadlockPriority)
		switch {
		case c.Host == srcHost && strings.HasPrefix(c.Stmt, "ALTER AVAILABILITY GROUP"):
			remove = high
		case c.Host == srcHost && strings.HasPrefix(c.Stmt, "BACKUP LOG"):
			tail = high
		case c.Host != srcHost && strings.HasPrefix(c.Stmt, "RESTORE "):
			if !c.High {
				t.Fatalf("a member restore runs without DEADLOCK_PRIORITY HIGH: %s", c.Stmt)
			}
			if reRecover.MatchString(c.Stmt) {
				kinds["recovery"] = true
				continue
			}
			m := reRestoreDB.FindStringSubmatch(c.Stmt)
			if m == nil {
				m = reRestoreLog.FindStringSubmatch(c.Stmt)
			}
			if b, ok := h.fake.store[m[2]]; ok {
				kinds[b.Type] = true
			}
			if strings.Contains(c.Stmt, "_tail_") {
				kinds["tail"] = true
			}
		case c.Host != srcHost && (c.High || strings.Contains(c.Guard, "DEADLOCK_PRIORITY") || strings.Contains(c.Stmt, "DEADLOCK_PRIORITY")):
			t.Fatalf("a member statement other than a restore carries the deadlock priority: %s", c.Stmt)
		}
	}
	if !remove || !tail {
		t.Fatalf("REMOVE %v, tail %v: both must run with DEADLOCK_PRIORITY HIGH", remove, tail)
	}
	for _, k := range []string{TypeFull, TypeDiff, TypeLog, "tail", "recovery"} {
		if !kinds[k] {
			t.Fatalf("no member restore of kind %q was seen (seen: %v)", k, kinds)
		}
	}
}

// Review 3 of #51: the status loses status.cutover.tail after the rollback started. Nothing
// dereferences the missing tail; the rollback reads it again from the source's msdb and ends.
func TestRollbackRediscoversATailLostMidway(t *testing.T) {
	h := newHarness(t, nil)
	h.fake.setFail("RESTORE LOG [OMS_SkoolKraft] FROM DISK = N'"+diskPfx+"OMS_SkoolKraft_tail_", &SQLError{Number: 50000, Message: "injected"})
	h.startCutover()
	h.until("stuck applying the tail", 80, func(mv *sqlv1alpha1.SQLDatabaseMove) bool {
		return mv.Status.Cutover != nil && mv.Status.Cutover.Step == StepApplyTail && mv.Status.Cutover.Tail != nil
	})
	h.update(func(mv *sqlv1alpha1.SQLDatabaseMove) {
		mv.Spec.Rollback = sqlv1alpha1.MoveRollbackSpec{Requested: true}
	})
	h.until("rollback started, waiting for allowSourceRecovery", 10, func(mv *sqlv1alpha1.SQLDatabaseMove) bool {
		return mv.Status.Rollback != nil && blockedReason(mv) == "SourceRecoveryNotAllowed"
	})
	mv := h.get()
	tail := mv.Status.Cutover.TailURL
	mv.Status.Cutover.Tail = nil
	if err := k8sClient.Status().Update(context.Background(), mv); err != nil {
		t.Fatal(err)
	}
	h.step()
	if mv := h.get(); mv.Status.Cutover.Tail == nil || mv.Status.Cutover.TailURL != tail {
		t.Fatalf("the tail must be read again from the source's msdb: %s %+v", mv.Status.Cutover.TailURL, mv.Status.Cutover.Tail)
	}
	h.update(func(mv *sqlv1alpha1.SQLDatabaseMove) { mv.Spec.Rollback.AllowSourceRecovery = true })
	h.until("rolled back", 10, func(mv *sqlv1alpha1.SQLDatabaseMove) bool { return mv.Status.Phase == PhaseRolledBack })
	if d := h.fake.db(srcHost); d.state != stateONLINE {
		t.Fatalf("the source is %s, want ONLINE", d.state)
	}
}

// Review 3 of #51 (person's action): after the tail, a person recovers member a by hand (the
// manual way forward), a becomes unreadable, and a rollback with allowSourceRecovery is asked
// for. The source stays RESTORING until a is listed in spec.rollback.lostMembers.
func TestRollbackAfterTailHoldsForAnUnreadableMember(t *testing.T) {
	h := newHarness(t, nil)
	h.fake.setFail("RESTORE LOG [OMS_SkoolKraft] FROM DISK = N'"+diskPfx+"OMS_SkoolKraft_tail_", &SQLError{Number: 50000, Message: "injected"})
	h.startCutover()
	h.until("stuck applying the tail", 80, func(mv *sqlv1alpha1.SQLDatabaseMove) bool {
		return mv.Status.Cutover != nil && mv.Status.Cutover.Step == StepApplyTail && mv.Status.Cutover.Tail != nil
	})
	h.fake.mu.Lock()
	h.fake.host(ipA).dbs[tdb].state = stateONLINE // recovered by hand
	h.fake.failRead[ipA] = errors.New("node lost")
	h.fake.mu.Unlock()
	h.update(func(mv *sqlv1alpha1.SQLDatabaseMove) {
		mv.Spec.Rollback = sqlv1alpha1.MoveRollbackSpec{Requested: true, AllowSourceRecovery: true}
	})
	for range 10 {
		h.step()
	}
	if n := sourceRecoveries(h.fake); len(n) != 0 {
		t.Fatalf("the source was recovered while a could not be read: %v", n)
	}
	if c := cond(h.get(), CondBlocked); c == nil || !strings.Contains(c.Message, "a (") || !strings.Contains(c.Message, "spec.rollback.lostMembers") {
		t.Fatalf("the condition must name a and the way out: %+v", c)
	}
	h.update(func(mv *sqlv1alpha1.SQLDatabaseMove) {
		mv.Spec.Rollback.LostMembers = []sqlv1alpha1.MoveLostMember{{Member: "a", By: "on-call", Reason: "recovered by hand, pod stopped", PodPreventedFromRestarting: true}}
	})
	h.until("rolled back", 10, func(mv *sqlv1alpha1.SQLDatabaseMove) bool { return mv.Status.Phase == PhaseRolledBack })
}

// Review 3 of #51: no file at the failed attempt's device is not absence when the member cannot
// read the backup location at all (on disk an unmounted path reads like a missing file): the
// cutover holds, no second tail.
func TestAbsenceNeedsAReadableLocation(t *testing.T) {
	h := newHarness(t, nil)
	h.until("ready", 40, ready)
	h.fake.mu.Lock()
	h.fake.failTail, h.fake.storeUnreadable = 1, true
	h.fake.mu.Unlock()
	h.requestCutover(true)
	h.update(func(mv *sqlv1alpha1.SQLDatabaseMove) { mv.Spec.Cutover.TenantStopped = true })
	mv := h.untilNoMismatch("held", 40, func(mv *sqlv1alpha1.SQLDatabaseMove) bool {
		c := cond(mv, CondBlocked)
		return c != nil && c.Reason == ReasonTailOutcomeUnknown
	})
	if m := cond(mv, CondBlocked).Message; !strings.Contains(m, "the backup location is not readable") {
		t.Fatalf("%s", m)
	}
	if mv.Status.Cutover.TailAttempt != 1 {
		t.Fatalf("no second tail may be taken: attempt %d", mv.Status.Cutover.TailAttempt)
	}
	// The location reads again: the absence is proven and the retry follows.
	h.fake.mu.Lock()
	h.fake.storeUnreadable = false
	h.fake.mu.Unlock()
	h.untilNoMismatch("retried", 20, func(mv *sqlv1alpha1.SQLDatabaseMove) bool {
		return mv.Status.Cutover != nil && mv.Status.Cutover.TailAttempt == 2
	})
}
