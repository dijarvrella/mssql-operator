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
	"encoding/json"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
)

// record reads the operator's record of the harness's move.
func (h *harness) record() ledgerRecord {
	h.t.Helper()
	cm := &corev1.ConfigMap{}
	if err := k8sClient.Get(context.Background(), types.NamespacedName{Name: "sqlop-move-move-skoolkraft", Namespace: h.ns}, cm); err != nil {
		h.t.Fatal(err)
	}
	var rec ledgerRecord
	if err := json.Unmarshal([]byte(cm.Data[ledgerKey]), &rec); err != nil {
		h.t.Fatal(err)
	}
	return rec
}

// untilNoMismatch is until, failing at once on a StatusMismatch.
func (h *harness) untilNoMismatch(what string, n int, pred func(*sqlv1alpha1.SQLDatabaseMove) bool) *sqlv1alpha1.SQLDatabaseMove {
	h.t.Helper()
	return h.until(what, n, func(mv *sqlv1alpha1.SQLDatabaseMove) bool {
		if c := cond(mv, CondBlocked); c != nil && c.Reason == ReasonStatusMismatch {
			h.t.Fatalf("StatusMismatch: %s", c.Message)
		}
		return pred(mv)
	})
}

func tailStatements(f *fakeSQL) []string {
	var out []string
	for _, s := range sourceWrites(f) {
		if strings.HasPrefix(s, "BACKUP LOG") {
			out = append(out, s)
		}
	}
	return out
}

// SQLOP-21 (4), dev 2026-11-24 15:53Z: the first tail-log backup failed (msg 3013, deadlock); the
// retry wrote a new device to the status and succeeded, but the record kept the first device and
// the next pass stopped the cutover with StatusMismatch, the tenant stopped and the source
// RESTORING outside its group. The retry's device is recorded before its statement and the
// cutover completes.
func TestTailRetryRecordsTheNewDevice(t *testing.T) {
	h := newHarness(t, nil)
	h.until("ready", 40, ready)
	h.fake.setFail("BACKUP LOG [OMS_SkoolKraft]", &SQLError{Number: 3013, Numbers: []int32{1205, 3013}, Message: "BACKUP LOG is terminating abnormally."})
	h.requestCutover(true)
	h.update(func(mv *sqlv1alpha1.SQLDatabaseMove) { mv.Spec.Cutover.TenantStopped = true })
	h.untilNoMismatch("the first tail failed", 40, func(mv *sqlv1alpha1.SQLDatabaseMove) bool {
		c := mv.Status.Cutover
		return c != nil && c.Step == StepTailLogBackup && c.TailAttempt == 1 && c.Attempts >= 1
	})
	first := h.get().Status.Cutover.TailURL
	h.fake.setFail("BACKUP LOG [OMS_SkoolKraft]", nil)
	h.untilNoMismatch("group created", 60, func(mv *sqlv1alpha1.SQLDatabaseMove) bool {
		return mv.Status.Cutover != nil && mv.Status.Cutover.GroupCreated
	})
	h.step()
	h.groupHealthy()
	mv := h.untilNoMismatch("cut over", 40, func(mv *sqlv1alpha1.SQLDatabaseMove) bool { return mv.Status.Phase == PhaseCutOver })
	c := mv.Status.Cutover
	if c.TailURL == first || !strings.HasSuffix(c.TailURL, "_2.trn") || c.Tail == nil {
		t.Fatalf("the tail must be the retry's device: first %s, now %s, tail %+v", first, c.TailURL, c.Tail)
	}
	rec := h.record()
	if got := rec.tails(); len(got) != 2 || got[0] != first || got[1] != c.TailURL {
		t.Fatalf("the record must hold both devices in order: %v", got)
	}
	if c := cond(mv, CondOutsideGroup); c != nil && c.Status == "True" {
		t.Fatalf("SourceOutsideGroup still True after the tail: %s", c.Message)
	}
}

// SQLOP-21 (4): the tail ran but its response was lost. The step finds the backup in the
// source's msdb and takes no second tail.
func TestTailLostResponseTakesNoSecondTail(t *testing.T) {
	h := newHarness(t, nil)
	h.until("ready", 40, ready)
	h.fake.mu.Lock()
	h.fake.lostTail = 1
	h.fake.mu.Unlock()
	h.requestCutover(true)
	h.update(func(mv *sqlv1alpha1.SQLDatabaseMove) { mv.Spec.Cutover.TenantStopped = true })
	h.untilNoMismatch("group created", 60, func(mv *sqlv1alpha1.SQLDatabaseMove) bool {
		return mv.Status.Cutover != nil && mv.Status.Cutover.GroupCreated
	})
	h.step()
	h.groupHealthy()
	h.untilNoMismatch("cut over", 40, func(mv *sqlv1alpha1.SQLDatabaseMove) bool { return mv.Status.Phase == PhaseCutOver })
	if n := len(tailStatements(h.fake)); n != 1 {
		t.Fatalf("tail-log backups sent: %d, want 1: %v", n, tailStatements(h.fake))
	}
}

// A record written before this change (one device in tailURL, no tailURLs) still matches its
// status, and a retry adds to it.
func TestTailRecordOfOneDevice(t *testing.T) {
	rec := &ledgerRecord{TailURL: "a_1.trn"}
	if d := ledgerDiff(rec, ledgerRecord{TailURL: "a_1.trn"}); d != "" {
		t.Fatalf("diff %s", d)
	}
	if d := ledgerDiff(rec, ledgerRecord{TailURL: "a_2.trn"}); !strings.Contains(d, "tailURL") {
		t.Fatalf("an unrecorded device must differ: %q", d)
	}
	if d := ledgerDiff(rec, ledgerRecord{}); !strings.Contains(d, "tailURL") {
		t.Fatalf("a lost device must differ: %q", d)
	}
	rec.TailURLs = []string{"a_1.trn", "a_2.trn"}
	if d := ledgerDiff(rec, ledgerRecord{TailURL: "a_2.trn"}); d != "" {
		t.Fatalf("a recorded retry device: %s", d)
	}
	if d := ledgerDiff(rec, ledgerRecord{TailURL: "a_1.trn"}); d != "" {
		t.Fatalf("the first device (status not yet updated after the record): %s", d)
	}
}

// setRecord replaces the operator's record of the harness's move.
func (h *harness) setRecord(fn func(*ledgerRecord)) {
	h.t.Helper()
	cm := &corev1.ConfigMap{}
	if err := k8sClient.Get(context.Background(), types.NamespacedName{Name: "sqlop-move-move-skoolkraft", Namespace: h.ns}, cm); err != nil {
		h.t.Fatal(err)
	}
	var rec ledgerRecord
	if err := json.Unmarshal([]byte(cm.Data[ledgerKey]), &rec); err != nil {
		h.t.Fatal(err)
	}
	fn(&rec)
	raw, _ := json.Marshal(rec)
	cm.Data = map[string]string{ledgerKey: string(raw)}
	if err := k8sClient.Update(context.Background(), cm); err != nil {
		h.t.Fatal(err)
	}
}

// SQLOP-21 (4a), dev 2026-11-24 15:53Z: the first tail-log backup wrote its whole file (the log
// was backed up and truncated) and then failed with msg 3013; msdb has no row for it and the
// source stayed ONLINE; the retry's tail starts where the file ends. The file is read, recorded as
// part of the chain, and every member applies it before the retry's tail: the cutover completes.
func TestTailOrphanFileIsPartOfTheChain(t *testing.T) {
	h := newHarness(t, nil)
	h.until("ready", 40, ready)
	h.fake.mu.Lock()
	h.fake.orphanTail = 1
	h.fake.mu.Unlock()
	h.requestCutover(true)
	h.update(func(mv *sqlv1alpha1.SQLDatabaseMove) { mv.Spec.Cutover.TenantStopped = true })
	h.untilNoMismatch("group created", 80, func(mv *sqlv1alpha1.SQLDatabaseMove) bool {
		return mv.Status.Cutover != nil && mv.Status.Cutover.GroupCreated
	})
	h.step()
	h.groupHealthy()
	mv := h.untilNoMismatch("cut over", 40, func(mv *sqlv1alpha1.SQLDatabaseMove) bool { return mv.Status.Phase == PhaseCutOver })
	rec := h.record()
	tails := rec.tails()
	if len(tails) != 2 || len(rec.ChainExtras) != 1 || rec.ChainExtras[0].Devices[0] != tails[0] || mv.Status.Cutover.TailURL != tails[1] {
		t.Fatalf("record: tails %v, chain extras %+v, status tail %s", tails, rec.ChainExtras, mv.Status.Cutover.TailURL)
	}
	if !strings.Contains(h.rec.all(), "TailFileAdopted") {
		t.Fatal("no TailFileAdopted event")
	}
	// Every member applied the orphan file, then the retry's tail, in that order.
	for _, host := range []string{ipA, ipB, ipC} {
		i1, i2 := -1, -1
		for i, s := range h.fake.execs(host) {
			if strings.Contains(s, tails[0]) {
				i1 = i
			}
			if strings.Contains(s, tails[1]) {
				i2 = i
			}
		}
		if i1 < 0 || i2 < 0 || i1 > i2 {
			t.Fatalf("%s: the orphan file (at %d) must be applied before the retry's tail (at %d): %v", host, i1, i2, h.fake.execs(host))
		}
	}
	if n := len(tailStatements(h.fake)); n != 2 {
		t.Fatalf("tail-log backups sent: %d, want 2", n)
	}
}

// SQLOP-21 (4d), the exact dev sequence: attempt 1 writes its file and reports 3013 without an
// msdb row, attempt 2 succeeds, the record (as the operator before this fix kept it) names only
// attempt 1, the next pass stops with StatusMismatch before the cutover recorded the tail; a
// rollback with allowSourceRecovery is requested. The rollback goes on, finds the tail in the
// source's msdb, and recovers the source (no member copy was ever recovered).
func TestRollbackAfterStatusMismatchFindsTheTail(t *testing.T) {
	h := newHarness(t, nil)
	h.until("ready", 40, ready)
	h.fake.mu.Lock()
	h.fake.orphanTail = 1
	h.fake.mu.Unlock()
	h.requestCutover(true)
	h.update(func(mv *sqlv1alpha1.SQLDatabaseMove) { mv.Spec.Cutover.TenantStopped = true })
	h.until("the first tail failed", 40, func(mv *sqlv1alpha1.SQLDatabaseMove) bool {
		c := mv.Status.Cutover
		return c != nil && c.TailAttempt == 1 && c.Attempts >= 1
	})
	block := make(chan struct{})
	h.fake.mu.Lock()
	h.fake.blockTail = block
	h.fake.mu.Unlock()
	h.until("the retry started", 20, func(mv *sqlv1alpha1.SQLDatabaseMove) bool {
		return mv.Status.Cutover != nil && mv.Status.Cutover.TailAttempt == 2
	})
	rec := h.record()
	first := rec.tails()[0]
	// The record as the operator before this fix left it: only the first device, nothing adopted.
	h.setRecord(func(l *ledgerRecord) { l.TailURL, l.TailURLs, l.ChainExtras, l.TailExamined = first, nil, nil, nil })
	h.fake.mu.Lock()
	h.fake.blockTail = nil
	h.fake.mu.Unlock()
	close(block)
	mv := h.until(ReasonStatusMismatch, 10, func(mv *sqlv1alpha1.SQLDatabaseMove) bool {
		c := cond(mv, CondBlocked)
		return c != nil && c.Reason == ReasonStatusMismatch
	})
	if mv.Status.Cutover.Tail != nil {
		t.Fatal("setup: the cutover recorded the tail before the mismatch")
	}
	if d := h.fake.db(srcHost); d.state != stateRESTORING {
		t.Fatalf("setup: the source is %s, want RESTORING after the retry's tail", d.state)
	}
	h.update(func(mv *sqlv1alpha1.SQLDatabaseMove) {
		mv.Spec.Rollback = sqlv1alpha1.MoveRollbackSpec{Requested: true, AllowSourceRecovery: true, Reason: "dev 2026-11-24 move 3"}
	})
	mv = h.until("rolled back", 40, func(mv *sqlv1alpha1.SQLDatabaseMove) bool { return mv.Status.Phase == PhaseRolledBack })
	if d := h.fake.db(srcHost); d.state != stateONLINE {
		t.Fatalf("the source is %s after the rollback, want ONLINE", d.state)
	}
	if !strings.Contains(h.rec.all(), "TailLogBackupFound") || !strings.HasSuffix(mv.Status.Cutover.TailURL, "_2.trn") {
		t.Fatalf("the rollback must find the retry's tail in msdb: tail %s", mv.Status.Cutover.TailURL)
	}
	if n := len(tailStatements(h.fake)); n != 2 {
		t.Fatalf("tail-log backups sent: %d, want 2", n)
	}
}
