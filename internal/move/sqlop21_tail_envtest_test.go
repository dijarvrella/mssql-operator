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
		if c := cond(mv, CondBlocked); c != nil && c.Reason == "StatusMismatch" {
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
