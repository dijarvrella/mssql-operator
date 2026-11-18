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

// Regression tests for the second review round of PR #25.

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
)

// Finding 4: a missing or invalid allowlist file disables only the move controller's source
// access; a valid file is swapped in; reloading a changed file works.
func TestR2AllowlistReloadFailsClosed(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "move-sources.yaml")
	r := &Reconciler{SourcesFile: path}
	ctx := context.Background()
	r.reloadSources(ctx)
	if m, bad := r.sources(); len(m) != 0 || !strings.Contains(bad, "cannot be read") {
		t.Fatalf("missing file: %v %q", m, bad)
	}
	if err := os.WriteFile(path, []byte("sources: [{name: x, host: h}]"), 0o600); err != nil {
		t.Fatal(err)
	}
	r.reloadSources(ctx)
	if m, bad := r.sources(); len(m) != 0 || !strings.Contains(bad, "invalid") {
		t.Fatalf("invalid file: %v %q", m, bad)
	}
	good := "sources: [{name: old, host: h, credentialsSecret: {namespace: a, name: b}, production: false}]"
	if err := os.WriteFile(path, []byte(good), 0o600); err != nil {
		t.Fatal(err)
	}
	r.reloadSources(ctx)
	if m, bad := r.sources(); len(m) != 1 || bad != "" {
		t.Fatalf("valid file: %v %q", m, bad)
	}
	// A later broken edit fails closed again (it does not keep the old entries).
	if err := os.WriteFile(path, []byte("sources: ["), 0o600); err != nil {
		t.Fatal(err)
	}
	r.reloadSources(ctx)
	if m, bad := r.sources(); len(m) != 0 || bad == "" {
		t.Fatalf("broken edit: %v %q", m, bad)
	}
}

func TestR2InvalidAllowlistBlocksEveryMoveWithoutSourceAccess(t *testing.T) {
	h := newHarness(t, nil)
	h.r.Sources = nil
	h.r.setSources(nil, "the source allowlist is invalid (test)", "x")
	for range 3 {
		h.step()
	}
	if r := blockedReason(h.get()); r != "SourceAllowlistInvalid" {
		t.Fatalf("want SourceAllowlistInvalid, got %q", r)
	}
	h.fake.mu.Lock()
	n := h.fake.reads[srcHost]
	h.fake.mu.Unlock()
	if n != 0 {
		t.Fatalf("the source was read %d times with an invalid allowlist", n)
	}
}

// Finding 5: a move whose cutover touched the source has precedence over an older idle move of the
// same source; the older one is the one that waits.
func TestR2ActiveCutoverHasPrecedence(t *testing.T) {
	h := newHarness(t, nil)
	h.step()
	older := h.get()
	ctx := context.Background()
	newer := &sqlv1alpha1.SQLDatabaseMove{ObjectMeta: metav1.ObjectMeta{Name: "move-active", Namespace: h.ns}, Spec: *older.Spec.DeepCopy()}
	newer.Spec.Group.Name = "other-group"
	if err := k8sClient.Create(ctx, newer); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = k8sClient.Delete(context.Background(), newer) })
	now := metav1.NewTime(h.clock())
	newer.Status.Cutover = &sqlv1alpha1.MoveCutoverStatus{Step: StepTailLogBackup, RemoveSentAt: &now}
	if err := k8sClient.Status().Update(ctx, newer); err != nil {
		t.Fatal(err)
	}
	if msg, err := h.r.conflict(ctx, newer); err != nil || msg != "" {
		t.Fatalf("the active move was stopped: %q %v", msg, err)
	}
	if msg, _ := h.r.conflict(ctx, older); msg == "" {
		t.Fatal("the older idle move was not stopped by the active one")
	}
}

// Finding 6: the same database family through another allowlist entry is the same source.
func TestR2SameFamilyThroughAnotherEntryIsTheSameSource(t *testing.T) {
	h := newHarness(t, nil)
	h.until("pinned", 5, func(mv *sqlv1alpha1.SQLDatabaseMove) bool { return mv.Status.SourceIdentity != nil })
	mv := h.get()
	other := mv.DeepCopy()
	other.Name, other.ResourceVersion, other.UID = "move-via-secondary", "", ""
	other.CreationTimestamp = metav1.NewTime(mv.CreationTimestamp.Add(time.Second))
	other.Spec.Source.Endpoint, other.Spec.DatabaseName = "oms-ag-secondary", "OMS_SkoolKraft_alias"
	other.Spec.Group.Name, other.Spec.InstanceSet = "g2", "set2"
	id := *mv.Status.SourceIdentity
	id.Address, id.Server, id.BrokerGUID, id.Endpoint = "10.9.0.2:1433", "other", "broker-other", "oms-ag-secondary"
	other.Status = sqlv1alpha1.SQLDatabaseMoveStatus{SourceIdentity: &id}
	if msg, _ := h.r.conflict(context.Background(), other); msg == "" {
		t.Fatal("the same database family through another entry was not refused")
	}
}

// Finding 6: an edited status never unlocks: losing the recorded RECOVER target or the pinned
// identity makes the move Blocked.
func TestR2EditedStatusIsBlockedNotUnlocked(t *testing.T) {
	h := newHarness(t, nil)
	h.startCutover()
	h.until("recover recorded", 60, func(mv *sqlv1alpha1.SQLDatabaseMove) bool {
		return mv.Status.Cutover != nil && mv.Status.Cutover.RecoverSentTo != ""
	})
	ctx := context.Background()
	mv := h.get()
	orig := mv.DeepCopy()
	mv.Status.Cutover.RecoverSentTo = ""
	mv.Status.SourceIdentity = nil
	if err := k8sClient.Status().Patch(ctx, mv, client.MergeFrom(orig)); err != nil {
		t.Fatal(err)
	}
	n := len(h.fake.calls)
	for range 3 {
		h.step()
	}
	if r := blockedReason(h.get()); r != "StatusMismatch" {
		t.Fatalf("want StatusMismatch, got %q", r)
	}
	if len(h.fake.calls) != n {
		t.Fatalf("statements sent after the status was edited: %d", len(h.fake.calls)-n)
	}
	// The ledger is operator-owned and has the facts.
	_, rec, err := h.r.readLedger(ctx, h.get())
	if err != nil || rec == nil || rec.RecoverSentTo != "b" || rec.Identity == nil || !rec.RemoveSent {
		t.Fatalf("ledger %+v %v", rec, err)
	}
}

// Finding 8: a verification mismatch is shown with the tables and counts and needs a person's
// recorded decision; the counts of the reference were read in the tail's own batch.
func TestR2VerificationMismatchNeedsARecordedDecision(t *testing.T) {
	h := newHarness(t, nil)
	h.fake.mu.Lock()
	h.fake.rowsDelta = -3
	h.fake.mu.Unlock()
	h.startCutover()
	h.until("group created", 60, func(mv *sqlv1alpha1.SQLDatabaseMove) bool {
		return mv.Status.Cutover != nil && mv.Status.Cutover.GroupCreated
	})
	h.step()
	h.groupHealthy()
	mv := h.until("verification failed", 20, func(mv *sqlv1alpha1.SQLDatabaseMove) bool { return blockedReason(mv) == "VerificationFailed" })
	msg := cond(mv, CondBlocked).Message
	if !strings.Contains(msg, "dbo.Orders") || !strings.Contains(msg, "same batch as the tail") || !strings.Contains(msg, "30 minutes") {
		t.Fatalf("condition %s", msg)
	}
	h.update(func(mv *sqlv1alpha1.SQLDatabaseMove) {
		mv.Spec.Cutover.AcceptVerificationMismatch = &sqlv1alpha1.MoveDecision{By: "wave owner", Reason: "3 rows of a log table purged by a job, checked by hand"}
	})
	mv = h.until("cut over", 10, func(mv *sqlv1alpha1.SQLDatabaseMove) bool { return mv.Status.Phase == PhaseCutOver })
	if mv.Status.Cutover.VerificationAcceptedBy != "wave owner" || mv.Status.Verification.DataMatch {
		t.Fatalf("decision not recorded: %+v", mv.Status.Cutover)
	}
}
