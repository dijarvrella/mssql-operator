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

// Regression tests for the third review round of PR #25 (items B-H; A is in gates_test.go).

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
)

// B: each history host carries its own pin; a production entry without one is refused at load.
func TestR3HistoryHostsNeedTheirOwnPin(t *testing.T) {
	pin := strings.Repeat("ab", 32)
	_, err := ParseSources([]byte(`sources:
- name: oms-ag
  host: listener
  historyHosts: [oms-ag-1]
  credentialsSecret: {namespace: sqlop, name: s}
  certificateSHA256: ` + pin + `
  production: true
`))
	if err == nil || !strings.Contains(err.Error(), "without a pin for oms-ag-1:1433") {
		t.Fatalf("the listener's pin was inherited by a history host: %v", err)
	}
	m, err := ParseSources([]byte(`sources:
- name: oms-ag
  host: listener
  historyHosts: [oms-ag-1]
  credentialsSecret: {namespace: sqlop, name: s}
  certificateSHA256: ` + pin + `
  historyCertificateSHA256: {oms-ag-1: ` + strings.Repeat("cd", 32) + `}
  production: true
`))
	if err != nil {
		t.Fatal(err)
	}
	e := m["oms-ag"]
	if tg := e.Target("oms-ag-1", 1433, "u", "p"); tg.Pin != strings.Repeat("cd", 32) || !tg.Production {
		t.Fatalf("history target %+v", tg)
	}
	if tg := e.Target("listener", 1433, "u", "p"); tg.Pin != pin {
		t.Fatalf("listener target %+v", tg)
	}
}

// C: the allowlist turns invalid after REMOVE: the cutover keeps the entry it held at the gate
// and takes the tail; after a restart (no snapshot) it raises SourceOutsideGroup and sends nothing.
func TestR3InvalidAllowlistDuringCutover(t *testing.T) {
	h := newHarness(t, nil)
	h.fake.after = func(host, stmt string) {
		if host == srcHost && strings.Contains(stmt, "REMOVE DATABASE") {
			h.fake.host(srcHost).dbs[tdb].sessions = 1
		}
	}
	h.startCutover()
	h.until("removed", 60, func(mv *sqlv1alpha1.SQLDatabaseMove) bool {
		return mv.Status.Cutover != nil && mv.Status.Cutover.RemovedFromSourceGroupAt != nil
	})
	h.r.Sources = nil
	h.r.setSources(nil, "the source allowlist is invalid (test)", "x")
	h.fake.mu.Lock()
	h.fake.host(srcHost).dbs[tdb].sessions = 0
	h.fake.after = nil
	h.fake.mu.Unlock()
	h.until("tail taken with the held entry", 5, func(mv *sqlv1alpha1.SQLDatabaseMove) bool {
		return mv.Status.Cutover.StoppedAt != nil
	})
}

func TestR3RestartWithInvalidAllowlistRaisesTheAlarm(t *testing.T) {
	h := newHarness(t, nil)
	h.fake.after = func(host, stmt string) {
		if host == srcHost && strings.Contains(stmt, "REMOVE DATABASE") {
			h.fake.host(srcHost).dbs[tdb].sessions = 1
		}
	}
	h.startCutover()
	h.until("removed", 60, func(mv *sqlv1alpha1.SQLDatabaseMove) bool {
		return mv.Status.Cutover != nil && mv.Status.Cutover.RemovedFromSourceGroupAt != nil
	})
	h.r = h.newReconciler() // operator restart: no snapshot in memory
	h.r.Sources = nil
	h.r.setSources(nil, "the source allowlist is invalid (test)", "x")
	n := len(sourceWrites(h.fake))
	h.step()
	mv := h.get()
	if r := blockedReason(mv); r != ReasonOutsideGroup || !strings.Contains(cond(mv, CondBlocked).Message, "no snapshot") {
		t.Fatalf("want %s, got %q: %+v", ReasonOutsideGroup, r, cond(mv, CondBlocked))
	}
	if len(sourceWrites(h.fake)) != n {
		t.Fatal("statements sent without a resolvable source")
	}
}

func TestR3EntryRemovedFromAValidAllowlistIsAStop(t *testing.T) {
	h := newHarness(t, nil)
	h.fake.after = func(host, stmt string) {
		if host == srcHost && strings.Contains(stmt, "REMOVE DATABASE") {
			h.fake.host(srcHost).dbs[tdb].sessions = 1
		}
	}
	h.startCutover()
	h.until("removed", 60, func(mv *sqlv1alpha1.SQLDatabaseMove) bool {
		return mv.Status.Cutover != nil && mv.Status.Cutover.RemovedFromSourceGroupAt != nil
	})
	h.r.Sources = map[string]SourceEndpoint{}
	h.fake.mu.Lock()
	h.fake.host(srcHost).dbs[tdb].sessions = 0
	h.fake.mu.Unlock()
	n := len(sourceWrites(h.fake))
	h.step()
	if r := blockedReason(h.get()); r != ReasonOutsideGroup || len(sourceWrites(h.fake)) != n {
		t.Fatalf("reason %q, statements %v", r, sourceWrites(h.fake)[n:])
	}
}

// C: until the loader's first read, reconciles wait without changing any condition.
func TestR3WaitsForTheFirstAllowlistRead(t *testing.T) {
	h := newHarness(t, nil)
	r := h.newReconciler()
	r.Sources, r.SourcesFile = nil, "/nonexistent/move-sources.yaml"
	res, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Name: "move-skoolkraft", Namespace: h.ns}})
	if err != nil || res.RequeueAfter != 2*time.Second {
		t.Fatalf("res %+v err %v", res, err)
	}
	if c := cond(h.get(), CondBlocked); c != nil && c.Status == metav1.ConditionTrue {
		t.Fatalf("a condition was set before the first read: %+v", c)
	}
}

// D: a window missed before any source statement leaves the move usable for the next window.
func TestR3UntouchedAbortLeavesTheMoveUsable(t *testing.T) {
	h := newHarness(t, nil)
	h.until("ready", 40, ready)
	h.requestCutover(true)
	h.until("cutover started", 3, func(mv *sqlv1alpha1.SQLDatabaseMove) bool { return mv.Status.Cutover != nil })
	h.update(func(mv *sqlv1alpha1.SQLDatabaseMove) { mv.Spec.Cutover.Requested = false })
	h.until("aborted", 3, func(mv *sqlv1alpha1.SQLDatabaseMove) bool {
		return mv.Status.Cutover == nil && mv.Status.CutoverAttempt == 1
	})
	h.step()
	if r := blockedReason(h.get()); r != "" {
		t.Fatalf("blocked after an untouched abort: %q", r)
	}
	h.tick(time.Minute)
	now := h.clock()
	h.update(func(mv *sqlv1alpha1.SQLDatabaseMove) {
		mv.Spec.Cutover.Requested = true
		mv.Spec.Cutover.WindowStart = &metav1.Time{Time: now.Add(-time.Minute)}
		mv.Spec.Cutover.WindowEnd = &metav1.Time{Time: now.Add(2 * time.Hour)}
		mv.Spec.Cutover.TenantStopped = true
	})
	h.until("group created in the next window", 60, func(mv *sqlv1alpha1.SQLDatabaseMove) bool {
		return mv.Status.Cutover != nil && mv.Status.Cutover.GroupCreated
	})
	_, rec, err := h.r.readLedger(context.Background(), h.get())
	if err != nil || rec.Attempt != 1 || len(rec.Notes) != 1 || !rec.RemoveSent {
		t.Fatalf("record %+v %v", rec, err)
	}
}

// E: the record is created with the move, owned by it; deleting it after progress blocks the move.
func TestR3RecordDeletionBlocks(t *testing.T) {
	h := newHarness(t, nil)
	h.until("pinned", 5, func(mv *sqlv1alpha1.SQLDatabaseMove) bool { return mv.Status.SourceIdentity != nil })
	ctx := context.Background()
	mv := h.get()
	cm, rec, err := h.r.readLedger(ctx, mv)
	if err != nil || cm == nil || rec.UID != mv.UID || len(cm.OwnerReferences) != 1 || cm.OwnerReferences[0].UID != mv.UID {
		t.Fatalf("record %+v %+v %v", cm, rec, err)
	}
	if err := k8sClient.Delete(ctx, cm); err != nil {
		t.Fatal(err)
	}
	h.step()
	if r := blockedReason(h.get()); r != "RecordMissing" {
		t.Fatalf("want RecordMissing, got %q", r)
	}
	// Never rebuilt from the status.
	if cm, _, _ := h.r.readLedger(ctx, h.get()); cm != nil {
		t.Fatal("the record was rebuilt from the status")
	}
}

// E: a record of a deleted move of the same name is replaced only while the new move has no progress.
func TestR3RecordOfADeletedMoveIsReplacedOnlyWithoutProgress(t *testing.T) {
	h := newHarness(t, nil)
	ctx := context.Background()
	h.step()
	mv := h.get()
	cm, _, _ := h.r.readLedger(ctx, mv)
	cm.Data[ledgerKey] = `{"uid":"another-move","attempt":0}`
	if err := k8sClient.Update(ctx, cm); err != nil {
		t.Fatal(err)
	}
	h.step()
	if r := blockedReason(h.get()); r != "RecordMismatch" {
		t.Fatalf("a record of another move was accepted for a move with progress: %q", r)
	}
}

// F: an acceptance must quote the observed mismatch; set in advance it is refused for good.
func TestR3AcceptanceMustQuoteTheObservedMismatch(t *testing.T) {
	h := newHarness(t, nil)
	h.fake.mu.Lock()
	h.fake.rowsDelta = -3
	h.fake.mu.Unlock()
	h.update(func(mv *sqlv1alpha1.SQLDatabaseMove) {
		mv.Spec.Cutover.AcceptVerificationMismatch = &sqlv1alpha1.MoveDecision{MismatchID: "guessed", By: "eager", Reason: "accepting whatever comes, in advance"}
	})
	h.startCutover()
	mv := h.until("refused in advance", 5, func(mv *sqlv1alpha1.SQLDatabaseMove) bool {
		c := cond(mv, CondVerificationDecision)
		return c != nil && c.Reason == "AcceptanceRefused"
	})
	_ = mv
	h.until("group created", 60, func(mv *sqlv1alpha1.SQLDatabaseMove) bool {
		return mv.Status.Cutover != nil && mv.Status.Cutover.GroupCreated
	})
	h.step()
	h.groupHealthy()
	mv = h.until("verification failed", 20, func(mv *sqlv1alpha1.SQLDatabaseMove) bool { return blockedReason(mv) == "VerificationFailed" })
	id := mv.Status.Verification.MismatchID
	msg := cond(mv, CondBlocked).Message
	if id == "" || !strings.Contains(msg, id) || !strings.Contains(msg, "dbo.Orders") || !strings.Contains(msg, "30 minutes") {
		t.Fatalf("mismatch %q condition %s", id, msg)
	}
	// The same refused value is never honoured; a wrong id is refused.
	h.update(func(mv *sqlv1alpha1.SQLDatabaseMove) {
		mv.Spec.Cutover.AcceptVerificationMismatch.MismatchID = "0000000000000000"
	})
	for range 3 {
		h.step()
	}
	if h.get().Status.Phase == PhaseCutOver {
		t.Fatal("an acceptance with a wrong id was honoured")
	}
	h.update(func(mv *sqlv1alpha1.SQLDatabaseMove) {
		mv.Spec.Cutover.AcceptVerificationMismatch = &sqlv1alpha1.MoveDecision{MismatchID: id, By: "wave owner", Reason: "3 rows of a log table purged by a job, checked by hand"}
	})
	mv = h.until("cut over", 10, func(mv *sqlv1alpha1.SQLDatabaseMove) bool { return mv.Status.Phase == PhaseCutOver })
	if mv.Status.Cutover.VerificationAcceptedBy != "wave owner" {
		t.Fatalf("decision not recorded: %+v", mv.Status.Cutover)
	}
}

// G: no code path can send ADD DATABASE to the old tier: the statement builders hold none, and the
// fake SQL side panics on it in every envtest test.
func TestR3NoAddDatabaseStatement(t *testing.T) {
	raw, err := os.ReadFile("sql.go")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), "ADD DATABASE") {
		t.Fatal("the statement builders (sql.go) contain ADD DATABASE")
	}
	// The texts that name ADD DATABASE are manual instructions for a person (conditions, runbook);
	// any statement that reaches the SQL side is checked by the fake, which panics on it.
	f := newFakeSQL(time.Now)
	defer func() {
		if recover() == nil {
			t.Fatal("the fake did not refuse ADD DATABASE")
		}
	}()
	_ = f.Exec(context.Background(), Target{Host: srcHost}, "", "ALTER AVAILABILITY GROUP [OMS_AG] ADD DATABASE [x];", time.Second)
}

// H: the same availability database (group id + group_database_id) through another entry is the
// same source; the family GUID alone is not (a copy restored under another name shares it).
func TestR3SameSourceByGroupDatabase(t *testing.T) {
	h := newHarness(t, nil)
	h.until("pinned", 5, func(mv *sqlv1alpha1.SQLDatabaseMove) bool { return mv.Status.SourceIdentity != nil })
	mv := h.get()
	if mv.Status.SourceIdentity.GroupDatabaseID == "" {
		t.Fatalf("group_database_id not pinned: %+v", mv.Status.SourceIdentity)
	}
	other := mv.DeepCopy()
	other.Name, other.ResourceVersion, other.UID = "move-via-secondary", "", ""
	other.CreationTimestamp = metav1.NewTime(mv.CreationTimestamp.Add(time.Second))
	other.Spec.Source.Endpoint, other.Spec.DatabaseName = "oms-ag-secondary", "OMS_SkoolKraft_alias"
	other.Spec.Group.Name, other.Spec.InstanceSet = "g2", "set2"
	id := *mv.Status.SourceIdentity
	id.Address, id.Server, id.BrokerGUID, id.Endpoint = "10.9.0.2:1433", "other-server", "broker-other", "oms-ag-secondary"
	other.Status = sqlv1alpha1.SQLDatabaseMoveStatus{SourceIdentity: &id}
	if msg, _ := h.r.conflict(context.Background(), other); msg == "" {
		t.Fatal("the same availability database through another entry was not refused")
	}
	// A -test copy: same family, no group, another name and instance: a different source.
	test := id
	test.GroupID, test.GroupName, test.GroupDatabaseID = "", "", ""
	other.Status.SourceIdentity = &test
	if msg, _ := h.r.conflict(context.Background(), other); msg != "" {
		t.Fatalf("a copy sharing only the family GUID was refused: %s", msg)
	}
}
