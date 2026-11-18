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

// Regression tests for the review gates of PR #25 (G1-G7), against the simulated SQL side.

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
)

func (h *harness) startCutover() {
	h.t.Helper()
	h.until("ready", 40, ready)
	h.requestCutover(true)
	h.update(func(mv *sqlv1alpha1.SQLDatabaseMove) { mv.Spec.Cutover.TenantStopped = true })
}

func (h *harness) startCutoverNoReady() {
	h.t.Helper()
	h.requestCutover(true)
	h.update(func(mv *sqlv1alpha1.SQLDatabaseMove) { mv.Spec.Cutover.TenantStopped = true })
}

func blockedReason(mv *sqlv1alpha1.SQLDatabaseMove) string {
	if c := cond(mv, CondBlocked); c != nil && c.Status == metav1.ConditionTrue {
		return c.Reason
	}
	return ""
}

// G1: RECOVER sent to b, b unreadable (lost response, pod unreachable). The spec cannot be edited
// to another member, and the move never recovers another member: it waits, Blocked.
func TestG1RecoverTargetIsRecordedAndNeverChanges(t *testing.T) {
	h := newHarness(t, nil)
	h.startCutover()
	h.until("at recover", 60, func(mv *sqlv1alpha1.SQLDatabaseMove) bool {
		return mv.Status.Cutover != nil && mv.Status.Cutover.Step == StepRecover && mv.Status.Cutover.RecoverSentTo != ""
	})
	mv := h.get()
	if mv.Status.Cutover.RecoverSentTo != "b" || mv.Status.Cutover.PreferredPrimary != "b" {
		t.Fatalf("recorded %+v", mv.Status.Cutover)
	}
	h.fake.mu.Lock()
	h.fake.failRead[ipB] = errors.New("connection refused")
	h.fake.mu.Unlock()
	// CEL: preferredPrimary and members are immutable once the cutover started.
	mv.Spec.Group.PreferredPrimary = "c"
	if err := k8sClient.Update(context.Background(), mv); err == nil || !strings.Contains(err.Error(), "cannot change once the cutover has started") {
		t.Fatalf("editing preferredPrimary during a cutover was accepted: %v", err)
	}
	for range 6 {
		h.step()
	}
	mv = h.get()
	if r := blockedReason(mv); r != "MemberUnreadable" {
		t.Fatalf("want MemberUnreadable, got %q", r)
	}
	for _, host := range []string{ipA, ipC} {
		for _, s := range h.fake.execs(host) {
			if strings.Contains(s, "WITH RECOVERY") {
				t.Fatalf("%s was recovered: %s", host, s)
			}
		}
	}
	// b readable again: the move continues with b only.
	h.fake.mu.Lock()
	delete(h.fake.failRead, ipB)
	h.fake.mu.Unlock()
	h.until("recovered", 5, func(mv *sqlv1alpha1.SQLDatabaseMove) bool { return mv.Status.Cutover.RecoveredAt != nil })
}

// G1: another member's copy is writable (recovered by hand after it applied the tail): nothing
// is recovered.
func TestG1NoRecoveryWhileAnotherCopyIsWritable(t *testing.T) {
	h := newHarness(t, nil)
	h.fake.after = func(host, stmt string) {
		if host == ipC && strings.HasPrefix(stmt, "RESTORE LOG") && strings.Contains(stmt, "_tail_") {
			h.fake.host(ipC).dbs[tdb].state = stateONLINE
		}
	}
	h.startCutover()
	// c is refused as a member (recovered outside the move) or as a second writable copy.
	mv := h.until("blocked", 60, func(mv *sqlv1alpha1.SQLDatabaseMove) bool {
		r := blockedReason(mv)
		return r == "OtherCopyWritable" || r == "MemberBlocked"
	})
	if mv.Status.Cutover.RecoverSentTo != "" {
		t.Fatalf("recovery recorded: %+v", mv.Status.Cutover)
	}
	for _, s := range h.fake.execs(ipB) {
		if strings.Contains(s, "WITH RECOVERY") {
			t.Fatal("b recovered while c is writable")
		}
	}
}

// G2: a second move of the same source database into another set and group is refused.
func TestG2SecondMoveOfTheSameSourceIsRefused(t *testing.T) {
	h := newHarness(t, nil)
	h.step()
	mv := h.get()
	other := mv.DeepCopy()
	other.Name, other.ResourceVersion, other.UID = "move-skoolkraft-2", "", ""
	other.CreationTimestamp = metav1.NewTime(mv.CreationTimestamp.Add(time.Second))
	other.Spec.InstanceSet, other.Spec.Group.Name = "other-set", "other-group"
	other.Status = sqlv1alpha1.SQLDatabaseMoveStatus{}
	msg, err := h.r.conflict(context.Background(), other)
	if err != nil {
		t.Fatal(err)
	}
	if msg == "" {
		t.Fatal("a second move of the same source database was not refused")
	}
	// Under another allowlist name for the same address too.
	h.r.Sources["oms-ag-alias"] = h.r.Sources["oms-ag"]
	other.Spec.Source.Endpoint = "oms-ag-alias"
	if msg, _ := h.r.conflict(context.Background(), other); msg == "" {
		t.Fatal("the same source under another allowlist name was not refused")
	}
}

// G2: the source is RESTORING but not because of this move's tail: the rollback never recovers it.
func TestG2RollbackDoesNotRecoverAForeignRestoringSource(t *testing.T) {
	h := newHarness(t, nil)
	h.until("ready", 40, ready)
	h.fake.mu.Lock()
	h.fake.host(srcHost).dbs[tdb].state = stateRESTORING // left by something else
	h.fake.mu.Unlock()
	h.update(func(mv *sqlv1alpha1.SQLDatabaseMove) {
		mv.Spec.Rollback = sqlv1alpha1.MoveRollbackSpec{Requested: true, AllowSourceRecovery: true}
	})
	for range 4 {
		h.step()
	}
	mv := h.get()
	if mv.Status.Rollback != nil || len(sourceWrites(h.fake)) != 0 {
		t.Fatalf("rollback chose a path %+v, source statements %v", mv.Status.Rollback, sourceWrites(h.fake))
	}
	if c := cond(mv, CondBlocked); c == nil || !strings.Contains(c.Message, "no tail-log backup") {
		t.Fatalf("%+v", c)
	}
}

// G2: after RECOVER was recorded, a rollback with a member unreadable waits; the source is not
// recovered on the strength of an observation.
func TestG2RollbackAfterRecoverRecordedWaitsForEveryMember(t *testing.T) {
	h := newHarness(t, nil)
	h.cutOver()
	h.fake.mu.Lock()
	h.fake.failRead[ipC] = errors.New("unreachable")
	h.fake.mu.Unlock()
	h.update(func(mv *sqlv1alpha1.SQLDatabaseMove) {
		mv.Spec.Rollback = sqlv1alpha1.MoveRollbackSpec{Requested: true, AllowSourceRecovery: true}
	})
	mv := h.until("path chosen", 3, func(mv *sqlv1alpha1.SQLDatabaseMove) bool { return mv.Status.Rollback != nil })
	if mv.Status.Rollback.Path != PathAfterRecovery || mv.Status.Rollback.NewTierPrimary != "b" {
		t.Fatalf("%+v", mv.Status.Rollback)
	}
	g := &sqlv1alpha1.SQLDatabaseGroup{ObjectMeta: metav1.ObjectMeta{Name: groupName, Namespace: h.ns}}
	if err := k8sClient.Delete(context.Background(), g); err != nil {
		t.Fatal(err)
	}
	for range 10 {
		h.step()
	}
	for _, s := range sourceWrites(h.fake) {
		if strings.HasPrefix(s, "RESTORE DATABASE") {
			t.Fatalf("the source was recovered while member c could not be read: %v", sourceWrites(h.fake))
		}
	}
	h.fake.mu.Lock()
	delete(h.fake.failRead, ipC)
	h.fake.mu.Unlock()
	h.until("rolled back", 20, func(mv *sqlv1alpha1.SQLDatabaseMove) bool { return mv.Status.Phase == PhaseRolledBack })
}

// G3: the source answers with another identity (failover, edited address, another server with a
// same-named database): nothing is sent to it.
func TestG3SourceIdentityChangeStopsEverySourceStatement(t *testing.T) {
	h := newHarness(t, nil)
	h.until("ready", 40, ready)
	mv := h.get()
	if mv.Status.SourceIdentity == nil || mv.Status.SourceIdentity.BrokerGUID != "broker-"+srcHost || mv.Status.SourceIdentity.GroupID != "gid-"+srcAG {
		t.Fatalf("pinned %+v", mv.Status.SourceIdentity)
	}
	// CEL: the source cannot be re-pointed once pinned.
	mv.Spec.Source.Endpoint = "other"
	if err := k8sClient.Update(context.Background(), mv); err == nil {
		t.Fatal("re-pointing spec.source after pinning was accepted")
	}
	h.fake.mu.Lock()
	h.fake.identity[srcHost] = [2]string{"other-server", "broker-other"}
	h.fake.mu.Unlock()
	h.requestCutover(true)
	h.update(func(mv *sqlv1alpha1.SQLDatabaseMove) { mv.Spec.Cutover.TenantStopped = true })
	for range 6 {
		h.step()
	}
	mv = h.get()
	if len(sourceWrites(h.fake)) != 0 {
		t.Fatalf("statements reached a source with another identity: %v", sourceWrites(h.fake))
	}
	if r := blockedReason(mv); r != ReasonSourceIdentity {
		t.Fatalf("want SourceIdentityChanged, got %q", r)
	}
}

// G3: the identity changes between the controller's read and the statement: SQL Server refuses it
// in the same batch (the guard), so REMOVE never runs.
func TestG3GuardInTheBatchRefusesTheStatement(t *testing.T) {
	h := newHarness(t, nil)
	h.until("ready", 40, ready)
	h.fake.mu.Lock()
	h.fake.guardIdentity[srcHost] = [2]string{srcHost, "broker-impostor"}
	h.fake.mu.Unlock()
	h.requestCutover(true)
	h.update(func(mv *sqlv1alpha1.SQLDatabaseMove) { mv.Spec.Cutover.TenantStopped = true })
	h.until("refused", 40, func(mv *sqlv1alpha1.SQLDatabaseMove) bool { return len(sourceWrites(h.fake)) > 0 })
	for range 3 {
		h.step()
	}
	if d := h.fake.db(srcHost); d.group != srcAG || d.state != stateONLINE {
		t.Fatalf("the guarded statement changed the source: %+v", d)
	}
	for _, s := range sourceWrites(h.fake) {
		if !strings.HasPrefix(s, "REFUSED BY GUARD") {
			t.Fatalf("a statement passed the guard: %s", s)
		}
	}
}

// G3: the database is in no group although the move never sent REMOVE: not "already removed".
func TestG3NotInGroupWithoutRemoveIsNotRemoved(t *testing.T) {
	h := newHarness(t, nil)
	h.until("ready", 40, ready)
	h.requestCutover(true)
	h.until("waiting for the marker", 3, func(mv *sqlv1alpha1.SQLDatabaseMove) bool { return mv.Status.Cutover != nil })
	h.fake.mu.Lock()
	h.fake.host(srcHost).dbs[tdb].group = "" // someone removed it, or another standalone copy
	h.fake.host(srcHost).dbs[tdb].role = ""
	h.fake.mu.Unlock()
	h.update(func(mv *sqlv1alpha1.SQLDatabaseMove) { mv.Spec.Cutover.TenantStopped = true })
	for range 5 {
		h.step()
	}
	mv := h.get()
	if len(sourceWrites(h.fake)) != 0 {
		t.Fatalf("source statements: %v", sourceWrites(h.fake))
	}
	if r := blockedReason(mv); r != "SourceNotInGroup" {
		t.Fatalf("want SourceNotInGroup, got %q", r)
	}
}

// G3: the family check stays on during the cutover.
func TestG3FamilyCheckStaysOnDuringCutover(t *testing.T) {
	h := newHarness(t, nil)
	h.until("ready", 40, ready)
	h.requestCutover(true)
	h.until("cutover started", 3, func(mv *sqlv1alpha1.SQLDatabaseMove) bool { return mv.Status.Cutover != nil })
	h.fake.mu.Lock()
	h.fake.host(srcHost).dbs[tdb].family = "fam-recreated"
	h.fake.mu.Unlock()
	h.update(func(mv *sqlv1alpha1.SQLDatabaseMove) { mv.Spec.Cutover.TenantStopped = true })
	for range 5 {
		h.step()
	}
	if r := blockedReason(h.get()); r != ReasonSourceIdentity || len(sourceWrites(h.fake)) != 0 {
		t.Fatalf("reason %q, source statements %v", r, sourceWrites(h.fake))
	}
}

// G5: sessions reappear after REMOVE: the tail waits at most tailDeadline, then the database is
// added back, the cutover stops, and the time outside the group is reported.
func TestG5TailNotTakenInTimeReaddsTheDatabase(t *testing.T) {
	h := newHarness(t, nil)
	h.fake.after = func(host, stmt string) {
		if host == srcHost && strings.Contains(stmt, "REMOVE DATABASE") {
			h.fake.host(srcHost).dbs[tdb].sessions = 2
		}
	}
	h.startCutover()
	mv := h.until("re-added", 80, func(mv *sqlv1alpha1.SQLDatabaseMove) bool { return mv.Status.AbortedWindowStart != nil })
	w := sourceWrites(h.fake)
	if len(w) != 2 || !strings.HasPrefix(w[0], "ALTER AVAILABILITY GROUP [OMS_AG] REMOVE") || !strings.HasPrefix(w[1], "ALTER AVAILABILITY GROUP [OMS_AG] ADD") {
		t.Fatalf("source statements %v", w)
	}
	if d := h.fake.db(srcHost); d.state != stateONLINE || d.group != srcAG {
		t.Fatalf("source %+v", d)
	}
	c := cond(mv, CondCutover)
	if mv.Status.Cutover != nil || c == nil || c.Reason != "Aborted" || !strings.Contains(c.Message, "outside OMS_AG for") {
		t.Fatalf("cutover %+v condition %+v", mv.Status.Cutover, c)
	}
	// The same window does not start again.
	h.fake.mu.Lock()
	h.fake.host(srcHost).dbs[tdb].sessions = 0
	h.fake.after = nil
	h.fake.mu.Unlock()
	for range 3 {
		h.step()
	}
	if h.get().Status.Cutover != nil {
		t.Fatal("a cutover started again in the aborted window")
	}
}

// G5: the window ends between REMOVE and the tail: the database is added back, no tail is taken.
func TestG5WindowMustHoldAtEverySourceStatement(t *testing.T) {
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
	h.update(func(mv *sqlv1alpha1.SQLDatabaseMove) {
		mv.Spec.Cutover.WindowEnd = &metav1.Time{Time: h.clock().Add(-time.Second)}
	})
	h.fake.mu.Lock()
	h.fake.host(srcHost).dbs[tdb].sessions = 0 // the tail could run now, but the window is over
	h.fake.mu.Unlock()
	h.until("re-added", 5, func(mv *sqlv1alpha1.SQLDatabaseMove) bool { return mv.Status.AbortedWindowStart != nil })
	for _, s := range sourceWrites(h.fake) {
		if strings.HasPrefix(s, "BACKUP LOG") {
			t.Fatalf("tail-log backup taken outside the window: %v", sourceWrites(h.fake))
		}
	}
}

// G5: REMOVE is not sent while the marker is unset, even after the earlier steps passed with it.
func TestG5RemoveNeedsMarkerAndNoSessionsInTheSamePass(t *testing.T) {
	h := newHarness(t, nil)
	h.until("ready", 40, ready)
	h.fake.mu.Lock()
	h.fake.failChecks = true // holds the cutover at Capture
	h.fake.mu.Unlock()
	h.startCutoverNoReady()
	h.until("at capture", 30, func(mv *sqlv1alpha1.SQLDatabaseMove) bool {
		return mv.Status.Cutover != nil && mv.Status.Cutover.Step == StepCapture
	})
	h.update(func(mv *sqlv1alpha1.SQLDatabaseMove) { mv.Spec.Cutover.TenantStopped = false })
	h.fake.mu.Lock()
	h.fake.failChecks = false
	h.fake.mu.Unlock()
	h.update(func(mv *sqlv1alpha1.SQLDatabaseMove) {
		mv.Annotations = map[string]string{AnnotationRetry: "1"}
	})
	for range 4 {
		h.step()
	}
	mv := h.get()
	if len(sourceWrites(h.fake)) != 0 {
		t.Fatalf("REMOVE sent without the marker: %v", sourceWrites(h.fake))
	}
	if r := blockedReason(mv); r != "SourceWriteNotAllowed" {
		t.Fatalf("want SourceWriteNotAllowed, got %q", r)
	}
}

// G6: the verification reads metadata only (no table scan on the shared primary).
func TestG6VerificationIsMetadataOnly(t *testing.T) {
	for _, bad := range []string{"COUNT_BIG", "CHECKSUM", "BINARY_CHECKSUM", "SELECT *"} {
		if strings.Contains(tableRowsSQL, bad) {
			t.Fatalf("the verification query contains %s", bad)
		}
	}
	if !strings.Contains(tableRowsSQL, "sys.dm_db_partition_stats") {
		t.Fatal("the verification query does not read sys.dm_db_partition_stats")
	}
	got := pickTables([]TableCheck{{"dbo.A", 9}, {"dbo.B", 5}, {"dbo.C", 1}}, []string{"B", "dbo.Z"}, 20)
	if len(got) != 2 || got[0].Rows != 5 || got[1].Rows != -1 {
		t.Fatalf("%+v", got)
	}
}

// G7: an empty allowlist disables every source access.
func TestG7EmptyAllowlistMeansNoSourceAccess(t *testing.T) {
	h := newHarness(t, nil)
	h.r.Sources = nil
	for range 5 {
		h.step()
	}
	mv := h.get()
	if r := blockedReason(mv); r != "SourceNotAllowed" {
		t.Fatalf("want SourceNotAllowed, got %q", r)
	}
	h.fake.mu.Lock()
	n := h.fake.reads[srcHost]
	h.fake.mu.Unlock()
	if n != 0 || len(h.fake.execs(srcHost)) != 0 {
		t.Fatalf("the source was contacted %d times without an allowlist entry", n)
	}
}

func TestG7AllowlistParsing(t *testing.T) {
	m, err := ParseSources([]byte(`sources:
- name: oms-ag
  host: oms-ag-listener.sql-ag.svc.cluster.local
  historyHosts: [oms-ag-1.oms-ag.sql-ag.svc.cluster.local]
  credentialsSecret: {namespace: sqlop, name: sqlop-legacy-sa}
  certificateSHA256: ` + strings.Repeat("ab", 32) + `
`))
	if err != nil {
		t.Fatal(err)
	}
	e := m["oms-ag"]
	if e.Port != 1433 || e.CredentialsSecret.PasswordKey != "password" || len(e.Pins()) != 2 {
		t.Fatalf("%+v pins %v", e, e.Pins())
	}
	for _, bad := range []string{
		"sources: [{name: X, host: h, credentialsSecret: {namespace: a, name: b}}]",
		"sources: [{name: x, credentialsSecret: {namespace: a, name: b}}]",
		"sources: [{name: x, host: h}]",
		"sources: [{name: x, host: h, credentialsSecret: {namespace: a, name: b}, certificateSHA256: zz}]",
		"sources: [{name: x, host: h, credentialsSecret: {namespace: a, name: b}, unknown: 1}]",
	} {
		if _, err := ParseSources([]byte(bad)); err == nil {
			t.Errorf("accepted: %s", bad)
		}
	}
	if m, err := LoadSources(""); err != nil || len(m) != 0 {
		t.Fatal("an empty path must give an empty allowlist")
	}
}
