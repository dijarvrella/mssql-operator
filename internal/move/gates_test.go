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
	"slices"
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

// Round 3, A: no RECOVER was ever recorded (the cutover stopped while applying the tail): no
// member copy can be writable, a dead member does not block, the way back is at the tail.
func TestR3NoRecoverRecordedDeadMemberDoesNotBlock(t *testing.T) {
	h := newHarness(t, nil)
	h.fake.setFail("RESTORE LOG [OMS_SkoolKraft] FROM DISK = N'"+diskPfx+"OMS_SkoolKraft_tail_", &SQLError{Number: 50000, Message: "injected"})
	h.startCutover()
	h.until("stuck applying the tail", 80, func(mv *sqlv1alpha1.SQLDatabaseMove) bool {
		return mv.Status.Cutover != nil && mv.Status.Cutover.Step == StepApplyTail && blockedReason(mv) == "MemberBlocked"
	})
	h.fake.mu.Lock()
	h.fake.failRead[ipC] = errors.New("node lost")
	h.fake.mu.Unlock()
	// The tail was taken, so a person may have recovered c by hand (the manual way forward): c,
	// unreadable, holds the source's recovery until it is listed as lost (review 3 of #51).
	h.update(func(mv *sqlv1alpha1.SQLDatabaseMove) {
		mv.Spec.Rollback = sqlv1alpha1.MoveRollbackSpec{Requested: true, AllowSourceRecovery: true}
	})
	held := h.until("held for c", 10, func(mv *sqlv1alpha1.SQLDatabaseMove) bool {
		c := cond(mv, CondBlocked)
		return c != nil && c.Reason == "NewTierNotQuiet" && strings.Contains(c.Message, "c (") && strings.Contains(c.Message, "spec.rollback.lostMembers")
	})
	if held.Status.Rollback == nil || held.Status.Rollback.SourceRecoveredAt != nil {
		t.Fatalf("the source must not be recovered while c cannot be read: %+v", held.Status.Rollback)
	}
	h.update(func(mv *sqlv1alpha1.SQLDatabaseMove) {
		mv.Spec.Rollback.LostMembers = []sqlv1alpha1.MoveLostMember{{Member: "c", By: "on-call", Reason: "node lost; pod stopped", PodPreventedFromRestarting: true}}
	})
	mv := h.until("rolled back", 10, func(mv *sqlv1alpha1.SQLDatabaseMove) bool { return mv.Status.Phase == PhaseRolledBack })
	if mv.Status.Rollback.Path != PathAfterTail || mv.Status.Cutover.RecoverSentTo != "" {
		t.Fatalf("path %s, recover %q", mv.Status.Rollback.Path, mv.Status.Cutover.RecoverSentTo)
	}
}

// promote plays a failover on the new tier after the cutover: c becomes the primary, b a secondary.
func (h *harness) promote() {
	h.fake.mu.Lock()
	defer h.fake.mu.Unlock()
	b, c := h.fake.host(ipB).dbs[tdb], h.fake.host(ipC).dbs[tdb]
	c.state, c.role, c.lsn, c.logStart, c.rows, c.recovery, c.applied = stateONLINE, rolePRIMARY, b.lsn, b.logStart, b.rows, b.recovery, b.applied
	b.state, b.role = stateRESTORING, "SECONDARY"
	c.rows += 4 // writes after the failover, only on c
	c.lsn += 4
}

// Round 3, A: after a failover the primary is c, which this move never sent RECOVER: the way back
// takes the tail from c (the instances' own report), not from recoverSentTo (b).
func TestR3WayBackFindsThePromotedMember(t *testing.T) {
	h := newHarness(t, nil)
	h.cutOver()
	h.promote()
	want := h.fake.db(ipC).rows
	h.update(func(mv *sqlv1alpha1.SQLDatabaseMove) {
		mv.Spec.Rollback = sqlv1alpha1.MoveRollbackSpec{Requested: true, AllowSourceRecovery: true}
	})
	mv := h.until("path chosen", 3, func(mv *sqlv1alpha1.SQLDatabaseMove) bool { return mv.Status.Rollback != nil })
	if mv.Status.Rollback.Path != PathAfterRecovery || mv.Status.Rollback.NewTierPrimary != "c" {
		t.Fatalf("%+v", mv.Status.Rollback)
	}
	g := &sqlv1alpha1.SQLDatabaseGroup{ObjectMeta: metav1.ObjectMeta{Name: groupName, Namespace: h.ns}}
	if err := k8sClient.Delete(context.Background(), g); err != nil {
		t.Fatal(err)
	}
	h.until("rolled back", 30, func(mv *sqlv1alpha1.SQLDatabaseMove) bool { return mv.Status.Phase == PhaseRolledBack })
	if d := h.fake.db(srcHost); d.rows != want || d.state != stateONLINE {
		t.Fatalf("source %+v, want %d rows (the writes made on c)", d, want)
	}
}

// Round 3/4/5, A: the promoted member c dies. Nothing is recovered on the source until a person
// declares c lost; the condition says the newest data may be only on c. The three realistic
// outcomes for c are modelled (its copy is never deleted to make a check pass): it stays dead, it
// returns RESOLVING (the old role of an EXTERNAL group after a restart), it returns ONLINE as primary.
// Round 5: a copy a person took out of the group (SET HADR OFF) is readable and declarable, not
// proven; a statement for the unreadable c counts only after c was unreadable for the minimum period
// (the envtest has no pods: "no pod").
func TestR3DeadPromotedMemberOutcomes(t *testing.T) {
	setup := func(t *testing.T) *harness {
		h := newHarness(t, nil)
		h.cutOver()
		h.promote()
		h.fake.mu.Lock()
		h.fake.failRead[ipC] = errors.New("node lost")
		h.fake.mu.Unlock()
		g := &sqlv1alpha1.SQLDatabaseGroup{ObjectMeta: metav1.ObjectMeta{Name: groupName, Namespace: h.ns}}
		if err := k8sClient.Delete(context.Background(), g); err != nil {
			t.Fatal(err)
		}
		h.update(func(mv *sqlv1alpha1.SQLDatabaseMove) {
			mv.Spec.Rollback = sqlv1alpha1.MoveRollbackSpec{Requested: true, AllowSourceRecovery: true}
		})
		for range 4 {
			h.step()
		}
		mv := h.get()
		c := cond(mv, CondBlocked)
		if mv.Status.Rollback != nil || c == nil || !strings.Contains(c.Message, "c cannot be read") || !strings.Contains(c.Message, "lostMembers") {
			t.Fatalf("rollback %+v condition %+v", mv.Status.Rollback, c)
		}
		noSourceRecovery(t, h, "the source was recovered while the promoted member could not be read")
		return h
	}
	hadrOff := func(h *harness) {
		h.fake.mu.Lock()
		for _, host := range []string{ipA, ipB} {
			d := h.fake.host(host).dbs[tdb]
			d.group, d.role, d.state = "", "", stateRESTORING
		}
		h.fake.mu.Unlock()
	}
	declare := func(h *harness, ls ...sqlv1alpha1.MoveLostMember) {
		h.update(func(mv *sqlv1alpha1.SQLDatabaseMove) { mv.Spec.Rollback.LostMembers = ls })
	}
	lost := func(m, id string) sqlv1alpha1.MoveLostMember {
		return sqlv1alpha1.MoveLostMember{Member: m, By: "wave owner", Reason: "copy checked by hand and given up: " + m, StateID: id}
	}
	t.Run("stays dead", func(t *testing.T) {
		h := setup(t)
		hadrOff(h)
		h.step()
		ids := stateIDs(h.get())
		if c := cond(h.get(), CondBlocked); !strings.Contains(c.Message, "not proven by the position its instance reports") {
			t.Fatalf("a copy taken out by SET HADR OFF counted as proven: %+v", c)
		}
		declare(h, lost("a", ids["a"]), lost("b", ids["b"]), lost("c", ""))
		h.step()
		if c := cond(h.get(), CondBlocked); h.get().Status.Rollback != nil || !strings.Contains(c.Message, "honoured only after") {
			t.Fatalf("a statement for c was honoured before c was unreadable long enough: %+v", c)
		}
		h.tick(6 * time.Minute)
		mv := h.until("rolled back on the person's statement", 20, func(mv *sqlv1alpha1.SQLDatabaseMove) bool { return mv.Status.Phase == PhaseRolledBack })
		if !slices.Contains(mv.Status.Rollback.LostMembers, "c") || !strings.Contains(h.rec.all(), "MemberDeclaredLost") {
			t.Fatalf("lost member not recorded: %+v", mv.Status.Rollback)
		}
	})
	t.Run("returns RESOLVING", func(t *testing.T) {
		h := setup(t)
		hadrOff(h)
		h.fake.mu.Lock()
		delete(h.fake.failRead, ipC)
		h.fake.host(ipC).dbs[tdb].role = "RESOLVING" // ONLINE in the group, role not set by anyone
		h.fake.mu.Unlock()
		declare(h, lost("c", "")) // a statement made while it was dead does not cover the returned copy
		for range 4 {
			h.step()
		}
		mv := h.get()
		ids := stateIDs(mv)
		if mv.Status.Phase == PhaseRolledBack || ids["c"] == "" || !strings.Contains(cond(mv, CondBlocked).Message, "RESOLVING") {
			t.Fatalf("a RESOLVING copy was not stopping the way back: phase %s observations %+v condition %+v", mv.Status.Phase, mv.Status.WayBackObservations, cond(mv, CondBlocked))
		}
		noSourceRecovery(t, h, "the source was recovered while a RESOLVING copy may hold newer writes")
		declare(h, lost("a", ids["a"]), lost("b", ids["b"]), lost("c", ids["c"]))
		h.until("rolled back on statements quoting the states", 20, func(mv *sqlv1alpha1.SQLDatabaseMove) bool { return mv.Status.Phase == PhaseRolledBack })
		if !strings.Contains(h.rec.all(), "never started as a primary again") {
			t.Fatal("the statement's wording for a readable copy was not used")
		}
	})
	t.Run("returns ONLINE as primary", func(t *testing.T) {
		h := setup(t)
		h.fake.mu.Lock()
		delete(h.fake.failRead, ipC)
		h.fake.mu.Unlock()
		want := h.fake.db(ipC).rows
		mv := h.until("rolled back from c", 30, func(mv *sqlv1alpha1.SQLDatabaseMove) bool { return mv.Status.Phase == PhaseRolledBack })
		if mv.Status.Rollback.NewTierPrimary != "c" {
			t.Fatalf("the tail was not taken from the returned primary: %+v", mv.Status.Rollback)
		}
		if d := h.fake.db(srcHost); d.rows != want {
			t.Fatalf("source has %d rows, want %d (c's writes)", d.rows, want)
		}
		// a and b left the group by the move's own REMOVE on c: proven by the readings recorded before it.
		for _, o := range mv.Status.WayBackObservations {
			if o.Member != "c" && !strings.Contains(o.Proof, "hardened") {
				t.Fatalf("%s proven without the move's own reading: %+v", o.Member, o)
			}
		}
	})
}

func stateIDs(mv *sqlv1alpha1.SQLDatabaseMove) map[string]string {
	out := map[string]string{}
	for _, o := range mv.Status.WayBackObservations {
		out[o.Member] = o.StateID
	}
	return out
}

func noSourceRecovery(t *testing.T, h *harness, msg string) {
	t.Helper()
	for _, s := range sourceWrites(h.fake) {
		if strings.HasPrefix(s, "RESTORE DATABASE") {
			t.Fatal(msg)
		}
	}
}

// Round 2, finding 3: the recorded RECOVER target must be read not writable before the source is
// recovered.
func TestR2RecoverTargetUnreadableBlocksTheWayBack(t *testing.T) {
	h := newHarness(t, nil)
	h.cutOver()
	h.update(func(mv *sqlv1alpha1.SQLDatabaseMove) {
		mv.Spec.Rollback = sqlv1alpha1.MoveRollbackSpec{Requested: true, AllowSourceRecovery: true}
	})
	h.until("waiting for group deletion", 3, func(mv *sqlv1alpha1.SQLDatabaseMove) bool {
		return mv.Status.Rollback != nil && mv.Status.Rollback.Step == RStepWaitGroupDeleted
	})
	g := &sqlv1alpha1.SQLDatabaseGroup{ObjectMeta: metav1.ObjectMeta{Name: groupName, Namespace: h.ns}}
	if err := k8sClient.Delete(context.Background(), g); err != nil {
		t.Fatal(err)
	}
	h.until("new copy taken back", 10, func(mv *sqlv1alpha1.SQLDatabaseMove) bool { return mv.Status.Rollback.NewTierStoppedAt != nil })
	h.fake.mu.Lock()
	h.fake.failRead[ipB] = errors.New("unreachable")
	h.fake.mu.Unlock()
	for range 10 {
		h.step()
	}
	for _, s := range sourceWrites(h.fake) {
		if s == "RESTORE DATABASE [OMS_SkoolKraft] WITH RECOVERY;" {
			t.Fatal("the source was recovered while the RECOVER target could not be read")
		}
	}
	h.fake.mu.Lock()
	delete(h.fake.failRead, ipB)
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
	mv.Spec.Source.Endpoint = "elsewhere"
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

// G5 (round 2, reversed): sessions reappear after REMOVE: the tail waits; after the alarm
// threshold the cutover stops in SourceOutsideGroup. Nothing is added back automatically; the only
// source statement is REMOVE.
func TestG5TailNotTakenInTimeStopsWithoutReadd(t *testing.T) {
	h := newHarness(t, nil)
	h.fake.after = func(host, stmt string) {
		if host == srcHost && strings.Contains(stmt, "REMOVE DATABASE") {
			h.fake.host(srcHost).dbs[tdb].sessions = 2
		}
	}
	h.startCutover()
	mv := h.until("stopped outside the group", 80, func(mv *sqlv1alpha1.SQLDatabaseMove) bool { return blockedReason(mv) == ReasonOutsideGroup })
	w := sourceWrites(h.fake)
	if len(w) != 1 || !strings.HasPrefix(w[0], "ALTER AVAILABILITY GROUP [OMS_AG] REMOVE") {
		t.Fatalf("source statements %v", w)
	}
	if d := h.fake.db(srcHost); d.state != stateONLINE || d.group != "" {
		t.Fatalf("source %+v", d)
	}
	c := cond(mv, CondBlocked)
	for _, want := range []string{"OUTSIDE its availability group", "NO standby", "restarted on the old tier", "DROP DATABASE", "log-backup slot"} {
		if !strings.Contains(c.Message, want) {
			t.Fatalf("the condition does not say %q: %s", want, c.Message)
		}
	}
	if mv.Status.Cutover == nil || mv.Status.Cutover.HaltedAt == nil {
		t.Fatalf("halt not recorded: %+v", mv.Status.Cutover)
	}
	// Sessions gone: still nothing is sent until a person asks again.
	h.fake.mu.Lock()
	h.fake.host(srcHost).dbs[tdb].sessions = 0
	h.fake.after = nil
	h.fake.mu.Unlock()
	for range 3 {
		h.step()
	}
	if len(sourceWrites(h.fake)) != 1 {
		t.Fatalf("statements sent while stopped: %v", sourceWrites(h.fake))
	}
	// The retry annotation tries the tail again inside the window, with a fresh alarm clock.
	h.update(func(mv *sqlv1alpha1.SQLDatabaseMove) { mv.Annotations = map[string]string{AnnotationRetry: "1"} })
	h.until("tail taken", 10, func(mv *sqlv1alpha1.SQLDatabaseMove) bool { return mv.Status.Cutover.StoppedAt != nil })
}

// G5 (round 2/3): the window ends between REMOVE and the tail: stopped, no tail, no ADD; the way
// back by a person's rollback ends outside the old group, with the old group's report.
func TestG5WindowOverAfterRemoveStopsThenRollbackReports(t *testing.T) {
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
	h.fake.host(srcHost).dbs[tdb].sessions = 0
	h.fake.after = nil
	h.fake.mu.Unlock()
	h.until("stopped", 5, func(mv *sqlv1alpha1.SQLDatabaseMove) bool { return blockedReason(mv) == ReasonOutsideGroup })
	for _, s := range sourceWrites(h.fake) {
		if strings.HasPrefix(s, "BACKUP LOG") || strings.Contains(s, "ADD DATABASE") {
			t.Fatalf("source statement after the window: %v", sourceWrites(h.fake))
		}
	}
	h.update(func(mv *sqlv1alpha1.SQLDatabaseMove) {
		mv.Spec.Rollback = sqlv1alpha1.MoveRollbackSpec{Requested: true, AllowSourceRecovery: true, Reason: "window over"}
	})
	mv := h.until("rolled back", 10, func(mv *sqlv1alpha1.SQLDatabaseMove) bool { return mv.Status.Phase == PhaseRolledBack })
	if mv.Status.Rollback.Path != PathBeforeTail || !strings.Contains(mv.Status.Rollback.OldGroupReport, "REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT=1") ||
		!strings.Contains(mv.Status.Rollback.OldGroupReport, "WARNING") {
		t.Fatalf("rollback %+v", mv.Status.Rollback)
	}
	if c := cond(mv, CondRollback); c == nil || !strings.Contains(c.Message, "OUTSIDE its availability group") || !strings.Contains(c.Message, "NO standby") {
		t.Fatalf("rollback condition %+v", c)
	}
	if d := h.fake.db(srcHost); d.group != "" || d.state != stateONLINE {
		t.Fatalf("the move added the database back or left it unusable: %+v", d)
	}
}

// Round 2, finding 1: the alarm runs while the tail statement is in flight.
func TestR2AlarmRunsWhileTheTailIsInFlight(t *testing.T) {
	h := newHarness(t, nil)
	block := make(chan struct{})
	h.fake.mu.Lock()
	h.fake.blockTail = block
	h.fake.mu.Unlock()
	h.startCutover()
	h.until("tail in flight", 60, func(mv *sqlv1alpha1.SQLDatabaseMove) bool {
		return mv.Status.Cutover != nil && mv.Status.Cutover.TailURL != ""
	})
	h.until("alarm while in flight", 40, func(mv *sqlv1alpha1.SQLDatabaseMove) bool { return blockedReason(mv) == ReasonOutsideGroup })
	h.fake.mu.Lock()
	h.fake.blockTail = nil
	h.fake.mu.Unlock()
	close(block)
	h.until("tail taken after all", 10, func(mv *sqlv1alpha1.SQLDatabaseMove) bool {
		return mv.Status.Cutover != nil && mv.Status.Cutover.StoppedAt != nil
	})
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
  historyCertificateSHA256: {oms-ag-1.oms-ag.sql-ag.svc.cluster.local: ` + strings.Repeat("cd", 32) + `}
  production: true
`))
	if err != nil {
		t.Fatal(err)
	}
	e := m["oms-ag"]
	if e.Port != 1433 || e.CredentialsSecret.PasswordKey != "password" || len(e.Pins()) != 2 {
		t.Fatalf("%+v pins %v", e, e.Pins())
	}
	for _, bad := range []string{
		"sources: [{name: X, host: h, credentialsSecret: {namespace: a, name: b}, production: false}]",
		"sources: [{name: x, credentialsSecret: {namespace: a, name: b}, production: false}]",
		"sources: [{name: x, host: h, production: false}]",
		"sources: [{name: x, host: h, credentialsSecret: {namespace: a, name: b}, certificateSHA256: zz, production: false}]",
		"sources: [{name: x, host: h, credentialsSecret: {namespace: a, name: b}, production: false, unknown: 1}]",
		// production needs a pin; production must be stated
		"sources: [{name: x, host: h, credentialsSecret: {namespace: a, name: b}, production: true}]",
		"sources: [{name: x, host: h, credentialsSecret: {namespace: a, name: b}}]",
		// one address, two pins
		"sources: [{name: x, host: h, credentialsSecret: {namespace: a, name: b}, production: true, certificateSHA256: " + strings.Repeat("ab", 32) + "}," +
			"{name: y, host: h, credentialsSecret: {namespace: a, name: b}, production: true, certificateSHA256: " + strings.Repeat("cd", 32) + "}]",
	} {
		if _, err := ParseSources([]byte(bad)); err == nil {
			t.Errorf("accepted: %s", bad)
		}
	}
	if m, err := LoadSources(""); err != nil || len(m) != 0 {
		t.Fatal("an empty path must give an empty allowlist")
	}
}
