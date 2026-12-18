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
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/group"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

var cutoverSteps = []string{StepWaitTenantStopped, StepCatchUp, StepCapture, StepRemoveFromSourceGroup, StepTailLogBackup,
	StepApplyTail, StepRecover, StepGroup, StepFullText, StepLogin, StepVerify, StepPublish, StepDone}

// sourceTouched: a statement that changes the source may have run (REMOVE DATABASE or the tail).
func sourceTouched(c *sqlv1alpha1.MoveCutoverStatus) bool {
	return c != nil && (c.RemoveSentAt != nil || c.RemovedFromSourceGroupAt != nil || c.TailURL != "")
}

func (r *Reconciler) setStep(st *state, step string) {
	c := st.mv.Status.Cutover
	if c.Step != step {
		c.Step, c.StepStartedAt, c.Attempts = step, mt(st.now), 0
		r.event(st.mv, corev1.EventTypeNormal, "CutoverStep", "step "+step)
	}
}

func (r *Reconciler) cutoverBlocked(st *state, reason, msg string) {
	st.mv.Status.Phase = PhaseCuttingOver
	setCond(st.mv, CondBlocked, metav1.ConditionTrue, reason, msg+manualState(st))
	setCond(st.mv, CondCutover, metav1.ConditionFalse, reason, "cutover step "+st.mv.Status.Cutover.Step+" waits; see condition Blocked")
	st.want(30 * time.Second)
}

// failed counts a failed statement step; after maxAttempts the move waits for the retry annotation.
func (r *Reconciler) failed(st *state, what string, err error) {
	c := st.mv.Status.Cutover
	c.Attempts++
	msg := fmt.Sprintf("%s failed (attempt %d of %d): %v", what, c.Attempts, maxAttempts, err)
	r.event(st.mv, corev1.EventTypeWarning, "CutoverStepFailed", msg)
	if c.Attempts >= maxAttempts {
		msg += fmt.Sprintf("; not retried until annotation %s gets a new value, or roll back (spec.rollback.requested)", AnnotationRetry)
	}
	r.cutoverBlocked(st, "StepFailed", msg)
	st.want(time.Minute)
}

// exhausted reports a step whose attempts are used up, without counting another one.
func (r *Reconciler) exhausted(st *state, what string) {
	r.cutoverBlocked(st, "StepFailed", fmt.Sprintf("%s failed %d times; not retried until annotation %s gets a new value, or roll back (spec.rollback.requested)", what, maxAttempts, AnnotationRetry))
	st.want(time.Minute)
}

func (st *state) mayTry() bool {
	return st.mv.Status.Cutover.Attempts < maxAttempts
}

// manualState is appended to every blocked message of the cutover: where the tenant's data is.
func manualState(st *state) string {
	c := st.mv.Status.Cutover
	db := quoteName(st.mv.Spec.DatabaseName)
	switch {
	case c == nil || (c.TailURL == "" && c.RemovedFromSourceGroupAt == nil):
		return ". Where the tenant is: on the old tier, unchanged (the source copy is ONLINE and writable); starting the tenant's pods again with the old values resumes service."
	case c.StoppedAt == nil && c.TailURL == "":
		return fmt.Sprintf(". Where the tenant is: on the old tier; the source copy is ONLINE and writable but no longer in %s (its old secondary copy is RESTORING). Roll back to re-add it (spec.rollback.requested + allowSourceRecovery).", st.mv.Spec.Source.AvailabilityGroup)
	case c.RecoveredAt == nil && st.mv.Status.SourceDatabaseState != stateRESTORING:
		return fmt.Sprintf(". Where the tenant is: on the old tier; the source copy is %s (the tail-log backup %s did not complete) and no member copy is recovered. Retry, or roll back to re-add it to its group.", st.mv.Status.SourceDatabaseState, c.TailURL)
	case c.RecoveredAt == nil:
		return fmt.Sprintf(". Where the tenant is: nowhere writable. The source copy is RESTORING after the tail-log backup %s; no member copy is recovered. Way back without loss: roll back (spec.rollback.requested + allowSourceRecovery), which runs RESTORE DATABASE %s WITH RECOVERY on the source. Way forward: retry.", c.TailURL, db)
	default:
		return fmt.Sprintf(". Where the tenant is: on the new tier only. The member %s holds the only writable copy (recovered %s); the source copy is RESTORING. The tenant's pods must not start until status.phase is CutOver; roll back with spec.rollback.requested.",
			c.RecoverSentTo, c.RecoveredAt.UTC().Format(time.RFC3339))
	}
}

// gate decides whether a requested cutover may start now.
func (r *Reconciler) gate(ctx context.Context, st *state) string {
	mv := st.mv
	cs := mv.Spec.Cutover
	switch {
	case !cs.Requested:
		return "spec.cutover.requested is false"
	case cs.WindowStart == nil || cs.WindowEnd == nil || st.now.Before(cs.WindowStart.Time) || !st.now.Before(cs.WindowEnd.Time):
		return "now is outside the planned window spec.cutover.windowStart..windowEnd"
	case !mv.Spec.AllowSourceTailLogBackup:
		return "spec.allowSourceTailLogBackup is false: the cutover needs the tail-log backup on the source (and REMOVE DATABASE when the source is in a group)"
	case mv.Status.ChainBreak != "":
		return "the log chain is broken: " + mv.Status.ChainBreak
	case mv.Status.AbortedWindowStart != nil && cs.WindowStart.Equal(mv.Status.AbortedWindowStart):
		return "a cutover in this window was aborted after REMOVE (the database was added back to its group); set a new window to try again"
	case mv.Status.SourceIdentity == nil:
		return "the source's identity is not pinned yet"
	}
	if c := apimeta.FindStatusCondition(mv.Status.Conditions, CondReadyForCutover); c == nil || c.Status != metav1.ConditionTrue {
		why := "pre-seed is not ready"
		if c != nil {
			why += ": " + c.Message
		}
		return why
	}
	if !createGroup(mv) {
		if msg := r.checkReferencedGroup(ctx, st); msg != "" {
			return msg
		}
	}
	return ""
}

// checkReferencedGroup validates an existing target group (create=false).
func (r *Reconciler) checkReferencedGroup(ctx context.Context, st *state) string {
	g := &sqlv1alpha1.SQLDatabaseGroup{}
	if err := r.reader().Get(ctx, types.NamespacedName{Name: st.mv.Spec.Group.Name, Namespace: st.mv.Namespace}, g); err != nil {
		return fmt.Sprintf("group.create is false but SQLDatabaseGroup %s cannot be read: %v", st.mv.Spec.Group.Name, err)
	}
	return groupMismatch(st, g)
}

func groupMismatch(st *state, g *sqlv1alpha1.SQLDatabaseGroup) string {
	mv := st.mv
	var p []string
	if g.Spec.InstanceSet != mv.Spec.InstanceSet {
		p = append(p, "instanceSet "+g.Spec.InstanceSet)
	}
	if !strings.EqualFold(g.Spec.DatabaseName, mv.Spec.DatabaseName) {
		p = append(p, "databaseName "+g.Spec.DatabaseName)
	}
	if g.Spec.Placement.PreferredPrimary != mv.Spec.Group.PreferredPrimary {
		p = append(p, "preferredPrimary "+g.Spec.Placement.PreferredPrimary)
	}
	if g.Spec.Seeding.Mode != sqlv1alpha1.SeedingManual {
		p = append(p, "seeding.mode is not Manual (automatic seeding would refuse the restored copies)")
	}
	if g.Spec.Bootstrap != "" && g.Spec.Bootstrap != sqlv1alpha1.BootstrapAdopt {
		p = append(p, "bootstrap is not Adopt")
	}
	gm := group.Members(g, st.set)
	for _, m := range gm {
		found := false
		for _, x := range st.members {
			found = found || x == m
		}
		if !found {
			p = append(p, "placement member "+m+" is not pre-seeded by the move")
		}
	}
	if len(p) == 0 {
		return ""
	}
	return fmt.Sprintf("SQLDatabaseGroup %s does not match the move: %s", g.Name, strings.Join(p, "; "))
}

// cutover runs the stop step by step. Every step judges from what it observes, so it resumes after
// an operator restart at any point.
func (r *Reconciler) cutover(ctx context.Context, st *state) error {
	mv := st.mv
	c := mv.Status.Cutover
	if c == nil {
		// Not started: keep following, and start only on the instruction inside the window.
		if err := r.preseed(ctx, st, false); err != nil {
			return err
		}
		if why := r.gate(ctx, st); why != "" {
			setCond(mv, CondCutover, metav1.ConditionFalse, "NotStarted", "cutover not started: "+why)
			return nil
		}
		cs := mv.Spec.Cutover
		r.holdEntry(mv, st.endpoint)
		mv.Status.Cutover = &sqlv1alpha1.MoveCutoverStatus{StartedAt: mt(st.now), RequestedBy: cs.RequestedBy, WindowStart: cs.WindowStart, WindowEnd: cs.WindowEnd,
			PreferredPrimary: mv.Spec.Group.PreferredPrimary, Members: slices.Clone(st.members)}
		r.setStep(st, StepWaitTenantStopped)
		r.event(mv, corev1.EventTypeNormal, "CutoverStarted", fmt.Sprintf("cutover requested by %s for the window %s..%s", cs.RequestedBy,
			cs.WindowStart.UTC().Format(time.RFC3339), cs.WindowEnd.UTC().Format(time.RFC3339)))
		c = mv.Status.Cutover
	}
	if c.Step == StepDone {
		mv.Status.Phase = PhaseCutOver
		return nil
	}
	mv.Status.Phase = PhaseCuttingOver
	setCond(mv, CondBlocked, metav1.ConditionFalse, "None", "")
	setCond(mv, CondCutover, metav1.ConditionTrue, "InProgress", "step "+c.Step)
	if c.Step != StepVerify {
		// An acceptance can only answer a mismatch the move has observed and published.
		r.refuseAcceptance(st)
	}
	// Abort before anything on the source changed: the request was withdrawn or the window ended.
	if !sourceTouched(c) {
		cs := mv.Spec.Cutover
		if !cs.Requested || (cs.WindowEnd != nil && !st.now.Before(cs.WindowEnd.Time)) {
			r.event(mv, corev1.EventTypeNormal, "CutoverAborted", "the request was withdrawn or the window ended before any source statement; back to following")
			mv.Status.Cutover = nil
			mv.Status.CutoverAttempt++ // an untouched attempt is closed; the record starts the next one clean
			r.dropEntry(mv)
			setCond(mv, CondCutover, metav1.ConditionFalse, "Aborted", "aborted at step "+c.Step+" before any statement on the source; the tenant is on the old tier, unchanged")
			return r.preseed(ctx, st, false)
		}
	}
	for range len(cutoverSteps) {
		before := c.Step
		var err error
		switch c.Step {
		case StepWaitTenantStopped:
			r.stepWaitTenantStopped(ctx, st)
		case StepCatchUp:
			err = r.stepCatchUp(ctx, st)
		case StepCapture:
			r.stepCapture(ctx, st)
		case StepRemoveFromSourceGroup:
			err = r.stepRemoveFromSourceGroup(ctx, st)
		case StepTailLogBackup:
			err = r.stepTail(ctx, st)
		case StepApplyTail:
			err = r.stepApplyTail(ctx, st)
		case StepRecover:
			r.stepRecover(ctx, st)
		case StepGroup:
			err = r.stepGroup(ctx, st)
		case StepFullText:
			err = r.stepFullText(ctx, st)
		case StepLogin:
			err = r.stepLogin(ctx, st)
		case StepVerify:
			err = r.stepVerify(ctx, st)
		case StepPublish:
			err = r.stepPublish(ctx, st)
		case StepDone:
			mv.Status.Phase = PhaseCutOver
			return nil
		}
		if err != nil {
			return err
		}
		if c.Step == before {
			return nil // waiting in this step
		}
		if err := r.persist(ctx, st); err != nil {
			return err
		}
	}
	return nil
}

func (r *Reconciler) stepWaitTenantStopped(ctx context.Context, st *state) {
	mv := st.mv
	// Checked again here: the pairing may have been removed after the cutover started. Nothing on
	// the source has changed yet (SQLOP-21).
	if msg := r.loginPairing(ctx, st); msg != "" {
		next := loginNotPairedEffect + "; nothing on the source has changed. Pair the namespace (config/tenant-rbac) or withdraw spec.cutover.requested"
		if mv.Spec.Cutover.TenantStopped {
			// The tenant is already marked stopped: say so, and that it may start again on the old tier.
			next = "spec.cutover.tenantStopped is set, but the cutover does not go on while the namespace is not paired; nothing on the source has changed " +
				"and the tenant can start again on the old tier. Pair the namespace (config/tenant-rbac) to continue, or withdraw spec.cutover.requested"
		}
		r.cutoverBlocked(st, ReasonLoginNotPaired, msg+". "+next)
		st.want(15 * time.Second)
		return
	}
	if !mv.Spec.Cutover.TenantStopped {
		r.cutoverBlocked(st, "WaitingForTenantStop", "waiting for spec.cutover.tenantStopped: the move does not stop the tenant; scale every tenant workload to zero, then set the marker")
		setCond(mv, CondBlocked, metav1.ConditionFalse, "Waiting", "")
		st.want(15 * time.Second)
		return
	}
	sdb, err := r.readSource(ctx, st)
	if err != nil {
		r.cutoverBlocked(st, sourceReason(err), err.Error())
		return
	}
	if msg := sourceUsable(st, sdb); msg != "" {
		r.cutoverBlocked(st, "SourceNotReady", msg)
		return
	}
	if sdb.Sessions > 0 {
		r.cutoverBlocked(st, "TenantSessions", fmt.Sprintf("%d sessions still use %s on %s although the tenant is marked stopped; the move kills no session. Find them in sys.dm_exec_sessions and stop their clients",
			sdb.Sessions, mv.Spec.DatabaseName, sdb.Server))
		st.want(10 * time.Second)
		return
	}
	mv.Status.Cutover.TenantStoppedAt = mt(st.now)
	r.setStep(st, StepCatchUp)
}

// sourceUsable checks the source copy before the tail: ONLINE, and primary of the named group.
func sourceUsable(st *state, sdb *SourceDB) string {
	mv := st.mv
	if !sdb.Exists || sdb.State != stateONLINE {
		return fmt.Sprintf("the source database %s is %q on %s, not ONLINE", mv.Spec.DatabaseName, sdb.State, sdb.Server)
	}
	ag := mv.Spec.Source.AvailabilityGroup
	if sdb.Group != "" && !strings.EqualFold(sdb.Group, ag) {
		return fmt.Sprintf("the source database is in availability group %s, not %q (spec.source.availabilityGroup)", sdb.Group, ag)
	}
	if sdb.Group != "" && sdb.GroupRole != rolePRIMARY {
		return fmt.Sprintf("%s is %s in %s, not PRIMARY: spec.source.host must reach the primary", sdb.Server, sdb.GroupRole, sdb.Group)
	}
	return ""
}

func (r *Reconciler) stepCatchUp(ctx context.Context, st *state) error {
	if err := r.readHistory(ctx, st, st.mv.Status.Cutover.StepStartedAt != nil && st.now.Sub(st.mv.Status.Cutover.StepStartedAt.Time) < 5*time.Second); err != nil {
		r.cutoverBlocked(st, sourceReason(err), err.Error())
		return nil
	}
	r.recordHistory(st)
	// The read starts above the slowest member: when every member already has the newest log
	// backup it returns none, and the target is the newest one recorded earlier.
	target := ""
	if l := st.hist.LastLog(); l != nil {
		target = l.LastLSN
	} else if sl := st.mv.Status.SourceLastLogBackup; sl != nil {
		target = sl.LastLSN
	}
	for _, m := range st.members {
		if err := r.advance(ctx, st, m, true); err != nil {
			return err
		}
	}
	if blocked := r.blockedMembers(st); blocked != "" {
		r.cutoverBlocked(st, "MemberBlocked", blocked)
		return nil
	}
	if target == "" {
		r.cutoverBlocked(st, "NoLogBackup", "the source's history shows no log backup after the full; take one on the source before the cutover")
		return nil
	}
	if ok, behind := r.atLSN(st, target); !ok {
		setCond(st.mv, CondCutover, metav1.ConditionTrue, "CatchingUp", "applying the last log backups: "+strings.Join(behind, ", "))
		st.want(5 * time.Second)
		return nil
	}
	r.setStep(st, StepCapture)
	return nil
}

func (r *Reconciler) blockedMembers(st *state) string {
	var out []string
	if st.mv.Status.ChainBreak != "" {
		out = append(out, "chain break: "+st.mv.Status.ChainBreak)
	}
	for _, m := range st.members {
		if ms := memberStatus(st.mv, m); ms.State == MemberBlocked {
			out = append(out, m+": "+ms.Message)
		}
	}
	return strings.Join(out, "; ")
}

// capture reads the source's metadata row counts (sys.dm_db_partition_stats: no table scan on the
// shared primary). Called with the tenant stopped and zero sessions observed in the same pass; the
// last capture is the one taken immediately before the tail-log backup.
func (r *Reconciler) capture(ctx context.Context, st *state) error {
	mv := st.mv
	v := mv.Spec.Verification
	sample := v.SampleTables
	if sample == 0 {
		sample = 20
	}
	checks, err := r.SQL.TableChecks(ctx, st.source, mv.Spec.DatabaseName, v.Tables, sample)
	if err != nil {
		return err
	}
	vs := &sqlv1alpha1.MoveVerificationStatus{CapturedAt: mt(st.now), Reference: "read in a separate query just before the tail-log backup (fallback: the tail batch's own read was not received)"}
	for _, tc := range checks {
		vs.Tables = append(vs.Tables, sqlv1alpha1.MoveTableCheck{Table: tc.Table, SourceRows: tc.Rows})
	}
	mv.Status.Verification = vs
	return nil
}

func (r *Reconciler) stepCapture(ctx context.Context, st *state) {
	mv := st.mv
	sdb, err := r.readSource(ctx, st)
	if err != nil {
		r.cutoverBlocked(st, sourceReason(err), err.Error())
		return
	}
	if sdb.Sessions > 0 {
		r.cutoverBlocked(st, "TenantSessions", fmt.Sprintf("%d sessions use %s on the source again; waiting for zero", sdb.Sessions, mv.Spec.DatabaseName))
		return
	}
	if err := r.capture(ctx, st); err != nil {
		r.failed(st, "reading the metadata row counts on the source", err)
		return
	}
	r.setStep(st, StepRemoveFromSourceGroup)
}

// sourceGate tells whether a cutover statement may be sent to the source now: the switch is on,
// the instruction stands, now is inside the planned window, and the tenant-stopped marker is set.
// It is checked before EVERY source statement of the cutover, not only at its start.
func sourceGate(st *state) string {
	mv := st.mv
	cs := mv.Spec.Cutover
	switch {
	case !mv.Spec.AllowSourceTailLogBackup:
		return "spec.allowSourceTailLogBackup is false"
	case !cs.Requested:
		return "spec.cutover.requested was withdrawn"
	case cs.WindowStart == nil || cs.WindowEnd == nil || st.now.Before(cs.WindowStart.Time) || !st.now.Before(cs.WindowEnd.Time):
		return "now is outside the planned window"
	case !cs.TenantStopped:
		return "spec.cutover.tenantStopped is not set"
	}
	return ""
}

func (st *state) identity() Identity {
	id := st.mv.Status.SourceIdentity
	return Identity{Server: id.Server, BrokerGUID: id.BrokerGUID, FamilyGUID: id.FamilyGUID, GroupID: id.GroupID}
}

// sourceWrite sends a cutover statement to the source behind the gate and the identity guard
// (checked by SQL Server in the same batch, before the statement).
// sourceWrite sends one guarded statement to the source; prefix (session settings) goes before the
// guard.
func (r *Reconciler) sourceWrite(ctx context.Context, st *state, guard, prefix, stmt string) error {
	if why := sourceGate(st); why != "" {
		return fmt.Errorf("refused: %s", why)
	}
	if st.mv.Status.SourceIdentity == nil {
		return fmt.Errorf("refused: the source's identity is not pinned")
	}
	return r.SQL.Exec(ctx, st.source, "", prefix+GuardSQL(st.identity(), st.mv.Spec.DatabaseName, guard, "")+stmt, statementTimeout)
}

func (r *Reconciler) stepRemoveFromSourceGroup(ctx context.Context, st *state) error {
	mv := st.mv
	c := mv.Status.Cutover
	ag := mv.Spec.Source.AvailabilityGroup
	if ag == "" {
		r.setStep(st, StepTailLogBackup)
		return nil
	}
	if why := sourceGate(st); why != "" {
		r.cutoverBlocked(st, "SourceWriteNotAllowed", why+"; REMOVE DATABASE is not sent")
		return nil
	}
	sdb, err := r.readSource(ctx, st)
	if err != nil {
		r.cutoverBlocked(st, sourceReason(err), err.Error())
		return nil
	}
	if sdb.Exists && sdb.Group == "" {
		if c.RemoveSentAt == nil {
			r.cutoverBlocked(st, "SourceNotInGroup", fmt.Sprintf("the source database is in no availability group although this move never removed it from %s; nothing is sent. Check the source", ag))
			return nil
		}
		if c.RemovedFromSourceGroupAt == nil {
			c.RemovedFromSourceGroupAt = mt(st.now)
		}
		r.setStep(st, StepTailLogBackup)
		return nil
	}
	if msg := sourceUsable(st, sdb); msg != "" {
		r.cutoverBlocked(st, "SourceNotReady", msg)
		return nil
	}
	if sdb.Sessions > 0 {
		r.cutoverBlocked(st, "TenantSessions", fmt.Sprintf("%d sessions use %s on the source; REMOVE DATABASE waits for zero", sdb.Sessions, mv.Spec.DatabaseName))
		return nil
	}
	if !st.mayTry() {
		r.exhausted(st, "ALTER AVAILABILITY GROUP REMOVE DATABASE")
		return nil
	}
	// On record (locked write) before the statement: only then may "in no group" later be read as
	// "removed by this move".
	c.RemoveSentAt = mt(st.now)
	if err := r.persist(ctx, st); err != nil {
		return err
	}
	if err := r.sourceWrite(ctx, st, GuardOnlineInGroup, DeadlockPriority, RemoveFromGroupSQL(ag, mv.Spec.DatabaseName)); err != nil {
		r.failed(st, fmt.Sprintf("ALTER AVAILABILITY GROUP %s REMOVE DATABASE on %s", ag, sdb.Server), err)
		return nil
	}
	c.RemovedFromSourceGroupAt = mt(st.now)
	r.event(mv, corev1.EventTypeNormal, "RemovedFromSourceGroup", fmt.Sprintf("%s removed from %s on %s", mv.Spec.DatabaseName, ag, sdb.Server))
	r.setStep(st, StepTailLogBackup)
	return nil
}

// tailDeadline is the alarm threshold for the time the source spends ONLINE outside its group
// between REMOVE and the tail-log backup. Past it the cutover stops (SourceOutsideGroup) and sends
// nothing more to the source; the move never adds the database back by itself.
const tailDeadline = 5 * time.Minute

// outsideGroupMessage is the condition of a cutover stopped after REMOVE without a tail.
func outsideGroupMessage(st *state, why string) string {
	mv := st.mv
	c := mv.Status.Cutover
	db, ag := quoteName(mv.Spec.DatabaseName), quoteName(mv.Spec.Source.AvailabilityGroup)
	since := c.RemoveSentAt.UTC().Format(time.RFC3339)
	return fmt.Sprintf("cutover stopped: %s. The source database %s is ONLINE and writable on the old primary %s but OUTSIDE its availability group %s since %s (%ds), with NO standby. "+
		"The tenant may be restarted on the old tier as it is. Nothing more is sent to the source. "+
		"To restore the standby by hand (runbook 8.14): on the old primary ALTER AVAILABILITY GROUP %s ADD DATABASE %s; if automatic seeding then fails because the old secondary holds a copy "+
		"(\"Database With Name Already Exists\"): on the old primary ALTER AVAILABILITY GROUP %s REMOVE DATABASE %s; on the old SECONDARY confirm that copy is RESTORING "+
		"(SELECT state_desc FROM sys.databases WHERE name = N'%s') and is not the primary, then DROP DATABASE %s there; then ADD DATABASE again on the old primary right after a log-backup slot, "+
		"so that no log backup runs during seeding (the steps of the incident of 2026-10-12). Or set annotation %s to a new value to try the tail again inside the window, or roll back",
		why, db, mv.Status.SourceServer, ag, since, int64(st.now.Sub(c.RemoveSentAt.Time).Seconds()), ag, db, ag, db,
		strings.ReplaceAll(mv.Spec.DatabaseName, "'", "''"), db, AnnotationRetry)
}

// tailResults keeps the counts read in the tail's own batch until the step reads them.
type tailResults struct {
	mu sync.Mutex
	m  map[types.UID][]TableCheck
}

func (t *tailResults) put(uid types.UID, v []TableCheck) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.m == nil {
		t.m = map[types.UID][]TableCheck{}
	}
	t.m[uid] = v
}

func (t *tailResults) take(uid types.UID) ([]TableCheck, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	v, ok := t.m[uid]
	delete(t.m, uid)
	return v, ok
}

// tailOnRecord checks whether the tail attempt on record completed (the source's msdb is the
// truth). done=true: the step has decided for this pass (moved on or blocked).
// ReasonTailOutcomeUnknown: a failed tail-log backup attempt left a file that could not be read or
// does not continue the chain; no second tail is taken until a person decides.
const ReasonTailOutcomeUnknown = "TailOutcomeUnknown"

// examineTails reads, for every recorded tail device that msdb does not know and that was not
// examined yet, what the failed attempt left there (RESTORE VERIFYONLY and HEADERONLY on a member):
//   - no file: recorded as examined; a retry may follow;
//   - a complete log backup of this database continuing the chain: recorded in the operator's
//     record as part of the chain (ChainExtras, before anything else), so the members apply it
//     before the next tail; when the source is RESTORING it IS the tail;
//   - anything else (unreadable, being written, not continuing the chain): the cutover holds for a
//     person; no second tail is taken that would depend on an unrecorded first.
//
// It returns true when the step is decided for this pass.
func (r *Reconciler) examineTails(ctx context.Context, st *state, sdb *SourceDB, devices []string) bool {
	mv := st.mv
	c := mv.Status.Cutover
	_, rec, err := r.readLedger(ctx, mv)
	if err != nil || rec == nil {
		r.cutoverBlocked(st, "RecordUnreadable", fmt.Sprintf("the operator's record %s cannot be read; no tail is taken", ledgerName(mv)))
		return true
	}
	reader := recordedPrimary(mv)
	t, ok := st.targets[reader]
	if !ok {
		for _, m := range st.members {
			if t, ok = st.targets[m]; ok {
				reader = m
				break
			}
		}
	}
	disk := IsDisk(mv.Spec.Backup.URLPrefix)
	var adopted *BackupSet
	for _, d := range devices {
		if slices.Contains(rec.TailExamined, d) || slices.ContainsFunc(rec.ChainExtras, func(b BackupSet) bool { return slices.Contains(b.Devices, d) }) {
			continue
		}
		if !ok {
			r.cutoverBlocked(st, ReasonTailOutcomeUnknown, fmt.Sprintf("the tail-log backup attempt to %s failed and no member is reachable to read what it left there; no second tail is taken", d))
			return true
		}
		h, err := r.SQL.BackupHeader(ctx, t, d, disk)
		switch {
		case errors.Is(err, ErrBackupAbsent) && sdb.BackupRunning:
			// After a restart the attempt may still be running on the source: no file yet is not
			// proof that it wrote none. Read again once it has ended.
			r.cutoverBlocked(st, "TailBackupRunning", fmt.Sprintf("a BACKUP of %s is still running on the source; what the attempt to %s left is read once it has ended", mv.Spec.DatabaseName, d))
			st.want(10 * time.Second)
			return true
		case errors.Is(err, ErrBackupAbsent):
			// "No file" is trusted only from a member that reads the backup location: on disk an
			// unmounted or unreachable path reads exactly like a missing file (operating system
			// error 2; real SQL, run 45465100472).
			if why := r.locationReadable(ctx, st, reader, t, disk); why != "" {
				r.cutoverBlocked(st, ReasonTailOutcomeUnknown, fmt.Sprintf("no file was found at %s, but %s; the absence is not proven and no second tail is taken", d, why))
				return true
			}
			if err := r.updateLedger(ctx, mv, func(l *ledgerRecord) { l.TailExamined = append(l.TailExamined, d) }); err != nil {
				r.cutoverBlocked(st, "RecordUnreadable", err.Error())
				return true
			}
			continue
		case err != nil:
			r.cutoverBlocked(st, ReasonTailOutcomeUnknown, fmt.Sprintf("the tail-log backup attempt to %s failed and what it left there cannot be read (%v); no second tail is taken. "+
				"A person checks the file (RESTORE HEADERONLY / VERIFYONLY) and the source database's state", d, err))
			return true
		}
		end := chainEnd(st)
		continues := h.Type == TypeLog && strings.EqualFold(h.FamilyGUID, mv.Status.SourceFamilyGUID) && strings.EqualFold(h.DatabaseName, mv.Spec.DatabaseName) &&
			end != "" && group.CompareLSN(h.FirstLSN, end) <= 0 && group.CompareLSN(h.LastLSN, end) > 0
		if !continues {
			after := "nothing"
			if end != "" {
				after = end
			}
			r.cutoverBlocked(st, ReasonTailOutcomeUnknown, fmt.Sprintf("the failed tail-log backup attempt left %s: a complete backup of %s, type %s, LSN %s-%s, family %s, "+
				"which does not continue the chain after %s of family %s; no second tail is taken. A person decides",
				d, h.DatabaseName, h.Type, h.FirstLSN, h.LastLSN, h.FamilyGUID, after, mv.Status.SourceFamilyGUID))
			return true
		}
		b := h.BackupSet
		if err := r.updateLedger(ctx, mv, func(l *ledgerRecord) { l.ChainExtras = append(l.ChainExtras, b) }); err != nil {
			r.cutoverBlocked(st, "RecordUnreadable", err.Error())
			return true
		}
		r.event(mv, corev1.EventTypeWarning, "TailFileAdopted", fmt.Sprintf("the failed tail-log backup attempt wrote a complete log backup %s (LSN %s-%s) that msdb does not know; "+
			"it is recorded as part of the chain and applied on every member before the next backup", d, b.FirstLSN, b.LastLSN))
		r.forgetHistory(mv)
		if err := r.readHistory(ctx, st, true); err != nil {
			r.cutoverBlocked(st, sourceReason(err), err.Error())
			return true
		}
		adopted = &b
	}
	if adopted != nil && sdb.State == stateRESTORING {
		// The source is RESTORING: the file is the tail only if the source proves it was this
		// backup that left it so (review of #51): a NORECOVERY log backup someone else took after
		// the failed attempt would leave writes beyond the file missing on the members.
		if why := r.provesTail(ctx, st, adopted); why != "" {
			r.cutoverBlocked(st, ReasonTailOutcomeUnknown, fmt.Sprintf("the source copy is RESTORING and the failed attempt left a complete log backup %s (LSN %s-%s), but %s; "+
				"it is recorded as part of the chain, not as the tail. No second tail is taken; a person decides", adopted.Devices[0], adopted.FirstLSN, adopted.LastLSN, why))
			return true
		}
		// The attempt took effect: its file is the tail.
		c.TailURL = adopted.Devices[0]
		c.Tail = ref(adopted)
		c.StoppedAt = mt(adopted.Finished)
		c.HaltedAt = nil
		if c.RemoveSentAt != nil && !adopted.Finished.IsZero() {
			c.OutsideGroupSeconds = int64(adopted.Finished.Sub(c.RemoveSentAt.Time).Seconds())
		}
		r.event(mv, corev1.EventTypeNormal, "TailLogBackupTaken", fmt.Sprintf("tail-log backup %s (LSN %s-%s, read from the file; msdb does not know it); the source copy is RESTORING",
			c.TailURL, adopted.FirstLSN, adopted.LastLSN))
		outsideGroupAlarm(mv, st.now)
		r.setStep(st, StepApplyTail)
		return true
	}
	return false
}

// locationReadable says why the backup location cannot be trusted to be readable from member m
// ("" = it reads): the backup m applied last (from the store) must verify from m.
func (r *Reconciler) locationReadable(ctx context.Context, st *state, m string, t Target, disk bool) string {
	ms := memberStatus(st.mv, m)
	if ms.LastApplied == nil || len(ms.LastApplied.Devices) == 0 {
		return m + " has applied no backup to check the backup location with"
	}
	control := ms.LastApplied.Devices[0]
	if _, err := r.SQL.BackupHeader(ctx, t, control, disk); err != nil {
		return fmt.Sprintf("%s cannot read the backup it applied last, %s (%v): the backup location is not readable from it", m, control, err)
	}
	return ""
}

// provesTail says why the source's RESTORING state is not proven to come from backup b ("" =
// proven): the RESTORING copy's redo start LSN (sys.master_files, data file) must equal b's last
// LSN, and the source's msdb must show no log backup of the database starting at or after it.
func (r *Reconciler) provesTail(ctx context.Context, st *state, b *BackupSet) string {
	mv := st.mv
	ms, err := r.SQL.MemberState(ctx, st.source, mv.Spec.DatabaseName, mv.Status.SourceFamilyGUID)
	if err != nil {
		return "the source's redo start LSN cannot be read (" + err.Error() + ")"
	}
	if ms.RedoLSN == "" || group.CompareLSN(ms.RedoLSN, b.LastLSN) != 0 {
		return fmt.Sprintf("the source copy's redo start LSN is %q, not the file's last LSN %s", ms.RedoLSN, b.LastLSN)
	}
	for _, l := range st.hist.Logs {
		if slices.Contains(l.Devices, b.Devices[0]) {
			continue
		}
		if group.CompareLSN(l.FirstLSN, b.LastLSN) >= 0 {
			return fmt.Sprintf("the source's msdb shows a later log backup %s (LSN %s-%s)", strings.Join(l.Devices, ","), l.FirstLSN, l.LastLSN)
		}
	}
	return ""
}

// chainEnd is where the chain known to this move ends: the newest log backup read from the source's
// history or the furthest backup a member applied (the history read starts above the members'
// position, so a caught-up chain reads no log at all).
func chainEnd(st *state) string {
	end := ""
	if l := st.hist.LastLog(); l != nil {
		end = l.LastLSN
	}
	for _, ms := range st.mv.Status.Members {
		if ms.LastApplied != nil && (end == "" || group.CompareLSN(ms.LastApplied.LastLSN, end) > 0) {
			end = ms.LastApplied.LastLSN
		}
	}
	return end
}

// recordedTails returns the tail devices in the operator's record (the status's device included).
func (r *Reconciler) recordedTails(ctx context.Context, mv *sqlv1alpha1.SQLDatabaseMove) ([]string, error) {
	_, rec, err := r.readLedger(ctx, mv)
	if err != nil {
		return nil, err
	}
	var out []string
	if rec != nil {
		out = rec.tails()
	}
	if t := mv.Status.Cutover.TailURL; t != "" && !slices.Contains(out, t) {
		out = append(out, t)
	}
	return out, nil
}

func (r *Reconciler) tailOnRecord(ctx context.Context, st *state, sdb *SourceDB, job Job, finished bool) bool {
	mv := st.mv
	c := mv.Status.Cutover
	// Did an attempt on record complete? The source's history is the truth, for every device the
	// record holds (an attempt whose outcome was not seen may have completed: its backup is found
	// here and no second tail is taken).
	if err := r.readHistory(ctx, st, true); err != nil {
		r.cutoverBlocked(st, sourceReason(err), err.Error())
		return true
	}
	devices, err := r.recordedTails(ctx, mv)
	if err != nil {
		r.cutoverBlocked(st, "RecordUnreadable", err.Error())
		return true
	}
	// A recorded chain extra (an attempt's file msdb does not know, merged into the history) is
	// part of the chain, never the proof that the tail was taken: only the source's own msdb row
	// is. The newest match wins.
	extras := map[string]bool{}
	if _, rec, err := r.readLedger(ctx, mv); err == nil && rec != nil {
		for _, b := range rec.ChainExtras {
			for _, d := range b.Devices {
				extras[d] = true
			}
		}
	}
	for i := len(st.hist.Logs) - 1; i >= 0; i-- {
		l := &st.hist.Logs[i]
		if len(l.Devices) == 1 && slices.Contains(devices, l.Devices[0]) && !extras[l.Devices[0]] {
			c.TailURL = l.Devices[0]
			c.Tail = ref(l)
			c.StoppedAt = mt(l.Finished)
			c.HaltedAt = nil
			if c.RemoveSentAt != nil {
				c.OutsideGroupSeconds = int64(l.Finished.Sub(c.RemoveSentAt.Time).Seconds())
			}
			r.event(mv, corev1.EventTypeNormal, "TailLogBackupTaken", fmt.Sprintf("tail-log backup %s (LSN %s-%s); the source copy is RESTORING", c.TailURL, l.FirstLSN, l.LastLSN))
			outsideGroupAlarm(mv, st.now) // the tail is in msdb: no longer "may be writable"
			r.setStep(st, StepApplyTail)
			return true
		}
	}
	// No recorded device is in msdb. Before anything else, a retry above all, read what each failed
	// attempt left at its device (SQLOP-21: an attempt can write its whole file and then fail).
	if done := r.examineTails(ctx, st, sdb, devices); done {
		return true
	}
	if sdb.State == stateRESTORING {
		r.cutoverBlocked(st, "SourceRestoringWithoutTail", fmt.Sprintf("the source copy is RESTORING but the source's history has no backup to the recorded devices (%s); something else changed it. "+
			"Check msdb.dbo.backupset on the source; nothing more is sent", strings.Join(devices, ", ")))
		if c.RemoveSentAt != nil {
			setCond(mv, CondOutsideGroup, metav1.ConditionTrue, ReasonOutsideGroup, "the source copy is RESTORING (not writable), outside its availability group "+
				mv.Spec.Source.AvailabilityGroup+", and no tail-log backup to a recorded device is in its msdb")
		}
		return true
	}
	if finished && job.Err != nil {
		r.failed(st, "BACKUP LOG ... WITH NORECOVERY on the source", job.Err)
	}
	return false
}

// restoringAlarm: once the source reads RESTORING after REMOVE and no tail is recorded yet, it is
// not writable; the alarm says what is known (SQLOP-21), whatever the tail's record shows.
func restoringAlarm(st *state, sdb *SourceDB) {
	mv := st.mv
	if c := mv.Status.Cutover; c.RemoveSentAt != nil && sdb.State == stateRESTORING && c.Tail == nil {
		setCond(mv, CondOutsideGroup, metav1.ConditionTrue, ReasonOutsideGroup, "the source copy is RESTORING (not writable), outside its availability group "+
			mv.Spec.Source.AvailabilityGroup+"; the tail-log backup that made it so is being matched to the record")
	}
}

func (r *Reconciler) stepTail(ctx context.Context, st *state) error {
	mv := st.mv
	c := mv.Status.Cutover
	key := sourceKey(mv)
	// The alarm runs first, also while a tail statement is (or seems to be) in flight.
	removed := c.RemoveSentAt != nil
	clock := c.RemoveSentAt
	if c.TailClockFrom != nil {
		clock = c.TailClockFrom
	}
	late := removed && clock != nil && st.now.Sub(clock.Time) > tailDeadline
	job, running := r.Runner.Get(key)
	if running && job.Running() {
		if late {
			setCond(mv, CondBlocked, metav1.ConditionTrue, ReasonOutsideGroup, outsideGroupMessage(st, fmt.Sprintf("the tail-log backup started at %s has not completed within %s of REMOVE",
				job.Started.UTC().Format(time.RFC3339), tailDeadline)))
		} else {
			setCond(mv, CondCutover, metav1.ConditionTrue, "TailLogBackup", "BACKUP LOG ... WITH NORECOVERY running on the source since "+job.Started.UTC().Format(time.RFC3339))
		}
		st.want(5 * time.Second)
		return nil
	}
	job, finished := r.Runner.Take(key)
	if finished {
		if counts, ok := r.tails.take(mv.UID); ok && job.Err == nil {
			r.setReference(st, counts, "read in the same batch as the tail-log backup")
		}
	}
	sdb, err := r.readSource(ctx, st)
	if err != nil {
		if removed {
			r.outsideAlarm(st, "the source cannot be read ("+err.Error()+")")
			st.want(30 * time.Second)
			return nil
		}
		r.cutoverBlocked(st, sourceReason(err), err.Error())
		return nil
	}
	restoringAlarm(st, sdb)
	if c.TailURL != "" {
		if done := r.tailOnRecord(ctx, st, sdb, job, finished); done {
			return nil
		}
	}
	gate := sourceGate(st)
	if !removed && (gate != "" || !st.mayTry()) {
		// Nothing on the source was changed by this cutover: back to following.
		why := gate
		if why == "" {
			why = fmt.Sprintf("the tail-log backup failed %d times", maxAttempts)
		}
		return r.abortUntouched(st, why)
	}
	if removed && (c.HaltedAt != nil || late || gate != "" || !st.mayTry()) {
		why := "the cutover was stopped earlier"
		switch {
		case late:
			why = fmt.Sprintf("the tail-log backup was not taken within %s of REMOVE", tailDeadline)
		case gate != "":
			why = gate
		case !st.mayTry():
			why = fmt.Sprintf("the tail-log backup failed %d times", maxAttempts)
		}
		if c.HaltedAt == nil {
			c.HaltedAt = mt(st.now)
			r.event(mv, corev1.EventTypeWarning, ReasonOutsideGroup, outsideGroupMessage(st, why))
		}
		st.mv.Status.Phase = PhaseCuttingOver
		setCond(mv, CondBlocked, metav1.ConditionTrue, ReasonOutsideGroup, outsideGroupMessage(st, why))
		setCond(mv, CondCutover, metav1.ConditionFalse, ReasonOutsideGroup, "stopped after REMOVE; see condition Blocked")
		st.want(time.Minute)
		return nil
	}
	if msg := sourceUsable(st, sdb); msg != "" {
		r.cutoverBlocked(st, "SourceNotReady", msg)
		return nil
	}
	if sdb.Group != "" {
		r.cutoverBlocked(st, "SourceInGroup", fmt.Sprintf("the source database is still in %s; the tail-log backup WITH NORECOVERY is not possible there", sdb.Group))
		return nil
	}
	if sdb.Sessions > 0 {
		r.cutoverBlocked(st, "TenantSessions", fmt.Sprintf("%d sessions use %s on the source; the tail-log backup waits for zero (alarm %s after REMOVE)",
			sdb.Sessions, mv.Spec.DatabaseName, tailDeadline))
		st.want(5 * time.Second)
		return nil
	}
	// A fallback reference read in this pass with zero sessions observed; the batch of the tail
	// reads the counts again, immediately before BACKUP LOG, and that read is the reference.
	if err := r.capture(ctx, st); err != nil {
		r.failed(st, "reading the metadata row counts on the source", err)
		return nil
	}
	c.TailAttempt++
	c.TailURL = TailDevice(mv.Spec.Backup.URLPrefix, mv.Spec.DatabaseName, "tail", st.now.UTC().Format("20060102T150405Z"), c.TailAttempt)
	// The record leads: the new device is in the operator's record before the status names it, and
	// both before the statement is sent. A stop in between leaves a recorded device that was never
	// used, which the record's check accepts (every attempt's device is recorded, SQLOP-21).
	if err := r.writeLedger(ctx, mv, entryNote(st.endpoint)); err != nil {
		return err
	}
	if err := r.persist(ctx, st); err != nil {
		return err
	}
	stmt := DeadlockPriority + GuardSQL(st.identity(), mv.Spec.DatabaseName, GuardOnlineNoGroup, "") + TailCaptureSQL(mv.Spec.DatabaseName) +
		TailLogBackupSQL(mv.Spec.DatabaseName, c.TailURL, IsDisk(mv.Spec.Backup.URLPrefix))
	src, uid := st.source, mv.UID
	r.Runner.Start(key, "tail-log backup "+c.TailURL, 0, st.now, func(ctx context.Context) error {
		counts, err := r.SQL.ExecCapture(ctx, src, stmt, tailBound)
		if err == nil {
			r.tails.put(uid, counts)
		}
		return err
	})
	r.event(mv, corev1.EventTypeNormal, "TailLogBackupStarted", "BACKUP LOG WITH NORECOVERY to "+c.TailURL)
	st.want(3 * time.Second)
	return nil
}

// setReference stores the source counts the new copy is compared with.
func (r *Reconciler) setReference(st *state, counts []TableCheck, how string) {
	v := st.mv.Spec.Verification
	sample := v.SampleTables
	if sample == 0 {
		sample = 20
	}
	vs := &sqlv1alpha1.MoveVerificationStatus{CapturedAt: mt(st.now), Reference: how}
	for _, tc := range pickTables(counts, v.Tables, sample) {
		vs.Tables = append(vs.Tables, sqlv1alpha1.MoveTableCheck{Table: tc.Table, SourceRows: tc.Rows})
	}
	st.mv.Status.Verification = vs
}

// abortUntouched ends a cutover that changed nothing on the source.
func (r *Reconciler) abortUntouched(st *state, why string) error {
	mv := st.mv
	msg := "cutover stopped before any statement changed the source: " + why + ". The tenant is on the old tier, unchanged; a new cutover needs a new window"
	r.event(mv, corev1.EventTypeNormal, "CutoverAborted", msg)
	mv.Status.AbortedWindowStart = mv.Status.Cutover.WindowStart
	mv.Status.Cutover = nil
	mv.Status.CutoverAttempt++ // an untouched attempt is closed; the record starts the next one clean
	r.dropEntry(mv)
	setCond(mv, CondCutover, metav1.ConditionFalse, "Aborted", msg)
	setCond(mv, CondBlocked, metav1.ConditionFalse, "None", "")
	return nil
}

func (r *Reconciler) stepApplyTail(ctx context.Context, st *state) error {
	c := st.mv.Status.Cutover
	if err := r.readHistory(ctx, st, false); err != nil {
		r.cutoverBlocked(st, sourceReason(err), err.Error())
		return nil
	}
	if st.hist.FindByLastLSN(c.Tail.LastLSN) == nil {
		if err := r.readHistory(ctx, st, true); err != nil {
			r.cutoverBlocked(st, sourceReason(err), err.Error())
			return nil
		}
	}
	for _, m := range st.members {
		if err := r.advance(ctx, st, m, true); err != nil {
			return err
		}
	}
	if blocked := r.blockedMembers(st); blocked != "" {
		r.cutoverBlocked(st, "MemberBlocked", blocked)
		return nil
	}
	if ok, behind := r.atLSN(st, c.Tail.LastLSN); !ok {
		setCond(st.mv, CondCutover, metav1.ConditionTrue, "ApplyingTail", "applying the tail on every member: "+strings.Join(behind, ", "))
		st.want(3 * time.Second)
		return nil
	}
	for _, m := range st.members {
		memberStatus(st.mv, m).State = MemberAtTail
	}
	c.TailAppliedAt = mt(st.now)
	r.setStep(st, StepRecover)
	return nil
}

// recordedMembers are the members recorded when the cutover started (the spec's otherwise).
func recordedMembers(st *state) []string {
	if c := st.mv.Status.Cutover; c != nil && len(c.Members) > 0 {
		return c.Members
	}
	return st.members
}

// recordedPrimary is the preferred primary recorded when the cutover started.
func recordedPrimary(mv *sqlv1alpha1.SQLDatabaseMove) string {
	if c := mv.Status.Cutover; c != nil && c.PreferredPrimary != "" {
		return c.PreferredPrimary
	}
	return mv.Spec.Group.PreferredPrimary
}

// writableMembers reads every recorded member: the members whose copy is writable, and the members
// that could not be read (a copy that cannot be read cannot be proven not writable).
func (r *Reconciler) writableMembers(ctx context.Context, st *state) (writableOn, unreadable []string) {
	for _, m := range recordedMembers(st) {
		t, ok := st.targets[m]
		if !ok {
			unreadable = append(unreadable, m+" (no pod IP)")
			continue
		}
		d, err := r.SQL.SourceDatabase(ctx, t, st.mv.Spec.DatabaseName)
		if err != nil {
			unreadable = append(unreadable, m+" ("+err.Error()+")")
			continue
		}
		if writable(d) {
			writableOn = append(writableOn, m)
		}
	}
	return writableOn, unreadable
}

// stepRecover recovers exactly one member, the one recorded at the start of the cutover. The
// member is recorded as RECOVER's target with a locked write before the statement; no other member
// is ever recovered, and nothing is recovered while any member cannot be read or another copy is
// writable.
func (r *Reconciler) stepRecover(ctx context.Context, st *state) {
	mv := st.mv
	c := mv.Status.Cutover
	pp := recordedPrimary(mv)
	if c.RecoverSentTo != "" && c.RecoverSentTo != pp {
		r.cutoverBlocked(st, "RecoverRecordedForOther", fmt.Sprintf("RESTORE ... WITH RECOVERY was recorded for %s, not %s; no other member is recovered", c.RecoverSentTo, pp))
		return
	}
	key := memberKey(mv, pp)
	if job, ok := r.Runner.Get(key); ok && job.Running() {
		st.want(3 * time.Second)
		return
	}
	job, finished := r.Runner.Take(key)
	writableOn, unreadable := r.writableMembers(ctx, st)
	if len(unreadable) > 0 {
		msg := "members cannot be read: " + strings.Join(unreadable, ", ") + "; nothing is recovered until every member is read"
		if c.RecoverSentTo != "" {
			msg = fmt.Sprintf("RESTORE ... WITH RECOVERY was sent to %s; waiting to read every member (%s). No other member is ever recovered", c.RecoverSentTo, strings.Join(unreadable, ", "))
		}
		r.cutoverBlocked(st, "MemberUnreadable", msg)
		st.want(10 * time.Second)
		return
	}
	for _, m := range writableOn {
		if m != pp {
			r.cutoverBlocked(st, "OtherCopyWritable", fmt.Sprintf("the copy on %s is writable although only %s may be recovered; nothing more is recovered. A person must look first", m, pp))
			return
		}
	}
	if slices.Contains(writableOn, pp) {
		if c.RecoveredAt == nil {
			c.RecoveredAt = mt(st.now)
		}
		memberStatus(mv, pp).State = MemberRecovered
		r.event(mv, corev1.EventTypeNormal, "Recovered", fmt.Sprintf("%s recovered on %s; it is the only writable copy", mv.Spec.DatabaseName, pp))
		r.setStep(st, StepGroup)
		return
	}
	t := st.targets[pp]
	since := time.Time{}
	if ms := memberStatus(mv, pp); ms.ChainStartedAt != nil {
		since = ms.ChainStartedAt.Time
	}
	tdb, err := r.SQL.TargetDatabase(ctx, t, mv.Spec.DatabaseName, mv.Status.SourceFamilyGUID, since)
	if err != nil {
		r.cutoverBlocked(st, "MemberUnreadable", pp+": "+err.Error())
		return
	}
	if !tdb.Exists || tdb.State != stateRESTORING || tdb.Applied == nil || group.CompareLSN(tdb.Applied.LastLSN, c.Tail.LastLSN) != 0 {
		r.cutoverBlocked(st, "NotAtTail", fmt.Sprintf("%s's copy is %q and not at the tail LSN %s; it is not recovered", pp, tdb.State, c.Tail.LastLSN))
		return
	}
	if finished && job.Err != nil {
		r.failed(st, "RESTORE DATABASE WITH RECOVERY on "+pp, job.Err)
		if !st.mayTry() {
			return
		}
	}
	if !st.mayTry() {
		r.exhausted(st, "RESTORE DATABASE WITH RECOVERY on "+pp)
		return
	}
	c.RecoverSentTo, c.RecoverSentAt = pp, mt(st.now)
	if err := r.persist(ctx, st); err != nil {
		r.cutoverBlocked(st, "StatusNotWritten", "recording the recovery target failed ("+err.Error()+"); nothing is sent")
		return
	}
	// HIGH like every member restore (SQLOP-32): the tenant is stopped until this completes.
	r.start(st, key, "recovery", 0, t, DeadlockPriority+RecoverSQL(mv.Spec.DatabaseName))
	st.want(3 * time.Second)
}

func (r *Reconciler) groupSpec(st *state) *sqlv1alpha1.SQLDatabaseGroup {
	mv := st.mv
	gs := mv.Spec.Group
	g := &sqlv1alpha1.SQLDatabaseGroup{
		ObjectMeta: metav1.ObjectMeta{Name: gs.Name, Namespace: mv.Namespace, Labels: map[string]string{LabelMove: mv.Name}},
		Spec: sqlv1alpha1.SQLDatabaseGroupSpec{
			InstanceSet:                     mv.Spec.InstanceSet,
			DatabaseName:                    mv.Spec.DatabaseName,
			AvailabilityGroupName:           gs.AvailabilityGroupName,
			Placement:                       sqlv1alpha1.GroupPlacement{Members: gs.Members, PreferredPrimary: gs.PreferredPrimary},
			RequiredSynchronizedSecondaries: gs.RequiredSynchronizedSecondaries,
			Seeding:                         sqlv1alpha1.GroupSeedingSpec{Mode: sqlv1alpha1.SeedingManual},
			Bootstrap:                       sqlv1alpha1.BootstrapAdopt,
			Service:                         gs.Service,
			Login:                           gs.Login.DeepCopy(),
		},
	}
	if len(gs.Members) == 0 {
		// a managed placement: the group records the members restored onto at bootstrap
		g.Annotations = map[string]string{sqlv1alpha1.AnnotationInitialMembers: strings.Join(recordedMembers(st), ",")}
	}
	return g
}

func (r *Reconciler) getGroup(ctx context.Context, st *state) (*sqlv1alpha1.SQLDatabaseGroup, error) {
	g := &sqlv1alpha1.SQLDatabaseGroup{}
	err := r.reader().Get(ctx, types.NamespacedName{Name: st.mv.Spec.Group.Name, Namespace: st.mv.Namespace}, g)
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	return g, err
}

func condTrue(g *sqlv1alpha1.SQLDatabaseGroup, typ string) bool {
	c := apimeta.FindStatusCondition(g.Status.Conditions, typ)
	return c != nil && c.Status == metav1.ConditionTrue
}

// groupReady: Healthy, Ready, Protected, every placement member joined and SYNCHRONIZED, address set,
// and the status built from member checks read after since (the start of the waiting step; nil: no
// bound). The group's status may be reported from member checks up to 30 s old
// (--member-check-background, SQLOP-33); lastObserved is the time of the oldest of them, so a status
// read before the step began never lets the cutover go on. A group a cutover waits on is read fresh
// in every pass (cutoverWaiting).
func groupReady(g *sqlv1alpha1.SQLDatabaseGroup, members []string, since *metav1.Time) string {
	var p []string
	if since != nil && (g.Status.LastObserved == nil || g.Status.LastObserved.Before(since)) {
		p = append(p, "not observed since "+since.UTC().Format(time.RFC3339))
	}
	if g.Status.Phase != group.PhaseHealthy {
		p = append(p, "phase "+g.Status.Phase)
	}
	if !condTrue(g, group.CondReady) {
		p = append(p, "not Ready")
	}
	if !condTrue(g, group.CondProtected) {
		p = append(p, "not Protected")
	}
	if g.Status.EndpointTarget == "" {
		p = append(p, "no client address")
	}
	joined := map[string]bool{}
	for _, rs := range g.Status.Replicas {
		joined[rs.Member] = rs.Joined && (rs.Member == g.Status.Primary || rs.SynchronizationState == synchronized)
	}
	for _, m := range members {
		if !joined[m] {
			p = append(p, m+" not joined and SYNCHRONIZED")
		}
	}
	return strings.Join(p, ", ")
}

func (r *Reconciler) stepGroup(ctx context.Context, st *state) error {
	mv := st.mv
	c := mv.Status.Cutover
	g, err := r.getGroup(ctx, st)
	if err != nil {
		return err
	}
	if g == nil {
		if !st.mayTry() {
			r.exhausted(st, "creating SQLDatabaseGroup "+mv.Spec.Group.Name)
			return nil
		}
		if !createGroup(mv) {
			r.cutoverBlocked(st, "GroupMissing", "SQLDatabaseGroup "+mv.Spec.Group.Name+" (group.create=false) does not exist")
			return nil
		}
		c.GroupCreated = true
		if err := r.persist(ctx, st); err != nil {
			return err
		}
		if err := r.Create(ctx, r.groupSpec(st)); err != nil && !apierrors.IsAlreadyExists(err) {
			r.failed(st, "creating SQLDatabaseGroup "+mv.Spec.Group.Name, err)
			return nil
		}
		r.event(mv, corev1.EventTypeNormal, "GroupCreated", fmt.Sprintf("SQLDatabaseGroup %s created (Adopt, Manual seeding); the members join their restored copies without seeding", mv.Spec.Group.Name))
		st.want(5 * time.Second)
		return nil
	}
	if g.Labels[LabelMove] != mv.Name {
		if msg := groupMismatch(st, g); msg != "" {
			r.cutoverBlocked(st, "GroupMismatch", msg)
			return nil
		}
	}
	if why := groupReady(g, st.members, c.StepStartedAt); why != "" {
		timeout := time.Duration(mv.Spec.Cutover.GroupReadyTimeoutSeconds) * time.Second
		if timeout == 0 {
			timeout = 15 * time.Minute
		}
		if c.StepStartedAt != nil && st.now.Sub(c.StepStartedAt.Time) > timeout {
			r.cutoverBlocked(st, "GroupNotReady", fmt.Sprintf("SQLDatabaseGroup %s is not ready after %s: %s. The move takes no action on the timeout: look at the group's conditions (a failed join needs automatic seeding or a re-restore by hand), or roll back",
				g.Name, timeout, why))
			return nil
		}
		setCond(mv, CondCutover, metav1.ConditionTrue, "WaitingForGroup", "SQLDatabaseGroup "+g.Name+": "+why)
		st.want(5 * time.Second)
		return nil
	}
	c.GroupReadyAt = mt(st.now)
	r.setStep(st, StepFullText)
	return nil
}

// primaryTarget is the group's recorded primary as sa.
func (r *Reconciler) primaryTarget(ctx context.Context, st *state) (*sqlv1alpha1.SQLDatabaseGroup, Target, string, error) {
	g, err := r.getGroup(ctx, st)
	if err != nil || g == nil {
		return g, Target{}, "", err
	}
	t, ok := st.targets[g.Status.Primary]
	if !ok {
		return g, Target{}, "", nil
	}
	return g, t, g.Status.Primary, nil
}

func (r *Reconciler) stepFullText(ctx context.Context, st *state) error {
	mv := st.mv
	mode := mv.Spec.FullTextRebuild
	if mode == sqlv1alpha1.FullTextNever {
		r.setStep(st, StepLogin)
		return nil
	}
	_, t, prim, err := r.primaryTarget(ctx, st)
	if err != nil {
		return err
	}
	if prim == "" {
		r.cutoverBlocked(st, "NoPrimary", "the group has no recorded primary with a pod IP")
		return nil
	}
	if !st.mayTry() {
		r.exhausted(st, "the full-text step")
		return nil
	}
	cats, err := r.SQL.FullTextCatalogs(ctx, t, mv.Spec.DatabaseName)
	if err != nil {
		r.failed(st, "listing full-text catalogs", err)
		return nil
	}
	vs := mv.Status.Verification
	if vs == nil {
		vs = &sqlv1alpha1.MoveVerificationStatus{}
		mv.Status.Verification = vs
	}
	vs.FullTextChecked, vs.FullTextRebuilt = nil, nil
	for _, fc := range cats {
		rebuild := mode == sqlv1alpha1.FullTextAlways
		if !rebuild && fc.Table != "" {
			if err := r.SQL.Exec(ctx, t, mv.Spec.DatabaseName, FullTextProbeSQL(fc.Schema, fc.Table, fc.Column), statementTimeout); err != nil {
				rebuild = true
			}
		}
		vs.FullTextChecked = append(vs.FullTextChecked, fc.Catalog)
		if rebuild {
			if err := r.SQL.Exec(ctx, t, mv.Spec.DatabaseName, RebuildFullTextSQL(fc.Catalog), statementTimeout); err != nil {
				r.failed(st, "ALTER FULLTEXT CATALOG "+fc.Catalog+" REBUILD", err)
				return nil
			}
			vs.FullTextRebuilt = append(vs.FullTextRebuilt, fc.Catalog)
		}
	}
	r.setStep(st, StepLogin)
	return nil
}

func (r *Reconciler) stepLogin(ctx context.Context, st *state) error {
	mv := st.mv
	vs := mv.Status.Verification
	if vs == nil {
		vs = &sqlv1alpha1.MoveVerificationStatus{}
		mv.Status.Verification = vs
	}
	if mv.Spec.Group.Login == nil {
		vs.LoginTest = "skipped: group.login is not set (the tenant keeps its current login)"
		r.setStep(st, StepVerify)
		return nil
	}
	g, t, prim, err := r.primaryTarget(ctx, st)
	if err != nil {
		return err
	}
	if g == nil || prim == "" {
		r.cutoverBlocked(st, "NoPrimary", "the group has no recorded primary with a pod IP")
		return nil
	}
	if !condTrue(g, group.CondLogins) {
		setCond(mv, CondCutover, metav1.ConditionTrue, "WaitingForLogin", "waiting for the group's condition "+group.CondLogins)
		st.want(5 * time.Second)
		return nil
	}
	s := &corev1.Secret{}
	if err := r.reader().Get(ctx, types.NamespacedName{Name: group.CredentialSecretName(g), Namespace: g.Namespace}, s); err != nil {
		r.failed(st, "reading the group's login credential Secret", fmt.Errorf("%s", apierrors.ReasonForError(err)))
		return nil
	}
	login, pw, ok := group.ActiveLoginCredential(g, s)
	if !ok {
		r.failed(st, "the tenant login test", fmt.Errorf("the credential Secret has no active slot"))
		return nil
	}
	lt := Target{Host: t.Host, Port: t.Port, User: login, Password: pw}
	res, err := r.SQL.LoginTest(ctx, lt, mv.Spec.DatabaseName)
	if err != nil {
		vs.LoginTest = "failed: " + err.Error()
		r.failed(st, "the tenant login test as "+login, err)
		return nil
	}
	vs.LoginTest = res
	r.setStep(st, StepVerify)
	return nil
}

func (r *Reconciler) stepVerify(ctx context.Context, st *state) error {
	mv := st.mv
	vs := mv.Status.Verification
	if vs == nil || vs.CapturedAt == nil {
		r.cutoverBlocked(st, "NoCapture", "the source counts were not captured; cannot verify")
		return nil
	}
	g, t, prim, err := r.primaryTarget(ctx, st)
	if err != nil {
		return err
	}
	if g == nil || prim == "" {
		r.cutoverBlocked(st, "NoPrimary", "the group has no recorded primary with a pod IP")
		return nil
	}
	tables := make([]string, 0, len(vs.Tables))
	for _, tc := range vs.Tables {
		tables = append(tables, tc.Table)
	}
	checks, err := r.SQL.TableChecks(ctx, t, mv.Spec.DatabaseName, tables, int32(len(tables)))
	if err != nil {
		r.failed(st, "reading the verification counts on the new primary", err)
		return nil
	}
	got := map[string]TableCheck{}
	for _, tc := range checks {
		got[tc.Table] = tc
	}
	var bad []string
	for i := range vs.Tables {
		tc := &vs.Tables[i]
		n, ok := got[tc.Table]
		if !ok {
			bad = append(bad, tc.Table+" missing")
			continue
		}
		rows := n.Rows
		tc.TargetRows = &rows
		tc.Match = n.Rows == tc.SourceRows && n.Rows >= 0
		if !tc.Match {
			bad = append(bad, fmt.Sprintf("%s: source %d rows, new %d", tc.Table, tc.SourceRows, n.Rows))
		}
	}
	vs.CheckedAt = mt(st.now)
	vs.DataMatch = len(bad) == 0
	if !vs.DataMatch {
		sort.Strings(bad)
		sig := strings.Join(bad, "; ")
		if vs.MismatchAt == nil || mismatchID(sig, vs.MismatchAt.Time) != vs.MismatchID {
			vs.MismatchAt = mt(st.now)
			vs.MismatchID = mismatchID(sig, st.now)
		}
		acc := mv.Spec.Cutover.AcceptVerificationMismatch
		c := mv.Status.Cutover
		if acc == nil || acc.MismatchID != vs.MismatchID || slices.Contains(vs.RefusedAcceptances, acc.MismatchID) {
			r.refuseAcceptance(st)
			r.cutoverBlocked(st, "VerificationFailed", fmt.Sprintf("the new primary's metadata row counts differ from the reference (%s): %s. Mismatch id %s (observed %s). "+
				"The source cannot be read again (it is RESTORING since the tail); the reference is the read of that batch. A person decides, within 30 minutes (runbook 8.14): "+
				"set spec.cutover.acceptVerificationMismatch {mismatchID: %s, by, reason} to go on, or roll back (spec.rollback.requested). Never fix forward by writing to both copies",
				vs.Reference, sig, vs.MismatchID, vs.MismatchAt.UTC().Format(time.RFC3339), vs.MismatchID))
			return nil
		}
		if c.VerificationAcceptedBy == "" {
			c.VerificationAcceptedBy, c.VerificationAcceptedReason = acc.By, acc.Reason
			r.event(mv, corev1.EventTypeWarning, "VerificationMismatchAccepted", fmt.Sprintf("accepted by %s: %s (differences: %s)", acc.By, acc.Reason, strings.Join(bad, "; ")))
		}
	}
	if why := groupReady(g, st.members, mv.Status.Cutover.StepStartedAt); why != "" {
		setCond(mv, CondCutover, metav1.ConditionTrue, "WaitingForGroup", "the group is no longer healthy and protected: "+why)
		st.want(5 * time.Second)
		return nil
	}
	mv.Status.Cutover.VerifiedAt = mt(st.now)
	r.setStep(st, StepPublish)
	return nil
}

func (r *Reconciler) stepPublish(ctx context.Context, st *state) error {
	mv := st.mv
	c := mv.Status.Cutover
	g, _, prim, err := r.primaryTarget(ctx, st)
	if err != nil {
		return err
	}
	if g == nil || prim == "" || g.Status.EndpointTarget == "" || g.Status.EndpointTarget != st.podIP[prim] {
		setCond(mv, CondCutover, metav1.ConditionTrue, "WaitingForAddress", "waiting for the group's client address to point at the primary")
		st.want(5 * time.Second)
		return nil
	}
	c.PublishedAt = mt(st.now)
	c.PublishedAddress = fmt.Sprintf("%s.%s.svc:%d -> %s (%s)", group.ServiceName(g), g.Namespace, group.SQLPort, g.Status.EndpointTarget, instanceset.PodName(st.set, prim))
	if c.StoppedAt != nil {
		c.WriteOutageSeconds = int64(c.PublishedAt.Sub(c.StoppedAt.Time).Seconds())
	}
	r.setStep(st, StepDone)
	mv.Status.Phase = PhaseCutOver
	secret := "the tenant's current Secret"
	if l := mv.Spec.Group.Login; l != nil {
		name := l.Secret.Name
		if name == "" {
			name = "oms-sql-login"
		}
		secret = "Secret " + l.Secret.Namespace + "/" + name
	}
	setCond(mv, CondTenantMayStart, metav1.ConditionTrue, "Verified", fmt.Sprintf("data, group and login verified; switch the tenant to %s (address %s) and start its pods. SQL-side stop: %ds",
		secret, c.PublishedAddress, c.WriteOutageSeconds))
	setCond(mv, CondCutover, metav1.ConditionFalse, "Done", "cutover complete")
	r.event(mv, corev1.EventTypeNormal, "CutoverDone", fmt.Sprintf("published %s; tail at %s, SQL-side stop %ds", c.PublishedAddress, c.StoppedAt.UTC().Format(time.RFC3339), c.WriteOutageSeconds))
	return nil
}

// mismatchID identifies one observed verification mismatch: the differing tables and counts and
// the time it was first observed.
func mismatchID(sig string, at time.Time) string {
	sum := sha256.Sum256([]byte(sig + "|" + at.UTC().Format(time.RFC3339)))
	return hex.EncodeToString(sum[:8])
}

// refuseAcceptance records an acceptance that does not quote the mismatch observed now (set in
// advance, or for another mismatch): it is never honoured, also not later.
func (r *Reconciler) refuseAcceptance(st *state) {
	mv := st.mv
	acc := mv.Spec.Cutover.AcceptVerificationMismatch
	if acc == nil {
		return
	}
	vs := mv.Status.Verification
	if vs == nil {
		vs = &sqlv1alpha1.MoveVerificationStatus{}
		mv.Status.Verification = vs
	}
	if vs.MismatchID != "" && acc.MismatchID == vs.MismatchID && !slices.Contains(vs.RefusedAcceptances, acc.MismatchID) {
		return
	}
	if !slices.Contains(vs.RefusedAcceptances, acc.MismatchID) {
		vs.RefusedAcceptances = append(vs.RefusedAcceptances, acc.MismatchID)
		r.event(mv, corev1.EventTypeWarning, "AcceptanceRefused", fmt.Sprintf("spec.cutover.acceptVerificationMismatch quotes %q, which is not the mismatch observed now (%q); it is never honoured",
			acc.MismatchID, vs.MismatchID))
	}
	setCond(mv, CondVerificationDecision, metav1.ConditionFalse, "AcceptanceRefused", fmt.Sprintf(
		"spec.cutover.acceptVerificationMismatch quotes %q, which is not a mismatch observed and published in status.verification.mismatchID (now %q); it is refused and never honoured. Remove it",
		acc.MismatchID, vs.MismatchID))
}
