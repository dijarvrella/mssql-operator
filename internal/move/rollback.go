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
	"fmt"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/group"
)

// The way back (design 8.6). The path is chosen once, from what is observed when the rollback
// starts, and recorded:
//
//   - BeforeTail: the source copy was never stopped. If it was removed from its group, it is added
//     back (ADD DATABASE). Nothing else.
//   - AfterTail: the source copy is RESTORING after the tail-log backup and no member copy was
//     recovered: RESTORE DATABASE ... WITH RECOVERY on the source, then ADD DATABASE. No data loss:
//     nothing was written anywhere after the tail.
//   - AfterRecovery: a member copy was recovered (writable). After the person has deleted the
//     SQLDatabaseGroup (the move cannot and does not delete it) and with the tenant stopped and no
//     session in the database, the new copy is removed from its availability group and its own
//     tail-log backup is taken WITH NORECOVERY (the new copy becomes RESTORING: never two writable
//     copies). Then every log backup of the new tier since the cutover (from the members' msdb) and
//     that tail are restored onto the source WITH NORECOVERY in LSN order, and the source is
//     recovered and added back. Whether the tenant had started on the new tier or not only changes
//     how many new-tier log backups there are (none when it had not).
//
// Statements on the source are sent only with spec.rollback.allowSourceRecovery; statements on the
// new tier only with spec.rollback.requested.

func (r *Reconciler) rbBlocked(st *state, reason, msg string) {
	st.mv.Status.Phase = PhaseRollingBack
	setCond(st.mv, CondBlocked, metav1.ConditionTrue, reason, msg+rollbackState(st))
	setCond(st.mv, CondRollback, metav1.ConditionTrue, "Waiting", "rollback step "+st.mv.Status.Rollback.Step+" waits; see condition Blocked")
	st.want(20 * time.Second)
}

func (r *Reconciler) rbFailed(st *state, what string, err error) {
	rb := st.mv.Status.Rollback
	rb.Attempts++
	msg := fmt.Sprintf("%s failed (attempt %d of %d): %v", what, rb.Attempts, maxAttempts, err)
	if rb.Attempts >= maxAttempts {
		msg += fmt.Sprintf("; not retried until annotation %s gets a new value", AnnotationRetry)
	}
	r.event(st.mv, corev1.EventTypeWarning, "RollbackStepFailed", msg)
	r.rbBlocked(st, "StepFailed", msg)
	st.want(time.Minute)
}

func (r *Reconciler) rbExhausted(st *state, what string) {
	r.rbBlocked(st, "StepFailed", fmt.Sprintf("%s failed %d times; not retried until annotation %s gets a new value", what, maxAttempts, AnnotationRetry))
	st.want(time.Minute)
}

func rollbackState(st *state) string {
	rb := st.mv.Status.Rollback
	db := quoteName(st.mv.Spec.DatabaseName)
	switch {
	case rb.SourceRecoveredAt != nil:
		return ". Where the tenant is: on the old tier (the source copy is ONLINE)."
	case rb.Path == PathBeforeTail:
		return ". Where the tenant is: on the old tier; the source copy is ONLINE and writable."
	case rb.Path == PathAfterTail || rb.NewTierStoppedAt != nil:
		return fmt.Sprintf(". Where the tenant is: nowhere writable; the source copy is RESTORING and so is every member copy. Manual way back on the source primary: apply the remaining backups listed in status, then RESTORE DATABASE %s WITH RECOVERY. "+
			"Manual way forward instead: RESTORE DATABASE %s WITH RECOVERY on %s (no data loss: its own tail is in the store).", db, db, rb.NewTierPrimary)
	default:
		return fmt.Sprintf(". Where the tenant is: on the new tier; the member copy on %s is the only writable one.", rb.NewTierPrimary)
	}
}

func (r *Reconciler) setRStep(st *state, step string) {
	rb := st.mv.Status.Rollback
	if rb.Step != step {
		rb.Step, rb.Attempts = step, 0
		r.event(st.mv, corev1.EventTypeNormal, "RollbackStep", "step "+step)
	}
}

func (r *Reconciler) rollback(ctx context.Context, st *state) error {
	mv := st.mv
	if mv.Status.Rollback == nil {
		if r.Runner.Busy(jobPrefix(mv)) {
			setCond(mv, CondRollback, metav1.ConditionTrue, "WaitingForStatement", "a statement of the move is still running; the rollback starts when it has finished")
			st.want(5 * time.Second)
			return nil
		}
		path, newPrim, err := r.choosePath(ctx, st)
		if err != nil {
			setCond(mv, CondBlocked, metav1.ConditionTrue, "RollbackUndecided", err.Error())
			st.want(30 * time.Second)
			return nil
		}
		mv.Status.Rollback = &sqlv1alpha1.MoveRollbackStatus{Path: path, StartedAt: mt(st.now), NewTierPrimary: newPrim}
		switch path {
		case PathBeforeTail:
			r.setRStep(st, RStepReaddSourceGroup)
		case PathAfterTail:
			r.setRStep(st, RStepRecoverSource)
		default:
			r.setRStep(st, RStepWaitGroupDeleted)
		}
		r.event(mv, corev1.EventTypeWarning, "RollbackStarted", fmt.Sprintf("rollback (%s) requested: %s", path, mv.Spec.Rollback.Reason))
		if err := r.persist(ctx, st); err != nil {
			return err
		}
	}
	rb := mv.Status.Rollback
	mv.Status.Phase = PhaseRollingBack
	setCond(mv, CondBlocked, metav1.ConditionFalse, "None", "")
	setCond(mv, CondTenantMayStart, metav1.ConditionFalse, "RollingBack", "a rollback is running or done; the tenant belongs on the old tier")
	setCond(mv, CondRollback, metav1.ConditionTrue, "InProgress", "path "+rb.Path+", step "+rb.Step)
	if !mv.Spec.Rollback.Requested && rb.Step != RStepDone {
		setCond(mv, CondRollback, metav1.ConditionTrue, "InProgress", "spec.rollback.requested was withdrawn; a rollback, once started, is not undone by the move. It continues")
	}
	for range 10 {
		before := rb.Step
		var err error
		switch rb.Step {
		case RStepWaitGroupDeleted:
			err = r.rWaitGroupDeleted(ctx, st)
		case RStepWaitTenantStopped:
			r.rWaitTenantStopped(ctx, st)
		case RStepRemoveFromNewGroup:
			r.rRemoveFromNewGroup(ctx, st)
		case RStepNewTierTail:
			err = r.rNewTierTail(ctx, st)
		case RStepShipBack:
			r.rShipBack(ctx, st)
		case RStepRecoverSource:
			r.rRecoverSource(ctx, st)
		case RStepReaddSourceGroup:
			r.rReadd(ctx, st)
		case RStepDone:
			mv.Status.Phase = PhaseRolledBack
			if rb.CompletedAt == nil {
				rb.CompletedAt = mt(st.now)
				r.event(mv, corev1.EventTypeNormal, "RolledBack", "the source copy is ONLINE again; start the tenant with its old values")
			}
			msg := "rolled back: the tenant's database is ONLINE on the old tier (" + mv.Status.SourceServer + "); start the tenant with its old values. Set spec.finalize to list the clean-up"
			if c := mv.Status.Cutover; mv.Spec.Source.AvailabilityGroup != "" && c != nil && (c.RemoveSentAt != nil || c.RemovedFromSourceGroupAt != nil) {
				msg = "rolled back: back on the old tier (" + mv.Status.SourceServer + ") WITHOUT a standby until a person completes the rejoin of the old secondary (" +
					rb.ReaddReport + "). Start the tenant with its old values; see runbook 8.14 for the rejoin. Set spec.finalize to list the clean-up"
			}
			setCond(mv, CondRollback, metav1.ConditionFalse, "Done", msg)
			return nil
		}
		if err != nil {
			return err
		}
		if rb.Step == before {
			return nil
		}
		if err := r.persist(ctx, st); err != nil {
			return err
		}
	}
	return nil
}

// choosePath observes where the data is.
// rollbackMembers reads the members for the way back. A member that cannot be read blocks only if
// it could hold a writable copy made by this move: it is the recorded RECOVER target, or this
// move saw its copy ONLINE at some time. A member never sent RECOVER and never seen ONLINE cannot
// (a dead member of that kind does not stop the way back).
func (r *Reconciler) rollbackMembers(ctx context.Context, st *state) (writableOn, blocking []string) {
	w, unreadable := r.writableMembers(ctx, st)
	c := st.mv.Status.Cutover
	for _, u := range unreadable {
		m, _, _ := strings.Cut(u, " ")
		mayBeWritable := (c != nil && c.RecoverSentTo == m) || memberStatus(st.mv, m).SeenOnline
		if mayBeWritable {
			blocking = append(blocking, u)
		}
	}
	return w, blocking
}

func (r *Reconciler) choosePath(ctx context.Context, st *state) (string, string, error) {
	mv := st.mv
	c := mv.Status.Cutover
	writableOn, unreadable := r.rollbackMembers(ctx, st)
	if len(writableOn) > 1 {
		return "", "", fmt.Errorf("more than one member copy is writable (%s); a person must look first", strings.Join(writableOn, ", "))
	}
	// The persisted record decides first: once RECOVER was recorded for a member, its copy may be
	// writable whatever is observed now (or cannot be read), so only the way back that takes it back
	// first is allowed, unless every member is read, none is writable and the group is gone.
	if c != nil && c.RecoverSentTo != "" {
		if len(writableOn) == 1 && writableOn[0] != c.RecoverSentTo {
			return "", "", fmt.Errorf("the copy on %s is writable but RECOVER was recorded for %s; a person must look first", writableOn[0], c.RecoverSentTo)
		}
		if len(unreadable) > 0 || len(writableOn) == 1 {
			return PathAfterRecovery, c.RecoverSentTo, nil
		}
		g, err := r.getGroup(ctx, st)
		if err != nil {
			return "", "", err
		}
		if g != nil {
			return "", "", fmt.Errorf("RECOVER was recorded for %s and SQLDatabaseGroup %s exists; delete the group first (annotation %s) so the move can see the new tier quiet", c.RecoverSentTo, g.Name, group.AnnotationConfirmDelete)
		}
	} else {
		if len(unreadable) > 0 {
			return "", "", fmt.Errorf("members cannot be read (%s); the way back is chosen only when every member is read", strings.Join(unreadable, ", "))
		}
		if len(writableOn) > 0 {
			return "", "", fmt.Errorf("a member copy is writable (%s) although this move recorded no recovery; a person must look first", strings.Join(writableOn, ", "))
		}
	}
	sdb, err := r.readSource(ctx, st)
	if err != nil {
		return "", "", err
	}
	if sdb.Exists && sdb.State == stateRESTORING {
		if c == nil || c.TailURL == "" || c.Tail == nil {
			return "", "", fmt.Errorf("the source copy is RESTORING but this move recorded no tail-log backup; it is not recovered by the move")
		}
		ok, err := r.tailInSourceHistory(ctx, st)
		if err != nil {
			return "", "", err
		}
		if !ok {
			return "", "", fmt.Errorf("the source copy is RESTORING but the source's msdb does not show this move's tail-log backup %s; it is not recovered by the move", c.TailURL)
		}
		return PathAfterTail, "", nil
	}
	return PathBeforeTail, "", nil
}

// tailInSourceHistory reports whether the source's msdb shows this move's own tail-log backup.
func (r *Reconciler) tailInSourceHistory(ctx context.Context, st *state) (bool, error) {
	c := st.mv.Status.Cutover
	from := ""
	if c.Tail != nil && c.Tail.FirstLSN != "" {
		from = c.Tail.FirstLSN
	}
	h, err := r.SQL.History(ctx, st.source, st.mv.Spec.DatabaseName, from, 60, historyLimit)
	if err != nil {
		return false, err
	}
	for _, l := range h.Logs {
		if len(l.Devices) == 1 && l.Devices[0] == c.TailURL && strings.EqualFold(l.FamilyGUID, st.mv.Status.SourceFamilyGUID) {
			return true, nil
		}
	}
	return false, nil
}

// newTierQuiet is checked before any statement that makes the source writable or moves it: no
// new-tier copy may be writable, every member must be readable, and the group object must be gone
// whenever a recovery was recorded.
func (r *Reconciler) newTierQuiet(ctx context.Context, st *state) (string, error) {
	writableOn, unreadable := r.rollbackMembers(ctx, st)
	if len(unreadable) > 0 {
		return "members cannot be read (" + strings.Join(unreadable, ", ") + "); the source is not recovered until every member is read", nil
	}
	if len(writableOn) > 0 {
		return "a new-tier copy is writable (" + strings.Join(writableOn, ", ") + "); the source is never recovered while one is", nil
	}
	if c := st.mv.Status.Cutover; c != nil && c.RecoverSentTo != "" {
		g, err := r.getGroup(ctx, st)
		if err != nil {
			return "", err
		}
		if g != nil {
			return "SQLDatabaseGroup " + g.Name + " still exists", nil
		}
	}
	return "", nil
}

// sourceRecoveryWrite sends a rollback statement to the source behind its switch and the identity
// guard (same batch). guard is GuardTail (RESTORING after this move's tail) or GuardOnlineNoGroup.
func (r *Reconciler) sourceRecoveryWrite(ctx context.Context, st *state, guard, stmt string, bound time.Duration) error {
	batch, err := sourceRecoveryBatch(st, guard, stmt)
	if err != nil {
		return err
	}
	return r.SQL.Exec(ctx, st.source, "", batch, bound)
}

// sourceRecoveryBatch builds the guarded batch in the reconcile (never in a statement's goroutine).
func sourceRecoveryBatch(st *state, guard, stmt string) (string, error) {
	if !st.mv.Spec.Rollback.AllowSourceRecovery {
		return "", errors.New("refused: spec.rollback.allowSourceRecovery is false")
	}
	if st.mv.Status.SourceIdentity == nil {
		return "", errors.New("refused: the source's identity is not pinned")
	}
	tail := ""
	if c := st.mv.Status.Cutover; c != nil {
		tail = c.TailURL
	}
	return GuardSQL(st.identity(), st.mv.Spec.DatabaseName, guard, tail) + stmt, nil
}

// startSource runs a guarded rollback statement on the source in the background.
func (r *Reconciler) startSource(st *state, desc string, bytes int64, guard, stmt string, bound time.Duration) {
	src := st.source
	batch, err := sourceRecoveryBatch(st, guard, stmt)
	r.Runner.Start(sourceKey(st.mv), desc, bytes, st.now, func(ctx context.Context) error {
		if err != nil {
			return err
		}
		return r.SQL.Exec(ctx, src, "", batch, bound)
	})
}

func (r *Reconciler) rWaitGroupDeleted(ctx context.Context, st *state) error {
	g, err := r.getGroup(ctx, st)
	if err != nil {
		return err
	}
	if g != nil {
		r.rbBlocked(st, "WaitingForGroupDeletion", fmt.Sprintf("delete SQLDatabaseGroup %s first (annotation %s=%s, then kubectl delete). Its availability group, database and Service stay; "+
			"the move then makes the new copy unwritable and ships its log back. The move never deletes a group itself", g.Name, group.AnnotationConfirmDelete, g.Name))
		setCond(st.mv, CondBlocked, metav1.ConditionFalse, "Waiting", "")
		return nil
	}
	r.setRStep(st, RStepWaitTenantStopped)
	return nil
}

func (r *Reconciler) newTarget(st *state) (Target, bool) {
	t, ok := st.targets[st.mv.Status.Rollback.NewTierPrimary]
	return t, ok
}

func (r *Reconciler) rWaitTenantStopped(ctx context.Context, st *state) {
	mv := st.mv
	if !mv.Spec.Cutover.TenantStopped {
		r.rbBlocked(st, "WaitingForTenantStop", "set spec.cutover.tenantStopped once every tenant workload is scaled to zero; the move does not stop the tenant")
		return
	}
	t, ok := r.newTarget(st)
	if !ok {
		r.rbBlocked(st, "MemberUnreachable", mv.Status.Rollback.NewTierPrimary+" has no pod IP")
		return
	}
	ndb, err := r.SQL.SourceDatabase(ctx, t, mv.Spec.DatabaseName)
	if err != nil {
		r.rbBlocked(st, "MemberUnreachable", err.Error())
		return
	}
	if ndb.Sessions > 0 {
		r.rbBlocked(st, "TenantSessions", fmt.Sprintf("%d sessions use %s on %s; the move kills no session", ndb.Sessions, mv.Spec.DatabaseName, mv.Status.Rollback.NewTierPrimary))
		return
	}
	r.setRStep(st, RStepRemoveFromNewGroup)
}

func (r *Reconciler) rRemoveFromNewGroup(ctx context.Context, st *state) {
	mv := st.mv
	t, ok := r.newTarget(st)
	if !ok {
		r.rbBlocked(st, "MemberUnreachable", mv.Status.Rollback.NewTierPrimary+" has no pod IP")
		return
	}
	ndb, err := r.SQL.SourceDatabase(ctx, t, mv.Spec.DatabaseName)
	if err != nil {
		r.rbBlocked(st, "MemberUnreachable", err.Error())
		return
	}
	if ndb.Group == "" {
		r.setRStep(st, RStepNewTierTail)
		return
	}
	if ndb.GroupRole != rolePRIMARY {
		r.rbBlocked(st, "NotPrimary", fmt.Sprintf("%s is %s in %s, not PRIMARY; the database must be removed on the primary (move the primary there by hand or set rollback on the member that is)", mv.Status.Rollback.NewTierPrimary, ndb.GroupRole, ndb.Group))
		return
	}
	if ndb.Sessions > 0 {
		r.rbBlocked(st, "TenantSessions", fmt.Sprintf("%d sessions use the new copy", ndb.Sessions))
		return
	}
	if mv.Status.Rollback.Attempts >= maxAttempts {
		r.rbExhausted(st, "REMOVE DATABASE on the new primary")
		return
	}
	if err := r.SQL.Exec(ctx, t, "", RemoveFromGroupSQL(ndb.Group, mv.Spec.DatabaseName), statementTimeout); err != nil {
		r.rbFailed(st, fmt.Sprintf("ALTER AVAILABILITY GROUP %s REMOVE DATABASE on %s", ndb.Group, mv.Status.Rollback.NewTierPrimary), err)
		return
	}
	r.setRStep(st, RStepNewTierTail)
}

func (r *Reconciler) rNewTierTail(ctx context.Context, st *state) error {
	mv := st.mv
	rb := mv.Status.Rollback
	t, ok := r.newTarget(st)
	if !ok {
		r.rbBlocked(st, "MemberUnreachable", rb.NewTierPrimary+" has no pod IP")
		return nil
	}
	key := memberKey(mv, rb.NewTierPrimary)
	if job, ok := r.Runner.Get(key); ok && job.Running() {
		st.want(3 * time.Second)
		return nil
	}
	job, finished := r.Runner.Take(key)
	if rb.NewTierTailURL != "" {
		h, err := r.SQL.History(ctx, t, mv.Spec.DatabaseName, mv.Status.Cutover.Tail.LastLSN, 30, historyLimit)
		if err != nil {
			r.rbBlocked(st, "MemberUnreachable", err.Error())
			return nil
		}
		for i := range h.Logs {
			if l := &h.Logs[i]; len(l.Devices) == 1 && l.Devices[0] == rb.NewTierTailURL {
				rb.NewTierTail, rb.NewTierStoppedAt = ref(l), mt(st.now)
				r.event(mv, corev1.EventTypeNormal, "NewTierStopped", "tail-log backup WITH NORECOVERY on "+rb.NewTierPrimary+": "+rb.NewTierTailURL+"; the new copy is RESTORING")
				r.setRStep(st, RStepShipBack)
				return nil
			}
		}
		if finished && job.Err != nil {
			r.rbFailed(st, "BACKUP LOG WITH NORECOVERY on "+rb.NewTierPrimary, job.Err)
			if rb.Attempts >= maxAttempts {
				return nil
			}
		}
	}
	ndb, err := r.SQL.SourceDatabase(ctx, t, mv.Spec.DatabaseName)
	if err != nil {
		r.rbBlocked(st, "MemberUnreachable", err.Error())
		return nil
	}
	if ndb.State != stateONLINE || ndb.Group != "" || ndb.Sessions > 0 {
		r.rbBlocked(st, "NewCopyNotReady", fmt.Sprintf("the new copy on %s is %s (group %q, %d sessions); its tail-log backup needs it ONLINE, outside any group, unused", rb.NewTierPrimary, ndb.State, ndb.Group, ndb.Sessions))
		return nil
	}
	if rb.Attempts >= maxAttempts {
		r.rbExhausted(st, "BACKUP LOG WITH NORECOVERY on "+rb.NewTierPrimary)
		return nil
	}
	rb.NewTierTailURL = TailDevice(mv.Spec.Backup.URLPrefix, mv.Spec.DatabaseName, "newtier", st.now.UTC().Format("20060102T150405Z"), rb.Attempts+1)
	if err := r.persist(ctx, st); err != nil {
		return err
	}
	r.start(st, key, "new-tier tail-log backup "+rb.NewTierTailURL, 0, t, TailLogBackupSQL(mv.Spec.DatabaseName, rb.NewTierTailURL, IsDisk(mv.Spec.Backup.URLPrefix)))
	st.want(3 * time.Second)
	return nil
}

// sourcePosition is the last LSN restored on the source copy: its own tail, or the newest new-tier
// backup restored onto it since the rollback started (source msdb restore history).
func (r *Reconciler) sourcePosition(ctx context.Context, st *state) (string, *TargetDB, error) {
	mv := st.mv
	since := mv.Status.Rollback.StartedAt.Add(-time.Minute)
	sdb, err := r.SQL.TargetDatabase(ctx, st.source, mv.Spec.DatabaseName, mv.Status.SourceFamilyGUID, since)
	if err != nil {
		return "", nil, err
	}
	pos := mv.Status.Cutover.Tail.LastLSN
	if sdb.Applied != nil && group.CompareLSN(sdb.Applied.LastLSN, pos) > 0 {
		pos = sdb.Applied.LastLSN
	}
	return pos, sdb, nil
}

func (r *Reconciler) rShipBack(ctx context.Context, st *state) {
	mv := st.mv
	rb := mv.Status.Rollback
	key := sourceKey(mv)
	if job, ok := r.Runner.Get(key); ok && job.Running() {
		st.want(3 * time.Second)
		return
	}
	if job, ok := r.Runner.Take(key); ok && job.Err != nil {
		r.rbFailed(st, job.Desc, job.Err)
		if rb.Attempts >= maxAttempts {
			return
		}
	}
	if !mv.Spec.Rollback.AllowSourceRecovery {
		r.rbBlocked(st, "SourceRecoveryNotAllowed", "set spec.rollback.allowSourceRecovery to let the move restore the new tier's log onto the source and recover it")
		return
	}
	pos, sdb, err := r.sourcePosition(ctx, st)
	if err != nil {
		r.rbBlocked(st, sourceReason(err), err.Error())
		return
	}
	if !sdb.Exists || sdb.State != stateRESTORING {
		r.rbBlocked(st, "SourceNotRestoring", fmt.Sprintf("the source copy is %q, not RESTORING; nothing is restored onto it", sdb.State))
		return
	}
	rb.SourceAt = &sqlv1alpha1.MoveBackupRef{Type: TypeLog, LastLSN: pos}
	if group.CompareLSN(pos, rb.NewTierTail.LastLSN) == 0 {
		r.setRStep(st, RStepRecoverSource)
		return
	}
	var hs []*History
	for _, m := range st.members {
		t, ok := st.targets[m]
		if !ok {
			if mv.Status.Cutover.RecoverSentTo != m && !memberStatus(mv, m).SeenOnline {
				continue
			}
			r.rbBlocked(st, "MemberUnreachable", m+" has no pod IP; its msdb may hold new-tier log backups")
			return
		}
		h, err := r.SQL.History(ctx, t, mv.Spec.DatabaseName, pos, 30, historyLimit)
		if err != nil {
			// A member never sent RECOVER and never seen ONLINE was never the new primary, so it
			// took no log backup of the new tier (backups run on the primary); a backup missing for
			// any other reason shows as a chain break below, never as silent loss.
			if mv.Status.Cutover.RecoverSentTo != m && !memberStatus(mv, m).SeenOnline {
				continue
			}
			r.rbBlocked(st, "MemberUnreachable", m+": "+err.Error())
			return
		}
		hs = append(hs, h)
	}
	h := Merge(hs...)
	next, err := NextBackup(h, &Applied{Type: TypeLog, LastLSN: pos}, mv.Status.SourceFamilyGUID, prefixes(mv))
	if err != nil {
		r.rbBlocked(st, "ChainBroken", "shipping the new tier's log back: "+err.Error())
		return
	}
	if next == nil {
		r.rbBlocked(st, "MissingNewTierBackup", fmt.Sprintf("the source is at LSN %s but no new-tier log backup continues it up to the new tier's tail (%s)", pos, rb.NewTierTail.LastLSN))
		return
	}
	if rb.Attempts >= maxAttempts {
		r.rbExhausted(st, "RESTORE LOG on the source")
		return
	}
	stmt := RestoreLogSQL(mv.Spec.DatabaseName, next.Devices, IsDisk(next.Devices[0]))
	r.startSource(st, "source: restore log "+strings.Join(next.Devices, ","), next.Bytes, GuardTail, stmt, longBound(next.Bytes))
	st.want(3 * time.Second)
}

func (r *Reconciler) rRecoverSource(ctx context.Context, st *state) {
	mv := st.mv
	rb := mv.Status.Rollback
	key := sourceKey(mv)
	if job, ok := r.Runner.Get(key); ok && job.Running() {
		st.want(3 * time.Second)
		return
	}
	if job, ok := r.Runner.Take(key); ok && job.Err != nil {
		r.rbFailed(st, job.Desc, job.Err)
		if rb.Attempts >= maxAttempts {
			return
		}
	}
	sdb, err := r.readSource(ctx, st)
	if err != nil {
		r.rbBlocked(st, sourceReason(err), err.Error())
		return
	}
	if sdb.Exists && sdb.State == stateONLINE {
		rb.SourceRecoveredAt = mt(st.now)
		r.event(mv, corev1.EventTypeNormal, "SourceRecovered", mv.Spec.DatabaseName+" is ONLINE on the source again")
		r.setRStep(st, RStepReaddSourceGroup)
		return
	}
	if !mv.Spec.Rollback.AllowSourceRecovery {
		r.rbBlocked(st, "SourceRecoveryNotAllowed", fmt.Sprintf("set spec.rollback.allowSourceRecovery to let the move run RESTORE DATABASE %s WITH RECOVERY on the source", quoteName(mv.Spec.DatabaseName)))
		return
	}
	if rb.Attempts >= maxAttempts {
		r.rbExhausted(st, "RESTORE DATABASE WITH RECOVERY on the source")
		return
	}
	// Never two writable copies: every member read, none writable, the group gone when a recovery
	// was recorded. The guard in the batch checks that the source copy is RESTORING after this
	// move's own tail-log backup.
	if why, err := r.newTierQuiet(ctx, st); err != nil || why != "" {
		if err != nil {
			why = err.Error()
		}
		r.rbBlocked(st, "NewTierNotQuiet", why)
		return
	}
	stmt := RecoverSQL(mv.Spec.DatabaseName)
	r.startSource(st, "source: recovery", 0, GuardTail, stmt, tailBound)
	st.want(3 * time.Second)
}

func (r *Reconciler) rReadd(ctx context.Context, st *state) {
	mv := st.mv
	rb := mv.Status.Rollback
	ag := mv.Spec.Source.AvailabilityGroup
	if c := mv.Status.Cutover; ag == "" || c == nil || (c.RemoveSentAt == nil && c.RemovedFromSourceGroupAt == nil) {
		// The move never removed the database from a group: nothing to add back.
		r.setRStep(st, RStepDone)
		return
	}
	sdb, err := r.readSource(ctx, st)
	if err != nil {
		r.rbBlocked(st, sourceReason(err), err.Error())
		return
	}
	if strings.EqualFold(sdb.Group, ag) {
		if rb.ReaddedToSourceGroupAt == nil {
			rb.ReaddedToSourceGroupAt = mt(st.now)
		}
		r.setRStep(st, RStepDone)
		return
	}
	if sdb.Group != "" {
		r.rbBlocked(st, "SourceInOtherGroup", "the source database is in "+sdb.Group)
		return
	}
	if !sdb.Exists || sdb.State != stateONLINE {
		r.rbBlocked(st, "SourceNotOnline", fmt.Sprintf("the source copy is %q", sdb.State))
		return
	}
	if !mv.Spec.Rollback.AllowSourceRecovery {
		r.rbBlocked(st, "SourceRecoveryNotAllowed", fmt.Sprintf("set spec.rollback.allowSourceRecovery to let the move run ALTER AVAILABILITY GROUP %s ADD DATABASE %s on the source", quoteName(ag), quoteName(mv.Spec.DatabaseName)))
		return
	}
	if rb.Attempts >= maxAttempts {
		r.rbExhausted(st, "ADD DATABASE on the source")
		return
	}
	// Check and report before the statement; nothing on the old tier is ever dropped.
	report, err := r.readdReport(ctx, st, ag)
	if err != nil {
		r.rbBlocked(st, sourceReason(err), "reading the old group before ADD DATABASE: "+err.Error())
		return
	}
	rb.ReaddReport = report
	r.event(mv, corev1.EventTypeWarning, "ReaddCheck", report)
	if err := r.sourceRecoveryWrite(ctx, st, GuardOnlineNoGroup, AddToGroupSQL(ag, mv.Spec.DatabaseName), statementTimeout); err != nil {
		r.rbFailed(st, fmt.Sprintf("ALTER AVAILABILITY GROUP %s ADD DATABASE on %s", ag, sdb.Server), err)
		return
	}
	rb.ReaddedToSourceGroupAt = mt(st.now)
	r.event(mv, corev1.EventTypeNormal, "ReaddedToSourceGroup", fmt.Sprintf("%s added back to %s on %s; its old secondary must rejoin (see status.cleanup after finalize)", mv.Spec.DatabaseName, ag, sdb.Server))
	r.setRStep(st, RStepDone)
}

// writable: ONLINE and either in no availability group or its primary (a joined secondary is not
// writable whatever sys.databases shows for it).
func writable(d *SourceDB) bool {
	return d.Exists && d.State == stateONLINE && (d.Group == "" || d.GroupRole == rolePRIMARY)
}

// readdReport reads, before ADD DATABASE on the old primary: the old group's REQUIRED value and
// seeding modes, and the old secondaries' copies of the database (from the allowlist's history
// hosts). Read only; it never changes the old tier.
func (r *Reconciler) readdReport(ctx context.Context, st *state, ag string) (string, error) {
	mv := st.mv
	gi, err := r.SQL.GroupInfo(ctx, st.source, ag)
	if err != nil {
		return "", err
	}
	var parts []string
	var seeding []string
	for _, rp := range gi.Replicas {
		seeding = append(seeding, fmt.Sprintf("%s %s seeding %s", rp.Server, rp.Role, rp.SeedingMode))
	}
	parts = append(parts, fmt.Sprintf("old group %s: REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT=%d; replicas: %s", ag, gi.Required, strings.Join(seeding, ", ")))
	for i, o := range st.others {
		d, err := r.SQL.SourceDatabase(ctx, o, mv.Spec.DatabaseName)
		name := st.endpoint.HistoryHosts[i]
		switch {
		case err != nil:
			parts = append(parts, fmt.Sprintf("old secondary %s not readable (%v)", name, err))
		case !d.Exists:
			parts = append(parts, fmt.Sprintf("old secondary %s holds no copy of %s", name, mv.Spec.DatabaseName))
		default:
			parts = append(parts, fmt.Sprintf("old secondary %s holds a copy of %s, %s, in group %q: automatic seeding to it will fail until a person checks and drops that copy (runbook 8.14)",
				name, mv.Spec.DatabaseName, d.State, d.Group))
		}
	}
	if gi.Required >= 1 {
		parts = append(parts, fmt.Sprintf("WARNING: with REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT=%d the database will refuse commits once in %s until a secondary is synchronized again", gi.Required, ag))
	}
	return strings.Join(parts, "; "), nil
}
