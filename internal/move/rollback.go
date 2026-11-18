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
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/group"
)

// The way back (design 8.6). The path is chosen once, from the persisted record and what the
// instances report when the rollback starts:
//
//   - No RECOVER was ever recorded by this move (the record is written before the statement): no
//     member copy can be writable; unreadable members do not block. BeforeTail when the source was
//     never stopped, AfterTail when it is RESTORING after this move's own tail (RESTORE DATABASE
//     ... WITH RECOVERY on the source).
//   - A RECOVER was recorded: the new tier may hold newer data on ANY member (a failover may have
//     moved the primary). Every member is read; the current primary is the member that reports a
//     writable copy now. Its own tail is taken WITH NORECOVERY, every new-tier log backup since the
//     cutover and that tail are restored onto the source, and the source is recovered only after
//     every member reads not writable with the group gone. A member that cannot be read blocks,
//     unless a person declared it lost (spec.rollback.lostMembers), asserting its copy is destroyed
//     or will never start again and giving up any write only it held.
//
// The move never adds the database back to the old availability group: the way back ends with the
// source ONLINE and writable on the old primary, outside its group, with no standby, and a person
// restores the standby (runbook 8.14). Statements on the source are sent only with
// spec.rollback.allowSourceRecovery; statements on the new tier only with spec.rollback.requested.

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
			r.setRStep(st, RStepReportOldGroup)
		case PathAfterTail:
			r.setRStep(st, RStepRecoverSource)
		default:
			if newPrim == "" {
				// No member reports a writable copy: nothing to take back; ship what was backed up.
				r.setRStep(st, RStepShipBack)
			} else {
				r.setRStep(st, RStepWaitGroupDeleted)
			}
		}
		mv.Status.Rollback.LostMembers = st.lostHonoured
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
		case RStepReportOldGroup:
			r.rReportOldGroup(ctx, st)
		case RStepDone:
			mv.Status.Phase = PhaseRolledBack
			if rb.CompletedAt == nil {
				rb.CompletedAt = mt(st.now)
				r.event(mv, corev1.EventTypeNormal, "RolledBack", "the source copy is ONLINE again; start the tenant with its old values")
			}
			msg := "rolled back: the tenant's database is ONLINE on the old tier (" + mv.Status.SourceServer + "); start the tenant with its old values. Set spec.finalize to list the clean-up"
			if removedFromOldGroup(mv) {
				msg = fmt.Sprintf("rolled back: the source database is ONLINE and writable on the old primary %s, OUTSIDE its availability group %s, with NO standby. "+
					"The tenant may be restarted on the old tier with its old values. The move does not add it back: a person restores the standby with the manual procedure of runbook 8.14 "+
					"(ADD DATABASE on the old primary; if seeding fails because the old secondary holds a RESTORING copy, REMOVE, drop that copy on the old secondary after checking it, ADD again after a log-backup slot). "+
					"What the rejoin will meet: %s. Set spec.finalize to list the clean-up", mv.Status.SourceServer, mv.Spec.Source.AvailabilityGroup, rb.OldGroupReport)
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

func recoverRecorded(mv *sqlv1alpha1.SQLDatabaseMove) bool {
	return mv.Status.Cutover != nil && mv.Status.Cutover.RecoverSentTo != ""
}

func removedFromOldGroup(mv *sqlv1alpha1.SQLDatabaseMove) bool {
	c := mv.Status.Cutover
	return mv.Spec.Source.AvailabilityGroup != "" && c != nil && (c.RemoveSentAt != nil || c.RemovedFromSourceGroupAt != nil)
}

// lostDeclared returns the person's statement for member m, if any.
func lostDeclared(mv *sqlv1alpha1.SQLDatabaseMove, m string) (sqlv1alpha1.MoveLostMember, bool) {
	for _, l := range mv.Spec.Rollback.LostMembers {
		if l.Member == m {
			return l, true
		}
	}
	return sqlv1alpha1.MoveLostMember{}, false
}

// lostAssertion is what a person asserts by declaring m lost, in plain words.
func lostAssertion(m string) string {
	return fmt.Sprintf("%s's copy is destroyed or will never be started again, and any write that only %s held is given up", m, m)
}

// The way back's rule, once a RECOVER was recorded: the source may be recovered only when EVERY
// member is positively proven to hold nothing beyond what was shipped back to the source, or a
// person declared it lost. Proven means exactly one of:
//   (a) its copy does not exist;
//   (b) its copy is RESTORING, in no availability group, and the highest position its instance
//       reports (restore history, backups taken there, redo start) is not beyond the shipped bound;
//   (c) it is the member this rollback took the new-tier tail from WITH NORECOVERY, RESTORING at
//       that tail.
// Every other observation (ONLINE in any role, RESOLVING, SECONDARY, in a group, position unknown,
// member unreadable) blocks, with a condition that lists what was seen per member. "Not writable"
// is not a proof: a RESOLVING ex-primary or a SECONDARY of a group without primary can hold the
// tenant's newest writes.

// memberStateID identifies one observation of a member (quoted by a lost-member statement).
func memberStateID(m string, ms *MemberState) string {
	sum := sha256.Sum256([]byte(strings.Join([]string{m, fmt.Sprint(ms.Exists), ms.State, ms.Group, ms.Role, ms.RestoredLSN, ms.BackedUpLSN, ms.RedoLSN}, "|")))
	return hex.EncodeToString(sum[:8])
}

func describe(ms *MemberState) string {
	if !ms.Exists {
		return "no copy"
	}
	g := "in no availability group"
	if ms.Group != "" {
		g = fmt.Sprintf("in availability group %s as %s", ms.Group, ms.Role)
	}
	pos := ms.Position()
	if pos == "" {
		pos = "unknown"
	}
	return fmt.Sprintf("%s, %s, position %s (restored %q, backed up %q, redo %q)", ms.State, g, pos, ms.RestoredLSN, ms.BackedUpLSN, ms.RedoLSN)
}

// proofInput is what a proof is measured against.
type proofInput struct {
	bound      string // the position the source holds (what was shipped back), or the cutover tail
	tailMember string // the member this rollback took the new-tier tail from ("" = none)
	tailLSN    string
	// stateOnly: the shipped bound is not known yet (the path is being chosen); only states are
	// judged, positions are checked again before the recovery.
	stateOnly bool
}

// proveMembers reads every recorded member and returns the observations and the members that
// block. Declarations are honoured: for an unreadable member as they stand, for a readable one only
// when they quote the observation's state id; never for a writable copy.
func (r *Reconciler) proveMembers(ctx context.Context, st *state, in proofInput) (obs []sqlv1alpha1.MoveMemberObservation, blocking []string) {
	mv := st.mv
	for _, m := range recordedMembers(st) {
		o := sqlv1alpha1.MoveMemberObservation{Member: m}
		t, ok := st.targets[m]
		var ms *MemberState
		err := fmt.Errorf("no pod IP")
		if ok {
			ms, err = r.SQL.MemberState(ctx, t, mv.Spec.DatabaseName, mv.Status.SourceFamilyGUID)
		}
		if err != nil {
			o.Detail = "cannot be read (" + err.Error() + ")"
			if l, declared := lostDeclared(mv, m); declared {
				o.Proof = "declared lost by " + l.By + " while unreadable"
				r.honourLost(st, m, l, lostAssertion(m))
			} else {
				blocking = append(blocking, fmt.Sprintf("%s cannot be read (%v): it may hold the newest data", m, err))
			}
			obs = append(obs, o)
			continue
		}
		o.Readable, o.State, o.Group, o.Role, o.Position = true, ms.State, ms.Group, ms.Role, ms.Position()
		o.StateID = memberStateID(m, ms)
		o.Detail = describe(ms)
		restoringOutside := ms.Exists && ms.State == stateRESTORING && ms.Group == ""
		pos := ms.Position()
		switch {
		case !ms.Exists:
			o.Proof = "no copy"
		case restoringOutside && in.tailMember == m && pos != "" && group.CompareLSN(pos, in.tailLSN) == 0:
			o.Proof = "RESTORING at the new-tier tail " + in.tailLSN + " taken from it"
		case restoringOutside && in.stateOnly:
			o.Proof = "RESTORING in no group (its position is checked again before the recovery)"
		case restoringOutside && pos != "" && in.bound != "" && group.CompareLSN(pos, in.bound) <= 0:
			o.Proof = fmt.Sprintf("RESTORING in no group at %s, not beyond %s", pos, in.bound)
		}
		if o.Proof == "" {
			l, declared := lostDeclared(mv, m)
			isWritable := ms.Exists && ms.State == stateONLINE && (ms.Group == "" || ms.Role == rolePRIMARY)
			if declared && !isWritable && l.StateID == o.StateID {
				o.Proof = "declared lost by " + l.By + " for state " + o.StateID
				r.honourLost(st, m, l, fmt.Sprintf("the copy on %s exists in state %s; declaring it lost gives up every write beyond %s and you must make sure it is never started as a primary again",
					m, o.Detail, boundText(in)))
			} else {
				why := fmt.Sprintf("%s: %s, not proven to hold nothing beyond %s", m, o.Detail, boundText(in))
				if declared && l.StateID != o.StateID && !isWritable {
					why += fmt.Sprintf(" (the lost-member statement quotes state %q, observed now %q)", l.StateID, o.StateID)
				}
				blocking = append(blocking, why)
			}
		}
		obs = append(obs, o)
	}
	mv.Status.WayBackObservations = obs
	return obs, blocking
}

func boundText(in proofInput) string {
	if in.bound == "" {
		return "what is shipped back"
	}
	return "position " + in.bound
}

func (r *Reconciler) honourLost(st *state, m string, l sqlv1alpha1.MoveLostMember, assertion string) {
	if rb := st.mv.Status.Rollback; rb != nil && slices.Contains(rb.LostMembers, m) {
		return
	}
	if rb := st.mv.Status.Rollback; rb != nil {
		rb.LostMembers = append(rb.LostMembers, m)
	}
	if !slices.Contains(st.lostHonoured, m) {
		st.lostHonoured = append(st.lostHonoured, m)
		r.event(st.mv, corev1.EventTypeWarning, "MemberDeclaredLost", fmt.Sprintf("%s declared lost by %s (%s): %s", m, l.By, l.Reason, assertion))
	}
}

// proofHelp says, in plain words, what a person can do about members that block.
func proofHelp() string {
	return " What a person can do, per member: bring its copy to a state the move can take a tail from or prove (make the copy holding the newest " +
		"writes ONLINE and PRIMARY, or outside its group, so the move takes its tail WITH NORECOVERY; take other copies out of their group, e.g. " +
		"ALTER DATABASE ... SET HADR OFF, so they are RESTORING; the move sends none of these), or declare it lost in spec.rollback.lostMembers " +
		"[{member, by, reason, stateID}] quoting the stateID in status.wayBackObservations (not needed for a member that cannot be read)."
}

// choosePath decides from the persisted record and what the instances report now.
func (r *Reconciler) choosePath(ctx context.Context, st *state) (string, string, error) {
	mv := st.mv
	c := mv.Status.Cutover
	writableOn, _ := r.writableMembers(ctx, st)
	if len(writableOn) > 1 {
		return "", "", fmt.Errorf("more than one member copy is writable (%s); a person must look first", strings.Join(writableOn, ", "))
	}
	if recoverRecorded(mv) {
		if len(writableOn) == 1 {
			w := writableOn[0]
			// Never "whoever says PRIMARY": no other member may be ahead of it.
			obs, blocking := r.proveMembers(ctx, st, proofInput{stateOnly: true})
			var wpos string
			for _, o := range obs {
				if o.Member == w {
					wpos = o.Position
				}
			}
			var ahead []string
			for _, o := range obs {
				if o.Member != w && o.Position != "" && wpos != "" && group.CompareLSN(o.Position, wpos) > 0 {
					ahead = append(ahead, fmt.Sprintf("%s at %s", o.Member, o.Position))
				}
			}
			if len(ahead) > 0 {
				return "", "", fmt.Errorf("%s reports a writable copy at %s, but %s is ahead of it; the newest data is not on the writable copy. A person must look first", w, wpos, strings.Join(ahead, ", "))
			}
			for _, b := range blocking {
				if strings.HasPrefix(b, w+" ") {
					continue // the writable member is the one the tail is taken from
				}
				if strings.Contains(b, "cannot be read") {
					return "", "", fmt.Errorf("RECOVER was recorded and %s; the newest data may be there.%s", b, proofHelp())
				}
			}
			if wpos == "" {
				r.event(mv, corev1.EventTypeWarning, "PositionUnknown", w+" reports a writable copy whose position is unknown; the other members are proven against its tail before the recovery")
			}
			return PathAfterRecovery, w, nil
		}
		g, err := r.getGroup(ctx, st)
		if err != nil {
			return "", "", err
		}
		if g != nil {
			return "", "", fmt.Errorf("RECOVER was recorded and SQLDatabaseGroup %s exists; delete the group first (annotation %s)", g.Name, group.AnnotationConfirmDelete)
		}
		_, blocking := r.proveMembers(ctx, st, proofInput{stateOnly: true})
		if len(blocking) > 0 {
			return "", "", fmt.Errorf("RECOVER was recorded, so the new tier may hold newer data, and no member reports a writable copy to take a tail from. Not proven: %s.%s",
				strings.Join(blocking, "; "), proofHelp())
		}
		// Every member is absent, RESTORING outside any group, or declared lost: what newer data
		// exists is in new-tier log backups, which are shipped; the positions are proven again
		// before the recovery.
		return PathAfterRecovery, "", nil
	}
	if len(writableOn) > 0 {
		return "", "", fmt.Errorf("a member copy is writable (%s) although this move recorded no recovery; a person must look first", strings.Join(writableOn, ", "))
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

// newTierQuiet is checked in the same pass immediately before RESTORE ... WITH RECOVERY on the
// source. Without a recorded RECOVER no member copy can come from this move: no readable copy may be
// writable. With one, every member must be proven against the position the source now holds (what
// was shipped back), and the group object must be gone.
func (r *Reconciler) newTierQuiet(ctx context.Context, st *state) (string, error) {
	mv := st.mv
	if !recoverRecorded(mv) {
		writableOn, _ := r.writableMembers(ctx, st)
		if len(writableOn) > 0 {
			return "a new-tier copy is writable (" + strings.Join(writableOn, ", ") + "); the source is never recovered while one is", nil
		}
		return "", nil
	}
	g, err := r.getGroup(ctx, st)
	if err != nil {
		return "", err
	}
	if g != nil {
		return "SQLDatabaseGroup " + g.Name + " still exists", nil
	}
	in := proofInput{bound: mv.Status.Cutover.Tail.LastLSN}
	if rb := mv.Status.Rollback; rb != nil {
		if rb.SourceAt != nil && rb.SourceAt.LastLSN != "" {
			in.bound = rb.SourceAt.LastLSN
		}
		if rb.NewTierTail != nil {
			in.tailMember, in.tailLSN = rb.NewTierPrimary, rb.NewTierTail.LastLSN
		}
	}
	if st.source.Host != "" && mv.Status.Rollback != nil {
		if pos, _, err := r.sourcePosition(ctx, st); err == nil {
			in.bound = pos
		}
	}
	if _, blocking := r.proveMembers(ctx, st, in); len(blocking) > 0 {
		return "the source is not recovered: not every member is proven to hold nothing beyond what was shipped back. " + strings.Join(blocking, "; ") + "." + proofHelp(), nil
	}
	return "", nil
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
	if rb.NewTierTail != nil && group.CompareLSN(pos, rb.NewTierTail.LastLSN) == 0 {
		r.setRStep(st, RStepRecoverSource)
		return
	}
	var hs []*History
	for _, m := range recordedMembers(st) {
		t, ok := st.targets[m]
		var h *History
		err := fmt.Errorf("no pod IP")
		if ok {
			h, err = r.SQL.History(ctx, t, mv.Spec.DatabaseName, pos, 30, historyLimit)
		}
		if err != nil {
			// Any member may have been the new tier's primary and taken log backups; only a
			// person's statement that it is lost lets the way back go on without its msdb.
			if _, declared := lostDeclared(mv, m); declared && recoverRecorded(mv) {
				if !slices.Contains(rb.LostMembers, m) {
					rb.LostMembers = append(rb.LostMembers, m)
				}
				continue
			}
			r.rbBlocked(st, "MemberUnreachable", m+"'s msdb may hold new-tier log backups and cannot be read ("+err.Error()+")."+proofHelp())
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
		if rb.NewTierTail == nil {
			// No new-tier primary was found: everything that was backed up has been applied.
			r.setRStep(st, RStepRecoverSource)
			return
		}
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
		r.setRStep(st, RStepReportOldGroup)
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

// rReportOldGroup ends the way back. The move never adds the database back to the old group (an
// ADD after REMOVE meets the old secondary's RESTORING copy, automatic seeding fails, and with
// REQUIRED >= 1 the old primary then refuses commits). When the database was removed from it, the
// old group is read so the person knows what the manual rejoin will meet.
func (r *Reconciler) rReportOldGroup(ctx context.Context, st *state) {
	mv := st.mv
	rb := mv.Status.Rollback
	if removedFromOldGroup(mv) && rb.OldGroupReport == "" {
		report, err := r.oldGroupReport(ctx, st, mv.Spec.Source.AvailabilityGroup)
		if err != nil {
			report = "the old group could not be read (" + err.Error() + "); check it by hand before the rejoin"
		}
		rb.OldGroupReport = report
		r.event(mv, corev1.EventTypeWarning, "OldGroupReport", report)
	}
	r.setRStep(st, RStepDone)
}

// writable: ONLINE and either in no availability group or its primary (a joined secondary is not
// writable whatever sys.databases shows for it).
func writable(d *SourceDB) bool {
	return d.Exists && d.State == stateONLINE && (d.Group == "" || d.GroupRole == rolePRIMARY)
}

// oldGroupReport reads the old group's REQUIRED value and seeding modes, and the old secondaries'
// copies of the database (from the allowlist's history hosts). Read only.
func (r *Reconciler) oldGroupReport(ctx context.Context, st *state, ag string) (string, error) {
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
		parts = append(parts, fmt.Sprintf("WARNING: with REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT=%d the database will refuse commits once it is added back to %s until a secondary is synchronized again", gi.Required, ag))
	}
	return strings.Join(parts, "; "), nil
}
