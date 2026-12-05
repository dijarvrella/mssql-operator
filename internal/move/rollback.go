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

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/group"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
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
			"Manual way forward instead: RESTORE DATABASE %s WITH RECOVERY on %s (no data loss: its own tail is in the store). "+
			"After recovering a member by hand, do not request a rollback; if one is needed after all, first make sure that copy is stopped or gone and list the member in spec.rollback.lostMembers, "+
			"or the move refuses to recover the source while it cannot read that member.", db, db, rb.NewTierPrimary)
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
	// The record wins: a rollback may run past a StatusMismatch, which is exactly when the status
	// lost a fact the record holds (review of #51). Every decision below reads the merged status.
	if err := r.alignToRecord(ctx, st); err != nil {
		setCond(mv, CondBlocked, metav1.ConditionTrue, "RecordUnreadable", "the operator's record cannot be read; the rollback decides nothing without it: "+err.Error())
		st.want(30 * time.Second)
		return nil
	}
	if c := mv.Status.Cutover; c != nil && c.Tail == nil && c.TailURL != "" {
		// A tail device without the tail read back (lost from the status): read it from the
		// source's msdb whenever it is missing, not only before the rollback starts.
		if err := r.discoverTail(ctx, st); err != nil {
			setCond(mv, CondBlocked, metav1.ConditionTrue, "TailUnknown", "the source's history cannot be read to find this move's tail-log backup: "+err.Error())
			st.want(30 * time.Second)
			return nil
		}
	}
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
			err = r.rRemoveFromNewGroup(ctx, st)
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

// alignToRecord puts the operator's record's facts into the status, the record winning: the
// recovery sent and to whom, REMOVE sent, the preferred primary and members of the attempt, and a
// tail device on record (the status's device is replaced when it is not one of the record's; the
// record's chain extras are merged into every history read). Each restored fact is named in a
// Warning event.
func (r *Reconciler) alignToRecord(ctx context.Context, st *state) error {
	mv := st.mv
	_, rec, err := r.readLedger(ctx, mv)
	if err != nil {
		return err
	}
	if rec == nil || rec.UID != mv.UID || !rec.touched() {
		return nil // an attempt that touched nothing has no fact the way back depends on
	}
	c := mv.Status.Cutover
	var restored []string
	if c == nil {
		c = &sqlv1alpha1.MoveCutoverStatus{}
		mv.Status.Cutover = c
		restored = append(restored, "status.cutover")
	}
	if rec.PreferredPrimary != "" && c.PreferredPrimary != rec.PreferredPrimary {
		c.PreferredPrimary = rec.PreferredPrimary
		restored = append(restored, "preferredPrimary "+rec.PreferredPrimary)
	}
	if len(rec.Members) > 0 && !slices.Equal(c.Members, rec.Members) {
		c.Members = slices.Clone(rec.Members)
		restored = append(restored, "members "+strings.Join(rec.Members, ","))
	}
	if rec.RemoveSent && c.RemoveSentAt == nil && c.RemovedFromSourceGroupAt == nil {
		c.RemoveSentAt = mt(st.now) // the record keeps that it was sent, not when
		restored = append(restored, "REMOVE sent (time unknown; set to now)")
	}
	if t := rec.tails(); len(t) > 0 && !slices.Contains(t, c.TailURL) && mv.Status.Rollback == nil {
		// Nothing recorded is dropped: the record's devices and the status's are all candidates,
		// and the tail is taken again from the source's msdb (discoverTail), which alone proves it.
		// Only before the rollback starts: a started rollback keeps the tail it decided on.
		if c.TailURL == "" {
			c.TailURL = t[len(t)-1]
		}
		c.Tail = nil
		restored = append(restored, "tail devices "+strings.Join(t, ", ")+" (the tail is read again from the source's msdb)")
	}
	if rec.RecoverSentTo != "" && c.RecoverSentTo != rec.RecoverSentTo {
		c.RecoverSentTo = rec.RecoverSentTo
		restored = append(restored, "RECOVER sent to "+rec.RecoverSentTo)
	}
	if len(restored) > 0 {
		r.event(mv, corev1.EventTypeWarning, "StatusRestoredFromRecord", "the rollback restored from the operator's record what the status had lost: "+strings.Join(restored, "; "))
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
//   (a) it reports no copy, by name and by backup family, and this move never saw a copy there;
//   (b) it is the member this rollback took the new-tier tail from WITH NORECOVERY, RESTORING at
//       that tail;
//   (c) it is RESTORING in no group and this move ITSELF recorded, while the copy was still a
//       SECONDARY in the new group, its hardened position (last_hardened_lsn) immediately before
//       its own REMOVE on the primary, that REMOVE is recorded done, the reading and the position
//       the instance reports now are not beyond the bound, and the bound includes the new-tier tail
//       taken from that primary after the REMOVE. UNVERIFIED ON REAL SQL SERVER (T-MIG): what
//       last_hardened_lsn, redo_start_lsn and the restore history report for a secondary before
//       and after REMOVE / SET HADR OFF.
// A RESTORING copy outside any group is NOT proven by the position its instance reports: for a
// former secondary the log it hardened through the group is in neither the restore history nor its
// backups, and redo_start_lsn may be NULL or behind. Every other observation (ONLINE in any role,
// RESOLVING, SECONDARY, in a group, a renamed copy, a copy that vanished, member unreadable) blocks,
// with a condition that lists what was seen per member.

// identityTime formats a create_date for a copy identity (UTC, milliseconds).
func identityTime(t time.Time) string { return t.UTC().Format("2006-01-02T15:04:05.000") }

// foldRestore adds one restore (backup type, first and last LSN) to a member's restore digest.
func foldRestore(digest, typ, first, last string) string {
	sum := sha256.Sum256([]byte(digest + "|" + typ + "|" + first + "|" + last))
	return hex.EncodeToString(sum[:16])
}

// neverRecovered is the "never recovered" proof (round 6). A RECOVER was recorded, but:
//
//	(a) the recorded target's copy is RESTORING, in no group, and its restore history since its
//	    chain started is exactly the restores this move sent and saw succeed (count and digest of
//	    type and LSNs, also in the operator's record), none WITH RECOVERY, none without a backup
//	    set, and no backup of the database was taken there since (a recovered copy becomes
//	    RESTORING again only by a restore or by BACKUP LOG ... WITH NORECOVERY);
//	(b) the move never recorded creating the group and no member has an availability group of
//	    the move's name or reports the database in a group;
//	(c) each other member's copy meets (a) for its own restores.
//
// Then no copy was ever ONLINE, so none holds log the source does not have. A deviation on a
// member leaves that member to the strict rule; a deviation on the target leaves every member to
// it. UNVERIFIED ON REAL SQL SERVER (T-MIG): whether msdb records a RESTORE DATABASE ... WITH
// RECOVERY that reads no backup set, and what distinguishes a copy that was recovered and
// restored again. It returns the members proven and, per member, why not.
func (r *Reconciler) neverRecovered(ctx context.Context, st *state) (map[string]bool, map[string]string) {
	mv := st.mv
	ok, why := map[string]bool{}, map[string]string{}
	c := mv.Status.Cutover
	if !recoverRecorded(mv) || c.GroupCreated || !createGroup(mv) {
		// With group.create=false an existing SQLDatabaseGroup could have adopted the recovered copy
		// without the move recording anything: the rule never applies.
		return ok, why
	}
	rec, err := r.recordFor(ctx, st)
	if err != nil {
		return ok, why
	}
	ag := mv.Spec.Group.AvailabilityGroupName
	if ag == "" {
		ag = group.DefaultAGName(mv.Spec.DatabaseName)
	}
	for _, m := range recordedMembers(st) {
		if w := r.restoresMatch(ctx, st, rec, m, ag); w != "" {
			why[m] = w
		} else {
			ok[m] = true
		}
	}
	if t := c.RecoverSentTo; !ok[t] {
		for _, m := range recordedMembers(st) {
			if ok[m] {
				delete(ok, m)
				why[m] = "the RECOVER target " + t + " deviates (" + why[t] + ")"
			}
		}
	}
	return ok, why
}

// restoresMatch checks one member for the "never recovered" proof ("" = it holds).
func (r *Reconciler) restoresMatch(ctx context.Context, st *state, rec *ledgerRecord, m, ag string) string {
	mv := st.mv
	ms := memberStatus(mv, m)
	t, ok := st.targets[m]
	switch {
	case !ok:
		return "no pod IP"
	case ms.ChainStartedAt == nil || ms.RestoresConfirmed == 0:
		return "this move recorded no restore on it"
	case ms.CopyIdentity == nil:
		return "this move never recorded the identity of the copy it built there"
	case ms.Sending != nil || ms.Running != "":
		return "a restore of this move is not confirmed"
	case !slices.Contains(rec.Restores, restoreRecOf(ms)):
		return "its restores are not in the operator's record"
	}
	cur, err := r.SQL.MemberState(ctx, t, mv.Spec.DatabaseName, mv.Status.SourceFamilyGUID)
	if err != nil {
		return "cannot be read: " + err.Error()
	}
	if !cur.Exists || cur.State != stateRESTORING || cur.Group != "" || len(cur.OtherCopies) > 0 {
		return "its copy is not RESTORING outside any group"
	}
	a, err := r.SQL.RestoreAudit(ctx, t, mv.Spec.DatabaseName, ag, ms.ChainStartedAt.Time)
	if err != nil {
		return "its restore history cannot be read: " + err.Error()
	}
	if id := ms.CopyIdentity; a.DatabaseID != id.DatabaseID || identityTime(a.CreatedUTC) != id.Created || (id.DatabaseGUID != "" && !strings.EqualFold(a.DatabaseGUID, id.DatabaseGUID)) {
		return fmt.Sprintf("the copy there is not the one this move built (database_id %d, created %s, guid %q; recorded %d, %s, %q)",
			a.DatabaseID, identityTime(a.CreatedUTC), a.DatabaseGUID, id.DatabaseID, id.Created, id.DatabaseGUID)
	}
	if a.AGExists {
		return "an availability group named " + ag + " exists on it"
	}
	if a.BackupsTaken > 0 {
		return fmt.Sprintf("%d backups of the database were taken on it since its chain started", a.BackupsTaken)
	}
	digest := ""
	for _, x := range a.Restores {
		if x.Recovery || x.NoBackupSet || !strings.EqualFold(x.Family, mv.Status.SourceFamilyGUID) {
			return "its restore history shows a restore WITH RECOVERY, without a backup set, or of another family"
		}
		digest = foldRestore(digest, x.Type, x.FirstLSN, x.LastLSN)
	}
	if int32(len(a.Restores)) != ms.RestoresConfirmed || digest != ms.RestoreDigest {
		return fmt.Sprintf("its restore history (%d restores) does not match the %d restores this move sent", len(a.Restores), ms.RestoresConfirmed)
	}
	return ""
}

// memberStateID identifies one observation of a member (quoted by a lost-member statement).
func memberStateID(m string, ms *MemberState) string {
	sum := sha256.Sum256([]byte(strings.Join([]string{m, fmt.Sprint(ms.Exists), ms.State, ms.Group, ms.Role, ms.RestoredLSN, ms.BackedUpLSN, ms.RedoLSN,
		ms.HardenedLSN, strings.Join(ms.OtherCopies, ",")}, "|")))
	return hex.EncodeToString(sum[:8])
}

func describe(ms *MemberState) string {
	others := ""
	if len(ms.OtherCopies) > 0 {
		others = fmt.Sprintf("; other databases of the source's backup family on it (a renamed copy): %s", strings.Join(ms.OtherCopies, ", "))
	}
	if !ms.Exists {
		return "no copy by name" + others
	}
	g := "in no availability group"
	if ms.Group != "" {
		g = fmt.Sprintf("in availability group %s as %s (hardened %q)", ms.Group, ms.Role, ms.HardenedLSN)
	}
	pos := ms.Position()
	if pos == "" {
		pos = "unknown"
	}
	return fmt.Sprintf("%s, %s, position %s (restored %q, backed up %q, redo %q)%s", ms.State, g, pos, ms.RestoredLSN, ms.BackedUpLSN, ms.RedoLSN, others)
}

// proofInput is what a proof is measured against.
type proofInput struct {
	bound      string // the position the source holds (what was shipped back), or the cutover tail
	tailMember string // the member this rollback took the new-tier tail from ("" = none)
	tailLSN    string
	// stateOnly: the shipped bound is not known yet (the path is being chosen); only states are
	// judged, positions are checked again before the recovery.
	stateOnly bool
	// neverRecovered: members proven by the "never recovered" rule this pass, and why the others are not.
	neverRecovered    map[string]bool
	notNeverRecovered map[string]string
}

// wayBackMember returns the kept per-member record of the way back, created on first use.
func wayBackMember(mv *sqlv1alpha1.SQLDatabaseMove, m string) *sqlv1alpha1.MoveWayBackMember {
	for i := range mv.Status.WayBackMembers {
		if mv.Status.WayBackMembers[i].Member == m {
			return &mv.Status.WayBackMembers[i]
		}
	}
	mv.Status.WayBackMembers = append(mv.Status.WayBackMembers, sqlv1alpha1.MoveWayBackMember{Member: m})
	return &mv.Status.WayBackMembers[len(mv.Status.WayBackMembers)-1]
}

// sawCopy records that this move has seen a copy of the database on member m.
func sawCopy(mv *sqlv1alpha1.SQLDatabaseMove, m string) {
	if !slices.Contains(mv.Status.MembersSeenWithCopy, m) {
		mv.Status.MembersSeenWithCopy = append(mv.Status.MembersSeenWithCopy, m)
	}
}

// proveMembers reads every recorded member and returns the observations and the members that
// block. Statements are honoured: for an unreadable member under the conditions of
// unreadableLost, for a readable one only when they quote the observation's state id; never for a
// writable copy.
func (r *Reconciler) proveMembers(ctx context.Context, st *state, in proofInput) (obs []sqlv1alpha1.MoveMemberObservation, blocking []string) {
	mv := st.mv
	in.neverRecovered, in.notNeverRecovered = r.neverRecovered(ctx, st)
	for _, m := range recordedMembers(st) {
		o := sqlv1alpha1.MoveMemberObservation{Member: m}
		t, ok := st.targets[m]
		var ms *MemberState
		err := fmt.Errorf("no pod IP")
		if ok {
			ms, err = r.SQL.MemberState(ctx, t, mv.Spec.DatabaseName, mv.Status.SourceFamilyGUID)
		}
		tr := wayBackMember(mv, m)
		if err != nil {
			o.Detail = "cannot be read (" + err.Error() + ")"
			if tr.UnreadableSince == nil {
				tr.UnreadableSince = mt(st.now)
			}
			r.observePod(ctx, st, m, tr)
			if proof, why := r.unreadableLost(ctx, st, m, tr); proof != "" {
				o.Proof = proof
			} else {
				blocking = append(blocking, fmt.Sprintf("%s cannot be read (%v) since %s: it may hold the newest data. %s", m, err, tr.UnreadableSince.UTC().Format(time.RFC3339), why))
			}
			obs = append(obs, o)
			continue
		}
		o.Readable, o.State, o.Group, o.Role, o.Position = true, ms.State, ms.Group, ms.Role, ms.Position()
		o.StateID = memberStateID(m, ms)
		o.Detail = describe(ms)
		r.readableAgain(st, m, tr, &sqlv1alpha1.MoveReadableObservation{StateID: o.StateID, State: ms.State, Group: ms.Group, Role: ms.Role, Position: o.Position, Detail: o.Detail, At: metav1.NewTime(st.now)})
		seen := slices.Contains(mv.Status.MembersSeenWithCopy, m)
		if ms.Exists || len(ms.OtherCopies) > 0 {
			sawCopy(mv, m)
		}
		why := r.proveReadable(ctx, st, m, ms, in, seen, &o)
		if o.Proof == "" {
			l, declared := lostDeclared(mv, m)
			isWritable := ms.Exists && ms.State == stateONLINE && (ms.Group == "" || ms.Role == rolePRIMARY)
			if declared && !isWritable && l.StateID == o.StateID {
				o.Proof = "declared lost by " + l.By + " for state " + o.StateID
				r.honourLost(st, m, l, fmt.Sprintf("the copy on %s exists in state %s; declaring it lost gives up every write beyond %s and you must make sure it is never started as a primary again",
					m, o.Detail, boundText(in)))
			} else {
				msg := fmt.Sprintf("%s: %s, not proven to hold nothing beyond %s", m, o.Detail, boundText(in))
				if why != "" {
					msg += " (" + why + ")"
				}
				if declared && l.StateID != o.StateID && !isWritable {
					msg += fmt.Sprintf(" (the lost-member statement quotes state %q, observed now %q)", l.StateID, o.StateID)
				}
				blocking = append(blocking, msg)
			}
		}
		obs = append(obs, o)
	}
	mv.Status.WayBackObservations = obs
	return obs, blocking
}

// proveReadable sets o.Proof when the observation proves the member, and otherwise says why not.
func (r *Reconciler) proveReadable(ctx context.Context, st *state, m string, ms *MemberState, in proofInput, seen bool, o *sqlv1alpha1.MoveMemberObservation) string {
	restoringOutside := ms.Exists && ms.State == stateRESTORING && ms.Group == ""
	pos := ms.Position()
	switch {
	case len(ms.OtherCopies) > 0:
		return "a renamed copy: another database on it has the source's backup family"
	case !ms.Exists && !seen:
		o.Proof = "no copy by name or by backup family, and this move never saw a copy on it"
	case !ms.Exists:
		return "this move saw a copy on it before and it now reports none by name or by backup family. SQL Server does not see a detached copy (sp_detach_db, or files left on disk): " +
			"a person confirms the copy is gone by declaring it lost quoting this observation's stateID"
	case restoringOutside && in.tailMember == m && pos != "" && group.CompareLSN(pos, in.tailLSN) == 0:
		o.Proof = "RESTORING at the new-tier tail " + in.tailLSN + " taken from it"
	case restoringOutside && in.neverRecovered[m]:
		o.Proof = "never recovered: restore history matches the move's own restores (no copy was ever ONLINE)"
	case restoringOutside:
		proof, why := r.hardenedProof(ctx, st, m, pos, in)
		o.Proof = proof
		if n := in.notNeverRecovered[m]; proof == "" && n != "" {
			why += "; not \"never recovered\": " + n
		}
		return why
	}
	return ""
}

// hardenedProof proves a RESTORING copy outside any group only by this move's own recorded reading
// of its hardened position in the group, taken immediately before the move's own REMOVE.
func (r *Reconciler) hardenedProof(ctx context.Context, st *state, m, pos string, in proofInput) (string, string) {
	const none = "a RESTORING copy outside its group is not proven by the position its instance reports; this move recorded no reading of its hardened position while it was in the group"
	rb := st.mv.Status.Rollback
	if rb == nil || rb.NewGroupRemoval == nil {
		return "", none
	}
	var rd *sqlv1alpha1.MoveHardenedReading
	for i := range rb.HardenedReadings {
		if rb.HardenedReadings[i].Member == m {
			rd = &rb.HardenedReadings[i]
		}
	}
	rm := rb.NewGroupRemoval
	switch {
	case rd == nil:
		return "", none
	case rd.Role != roleSECONDARY || rd.Group != rm.Group || rd.LSN == "" || rd.At.After(rm.SentAt.Time):
		return "", fmt.Sprintf("the recorded reading (%s in %s, hardened %q at %s) is not a SECONDARY's reading taken before this move's REMOVE at %s",
			rd.Role, rd.Group, rd.LSN, rd.At.UTC().Format(time.RFC3339), rm.SentAt.UTC().Format(time.RFC3339))
	case rm.DoneAt == nil:
		return "", "this move's REMOVE on " + rm.Primary + " is not recorded done"
	case rd.PrimarySync != synchronized || rd.PrimarySuspended:
		return "", fmt.Sprintf("at the reading the primary showed it %q, suspended %v: a reading proves something only from a SYNCHRONIZED, not suspended secondary", rd.PrimarySync, rd.PrimarySuspended)
	case slices.Contains(rb.GroupFormerPrimaries, m):
		return "", "the group's status lists it as a former primary: it may hold another fork's log at lower positions"
	}
	rec, err := r.recordFor(ctx, st)
	if err != nil {
		return "", err.Error()
	}
	if rec.Removal == nil || rec.Removal.DoneAt == nil || !rec.Removal.SentAt.Equal(&rm.SentAt) || !slices.ContainsFunc(rec.Hardened, func(x sqlv1alpha1.MoveHardenedReading) bool { return sameReading(x, *rd) }) {
		return "", "the reading is not in the operator's record"
	}
	if in.stateOnly {
		return fmt.Sprintf("RESTORING in no group, hardened %s in %s at %s before this move's REMOVE (checked against the bound before the recovery)", rd.LSN, rd.Group, rd.At.UTC().Format(time.RFC3339)), ""
	}
	switch {
	case in.bound == "":
		return "", "what is shipped back is not known yet"
	case group.CompareLSN(rd.LSN, in.bound) > 0:
		return "", fmt.Sprintf("it hardened %s in the group, beyond %s", rd.LSN, in.bound)
	case pos != "" && group.CompareLSN(pos, in.bound) > 0:
		return "", fmt.Sprintf("it reports %s now, beyond %s", pos, in.bound)
	case rb.NewTierTail == nil || rb.NewTierPrimary != rm.Primary || group.CompareLSN(rb.NewTierTail.LastLSN, in.bound) > 0:
		return "", "the new-tier tail from " + rm.Primary + ", taken after the REMOVE, is not shipped back yet"
	}
	return fmt.Sprintf("RESTORING in no group; hardened %s as SECONDARY in %s at %s, before this move's REMOVE on %s; not beyond %s", rd.LSN, rd.Group, rd.At.UTC().Format(time.RFC3339), rm.Primary, in.bound), ""
}

// readableAgain keeps the member's last readable observation and lets a statement made while it
// could not be read lapse: the readable rules apply again.
func (r *Reconciler) readableAgain(st *state, m string, tr *sqlv1alpha1.MoveWayBackMember, o *sqlv1alpha1.MoveReadableObservation) {
	tr.UnreadableSince, tr.LastReadable, tr.NoPodSince = nil, o, nil
	d := tr.Declaration
	if d == nil || d.LapsedAt != nil {
		return
	}
	if rb := st.mv.Status.Rollback; rb != nil && rb.SourceRecoveredAt != nil {
		return
	}
	d.LapsedAt = mt(st.now)
	st.lostHonoured = slices.DeleteFunc(st.lostHonoured, func(x string) bool { return x == m })
	if rb := st.mv.Status.Rollback; rb != nil {
		rb.LostMembers = slices.DeleteFunc(rb.LostMembers, func(x string) bool { return x == m })
	}
	st.recordPending = true
	r.event(st.mv, corev1.EventTypeWarning, "LostStatementLapsed", fmt.Sprintf("%s answered again (%s); the statement by %s made while it could not be read no longer counts", m, o.Detail, d.By))
}

func lostFingerprint(l sqlv1alpha1.MoveLostMember) string {
	sum := sha256.Sum256([]byte(strings.Join([]string{l.Member, l.By, l.Reason, l.StateID, fmt.Sprint(l.PodPreventedFromRestarting)}, "|")))
	return hex.EncodeToString(sum[:8])
}

func minUnreadable(mv *sqlv1alpha1.SQLDatabaseMove) time.Duration {
	if s := mv.Spec.Rollback.LostMemberMinUnreadableSeconds; s > 0 {
		return time.Duration(s) * time.Second
	}
	return 5 * time.Minute
}

// unreadableLost decides a statement for a member that cannot be read. It is honoured only when
// the member has been unreadable without a break for the minimum period, the operator sees that
// its pod is not running (or the person states it is prevented from restarting), and it did not
// lapse. It returns the proof text, or why the member still blocks.
func (r *Reconciler) unreadableLost(ctx context.Context, st *state, m string, tr *sqlv1alpha1.MoveWayBackMember) (string, string) {
	mv := st.mv
	l, declared := lostDeclared(mv, m)
	if !declared {
		return "", "A person can declare it lost in spec.rollback.lostMembers (no stateID needed) once it has been unreadable for " + minUnreadable(mv).String() +
			" without a break and its pod is not running." + podStopHelp(st, m)
	}
	fp := lostFingerprint(l)
	if tr.Declaration == nil || tr.Declaration.Fingerprint != fp {
		tr.Declaration = &sqlv1alpha1.MoveLostDeclaration{By: l.By, Reason: l.Reason, PodPreventedFromRestarting: l.PodPreventedFromRestarting, Fingerprint: fp, SeenAt: metav1.NewTime(st.now)}
	}
	d := tr.Declaration
	if d.LapsedAt != nil {
		return "", fmt.Sprintf("The statement by %s lapsed at %s when %s answered again; a new statement (changed reason) is needed", d.By, d.LapsedAt.UTC().Format(time.RFC3339), m)
	}
	if wait := minUnreadable(mv) - st.now.Sub(tr.UnreadableSince.Time); wait > 0 {
		st.want(wait)
		return "", fmt.Sprintf("The statement by %s is honoured only after %s unreadable without a break (%s to go)", d.By, minUnreadable(mv), wait.Round(time.Second))
	}
	podSeen, stopped, err := r.podStopped(ctx, st, m, l, tr)
	if err != nil {
		return "", "Its pod could not be read: " + err.Error()
	}
	if !stopped {
		return "", "The statement by " + d.By + " is not honoured: " + podSeen + "." + podStopHelp(st, m)
	}
	if d.HonouredAt == nil {
		d.HonouredAt, d.PodSeen, d.LastReadable = mt(st.now), podSeen, tr.LastReadable.DeepCopy()
		st.recordPending = true
	}
	last := "never read by the way back"
	if d.LastReadable != nil {
		last = fmt.Sprintf("last read at %s: %s (state %s)", d.LastReadable.At.UTC().Format(time.RFC3339), d.LastReadable.Detail, d.LastReadable.StateID)
	}
	r.honourLost(st, m, l, fmt.Sprintf("%s; unreadable since %s; %s; %s", lostAssertion(m), tr.UnreadableSince.UTC().Format(time.RFC3339), podSeen, last))
	return "declared lost by " + l.By + " while unreadable (" + podSeen + "; " + last + ")", ""
}

// podStopped reports whether the operator sees that member m's pod is not running.
// "No pod" counts only when the pod was absent at two observations at least noPodSpan apart (a pod
// being recreated is absent for a moment).
const noPodSpan = 30 * time.Second

func (r *Reconciler) podStopped(ctx context.Context, st *state, m string, l sqlv1alpha1.MoveLostMember, tr *sqlv1alpha1.MoveWayBackMember) (string, bool, error) {
	if st.set != nil {
		name := instanceset.StatefulSetName(st.set, m)
		pod := &corev1.Pod{}
		err := r.reader().Get(ctx, types.NamespacedName{Name: name + "-0", Namespace: st.set.Namespace}, pod)
		switch {
		case apierrors.IsNotFound(err):
			if tr.NoPodSince == nil {
				tr.NoPodSince = mt(st.now)
			}
			if since := tr.NoPodSince.Time; st.now.Sub(since) >= noPodSpan {
				return fmt.Sprintf("no pod %s-0 exists (absent at every observation since %s)", name, since.UTC().Format(time.RFC3339)), true, nil
			}
			st.want(noPodSpan)
			return fmt.Sprintf("no pod %s-0 exists now (first seen absent at %s; it must still be absent %s later)", name, tr.NoPodSince.UTC().Format(time.RFC3339), noPodSpan), false, nil
		case err != nil:
			return "", false, err
		}
		tr.NoPodSince = nil
		sts := &appsv1.StatefulSet{}
		err = r.reader().Get(ctx, types.NamespacedName{Name: name, Namespace: st.set.Namespace}, sts)
		switch {
		case err == nil && sts.Spec.Replicas != nil && *sts.Spec.Replicas == 0:
			return "StatefulSet " + name + " is scaled to 0", true, nil
		case err != nil && !apierrors.IsNotFound(err):
			return "", false, err
		}
		if l.PodPreventedFromRestarting {
			return fmt.Sprintf("pod %s-0 exists (%s); %s states it is prevented from restarting", name, pod.Status.Phase, l.By), true, nil
		}
		return fmt.Sprintf("pod %s-0 exists (%s) and nobody stated it is prevented from restarting", name, pod.Status.Phase), false, nil
	}
	if l.PodPreventedFromRestarting {
		return l.By + " states the pod is prevented from restarting", true, nil
	}
	return "the member's pod cannot be looked up", false, nil
}

// observePod notes on every unreadable observation whether the member's pod exists.
func (r *Reconciler) observePod(ctx context.Context, st *state, m string, tr *sqlv1alpha1.MoveWayBackMember) {
	if st.set == nil {
		return
	}
	pod := &corev1.Pod{}
	err := r.reader().Get(ctx, types.NamespacedName{Name: instanceset.PodName(st.set, m), Namespace: st.set.Namespace}, pod)
	switch {
	case apierrors.IsNotFound(err):
		if tr.NoPodSince == nil {
			tr.NoPodSince = mt(st.now)
		}
	case err == nil:
		tr.NoPodSince = nil
	}
}

// podStopHelp says how to stop a member's pod from coming back.
func podStopHelp(st *state, m string) string {
	name, ns := "<instance set>-"+m, "<namespace>"
	if st.set != nil {
		name, ns = instanceset.StatefulSetName(st.set, m), st.set.Namespace
	}
	return fmt.Sprintf(" The member's StatefulSet starts a lost pod again by itself (the instance-set controller keeps the StatefulSet), so stop that first: "+
		"kubectl -n %s scale statefulset %s --replicas=0 (the instance-set controller does not scale it back; the volume is kept), or keep the pod from being scheduled "+
		"(its node cordoned and drained) and set podPreventedFromRestarting: true in the statement.", ns, name)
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
	return " What a person can do, per member (the move sends none of these): " +
		"(1) make the copy that holds the newest writes the only writable one, the group's PRIMARY or a copy outside any group recovered with RESTORE DATABASE ... WITH RECOVERY; " +
		"the move takes its tail with BACKUP LOG ... WITH NORECOVERY and ships it back. " +
		"(2) ALTER DATABASE ... SET HADR OFF or a REMOVE made by a person leaves a copy RESTORING outside its group: that makes it readable and declarable, not proven; " +
		"the move proves such a copy only by the hardened position it recorded itself before its own REMOVE. " +
		"(3) declare it lost in spec.rollback.lostMembers [{member, by, reason, stateID, podPreventedFromRestarting}] quoting the stateID in status.wayBackObservations; " +
		"for a member that cannot be read no stateID, but it must have been unreadable without a break for spec.rollback.lostMemberMinUnreadableSeconds and its pod must not be running."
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
				return "", "", fmt.Errorf("%s reports a writable copy at %s and %s reports a higher position. These are different kinds of readings and do not show where the newest data is: "+
					"a writable copy's position comes only from its own backups and restores (sys.master_files.redo_start_lsn is NULL while it is ONLINE), so it under-reports; "+
					"the others' come from their restore history, their backups or their redo start. A person can check the writable copy's log end "+
					"(SELECT log_end_lsn FROM sys.dm_db_log_stats(DB_ID(N'%s')) on %s) against the others, then make the copy with the newest data the only writable one, "+
					"or declare the others lost quoting their stateID. Nothing is sent", w, wpos, strings.Join(ahead, ", "), st.mv.Spec.DatabaseName, w)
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
		if c != nil && c.Tail == nil {
			// The cutover never got to record the tail (it was stopped before its next pass): find
			// it in the source's msdb among the devices on record (SQLOP-21).
			if err := r.discoverTail(ctx, st); err != nil {
				return "", "", err
			}
		}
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

// discoverTail looks in the source's msdb for a tail-log backup of this move to any device on record
// (the record's devices and the status's) and records it in status.cutover as the cutover would
// have. Nothing is found: the status is left as it is.
func (r *Reconciler) discoverTail(ctx context.Context, st *state) error {
	mv := st.mv
	c := mv.Status.Cutover
	devices, err := r.recordedTails(ctx, mv)
	if err != nil || len(devices) == 0 {
		return err
	}
	h, err := r.SQL.History(ctx, st.source, mv.Spec.DatabaseName, "", 60, historyLimit)
	if err != nil {
		return err
	}
	for i := len(h.Logs) - 1; i >= 0; i-- {
		l := &h.Logs[i]
		if len(l.Devices) == 1 && slices.Contains(devices, l.Devices[0]) && strings.EqualFold(l.FamilyGUID, mv.Status.SourceFamilyGUID) {
			c.TailURL, c.Tail, c.StoppedAt = l.Devices[0], ref(l), mt(l.Finished)
			r.event(mv, corev1.EventTypeNormal, "TailLogBackupFound", fmt.Sprintf("the source's msdb shows this move's tail-log backup %s (LSN %s-%s); the way back uses it",
				c.TailURL, l.FirstLSN, l.LastLSN))
			return nil
		}
	}
	return nil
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
		writableOn, unreadable := r.writableMembers(ctx, st)
		if len(writableOn) > 0 {
			return "a new-tier copy is writable (" + strings.Join(writableOn, ", ") + "); the source is never recovered while one is", nil
		}
		// The record is merged into the status (alignToRecord) and RECOVER is recorded before it is
		// sent, so without a recorded RECOVER no member copy came from this move. A person may have
		// recovered one by hand, though (the manual way forward once the tail is taken): from then
		// on a member that cannot be read blocks the source's recovery unless it is listed in
		// spec.rollback.lostMembers.
		if c := mv.Status.Cutover; c != nil && c.Tail != nil {
			var held []string
			for _, u := range unreadable {
				name, _, _ := strings.Cut(u, " ")
				if !slices.ContainsFunc(mv.Spec.Rollback.LostMembers, func(l sqlv1alpha1.MoveLostMember) bool { return l.Member == name }) {
					held = append(held, u)
				}
			}
			if len(held) > 0 {
				return "the source is not recovered while a member cannot be read after the tail was taken: " + strings.Join(held, "; ") +
					". Its copy may have been recovered by hand and may be writable. Bring it back, or make sure it is stopped or gone and list it in spec.rollback.lostMembers", nil
			}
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
	tail := mv.Status.Cutover.Tail
	if tail == nil {
		return "this move's tail-log backup is not known (status.cutover.tail); the source is not recovered until it is read from the source's msdb", nil
	}
	in := proofInput{bound: tail.LastLSN}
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

// startSource runs a guarded rollback statement on the source in the background; prefix (session
// settings) goes before the guard.
func (r *Reconciler) startSource(st *state, desc string, bytes int64, guard, prefix, stmt string, bound time.Duration) {
	src := st.source
	batch, err := sourceRecoveryBatch(st, guard, stmt)
	if err == nil {
		batch = prefix + batch
	}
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
		rb := st.mv.Status.Rollback
		for _, p := range g.Status.PrimaryHistory {
			if p.Ended && !slices.Contains(rb.GroupFormerPrimaries, p.Member) {
				rb.GroupFormerPrimaries = append(rb.GroupFormerPrimaries, p.Member)
			}
		}
		for _, m := range g.Status.FormerPrimaries {
			if !slices.Contains(rb.GroupFormerPrimaries, m) {
				rb.GroupFormerPrimaries = append(rb.GroupFormerPrimaries, m)
			}
		}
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

func (r *Reconciler) rRemoveFromNewGroup(ctx context.Context, st *state) error {
	mv := st.mv
	rb := mv.Status.Rollback
	t, ok := r.newTarget(st)
	if !ok {
		r.rbBlocked(st, "MemberUnreachable", rb.NewTierPrimary+" has no pod IP")
		return nil
	}
	ndb, err := r.SQL.SourceDatabase(ctx, t, mv.Spec.DatabaseName)
	if err != nil {
		r.rbBlocked(st, "MemberUnreachable", err.Error())
		return nil
	}
	if ndb.Group == "" {
		if rm := rb.NewGroupRemoval; rm != nil && rm.DoneAt == nil {
			// The operator stopped between this move's REMOVE and its "done" record: the database
			// is observed out of the group now, after the readings and the REMOVE were recorded.
			rm.DoneAt, rm.DoneInferred = mt(st.now), true
			r.event(mv, corev1.EventTypeNormal, "RemoveDoneInferred", "the database is out of "+rm.Group+" on "+rm.Primary+"; REMOVE recorded done at this observation (inferred after restart)")
		}
		r.setRStep(st, RStepNewTierTail)
		return nil
	}
	if ndb.GroupRole != rolePRIMARY {
		r.rbBlocked(st, "NotPrimary", fmt.Sprintf("%s is %s in %s, not PRIMARY; the database must be removed on the primary (move the primary there by hand or set rollback on the member that is)", rb.NewTierPrimary, ndb.GroupRole, ndb.Group))
		return nil
	}
	if ndb.Sessions > 0 {
		r.rbBlocked(st, "TenantSessions", fmt.Sprintf("%d sessions use the new copy", ndb.Sessions))
		return nil
	}
	if rb.Attempts >= maxAttempts {
		r.rbExhausted(st, "REMOVE DATABASE on the new primary")
		return nil
	}
	// The secondaries' hardened positions are read and written to the status and the operator's
	// record before the REMOVE is sent: the only evidence that proves a copy this REMOVE leaves
	// RESTORING outside the group (see hardenedProof).
	rb.HardenedReadings = r.readHardened(ctx, st, t, ndb.Group, rb.NewTierPrimary)
	rb.NewGroupRemoval = &sqlv1alpha1.MoveGroupRemoval{Group: ndb.Group, Primary: rb.NewTierPrimary, SentAt: metav1.NewTime(st.now)}
	if err := r.persist(ctx, st); err != nil {
		return err
	}
	if err := r.SQL.Exec(ctx, t, "", RemoveFromGroupSQL(ndb.Group, mv.Spec.DatabaseName), statementTimeout); err != nil {
		r.rbFailed(st, fmt.Sprintf("ALTER AVAILABILITY GROUP %s REMOVE DATABASE on %s", ndb.Group, rb.NewTierPrimary), err)
		return nil
	}
	rb.NewGroupRemoval.DoneAt = mt(st.now)
	r.setRStep(st, RStepNewTierTail)
	return nil
}

// readHardened reads, on every other recorded member, its own replica's hardened position in the
// group (members that cannot be read or are not in the group get no reading).
func (r *Reconciler) readHardened(ctx context.Context, st *state, pt Target, ag, primary string) []sqlv1alpha1.MoveHardenedReading {
	var out []sqlv1alpha1.MoveHardenedReading
	// The primary's view of each replica (SYNCHRONIZED, suspended), read in the same pass.
	view, err := r.SQL.PrimaryView(ctx, pt, ag, st.mv.Spec.DatabaseName)
	if err != nil {
		view = nil
	}
	for _, m := range recordedMembers(st) {
		t, ok := st.targets[m]
		if m == primary || !ok {
			continue
		}
		ms, err := r.SQL.MemberState(ctx, t, st.mv.Spec.DatabaseName, st.mv.Status.SourceFamilyGUID)
		if err != nil || ms.Group != ag || ms.HardenedLSN == "" {
			continue
		}
		rd := sqlv1alpha1.MoveHardenedReading{Member: m, Group: ms.Group, Role: ms.Role, LSN: ms.HardenedLSN, At: metav1.NewTime(st.now)}
		if st.set != nil {
			if v, ok := view[instanceset.PodName(st.set, m)]; ok {
				rd.PrimarySync, rd.PrimarySuspended = v.SyncState, v.Suspended
			}
		}
		out = append(out, rd)
	}
	return out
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
		if mv.Status.Cutover.Tail == nil {
			r.rbBlocked(st, "TailUnknown", "this move's tail-log backup is not known (status.cutover.tail); it is read from the source's msdb first")
			return nil
		}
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
	// HIGH like the source's tail and the member restores (SQLOP-32): the tenant is stopped.
	r.start(st, key, "new-tier tail-log backup "+rb.NewTierTailURL, 0, t, DeadlockPriority+TailLogBackupSQL(mv.Spec.DatabaseName, rb.NewTierTailURL, IsDisk(mv.Spec.Backup.URLPrefix)))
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
	if mv.Status.Cutover.Tail == nil {
		return "", nil, errors.New("this move's tail-log backup is not known (status.cutover.tail)")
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
			// person's statement that it is lost, honoured under the same conditions as in the
			// proof, lets the way back go on without its msdb.
			tr := wayBackMember(mv, m)
			if tr.UnreadableSince == nil {
				tr.UnreadableSince = mt(st.now)
			}
			r.observePod(ctx, st, m, tr)
			if recoverRecorded(mv) {
				if proof, _ := r.unreadableLost(ctx, st, m, tr); proof != "" {
					continue
				}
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
	r.startSource(st, "source: restore log "+strings.Join(next.Devices, ","), next.Bytes, GuardTail, "", stmt, longBound(next.Bytes))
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
	if st.recordPending {
		// An honoured statement is written to the operator's record before the recovery is sent.
		if err := r.persist(ctx, st); err != nil {
			r.rbBlocked(st, "RecordNotWritten", "the operator's record could not be written: "+err.Error())
			return
		}
	}
	stmt := RecoverSQL(mv.Spec.DatabaseName)
	r.startSource(st, "source: recovery", 0, GuardTail, DeadlockPriority, stmt, tailBound)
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
	// Each history host is described by its role in the old group NOW (SQLOP-21, dev 2026-11-24:
	// the old group's primary was listed as an "old secondary" whose copy would fail seeding).
	roles := map[string]string{}
	for _, rp := range gi.Replicas {
		roles[strings.ToLower(rp.Server)] = rp.Role
	}
	for i, o := range st.others {
		d, err := r.SQL.SourceDatabase(ctx, o, mv.Spec.DatabaseName)
		name := st.endpoint.HistoryHosts[i]
		if err != nil {
			parts = append(parts, fmt.Sprintf("old group replica %s not readable (%v)", name, err))
			continue
		}
		role := roles[strings.ToLower(d.Server)]
		if role == "" && d.Group != "" {
			role = d.GroupRole
		}
		who := fmt.Sprintf("old group replica %s (%s)", name, d.Server)
		switch role {
		case rolePRIMARY:
			who = fmt.Sprintf("old group primary %s (%s)", name, d.Server)
		case "SECONDARY":
			who = fmt.Sprintf("old secondary %s (%s)", name, d.Server)
		}
		switch {
		case !d.Exists:
			parts = append(parts, fmt.Sprintf("%s holds no copy of %s", who, mv.Spec.DatabaseName))
		case role == rolePRIMARY:
			parts = append(parts, fmt.Sprintf("%s holds %s, %s, in group %q: it is the primary, the ADD DATABASE runs there", who, mv.Spec.DatabaseName, d.State, d.Group))
		default:
			parts = append(parts, fmt.Sprintf("%s holds a copy of %s, %s, in group %q: automatic seeding to it will fail until a person checks and drops that copy (runbook 8.14)",
				who, mv.Spec.DatabaseName, d.State, d.Group))
		}
	}
	if gi.Required >= 1 {
		parts = append(parts, fmt.Sprintf("WARNING: with REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT=%d the database will refuse commits once it is added back to %s until a secondary is synchronized again", gi.Required, ag))
	}
	return strings.Join(parts, "; "), nil
}
