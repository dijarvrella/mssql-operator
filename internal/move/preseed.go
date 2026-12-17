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
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/group"
)

const stateRESTORING = "RESTORING"
const stateONLINE = "ONLINE"

// rolePRIMARY is the role_desc of a primary replica.
const (
	rolePRIMARY   = "PRIMARY"
	roleSECONDARY = "SECONDARY"
	// synchronized is the synchronization_state_desc of a SYNCHRONIZED replica.
	synchronized = "SYNCHRONIZED"
)

// IdentityError: the source no longer is the pinned instance or database. Nothing is sent to it.
type IdentityError struct{ Msg string }

func (e *IdentityError) Error() string { return e.Msg }

// readSource reads the source database on the source primary. The first successful read pins the
// source's identity (address, @@SERVERNAME, msdb's service broker GUID, the database's family and
// its availability group); every later read is compared with it and any difference is an
// IdentityError, before and during the cutover alike. Pinning needs the database ONLINE: a source
// first seen RESTORING is not pinned (it could be a copy left by something else).
func (r *Reconciler) readSource(ctx context.Context, st *state) (*SourceDB, error) {
	mv := st.mv
	sdb, err := r.SQL.SourceDatabase(ctx, st.source, mv.Spec.DatabaseName)
	if err != nil {
		return nil, fmt.Errorf("source %s: %w", st.endpoint.Name, err)
	}
	mv.Status.SourceServer = sdb.Server
	mv.Status.SourceDatabaseState = sdb.State
	mv.Status.SourceSessions = int32(sdb.Sessions)
	if !sdb.Exists {
		return sdb, nil
	}
	id := mv.Status.SourceIdentity
	if id == nil && moveProgressed(mv) {
		return sdb, &IdentityError{Msg: "status.sourceIdentity is missing although the move has made progress; the source is never pinned again. A person must look at the move"}
	}
	if id == nil {
		if sdb.State != stateONLINE || sdb.BrokerGUID == "" || sdb.FamilyGUID == "" || sdb.Server == "" {
			return sdb, &IdentityError{Msg: fmt.Sprintf("the source cannot be pinned: database %s is %q on %q (an ONLINE database with a backup family is needed for the first read)", mv.Spec.DatabaseName, sdb.State, sdb.Server)}
		}
		id = &sqlv1alpha1.MoveSourceIdentity{Endpoint: mv.Spec.Source.Endpoint, Address: st.endpoint.Address(), Server: sdb.Server,
			BrokerGUID: sdb.BrokerGUID, FamilyGUID: sdb.FamilyGUID, PinnedAt: metav1.NewTime(st.now)}
		if sdb.Group != "" && strings.EqualFold(sdb.Group, mv.Spec.Source.AvailabilityGroup) {
			id.GroupName, id.GroupID, id.GroupDatabaseID = sdb.Group, sdb.GroupID, sdb.GroupDatabaseID
		}
		mv.Status.SourceIdentity = id
		if mv.Status.SourceFamilyGUID == "" {
			mv.Status.SourceFamilyGUID = sdb.FamilyGUID
		}
		r.event(mv, corev1.EventTypeNormal, "SourcePinned", fmt.Sprintf("source pinned: %s at %s, msdb broker %s, family %s, group %q", id.Server, id.Address, id.BrokerGUID, id.FamilyGUID, id.GroupName))
	}
	if msg := identityDiff(id, st.endpoint.Address(), sdb); msg != "" {
		return sdb, &IdentityError{Msg: msg}
	}
	return sdb, nil
}

// identityDiff compares a source read with the pinned identity ("" = same).
func identityDiff(id *sqlv1alpha1.MoveSourceIdentity, addr string, sdb *SourceDB) string {
	var d []string
	if !strings.EqualFold(id.Address, addr) {
		d = append(d, fmt.Sprintf("address %s (pinned %s)", addr, id.Address))
	}
	if !strings.EqualFold(sdb.Server, id.Server) {
		d = append(d, fmt.Sprintf("server %s (pinned %s)", sdb.Server, id.Server))
	}
	if !strings.EqualFold(sdb.BrokerGUID, id.BrokerGUID) {
		d = append(d, fmt.Sprintf("msdb broker %s (pinned %s)", sdb.BrokerGUID, id.BrokerGUID))
	}
	if sdb.FamilyGUID != "" && !strings.EqualFold(sdb.FamilyGUID, id.FamilyGUID) {
		d = append(d, fmt.Sprintf("database family %s (pinned %s)", sdb.FamilyGUID, id.FamilyGUID))
	}
	if sdb.Group != "" && !strings.EqualFold(sdb.GroupID, id.GroupID) {
		d = append(d, fmt.Sprintf("availability group %s %s (pinned %q %s)", sdb.Group, sdb.GroupID, id.GroupName, id.GroupID))
	}
	if len(d) == 0 {
		return ""
	}
	return "the source is not the pinned one: " + strings.Join(d, ", ") + "; nothing is sent to it. A failover of the old group or an edited allowlist entry needs a new move"
}

// preseed restores and follows the source's backups on every member. With catchUp the spec's
// preSeed switch is ignored (the cutover applies everything that exists).
func (r *Reconciler) preseed(ctx context.Context, st *state, catchUp bool) error {
	mv := st.mv
	apply := mv.Spec.PreSeed || catchUp
	if !apply && len(mv.Status.Members) == 0 {
		mv.Status.Phase = PhasePending
		setCond(mv, CondReadyForCutover, metav1.ConditionFalse, "PreSeedOff", "set spec.preSeed to start restoring the source's backups on the members")
		st.want(time.Minute)
		return nil
	}
	sdb, err := r.readSource(ctx, st)
	if err != nil {
		r.blockedSoft(st, sourceReason(err), err.Error())
		return nil
	}
	if !sdb.Exists {
		r.blockedSoft(st, "SourceMissing", fmt.Sprintf("database %s does not exist on the source %s", mv.Spec.DatabaseName, sdb.Server))
		return nil
	}
	if !strings.EqualFold(sdb.RecoveryModel, "FULL") {
		r.blockedSoft(st, "SourceNotFullRecovery", fmt.Sprintf("database %s on the source uses recovery model %s; a log chain needs FULL", mv.Spec.DatabaseName, sdb.RecoveryModel))
		return nil
	}
	if err := r.readHistory(ctx, st, false); err != nil {
		r.blockedSoft(st, sourceReason(err), err.Error())
		return nil
	}
	r.recordHistory(st)
	for _, m := range st.members {
		if err := r.advance(ctx, st, m, apply); err != nil {
			return err
		}
	}
	if !catchUp {
		st.loginProblem = r.loginPairing(ctx, st)
	}
	r.summarizePreseed(st, apply)
	return nil
}

func (r *Reconciler) recordHistory(st *state) {
	mv, h := st.mv, st.hist
	if h == nil {
		return
	}
	mv.Status.Full = ref(h.Full)
	mv.Status.Differential = ref(h.Diff())
	if l := h.LastLog(); l != nil {
		mv.Status.SourceLastLogBackup = ref(l)
	}
}

// blockedSoft reports a problem that resolves by itself once the cause is gone (no sticky state).
func (r *Reconciler) blockedSoft(st *state, reason, msg string) {
	st.mv.Status.Phase = blockedUnlessActive(st.mv)
	setCond(st.mv, CondBlocked, metav1.ConditionTrue, reason, msg)
	setCond(st.mv, CondReadyForCutover, metav1.ConditionFalse, reason, msg)
	st.want(time.Minute)
}

func (r *Reconciler) summarizePreseed(st *state, apply bool) {
	mv := st.mv
	maxLag := int64(mv.Spec.Cutover.MaxLagSeconds)
	if maxLag == 0 {
		maxLag = 1200
	}
	if mv.Status.ChainBreak != "" {
		mv.Status.Phase = PhaseBlocked
		msg := mv.Status.ChainBreak + fmt.Sprintf(". Pre-seed stopped and skips nothing. Take a new full backup on the source (or restore the missing log backup to the store), drop the members' copies if they were not created by this move, then set annotation %s to a new value", AnnotationResetChain)
		setCond(mv, CondBlocked, metav1.ConditionTrue, "ChainBroken", msg)
		setCond(mv, CondReadyForCutover, metav1.ConditionFalse, "ChainBroken", "see condition Blocked")
		st.want(5 * time.Minute)
		return
	}
	var blocked, notFollowing, lagging []string
	started := false
	for _, m := range st.members {
		ms := memberStatus(mv, m)
		if ms.LastApplied != nil || ms.Running != "" {
			started = true
		}
		switch ms.State {
		case MemberBlocked:
			blocked = append(blocked, m+": "+ms.Message)
		case MemberFollowing:
			if ms.LagSeconds > maxLag {
				lagging = append(lagging, fmt.Sprintf("%s %ds behind", m, ms.LagSeconds))
			}
		default:
			notFollowing = append(notFollowing, m+" "+ms.State)
		}
	}
	switch {
	case len(blocked) > 0:
		mv.Status.Phase = PhaseBlocked
		setCond(mv, CondBlocked, metav1.ConditionTrue, "MemberBlocked", strings.Join(blocked, "; "))
		setCond(mv, CondReadyForCutover, metav1.ConditionFalse, "MemberBlocked", "see condition Blocked")
		return
	case len(notFollowing) > 0:
		mv.Status.Phase = PhaseRestoring
		if !started {
			mv.Status.Phase = PhasePending
		}
		setCond(mv, CondReadyForCutover, metav1.ConditionFalse, "Restoring", "not following the source yet: "+strings.Join(notFollowing, ", ")+alsoLogin(st))
	case len(lagging) > 0:
		mv.Status.Phase = PhaseFollowing
		setCond(mv, CondReadyForCutover, metav1.ConditionFalse, "Lagging", fmt.Sprintf("above the lag bound of %ds: %s", maxLag, strings.Join(lagging, ", "))+alsoLogin(st))
	case st.loginProblem != "":
		// Every member follows, but the group could not hand the tenant its login: the cutover
		// would stop the tenant and then wait at its Login step (SQLOP-21: 617 s of a 961 s stop).
		mv.Status.Phase = PhaseFollowing
		setCond(mv, CondReadyForCutover, metav1.ConditionFalse, ReasonLoginNotPaired, st.loginProblem+". "+loginNotPairedEffect)
	default:
		mv.Status.Phase = PhaseReadyForCutover
		setCond(mv, CondReadyForCutover, metav1.ConditionTrue, "WithinLag", fmt.Sprintf("every member follows the source within %ds; a cutover starts only when spec.cutover.requested is set inside its window", maxLag))
	}
	setCond(mv, CondBlocked, metav1.ConditionFalse, "None", "")
	if !apply {
		setCond(mv, CondReadyForCutover, metav1.ConditionFalse, "PreSeedPaused", "spec.preSeed is false; no new backup is applied")
	}
	st.want(historyEvery)
}

// loginNotPairedEffect is what an unpaired tenant namespace means for the move.
const loginNotPairedEffect = "The group writes the tenant's login Secret only into a namespace paired with it: " +
	"the cutover does not start, and the tenant is not to be stopped, until the namespace is paired"

// alsoLogin appends the pairing problem to a not-ready message, so a person sees it while the
// members still restore, long before the cutover.
func alsoLogin(st *state) string {
	if st.loginProblem == "" {
		return ""
	}
	return ". Also: " + st.loginProblem
}

// loginPairing says why the tenant namespace of the group's login is not paired with the group
// ("" = paired, or the group has no login): the group controller's own check (group.PairingProblem)
// on the login the group has or will have, mv.Spec.Group.Login for a group the move creates, the
// referenced group's spec.login otherwise.
func (r *Reconciler) loginPairing(ctx context.Context, st *state) string {
	mv := st.mv
	login := mv.Spec.Group.Login
	if !createGroup(mv) {
		g := &sqlv1alpha1.SQLDatabaseGroup{}
		if err := r.reader().Get(ctx, types.NamespacedName{Name: mv.Spec.Group.Name, Namespace: mv.Namespace}, g); err != nil {
			if apierrors.IsNotFound(err) {
				return "" // the cutover gate reports the missing group
			}
			return fmt.Sprintf("reading SQLDatabaseGroup %s for its login failed: %s", mv.Spec.Group.Name, apierrors.ReasonForError(err))
		}
		login = g.Spec.Login
	}
	return group.PairingProblem(ctx, r.reader(), mv.Namespace, mv.Spec.Group.Name, login)
}

// advance moves one member at most one restore further. It is the only place that sends RESTORE
// to a member before the cutover's recovery.
func (r *Reconciler) advance(ctx context.Context, st *state, m string, apply bool) error {
	mv := st.mv
	ms := memberStatus(mv, m)
	key := memberKey(mv, m)
	t, ok := st.targets[m]
	if !ok {
		ms.Message = "member has no pod IP (not running)"
		st.want(30 * time.Second)
		return nil
	}
	busy, broken, err := r.collectJob(ctx, st, m, ms, key)
	if err != nil || busy {
		return err
	}
	since := time.Time{}
	if ms.ChainStartedAt != nil {
		since = ms.ChainStartedAt.Time
	}
	tdb, err := r.SQL.TargetDatabase(ctx, t, mv.Spec.DatabaseName, mv.Status.SourceFamilyGUID, since)
	if err != nil {
		ms.Message = "member not readable: " + err.Error()
		st.want(30 * time.Second)
		return nil
	}
	if ms.State == MemberReset {
		// A member left Reset by an earlier operator version carries no restartFromFull: set it,
		// so a refused full (InsufficientSpace, MOVE, the cap) never lets the old chain continue.
		ms.RestartFromFull = true
	}
	ms.DatabaseState = tdb.State
	if !tdb.Exists {
		ms.DatabaseState = "absent"
	} else {
		sawCopy(mv, m)
	}
	owned := tdb.Exists && ms.RestoreStartedAt != nil && !tdb.CreatedUTC.Before(ms.RestoreStartedAt.Add(-2*time.Second))
	if tdb.Exists && ms.CopyIdentity == nil && ms.ChainStartedAt != nil && ms.RestoresConfirmed > 0 && !tdb.CreatedUTC.Before(ms.ChainStartedAt.Add(-2*time.Second)) {
		// The copy this chain's full restore built (the "never recovered" proof is bound to it).
		ms.CopyIdentity = &sqlv1alpha1.MoveCopyIdentity{DatabaseID: tdb.DatabaseID, Created: identityTime(tdb.CreatedUTC), DatabaseGUID: tdb.DatabaseGUID}
	}
	if broken {
		r.autoReset(st, m, ms, owned, tdb)
	}
	switch {
	case !tdb.Exists:
		if ms.LastApplied != nil && ms.State != MemberReset && !ms.RestartFromFull {
			ms.State = MemberBlocked
			ms.Message = fmt.Sprintf("the move's copy of %s on %s disappeared after it had restored up to LSN %s; set annotation %s to start again from the full backup",
				mv.Spec.DatabaseName, m, ms.LastApplied.LastLSN, AnnotationResetChain)
			return nil
		}
		ms.State = MemberPending
		if !apply {
			return nil
		}
		return r.startFull(ctx, st, m, ms, t, tdb, false)
	case !owned:
		ms.State = MemberBlocked
		ms.Message = fmt.Sprintf("StaleCopy: a database named %s already exists on %s (%s, created %s) and was not created by this move; the move never restores over it. "+
			"Check it, take a copy-only backup if it matters, drop or rename it by hand", mv.Spec.DatabaseName, m, tdb.State, tdb.CreatedUTC.Format(time.RFC3339))
		return nil
	case tdb.InGroup || tdb.State != stateRESTORING:
		ms.State = MemberBlocked
		ms.Message = fmt.Sprintf("the move's copy on %s is %s (in a group: %v), not RESTORING: it was recovered or joined outside the move. A writable second copy must not exist before the cutover; "+
			"check who did it, then drop it by hand and reset the chain", m, tdb.State, tdb.InGroup)
		return nil
	case tdb.Applied == nil || ms.State == MemberReset || ms.RestartFromFull:
		// The move's own full restore never completed (cut off by a restart), or the chain was
		// reset: restore the newest full over the move's own copy. RestartFromFull holds until
		// the full is sent, whatever the member's state meanwhile (a slot wait, InsufficientSpace):
		// the restores the copy holds are never continued.
		if !apply {
			return nil
		}
		return r.startFull(ctx, st, m, ms, t, tdb, true)
	}
	if st.hist == nil {
		return nil
	}
	ms.LastApplied = ref(&BackupSet{Type: tdb.Applied.Type, FirstLSN: tdb.Applied.FirstLSN, LastLSN: tdb.Applied.LastLSN, Devices: tdb.Applied.Devices})
	if b := st.hist.FindByLastLSN(tdb.Applied.LastLSN); b != nil {
		ms.LastApplied.Finished, ms.LastApplied.Bytes = mt(b.Finished), b.Bytes
	}
	pending, perr := Pending(st.hist, tdb.Applied, mv.Status.SourceFamilyGUID, prefixes(mv))
	r.lag(st, ms, pending)
	var cb *ChainBreakError
	if errors.As(perr, &cb) && len(pending) == 0 {
		if st.histOK {
			mv.Status.ChainBreak = m + ": " + cb.Msg
			ms.State = MemberBlocked
			ms.Message = cb.Msg
			r.event(mv, corev1.EventTypeWarning, "ChainBroken", m+": "+cb.Msg)
		} else {
			ms.Message = cb.Msg + " (not every source history host answered; not recorded as a break yet)"
		}
		return nil
	}
	return r.startNext(ctx, st, m, ms, t, tdb, pending, apply)
}

// startNext sends the next differential or log restore of the member.
func (r *Reconciler) startNext(ctx context.Context, st *state, m string, ms *sqlv1alpha1.MoveMemberStatus, t Target, tdb *TargetDB, pending []BackupSet, apply bool) error {
	mv := st.mv
	key := memberKey(mv, m)
	if ms.Failures >= maxMemberFailures {
		ms.State = MemberBlocked
		ms.Message = blockedMessage(ms)
		return nil
	}
	ms.State = MemberRestoring
	if tdb.Applied.Type == TypeLog || len(pending) == 0 {
		ms.State = MemberFollowing
	}
	if len(pending) == 0 || !apply {
		return nil
	}
	next := pending[0]
	if !r.Runner.Reserve(key, "@"+st.set.Name+"/"+m, maxJobsPerMember) {
		ms.Message = fmt.Sprintf("waiting: %d restores already run on %s", maxJobsPerMember, m)
		st.want(30 * time.Second)
		return nil
	}
	defer r.Runner.Unreserve(key) // a no-op once the statement started
	disk := IsDisk(mv.Spec.Backup.URLPrefix)
	var stmt, desc string
	switch next.Type {
	case TypeDiff:
		ok, why, err := r.takeSlotLocked(ctx, st, m, next.Bytes)
		if err != nil {
			return err
		}
		if !ok {
			ms.Message = why
			st.want(30 * time.Second)
			return nil
		}
		stmt, desc = DeadlockPriority+RestoreDiffSQL(mv.Spec.DatabaseName, next.Devices, disk), "differential "+strings.Join(next.Devices, ",")
	case TypeLog:
		stmt, desc = DeadlockPriority+RestoreLogSQL(mv.Spec.DatabaseName, next.Devices, disk), "log "+strings.Join(next.Devices, ",")
	default:
		// A newer full after progress is not restored again; logs continue the chain.
		return nil
	}
	ms.Running, ms.RunningSince, ms.Sending = desc, mt(st.now), ref(&next)
	r.start(st, key, desc, next.Bytes, t, stmt)
	st.want(10 * time.Second)
	return nil
}

func (r *Reconciler) start(st *state, key, desc string, bytes int64, t Target, stmt string) {
	db := ""
	timeout := longBound(bytes)
	if bytes == 0 {
		timeout = tailBound
	}
	r.Runner.Start(key, desc, bytes, st.now, func(ctx context.Context) error {
		return r.SQL.Exec(ctx, t, db, stmt, timeout)
	})
}

func (r *Reconciler) forgetHistory(mv *sqlv1alpha1.SQLDatabaseMove) {
	r.mu.Lock()
	delete(r.history, mv.UID)
	r.mu.Unlock()
}

// lag fills the member's distance to the source's last log backup.
func (r *Reconciler) lag(st *state, ms *sqlv1alpha1.MoveMemberStatus, pending []BackupSet) {
	ms.PendingBackups = int32(len(pending))
	ms.PendingBytes = 0
	for _, p := range pending {
		ms.PendingBytes += p.Bytes
	}
	ms.ExpectedCatchUpSeconds = 0
	if ms.RestoreBytesPerSecond > 0 {
		ms.ExpectedCatchUpSeconds = ms.PendingBytes / ms.RestoreBytesPerSecond
	}
	last := st.hist.LastLog()
	switch {
	case len(pending) == 0:
		ms.LagSeconds = 0
	case last != nil && ms.LastApplied != nil && ms.LastApplied.Finished != nil:
		ms.LagSeconds = max(0, int64(last.Finished.Sub(ms.LastApplied.Finished.Time).Seconds()))
	case last != nil && st.hist.Full != nil:
		ms.LagSeconds = max(0, int64(last.Finished.Sub(st.hist.Full.Finished).Seconds()))
	}
}

// collectJob reports a restore still running on the member (renewing its slot) or takes the
// outcome of a finished one. busy=true: nothing else to do for the member this pass. broken=true:
// a differential or log restore failed with a broken-chain error (brokenChainError) right after an
// earlier failed or cut-off restore; advance decides whether the member restarts from the full.
func (r *Reconciler) collectJob(ctx context.Context, st *state, m string, ms *sqlv1alpha1.MoveMemberStatus, key string) (busy, broken bool, err error) {
	mv := st.mv
	if job, ok := r.Runner.Get(key); ok && job.Running() {
		ms.Running, ms.RunningSince = job.Desc, mt(job.Started)
		if strings.HasPrefix(job.Desc, "full") || strings.HasPrefix(job.Desc, "differential") {
			if err := r.renewSlot(ctx, st, m); err != nil {
				return true, false, err
			}
		}
		st.want(15 * time.Second)
		return true, false, nil
	}
	if _, ok := r.Runner.Get(key); !ok && ms.Running != "" {
		// Recorded by an earlier operator process: that statement ended with the process (its
		// connection closed). What it achieved is read from the member below; it is not confirmed
		// (if it completed, the restore history no longer matches the move's own restores). A
		// differential cut off midway can leave the copy where the next one fails with 3136, so
		// it counts as an earlier failed attempt for that decision (LastError), not as a failure.
		ms.LastError = ms.Running + " was cut off: it ended with an earlier operator process"
		ms.Running, ms.RunningSince, ms.Sending = "", nil, nil
		if err := r.releaseSlots(ctx, mv, m); err != nil {
			return false, false, err
		}
	}
	job, ok := r.Runner.Take(key)
	if !ok {
		return false, false, nil
	}
	ms.Running, ms.RunningSince = "", nil
	if err := r.releaseSlots(ctx, mv, m); err != nil {
		return false, false, err
	}
	if job.Err == nil {
		ms.Failures, ms.Deadlocks, ms.Message, ms.FirstError, ms.LastError = 0, 0, "", "", ""
		if ms.Sending != nil {
			if ms.Sending.Type != TypeFull {
				ms.AutoResets = 0 // the chain continues past the full again
			}
			ms.RestoresConfirmed++
			ms.RestoreDigest = foldRestore(ms.RestoreDigest, ms.Sending.Type, ms.Sending.FirstLSN, ms.Sending.LastLSN)
			ms.Sending = nil
		}
		if d := job.Finished.Sub(job.Started); d >= time.Second && job.Bytes > 0 {
			ms.RestoreBytesPerSecond = int64(float64(job.Bytes) / d.Seconds())
		}
		return false, false, nil
	}
	// An earlier attempt failed (or was cut off) before this one: the condition under which a
	// broken-chain error means this attempt found the copy left broken by that one.
	earlierFailed := ms.Failures > 0 || ms.Deadlocks > 0 || ms.LastError != ""
	sent := ms.Sending
	ms.Sending = nil
	r.forgetHistory(mv)
	msg := fmt.Sprintf("%s failed: %v", job.Desc, job.Err)
	if HasErrorNumber(job.Err, 3257) {
		msg += " (not enough disk space)"
	}
	if HasErrorNumber(job.Err, 1205) && ms.Deadlocks < maxDeadlockRetries {
		// Chosen as a deadlock victim: transient, the statement rolled back. Retried without
		// counting toward maxMemberFailures, at most maxDeadlockRetries times in a row.
		ms.Deadlocks++
		ms.LastError = msg
		if ms.FirstError == "" {
			ms.FirstError = msg
		}
		ms.Message = fmt.Sprintf("%s (deadlock victim %d of %d in a row; retried, not counted as a failure)", msg, ms.Deadlocks, maxDeadlockRetries)
		r.event(mv, corev1.EventTypeWarning, "RestoreDeadlocked", m+": "+ms.Message)
		st.want(15 * time.Second)
		return false, false, nil
	}
	recordFailure(ms, msg)
	r.event(mv, corev1.EventTypeWarning, "RestoreFailed", m+": "+ms.Message)
	broken = earlierFailed && sent != nil && sent.Type != TypeFull && brokenChainError(job.Err)
	return false, broken, nil
}

// recordFailure counts one failed restore and keeps its error: FirstError holds the first of the
// run, LastError and Message the newest. Message is never built from itself.
func recordFailure(ms *sqlv1alpha1.MoveMemberStatus, msg string) {
	ms.Failures++
	ms.Message, ms.LastError = msg, msg
	if ms.FirstError == "" {
		ms.FirstError = msg
	}
}

// brokenChainErrors are the RESTORE errors that say the copy is not at the point the backup
// continues from: 3136 (differential: the database has not been restored to the correct earlier
// state), 3117 (log or differential: no files are ready to roll forward), 4305 (log: starts too
// late) and 4326 (log: ends too early).
var brokenChainErrors = []int32{3136, 3117, 4305, 4326}

func brokenChainError(err error) bool {
	for _, n := range brokenChainErrors {
		if HasErrorNumber(err, n) {
			return true
		}
	}
	return false
}

// blockedMessage is the message of a member blocked after maxMemberFailures failed restores: the
// first and the newest error of the run, read from their own fields (never from Message).
func blockedMessage(ms *sqlv1alpha1.MoveMemberStatus) string {
	errs := "last: " + ms.LastError
	if ms.FirstError != "" && ms.FirstError != ms.LastError {
		errs = "first: " + ms.FirstError + "; " + errs
	}
	return fmt.Sprintf("%d restores failed in a row (%s); set annotation %s to a new value to try again", ms.Failures, errs, AnnotationRetry)
}

// autoReset restarts one member from the full backup after a differential or log restore broke
// its copy (collectJob's broken). Only the move's own RESTORING copy outside any group, only before
// the cutover, at most maxAutoResets times in a row; no other member is touched. false = not done
// (the failure stays counted).
func (r *Reconciler) autoReset(st *state, m string, ms *sqlv1alpha1.MoveMemberStatus, owned bool, tdb *TargetDB) bool {
	mv := st.mv
	if mv.Status.Cutover != nil || mv.Status.Rollback != nil || !owned || !tdb.Exists || tdb.InGroup || tdb.State != stateRESTORING {
		return false
	}
	if ms.AutoResets >= maxAutoResets {
		r.event(mv, corev1.EventTypeWarning, "ChainResetSkipped", fmt.Sprintf("%s: %s; the member was already restarted from the full %d times in a row, so it is not restarted again (set annotation %s)", m, ms.LastError, ms.AutoResets, AnnotationResetChain))
		return false
	}
	why := ms.LastError
	ms.AutoResets++
	ms.State, ms.LastApplied, ms.Failures, ms.Deadlocks, ms.RestartFromFull = MemberReset, nil, 0, 0, true
	ms.FirstError, ms.LastError = "", ""
	ms.Message = "restarting from the full backup: " + why
	r.event(mv, corev1.EventTypeWarning, "MemberChainReset", fmt.Sprintf("%s: %s; the move's own copy cannot continue the chain, so this member restarts from the full backup (%d of %d); other members are not touched", m, why, ms.AutoResets, maxAutoResets))
	return true
}

// reserveFull reads the files of the move's own copy that a restore WITH REPLACE overwrites, then
// checks the disk budget and takes the slot (reserveRestore). The copy is read BEFORE the member
// lock is taken: no SQL round trip while it is held (SQLOP-33).
func (r *Reconciler) reserveFull(ctx context.Context, st *state, m string, t Target, sp *Space, files []FileInfo, moves []FileMove, replace bool) (why string, ok bool, busy string, err error) {
	var existing map[string]int64
	if replace {
		// REPLACE overwrites the move's own copy at the same MOVE paths: only growth needs space.
		// Unreadable: the whole size is counted (conservative).
		if cur, err := r.SQL.CopyFiles(ctx, t, st.mv.Spec.DatabaseName); err == nil {
			existing = map[string]int64{}
			for _, f := range cur {
				existing[strings.ToLower(f.PhysicalName)] += f.Size
			}
		}
	}
	return r.reserveRestore(ctx, st, m, sp, files, moves, existing)
}

// startFull restores the newest full on a member: file list, disk budget, slot, then the statement.
// The member's own clock is recorded before the statement is sent, so a copy created afterwards is
// provably the move's own.
func (r *Reconciler) startFull(ctx context.Context, st *state, m string, ms *sqlv1alpha1.MoveMemberStatus, t Target, tdb *TargetDB, replace bool) error {
	mv := st.mv
	if st.hist == nil || st.hist.Full == nil {
		ms.Message = "no full backup of the database in the source's history yet (within backup.historyDays)"
		st.want(time.Minute)
		return nil
	}
	full := st.hist.Full
	if ms.Failures >= maxMemberFailures {
		// The full path is capped like the chain's restores (startNext): a full or its file list
		// that keeps failing blocks the member until the retry annotation, instead of a RESTORE
		// WITH REPLACE every pass on a member that serves live groups.
		ms.State, ms.Message = MemberBlocked, blockedMessage(ms)
		return nil
	}
	if _, err := NextBackup(st.hist, nil, mv.Status.SourceFamilyGUID, prefixes(mv)); err != nil {
		var cb *ChainBreakError
		if errors.As(err, &cb) && st.histOK {
			mv.Status.ChainBreak = cb.Msg
		}
		ms.Message = err.Error()
		return nil
	}
	if !r.Runner.Reserve(memberKey(mv, m), "@"+st.set.Name+"/"+m, maxJobsPerMember) {
		ms.Message = fmt.Sprintf("waiting: %d restores already run on %s", maxJobsPerMember, m)
		st.want(30 * time.Second)
		return nil
	}
	defer r.Runner.Unreserve(memberKey(mv, m)) // a no-op once the statement started
	disk := IsDisk(mv.Spec.Backup.URLPrefix)
	files, err := r.SQL.FileList(ctx, t, full.Devices, disk)
	if err != nil {
		// Not a failed restore: FILELISTONLY only reads the backup file (a backup store briefly
		// unreachable). Retried every minute without counting toward maxMemberFailures.
		ms.Message = "RESTORE FILELISTONLY failed: " + err.Error()
		st.want(time.Minute)
		return nil
	}
	sp, err := r.SQL.Space(ctx, t)
	if err != nil {
		ms.Message = "free space not readable: " + err.Error()
		st.want(time.Minute)
		return nil
	}
	moves, err := MoveClauses(mv.Spec.DatabaseName, files, sp.DataDir, sp.LogDir)
	if err != nil {
		ms.State, ms.Message = MemberBlocked, err.Error()
		return nil
	}
	why, ok, busy, err := r.reserveFull(ctx, st, m, t, sp, files, moves, replace)
	if err != nil {
		return err
	}
	if why != "" {
		ms.State, ms.Message = MemberBlocked, "InsufficientSpace: "+why
		st.want(5 * time.Minute)
		return nil
	}
	if !ok {
		if ms.State != MemberReset {
			// A reset member stays Reset while it waits: its copy still holds the old chain,
			// which must not be continued.
			ms.State = MemberPending
		}
		ms.Message = busy
		st.want(30 * time.Second)
		return nil
	}
	clock := tdb.NowUTC
	if clock.IsZero() {
		clock = st.now
	}
	if !replace {
		ms.RestoreStartedAt = mt(clock)
	}
	ms.ChainStartedAt = mt(clock)
	ms.LastApplied = nil
	ms.RestoresConfirmed, ms.RestoreDigest, ms.Sending, ms.CopyIdentity = 0, "", ref(full), nil
	ms.RestartFromFull = false // from here the restore history since ChainStartedAt decides
	desc := "full " + strings.Join(full.Devices, ",")
	ms.State, ms.Running, ms.RunningSince, ms.Message = MemberRestoring, desc, mt(st.now), ""
	// On record before the statement is sent.
	if err := r.persist(ctx, st); err != nil {
		return err
	}
	r.start(st, memberKey(mv, m), desc, full.Bytes, t, DeadlockPriority+RestoreFullSQL(mv.Spec.DatabaseName, full.Devices, disk, moves, replace))
	r.event(mv, corev1.EventTypeNormal, "RestoreStarted", fmt.Sprintf("%s: restoring the full backup %s (%s) WITH NORECOVERY", m, strings.Join(full.Devices, ","), gib(full.Bytes)))
	st.want(10 * time.Second)
	return nil
}

// atLSN reports whether every member has applied up to lsn (and nothing runs).
func (r *Reconciler) atLSN(st *state, lsn string) (bool, []string) {
	var behind []string
	for _, m := range st.members {
		ms := memberStatus(st.mv, m)
		if ms.Running != "" || ms.LastApplied == nil || group.CompareLSN(ms.LastApplied.LastLSN, lsn) != 0 {
			at := "nothing"
			if ms.LastApplied != nil {
				at = ms.LastApplied.LastLSN
			}
			behind = append(behind, fmt.Sprintf("%s at %s%s", m, at, map[bool]string{true: " (restoring)", false: ""}[ms.Running != ""]))
		}
	}
	return len(behind) == 0, behind
}

// sourceReason names the condition reason for a failed source read.
func sourceReason(err error) string {
	var ie *IdentityError
	if errors.As(err, &ie) {
		return ReasonSourceIdentity
	}
	return "SourceUnreachable"
}

// moveProgressed: the move has done something that depended on the pinned source.
func moveProgressed(mv *sqlv1alpha1.SQLDatabaseMove) bool {
	if mv.Status.SourceIdentity != nil || mv.Status.SourceFamilyGUID != "" || mv.Status.Cutover != nil || mv.Status.Rollback != nil || mv.Status.CutoverAttempt > 0 {
		return true
	}
	for _, m := range mv.Status.Members {
		if m.RestoreStartedAt != nil {
			return true
		}
	}
	return false
}
