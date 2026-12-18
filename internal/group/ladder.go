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

package group

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

// The re-synchronization ladder, for every replica the primary shows SUSPEND_FROM_PARTNER: after a
// forced promotion the operator made (part of that move) and, only with --allow-automatic-resync,
// in normal operation (D1). After FORCE_FAILOVER every other replica is suspended on the new
// primary (its own row says not; its error log: "The database has already joined the availability
// group"), and is suspended only at the END of its database recovery after SET ROLE (run
// 44246701128). Rungs, each judged from the primary's rows:
//  1. attempts: SET ROLE once; await the end of its recovery and the primary's SUSPEND_FROM_PARTNER
//     (a saved rung and a requeue, never a sleep); RESUME; the primary's row checked after
//     resumeWaits (2, 5, 15, 30 s); back to the gate if not SYNCHRONIZED;
//  2. rejoin, preferred for every size: keep the copy (REMOVE REPLICA; DROP AVAILABILITY GROUP on
//     the replica, the database stays RESTORING; a COPY_ONLY log backup on the primary; RESTORE LOG
//     WITH NORECOVERY on the replica; ADD REPLICA with manual seeding; JOIN; SET HADR AVAILABILITY
//     GROUP: SYNCHRONIZED in 20 s in run 44235077160, no re-seed). Only with --allow-automatic-rejoin
//     and the group's opt-in, and a backup location on the instance set; without one, only the
//     explicit opt-in drops the copy and seeds it again. BACKUP LOG and RESTORE LOG run in tracked
//     background jobs, never in a reconcile (jobs.go).
//
// D2: other suspend reasons (SUSPEND_FROM_USER, SUSPEND_FROM_RESTART: a fence or a person's act;
// redo, apply, ...: a person) are reported only and never lead to a rejoin.
//
// Eligible are only replicas the primary shows CONNECTED and suspended, or a RESOLVING replica
// (the old primary right after OFFLINE; otherwise only when CONNECTED). A replica that is
// disconnected, not observed or seeding is reported, never acted on (review F1). SET ROLE and
// RESUME on a secondary do not change who is primary: they are saved as a rung (locked status
// write) before they are sent, without a new generation. Statements that change membership
// (REMOVE / ADD REPLICA, DROP AVAILABILITY GROUP on the replica, JOIN, SET HADR AVAILABILITY GROUP)
// take a new generation in that same locked write; BACKUP LOG, RESTORE LOG and MODIFY REPLICA
// (seeding mode) are rung-saved only (review F4).
const (
	RungSetRole      = "SetRole"
	RungAwait        = "AwaitSuspension"
	RungResume       = "ResumeVerify"
	RungRoundsDone   = "RoundsDone"
	RungRejoinRemove = "RejoinRemoveReplica"
	RungRejoinDetach = "RejoinDetach"
	RungRejoinBackup = "RejoinBackupLog"
	RungRejoinChain  = "RejoinRestoreSet"
	RungRejoinRest   = "RejoinRestoreLog"
	RungRejoinDrop   = "RejoinDropCopy"
	RungRejoinAdd    = "RejoinAddReplica"
	RungRejoinJoin   = "RejoinJoin"
	RungRejoinAttach = "RejoinAttach"
	RungRejoinCatch  = "RejoinCatchUp"
	RungRejoinSeed   = "RejoinSeeding"
)

// DefaultResumeWaits are the times after each RESUME at which the new primary's row is checked
// (backoff between checks); the RESUME itself is gated on the end of recovery and the primary's
// suspension, never on a fixed wait (run 44246701128: the suspension came 4.5 s after SET ROLE on a
// 150 MB database under load; the 1 s seen on idle 5 MB databases, run 44244193150, does not hold).
var DefaultResumeWaits = []time.Duration{2 * time.Second, 5 * time.Second, 15 * time.Second, 30 * time.Second}

// ResumeWait is the first default wait.
var ResumeWait = DefaultResumeWaits[0]

// DefaultResyncSettle is how long the exit condition must hold before a move is Done: in run
// 44239666531 the old primary was RECOVERING, not suspended on either view, and was suspended by
// the new primary about 22 s after FORCE, with no statement from anyone.
const DefaultResyncSettle = 30 * time.Second

// resumeWaits are the waits of the SET ROLE / wait / RESUME rounds before the rejoin rung.
func (r *Reconciler) resumeWaits() []time.Duration {
	if len(r.ResumeWaits) > 0 {
		return r.ResumeWaits
	}
	return DefaultResumeWaits
}

const maxHistory = 8

// record appends what the primary reports for m after an attempt to the remedy's history.
func (st *state) record(rem *sqlv1alpha1.ReplicaRemedy, primary string, now time.Time, what string) {
	pv := noRow
	if ri, ok := st.followerState(primary, rem.Member); ok {
		pv = ri.view()
	}
	rem.History = append(rem.History, fmt.Sprintf("%s %s; %s reports %s", now.UTC().Format(time.RFC3339), what, primary, pv))
	if n := len(rem.History); n > maxHistory {
		rem.History = rem.History[n-maxHistory:]
	}
}

func (r *Reconciler) resyncSettle() time.Duration {
	if r.ResyncSettle > 0 {
		return r.ResyncSettle
	}
	return DefaultResyncSettle
}

const (
	// rejoinStepTimeout bounds each rejoin statement step; resendEvery spaces the resends.
	rejoinStepTimeout = 2 * time.Minute
	resendEvery       = 10 * time.Second
	catchUpTimeout    = 5 * time.Minute
	// Expected automatic seeding time (opt-in drop-and-seed only): an estimate, not a measurement.
	seedFixedTime = 30 * time.Second
	seedRateMBps  = 50
)

// DefaultReseedMaxSize bounds the opt-in drop-and-seed rejoin.
var DefaultReseedMaxSize = resource.MustParse("10Gi")

func expectedSeedTime(sizeMB int64) time.Duration {
	return seedFixedTime + time.Duration(sizeMB/seedRateMBps)*time.Second
}

func isRejoin(rung string) bool { return strings.HasPrefix(rung, "Rejoin") }

// reasonCopyAheadOrDiverged: the copy may be ahead of or diverged from the primary's chain.
const reasonCopyAheadOrDiverged = "CopyAheadOrDiverged"

// reasonSeedLeaseExpired: a rejoin's seed Lease ran past its maximum hold; the rejoin stopped.
const reasonSeedLeaseExpired = "SeedLeaseExpired"

// reasonRestoreChainGap: the restore set has a gap; nothing is skipped (the group is Blocked).
const reasonRestoreChainGap = "RestoreChainGap"

// maxLeaseHold bounds how long one rejoin holds the seed Lease.
const maxLeaseHold = 30 * time.Minute

// leaseRung: from the tail backup to the attach, a rejoin cannot coexist with a log backup.
func leaseRung(rung string) bool {
	switch rung {
	case RungRejoinBackup, RungRejoinChain, RungRejoinRest, RungRejoinAdd, RungRejoinJoin, RungRejoinAttach:
		return true
	}
	return false
}

// rejoinHoldsLease: whether a rejoin holds the seed Lease now, and those past the maximum hold.
func (st *state) rejoinHoldsLease(now time.Time) (bool, []string) {
	hold := false
	var overdue []string
	for _, rem := range st.g.Status.Resync {
		if rem.LeaseSince == nil || !leaseRung(rem.Rung) {
			continue
		}
		if now.Sub(rem.LeaseSince.Time) > maxLeaseHold {
			overdue = append(overdue, rem.Member)
			continue
		}
		hold = true
	}
	return hold, overdue
}

// inAttempts: the remedy is in its SET ROLE / wait / RESUME attempts.
func inAttempts(rung string) bool {
	return rung == RungSetRole || rung == RungAwait || rung == RungResume
}

type ladderResult struct {
	notes        []string
	progress     bool          // some replica is on a rung the operator acts on
	seeding      bool          // an opt-in re-seed is running (slot and seed Lease kept)
	sent         bool          // a statement was sent in this pass
	next         time.Duration // when the ladder needs the next pass (0 = default)
	disconnected []string      // reported, not acted on
	needReason   string        // a person must act (condition)
	needMembers  []string      // members whose remedy waits for a person
	wouldDo      []string      // what the operator would send if its flag were on (D1)
	reported     []string      // suspended for a reason the operator never acts on (D2)
	flapping     []string      // replicas past the flap limit (item 5)
	needMsg      string
	blocking     bool // ... and the group is Blocked (a restore chain gap: never skipped)
}

func (lr *ladderResult) after(d time.Duration) {
	if d < time.Second {
		d = time.Second
	}
	if lr.next == 0 || d < lr.next {
		lr.next = d
	}
}

// needM records that a person must act for member m (the first one reported wins the condition).
// A remedy waiting for a person holds nothing: its seed Lease is released (review item 2).
func (lr *ladderResult) needM(m, reason, msg string) {
	if lr.needReason == "" {
		lr.needReason, lr.needMsg = reason, msg
	}
	lr.needMembers = append(lr.needMembers, m)
}

// exec sends a statement and notes that the members must be read again.
func (lr *ladderResult) exec(ctx context.Context, r *Reconciler, st *state, member, batch string) error {
	lr.sent = true
	return r.exec(ctx, st, member, batch)
}

func errNote(err error) string {
	if err == nil {
		return ""
	}
	return " (" + err.Error() + ")"
}

// saveRung writes status.resync with the optimistic lock BEFORE the statement it announces; a
// membership statement also takes a new generation in the same write. A conflict sends nothing.
func (r *Reconciler) saveRung(ctx context.Context, st *state, membership bool) error {
	decide(ctx)
	base := st.orig.DeepCopy()
	next := st.orig.DeepCopy()
	next.Status.Resync = cloneRemedies(st.g.Status.Resync)
	if membership {
		next.Status.Generation++
	}
	if err := r.Status().Patch(ctx, next, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})); err != nil {
		return err
	}
	for _, o := range []*sqlv1alpha1.SQLDatabaseGroup{st.orig, st.g} {
		o.Status.Resync = cloneRemedies(next.Status.Resync)
		o.Status.Generation = next.Status.Generation
		o.ResourceVersion = next.ResourceVersion
	}
	return nil
}

func cloneRemedies(in []sqlv1alpha1.ReplicaRemedy) []sqlv1alpha1.ReplicaRemedy {
	if in == nil {
		return nil
	}
	out := make([]sqlv1alpha1.ReplicaRemedy, len(in))
	for i := range in {
		in[i].DeepCopyInto(&out[i])
	}
	return out
}

func (st *state) remedyIndex(m string) int {
	return slices.IndexFunc(st.g.Status.Resync, func(x sqlv1alpha1.ReplicaRemedy) bool { return x.Member == m })
}

// Suspend reasons (sys.dm_hadr_database_replica_states.suspend_reason_desc). D2: only
// SUSPEND_FROM_PARTNER is resumed automatically. SUSPEND_FROM_USER and SUSPEND_FROM_RESTART are never
// resumed by the operator: a suspension on a secondary is the durable fence part 2 uses and reads
// SUSPEND_FROM_RESTART after a restart; resuming it would undo a fence or a person's deliberate act.
// Every other reason (redo, apply, capture, undo, revalidation, XTP, ...) is reported only and never
// leads to an automatic rejoin: a redo failure is a disk or corruption problem for a person.
const (
	suspendFromPartner = "SUSPEND_FROM_PARTNER"
	suspendFromUser    = "SUSPEND_FROM_USER"
	suspendFromRestart = "SUSPEND_FROM_RESTART"
)

// Replica cases as seen from the primary.
const (
	rcSynced = iota
	rcUnobserved
	rcDisconnected
	rcSeeding
	rcSuspended
	rcSuspendedOther // suspended for another reason than SUSPEND_FROM_PARTNER: reported only (D2)
	rcRecovering     // its copy is RECOVERING: not done, not resumable yet; wait for it to settle
	rcOther          // connected, not suspended, not synchronized yet (catching up), or not joined
	rcSeedUnclear    // an open seeding row and the two views disagree or one cannot be read: nothing this pass
)

// replicaCase classifies m from the primary's rows. oldPrimary (during a move) is eligible while
// RESOLVING even if the new primary does not show it connected yet.
func (st *state) replicaCase(primary, m, oldPrimary string, distrustSeeding bool) (int, ReplicaInfo) {
	ri, seen := st.followerState(primary, m)
	if seen && synchronized(ri) {
		return rcSynced, ri
	}
	if st.snaps[m] == nil {
		return rcUnobserved, ri
	}
	role := st.localRoles()[m]
	switch cls, _ := st.seedClassOf(primary, m); cls {
	case seedYes:
		return rcSeeding, ri
	case seedUnclear:
		// Backstop only: after the operator's own promotion, a member the definition could not
		// classify that the primary shows CONNECTED with SUSPEND_FROM_PARTNER (or the move's
		// RESOLVING old primary) is not left alone beyond distrustSeedingAfter; the ladder
		// records it. A member whose database is joined is never "seeding" (seedClassOf) and
		// goes to the gated SET ROLE / RESUME path at once.
		partner := ri.Suspended && ri.SuspendReason == suspendFromPartner && ri.Connected == connCONNECTED
		if !distrustSeeding || (!partner && (role != roleRESOLVING || m != oldPrimary)) {
			return rcSeedUnclear, ri
		}
	}
	if own := st.snaps[m].Groups[st.ag]; own != nil {
		if l := own.Local(); l.DBState == stateRECOVERING {
			return rcRecovering, ri
		}
	}
	if d, ok := st.snaps[m].Databases[st.g.Spec.DatabaseName]; ok && d.State == stateRECOVERING {
		return rcRecovering, ri
	}
	if role == roleRESOLVING && m == oldPrimary {
		return rcSuspended, ri // the move's own old primary: SET ROLE belongs to the move
	}
	if !seen || ri.Connected != connCONNECTED {
		if role == "" {
			return rcOther, ri // not joined: the join path handles it
		}
		return rcDisconnected, ri
	}
	if ri.Suspended {
		if ri.SuspendReason == suspendFromPartner {
			return rcSuspended, ri
		}
		return rcSuspendedOther, ri
	}
	return rcOther, ri
}

// seedNote records why an open seeding row did not stop the ladder for m ("" when there is none).
func (st *state) seedNote(primary, m string, rc int, ri ReplicaInfo) string {
	cls, why := st.seedClassOf(primary, m)
	switch {
	case cls == seedUnclear && rc != rcSeedUnclear:
		return fmt.Sprintf("%s: backstop after the operator's own promotion (%s): treated as not being seeded: %s shows it %s; %s",
			m, distrustSeedingAfter, primary, ri.view(), why)
	case cls == seedNo && why != "" && rc != rcSynced:
		return m + ": not being seeded (its database is joined): " + why
	}
	return ""
}

// ladder advances each replica by at most one rung per pass, oldPrimary first (during a move);
// status.resync is saved before every statement. auto=false (a flag off) sends nothing: it reports
// what it would send.
func (r *Reconciler) ladder(ctx context.Context, st *state, primary, oldPrimary string, auto, distrustSeeding bool) (*ladderResult, error) {
	lr := &ladderResult{}
	order := []string{}
	if oldPrimary != "" && oldPrimary != primary && contains(st.members, oldPrimary) {
		order = append(order, oldPrimary)
	}
	for _, m := range st.members {
		if m != primary && m != oldPrimary {
			order = append(order, m)
		}
	}
	now := metav1.NewTime(r.now())
	changed := false
	for _, m := range order {
		idx := st.remedyIndex(m)
		if idx >= 0 && st.pauseClock(idx, now) {
			changed = true // item 4: time a member cannot be read does not count against it
		}
		if idx >= 0 && isRejoin(st.g.Status.Resync[idx].Rung) {
			if err := r.rejoinPass(ctx, st, primary, idx, lr); err != nil {
				return nil, err
			}
			continue
		}
		rc, ri := st.replicaCase(primary, m, oldPrimary, distrustSeeding)
		if note := st.seedNote(primary, m, rc, ri); note != "" {
			lr.notes = append(lr.notes, note)
		}
		switch rc {
		case rcSynced:
			if idx >= 0 {
				st.record(&st.g.Status.Resync[idx], primary, r.now(), "SYNCHRONIZED")
				lr.notes = append(lr.notes, m+": SYNCHRONIZED after "+st.g.Status.Resync[idx].Rung)
				st.g.Status.Resync = slices.Delete(st.g.Status.Resync, idx, idx+1)
				changed = true
			}
			continue
		case rcUnobserved, rcDisconnected:
			lr.disconnected = append(lr.disconnected, fmt.Sprintf("%s (%s as seen from %s)", m, nz(ri.Connected, "not seen"), primary))
			continue
		case rcSeeding:
			lr.notes = append(lr.notes, m+": being seeded; nothing is sent to it")
			continue
		case rcSeedUnclear:
			_, why := st.seedClassOf(primary, m)
			lr.notes = append(lr.notes, m+": not actionable in this pass (seeding unclear): "+why)
			continue
		case rcSuspendedOther:
			what := "a person checks it (redo, apply or another failure: disk or corruption); the operator never resumes or rejoins it"
			if ri.SuspendReason == suspendFromUser || ri.SuspendReason == suspendFromRestart {
				what = "a deliberate suspension or a fence (or one carried over a restart): the operator never resumes it"
			}
			lr.reported = append(lr.reported, fmt.Sprintf("%s: suspended on %s with reason %s: %s", m, primary, nz(ri.SuspendReason, "unknown"), what))
			continue
		case rcRecovering, rcOther:
			if idx < 0 || !inAttempts(st.g.Status.Resync[idx].Rung) {
				if rc == rcRecovering {
					lr.notes = append(lr.notes, m+": RECOVERING; waits until it settles")
					lr.after(2 * time.Second)
				}
				continue // nothing started for it: catching up, recovering, or not joined
			}
			// an attempt is running: its gate decides (rounds)
		}
		if !auto {
			lr.wouldDo = append(lr.wouldDo, fmt.Sprintf("%s: %s shows it %s (reason %s); would send SET (ROLE = SECONDARY) on %s, then, once its recovery ended and %s shows it %s, ALTER DATABASE %s SET HADR RESUME",
				m, primary, ri.view(), nz(ri.SuspendReason, "-"), m, primary, suspendFromPartner, quoteName(st.g.Spec.DatabaseName)))
			continue
		}
		if why := r.flapStopped(st, m, idx); why != "" {
			lr.flapping = append(lr.flapping, why)
			continue
		}
		// Every eligible replica starts in the same pass as the promotion (old primary first), so
		// their waits run in parallel. This is resynchronization only: SET ROLE on a secondary
		// whose primary is alive changes nothing (run 44243390929), so it does not detach a
		// replica from an old primary or stop the old primary from acknowledging anything.
		if err := r.rounds(ctx, st, primary, m, lr); err != nil {
			return nil, err
		}
	}
	for _, m := range lr.needMembers {
		// a remedy waiting for a person holds nothing (review item 2)
		if i := st.remedyIndex(m); i >= 0 && st.g.Status.Resync[i].LeaseSince != nil {
			st.g.Status.Resync[i].LeaseSince = nil
			changed = true
		}
	}
	if changed {
		if err := r.saveRung(ctx, st, false); err != nil {
			return nil, err
		}
	}
	return lr, nil
}

// accept4326ByPosition decides whether msg 4326 ("too early") on a file ending at last can be
// accepted from positions alone, without the member's restore history. The copy stands at pos.
// Only for a member whose primary history is KNOWN (the group was created or adopted by this
// version) and that either never was primary (last <= pos: the file holds nothing the copy lacks)
// or is at or below its OWN recorded fork (last <= fork and last <= pos). In every other case (history
// unknown, a former primary with its fork unknown, a file beyond its fork: the same LSN range on
// another fork) only the member's restore history counts.
func accept4326ByPosition(pos, last string, known, wasPrimary bool, fork string) (bool, string) {
	if !known || pos == "" || last == "" || CompareLSN(last, pos) > 0 {
		return false, ""
	}
	if !wasPrimary {
		return true, fmt.Sprintf("nothing to apply: it ends at LSN %s, the copy is at LSN %s, and the member was never primary", last, pos)
	}
	if fork == "" || CompareLSN(last, fork) > 0 {
		return false, ""
	}
	return true, fmt.Sprintf("nothing to apply: it ends at LSN %s, at or below this former primary's own fork LSN %s, and the copy is at LSN %s", last, fork, pos)
}

// restorePosition is where the copy stands before file k of its restore set: the last LSN of file
// k-1, or the copy's own last_hardened_lsn read before it was detached.
func restorePosition(rem *sqlv1alpha1.ReplicaRemedy, k int) string {
	if k > 0 && k-1 < len(rem.RestoreRanges) {
		return rangeLast(rem.RestoreRanges[k-1])
	}
	return rem.FromLSN
}

// rangeLast is the last LSN of a "first-last" range ("" when unknown).
func rangeLast(rng string) string {
	if i := strings.LastIndex(rng, "-"); i >= 0 {
		return rng[i+1:]
	}
	return ""
}

// rejoinPass handles one rejoin in flight: the wall-clock Lease limit (review r3 item 3), the flag
// switched off (item 4), a person's resume, then the next step.
func (r *Reconciler) rejoinPass(ctx context.Context, st *state, primary string, idx int, lr *ladderResult) error {
	if stopped, err := r.leaseExpired(ctx, st, idx, lr); err != nil || stopped {
		return err
	}
	if !r.rejoinAllowed(st.g) {
		st.rejoinWhileOff(primary, idx, lr)
		return nil
	}
	if resumed, err := r.resumeRejoin(ctx, st, idx, lr); err != nil || resumed {
		return err
	}
	return r.rejoinStep(ctx, st, primary, idx, lr)
}

// leaseExpired stops a rejoin whose seed Lease was taken more than maxLeaseHold ago (wall-clock,
// not moved by the attempt-clock pause): the Lease is released, a log backup may run from now on,
// and nothing continues silently: the rejoin is Stopped (SeedLeaseExpired) until a person checks
// and resumes it.
func (r *Reconciler) leaseExpired(ctx context.Context, st *state, idx int, lr *ladderResult) (bool, error) {
	rem := &st.g.Status.Resync[idx]
	if rem.LeaseSince == nil || rem.Stopped != "" || r.now().Sub(rem.LeaseSince.Time) <= maxLeaseHold {
		return false, nil
	}
	m := rem.Member
	st.stopRejoin(rem, reasonSeedLeaseExpired, r.now(), fmt.Sprintf("lease %s, restored %d of %d, tail %s", timeText(rem.LeaseSince), rem.Restored, len(rem.RestoreFiles), nz(rem.BackupFile, "-")),
		fmt.Sprintf("rejoin of %s: the seed Lease taken at %s for its log restore ran past the maximum hold of %s and was released; a log backup of %s may run from now on. "+
			"The rejoin is stopped at %s (%d of %d log backups restored). Before resuming, a person checks msdb on every member for log backups taken after the operator's tail %s "+
			"and that %s's copy is still RESTORING",
			m, timeText(rem.LeaseSince), maxLeaseHold, st.g.Spec.DatabaseName, rem.Rung, rem.Restored, len(rem.RestoreFiles), nz(rem.BackupFile, "(not taken)"), m))
	rem.LeaseSince = nil
	if err := r.saveRung(ctx, st, false); err != nil {
		return true, err
	}
	msg := st.g.Status.Resync[idx].StoppedMessage
	r.event(st.g, corev1.EventTypeWarning, reasonSeedLeaseExpired, msg)
	lr.needM(m, reasonSeedLeaseExpired, msg)
	lr.blocking = true
	return true, nil
}

// stopRejoin stops a rejoin for a person and publishes the id that resumes it: a hash of the
// member, the reason, the rung, the positions shown and the time. The message says what a person is
// expected to have done before resuming, and what resuming does.
func (st *state) stopRejoin(rem *sqlv1alpha1.ReplicaRemedy, reason string, now time.Time, positions, msg string) {
	sum := sha256.Sum256(fmt.Appendf(nil, "%s|%s|%s|%s|%s", rem.Member, reason, rem.Rung, positions, now.UTC().Format(time.RFC3339Nano)))
	rem.Stopped, rem.StopID = reason, hex.EncodeToString(sum[:8])
	rem.StoppedMessage = fmt.Sprintf("%s. %s To resume: annotate this group %s=%s (only this id; any other value is refused).", msg, resumeMeaning(reason), AnnotationResumeRejoin, rem.StopID)
}

// resumeMeaning says what a person is expected to have done before resuming, and what resuming
// does: it never skips a check.
func resumeMeaning(reason string) string {
	switch reason {
	case reasonSeedLeaseExpired:
		return "Resuming takes a new COPY_ONLY tail backup and rebuilds the restore set from msdb on every member (files already restored are confirmed from the member's restore history)."
	case reasonCopyAheadOrDiverged:
		return "Expected before resuming: a person has compared the copy with the primary's chain and either restored this file by hand (so the member's restore history shows it) or replaced the copy; resuming re-runs RESTORE of the same file with the same check, and stops again if the cause is still there."
	case reasonRestoreChainGap:
		return "Expected before resuming: a person has restored the missing log backups between the copy's position and this file on the member WITH NORECOVERY; resuming re-runs RESTORE of the same file with the same check, and stops again if the gap is still there."
	}
	return "Resuming re-runs the step that stopped with the same check."
}

// checkResumeAnnotation refuses (and removes) a resume-rejoin annotation that does not quote the
// published id of a rejoin stopped now: set in advance, left over, or wrong, it is never honoured
// later.
func (r *Reconciler) checkResumeAnnotation(ctx context.Context, st *state) error {
	g := st.g
	v, ok := g.Annotations[AnnotationResumeRejoin]
	if !ok {
		return nil
	}
	for _, rem := range g.Status.Resync {
		if rem.Stopped != "" && rem.StopID != "" && rem.StopID == v {
			return nil // pending: honoured by resumeRejoin (with the rejoin flag on)
		}
	}
	msg := fmt.Sprintf("annotation %s=%q refused and removed at %s: it does not quote the id of a rejoin stopped now; it is never honoured later", AnnotationResumeRejoin, v, r.now().UTC().Format(time.RFC3339))
	setCond(g, CondResumeRefused, metav1.ConditionTrue, "Refused", msg)
	r.event(g, corev1.EventTypeWarning, "ResumeRefused", msg)
	return r.dropAnnotations(ctx, st, AnnotationResumeRejoin)
}

// resumeRejoin honours resume-rejoin=<the stop's published id>. Per reason: SeedLeaseExpired takes
// a new tail and rebuilds the restore set from msdb; CopyAheadOrDiverged and RestoreChainGap re-run
// the RESTORE of the same file with the same check (proceeding only if the cause is gone). Never a
// skipped check. The annotation is removed.
func (r *Reconciler) resumeRejoin(ctx context.Context, st *state, idx int, lr *ladderResult) (bool, error) {
	rem := &st.g.Status.Resync[idx]
	if rem.Stopped == "" || rem.StopID == "" || st.g.Annotations[AnnotationResumeRejoin] != rem.StopID {
		return false, nil
	}
	m, was, id := rem.Member, rem.Stopped, rem.StopID
	now := metav1.NewTime(r.now())
	rem.Stopped, rem.StoppedMessage, rem.StopID = "", "", ""
	rem.JobID, rem.JobKind, rem.JobStartedAt = "", "", nil
	switch was {
	case reasonSeedLeaseExpired:
		rem.Rung, rem.Attempts, rem.RungStartedAt = RungRejoinBackup, 0, &now
		rem.BackupFile = rejoinBackupTarget(st, m, r.now()) // a new tail: the set covers up to now
		rem.RestoreFiles, rem.RestoreBytes, rem.RestoreRanges, rem.Restored = nil, nil, nil, 0
		rem.LeaseSince = nil // taken again when the tail starts
	default:
		rem.Attempts, rem.RungStartedAt = 0, &now // the same RESTORE, the same check
		rem.LeaseSince = &now
	}
	if err := r.saveRung(ctx, st, false); err != nil {
		return true, err
	}
	r.event(st.g, corev1.EventTypeNormal, "RejoinResumed", fmt.Sprintf("rejoin of %s resumed by %s=%s (was stopped: %s) at %s", m, AnnotationResumeRejoin, id, was, rem.Rung))
	lr.progress = true
	return true, r.dropAnnotations(ctx, st, AnnotationResumeRejoin)
}

// rejoinWhileOff reports a rejoin in flight while --allow-automatic-rejoin (or the group's opt-in)
// is off, with its real state (review r3 item 4): its rung, whether the replica was already
// removed (one synchronous copy fewer: with REQUIRED 1 commits are refused if the other secondary
// fails), and a stopped reason raised as a condition. Nothing is sent.
func (st *state) rejoinWhileOff(primary string, idx int, lr *ladderResult) {
	rem := st.g.Status.Resync[idx]
	m := rem.Member
	_, seen := st.followerState(primary, m)
	removed := rem.Rung != RungRejoinRemove || !seen
	text := fmt.Sprintf("%s: a rejoin is in flight at %s and automatic rejoin is now off; nothing is sent", m, rem.Rung)
	if removed {
		text += fmt.Sprintf("; REMOVE REPLICA is done: %s is not a replica of the group now, the group has one synchronous copy fewer, and with REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT = 1 "+
			"%s refuses commits if its other secondary fails; a person finishes the rejoin (%s) or turns the flag back on", m, primary, rejoinManualText(st, primary, m))
	}
	lr.wouldDo = append(lr.wouldDo, text)
	if rem.Stopped != "" {
		lr.needM(m, rem.Stopped, rem.StoppedMessage)
		lr.blocking = true
	} else if removed {
		lr.needM(m, "RejoinInFlightFlagOff", text)
	}
}

// pauseClock stops the clock of remedy idx while its member cannot be read and moves the rung's
// start forward by the paused time when it can be read again. true when something changed.
func (st *state) pauseClock(idx int, now metav1.Time) bool {
	rem := &st.g.Status.Resync[idx]
	unreadable := st.snaps[rem.Member] == nil
	switch {
	case unreadable && rem.PausedSince == nil:
		rem.PausedSince = &now
		return true
	case !unreadable && rem.PausedSince != nil:
		if rem.RungStartedAt != nil {
			shifted := metav1.NewTime(rem.RungStartedAt.Add(now.Sub(rem.PausedSince.Time)))
			rem.RungStartedAt = &shifted
		}
		rem.PausedSince = nil
		return true
	}
	return false
}

// flapStopped is why automatic action for m is stopped by the flap limit ("" = it is not): a new
// remedy (idx < 0) after more than flapLimit cycles within flapWindow. A move's own
// resynchronization (planned or automatic failover) is not a flap: the primary moved, the replica
// did not fail (real-SQL run 47420360340); the move's timeouts bound it.
func (r *Reconciler) flapStopped(st *state, m string, idx int) string {
	if idx >= 0 || isMove(st.g.Status.Transition) {
		return ""
	}
	if n := st.recentCycles(m, r.now(), r.flapWindow()); n >= r.flapLimit() {
		return fmt.Sprintf("%s: %d remedy cycles within %s (limit %d); automatic action for it stopped", m, n, r.flapWindow(), r.flapLimit())
	}
	return ""
}

func (r *Reconciler) flapLimit() int {
	if r.FlapLimit > 0 {
		return r.FlapLimit
	}
	return 3
}

func (r *Reconciler) flapWindow() time.Duration {
	if r.FlapWindow > 0 {
		return r.FlapWindow
	}
	return time.Hour
}

// recentCycles counts member m's remedy cycles that started within window.
func (st *state) recentCycles(m string, now time.Time, window time.Duration) int {
	n := 0
	for _, c := range st.g.Status.ResyncCycles {
		if c.Member != m {
			continue
		}
		for _, t := range c.Starts {
			if now.Sub(t.Time) <= window {
				n++
			}
		}
	}
	return n
}

// startCycle records the start of a remedy cycle for m (kept after the remedy is cleared; entries
// older than the window are dropped).
func (st *state) startCycle(m string, now time.Time, window time.Duration) {
	i := slices.IndexFunc(st.g.Status.ResyncCycles, func(c sqlv1alpha1.ReplicaCycles) bool { return c.Member == m })
	if i < 0 {
		st.g.Status.ResyncCycles = append(st.g.Status.ResyncCycles, sqlv1alpha1.ReplicaCycles{Member: m})
		i = len(st.g.Status.ResyncCycles) - 1
	}
	c := &st.g.Status.ResyncCycles[i]
	kept := c.Starts[:0]
	for _, t := range c.Starts {
		if now.Sub(t.Time) <= window {
			kept = append(kept, t)
		}
	}
	c.Starts = append(kept, metav1.NewTime(now))
}

// rejoinAllowed: --allow-automatic-rejoin and the group's own opt-in (D1).
func (r *Reconciler) rejoinAllowed(g *sqlv1alpha1.SQLDatabaseGroup) bool {
	return r.AllowAutomaticRejoin && automaticRejoin(g)
}

func nz(s, d string) string {
	if s == "" {
		return d
	}
	return s
}

// rounds runs the attempts of one replica, then the rejoin gate. Run 44246701128 (150 MB under
// write load at controller speed): the old primary is suspended at the END of its database recovery
// after SET ROLE (4.5 s after it there), and a RESUME sent before that moment is lost; the time
// grows with the recovery work. So a RESUME is gated, never timed: after SET ROLE it is sent only
// when the member's own database is no longer RECOVERING (its own row is trusted for that one fact)
// AND the new primary's row shows it suspended, or NOT SYNCHRONIZING while connected; if the
// primary shows it SYNCHRONIZED nothing is sent. A RESUME is never "done": after it the primary's
// row is checked after resumeWaits[attempt] (2, 5, 15, 30 s), and if it is not SYNCHRONIZED the
// gate is awaited again (a suspension can arrive after a RESUME that came too early). Each RESUME is
// recorded with the member's state and the primary's row at that moment. SET ROLE on a secondary
// whose primary is alive changes nothing (run 44243390929): it is never counted as a fence.
func (r *Reconciler) rounds(ctx context.Context, st *state, primary, m string, lr *ladderResult) error {
	now := metav1.NewTime(r.now())
	db := st.g.Spec.DatabaseName
	idx := st.remedyIndex(m)
	if idx < 0 {
		st.g.Status.Resync = append(st.g.Status.Resync, sqlv1alpha1.ReplicaRemedy{Member: m, Rung: RungSetRole})
		idx = len(st.g.Status.Resync) - 1
		if !isMove(st.g.Status.Transition) {
			st.startCycle(m, r.now(), r.flapWindow()) // a move's resynchronization is not counted
		}
	}
	rem := &st.g.Status.Resync[idx]
	lr.progress = true
	waits := r.resumeWaits()
	failAttempt := func(why string) error {
		st.record(rem, primary, r.now(), fmt.Sprintf("attempt %d: %s", rem.Attempts+1, why))
		if rem.Attempts+1 < int32(len(waits)) {
			rem.Attempts++
			rem.Rung, rem.RungStartedAt = RungAwait, &now
			return r.saveRung(ctx, st, false)
		}
		rem.Rung, rem.RungStartedAt = RungRoundsDone, &now
		if err := r.saveRung(ctx, st, false); err != nil {
			return err
		}
		return r.startRejoin(ctx, st, primary, st.remedyIndex(m), lr)
	}
	switch rem.Rung {
	case RungSetRole:
		if why := st.failoverForkHold(m); why != "" {
			// automatic failover: never SET ROLE a member holding log beyond the fork (failover.go)
			lr.notes = append(lr.notes, "SET ROLE not sent to "+why+": a person decides")
			lr.after(5 * time.Second)
			return nil
		}
		rem.RungStartedAt = &now
		rem.Rung = RungAwait
		if err := r.saveRung(ctx, st, false); err != nil {
			return err
		}
		rem = &st.g.Status.Resync[st.remedyIndex(m)]
		err := lr.exec(ctx, r, st, m, SetRoleSecondarySQL(st.ag))
		if err != nil {
			// refused (41104 for some seconds after OFFLINE): SET ROLE again next pass
			rem.Rung, rem.RungStartedAt = RungSetRole, nil
		}
		lr.notes = append(lr.notes, m+": SET ROLE"+errNote(err)+"; RESUME once its recovery ended and the primary shows it suspended")
		lr.after(time.Second)
	case RungAwait:
		ri, _ := st.followerState(primary, m)
		own := ReplicaInfo{}
		if s := st.snaps[m]; s != nil && s.Groups[st.ag] != nil {
			own = s.Groups[st.ag].Local()
		}
		ownDB := ""
		if s := st.snaps[m]; s != nil {
			ownDB = s.Databases[db].State
		}
		recovering := own.DBState == stateRECOVERING || ownDB == stateRECOVERING
		// D2: RESUME only for SUSPEND_FROM_PARTNER on a replica the single recorded primary shows
		// connected (never SUSPEND_FROM_USER / SUSPEND_FROM_RESTART or another reason)
		gate := !recovering && ri.Suspended && ri.SuspendReason == suspendFromPartner && ri.Connected == connCONNECTED
		if !gate {
			if r.now().Sub(rem.RungStartedAt.Time) > awaitBound {
				return failAttempt(fmt.Sprintf("no end of recovery and no suspension on %s within %s (own %s, db %s)", primary, awaitBound, own.view(), nz(ownDB, "-")))
			}
			lr.notes = append(lr.notes, fmt.Sprintf("%s: waits for the end of its recovery and the primary's suspension (own db %s; on %s %s)", m, nz(ownDB, own.DBState), primary, ri.view()))
			lr.after(time.Second)
			return nil
		}
		rem.Rung, rem.RungStartedAt = RungResume, &now
		st.record(rem, primary, r.now(), fmt.Sprintf("attempt %d: RESUME sent (own %s, db %s)", rem.Attempts+1, own.view(), nz(ownDB, "-")))
		if err := r.saveRung(ctx, st, false); err != nil {
			return err
		}
		lr.notes = append(lr.notes, m+": RESUME (recovery ended, suspended on the primary)"+errNote(lr.exec(ctx, r, st, m, ResumeSQL(db))))
		lr.after(waits[rem.Attempts])
	case RungResume:
		if age := r.now().Sub(rem.RungStartedAt.Time); age < waits[rem.Attempts] {
			lr.after(waits[rem.Attempts] - age)
			return nil
		}
		// not SYNCHRONIZED (that is handled before this): await the gate again, longer next time
		return failAttempt(fmt.Sprintf("not SYNCHRONIZED %s after RESUME", waits[rem.Attempts]))
	case RungRoundsDone:
		return r.startRejoin(ctx, st, primary, idx, lr)
	}
	return nil
}

// distrustSeedingAfter is a recorded BACKSTOP only: after the operator's own promotion, a member
// whose seeding the definition could not classify (seedUnclear: the views disagree or one cannot be
// read) and that the new primary shows CONNECTED with SUSPEND_FROM_PARTNER (or the move's RESOLVING
// old primary) is left alone for at most this long, then takes the gated SET ROLE / RESUME path.
// A member whose database is joined never waits for it (run 44284994153: two minutes with nothing
// sent, then WritesRefused).
const distrustSeedingAfter = 10 * time.Second

// awaitBound bounds one wait for the end of recovery and the primary's suspension.
const awaitBound = 2 * time.Minute

// backupLocation is where the operator's COPY_ONLY log backups go: the instance set's backup URL
// (production, with the credential every member already holds) or its rejoinBackupDisk (CI).
func backupLocation(set *sqlv1alpha1.SQLInstanceSet) (kind, base string, ok bool) {
	if bc := set.Spec.BackupCredential; bc != nil && bc.URL != "" {
		return "URL", strings.TrimRight(bc.URL, "/"), true
	}
	if set.Spec.RejoinBackupDisk != "" {
		return "DISK", strings.TrimRight(set.Spec.RejoinBackupDisk, "/"), true
	}
	return "", "", false
}

// rejoinBackupTarget names a unique, operator-owned log backup file for member m.
func rejoinBackupTarget(st *state, m string, now time.Time) string {
	kind, base, _ := backupLocation(st.set)
	name := fmt.Sprintf("sqlop-rejoin-%s-%s-%s-g%d-%d.trn", st.g.Namespace, st.g.Name, m, st.g.Status.Generation+1, now.Unix())
	path := base + "/" + name
	if kind == "URL" {
		path = base + "/sqlop-rejoin/" + name
	}
	return kind + " = " + quoteString(path)
}

func automaticRejoin(g *sqlv1alpha1.SQLDatabaseGroup) bool {
	return g.Spec.Resync.AutomaticRejoin != nil && *g.Spec.Resync.AutomaticRejoin
}

func reseedMaxBytes(g *sqlv1alpha1.SQLDatabaseGroup) int64 {
	if q := g.Spec.Resync.ReseedMaxSize; q != nil {
		return q.Value()
	}
	return DefaultReseedMaxSize.Value()
}

// rejoinManualText is what a person runs to rejoin member m keeping its copy.
func rejoinManualText(st *state, primary, m string) string {
	ctxSQL := strings.ReplaceAll(externalCluster, "\n", " ")
	return fmt.Sprintf("to rejoin %[1]s keeping its copy: on %[2]s %[3]sALTER AVAILABILITY GROUP %[4]s REMOVE REPLICA ON N'%[5]s'; "+
		"on %[1]s DROP AVAILABILITY GROUP %[4]s (the database stays, RESTORING); on %[2]s BACKUP LOG %[6]s TO <location> WITH COPY_ONLY; "+
		"on %[1]s RESTORE LOG %[6]s FROM <location> WITH NORECOVERY; on %[2]s %[3]sALTER AVAILABILITY GROUP %[4]s ADD REPLICA ON N'%[5]s' "+
		"WITH (ENDPOINT_URL = N'%[7]s', AVAILABILITY_MODE = SYNCHRONOUS_COMMIT, FAILOVER_MODE = EXTERNAL, SEEDING_MODE = MANUAL); "+
		"on %[1]s %[3]sALTER AVAILABILITY GROUP %[4]s JOIN WITH (CLUSTER_TYPE = EXTERNAL); ALTER DATABASE %[6]s SET HADR AVAILABILITY GROUP = %[4]s; "+
		"then wait until %[2]s shows it SYNCHRONIZED. If RESTORE LOG reports a gap (a regular log backup ran after the replica stopped), "+
		"restore the tenant's log backups since then first",
		m, primary, ctxSQL, quoteName(st.ag), instanceset.PodName(st.set, m), quoteName(st.g.Spec.DatabaseName), instanceset.EndpointURL(st.set, m))
}

// startRejoin checks the rejoin guards and, when they hold, saves the first rung with a new
// generation and sends REMOVE REPLICA on the primary. Guards: allowed (spec), a method (backup
// location, or the opt-in drop-and-seed within its size bound and automatic seeding), one replica
// at a time, the primary PRIMARY and accepting writes on a fresh read, and the replica observed
// SECONDARY or RESOLVING and not synchronized on the primary (so never the last synchronized one).
func (r *Reconciler) startRejoin(ctx context.Context, st *state, primary string, idx int, lr *ladderResult) error {
	g := st.g
	m := g.Status.Resync[idx].Member
	stuck := fmt.Sprintf("%s stays suspended on %s after %d rounds of SET ROLE, wait, RESUME", m, primary, len(r.resumeWaits()))
	manual := rejoinManualText(st, primary, m)
	_, _, hasLoc := backupLocation(st.set)
	var sizeMB int64
	if s := st.snaps[primary]; s != nil {
		sizeMB = s.Databases[g.Spec.DatabaseName].SizeMB
	}
	switch {
	case !r.rejoinAllowed(g):
		lr.needM(m, "ResyncNeedsRejoin", fmt.Sprintf("%s; automatic rejoin is off (needs --allow-automatic-rejoin=%v and spec.resync.automaticRejoin=%v); it would send: %s", stuck, r.AllowAutomaticRejoin, automaticRejoin(g), manual))
		return nil
	case !hasLoc && !g.Spec.Resync.ReseedWithoutBackup:
		lr.needM(m, "ResyncNeedsRejoin", fmt.Sprintf("%s; the instance set has no backup location (spec.backupCredential or spec.rejoinBackupDisk) for the copy-preserving rejoin, "+
			"and dropping the copy is not allowed (spec.resync.reseedWithoutBackup=false); %s", stuck, manual))
		return nil
	case !hasLoc && seedingMode(g) != sqlv1alpha1.SeedingAutomatic:
		lr.needM(m, "ResyncNeedsRejoin", fmt.Sprintf("%s; no backup location and manual seeding: the operator does not re-seed; %s", stuck, manual))
		return nil
	case !hasLoc && (sizeMB <= 0 || sizeMB*1024*1024 > reseedMaxBytes(g)):
		lr.needM(m, "ResyncNeedsRejoin", fmt.Sprintf("%s; no backup location, and the database is %d MB, outside spec.resync.reseedMaxSize (%s) for dropping and re-seeding the copy (expected seeding about %s); %s",
			stuck, sizeMB, resource.NewQuantity(reseedMaxBytes(g), resource.BinarySI).String(), expectedSeedTime(sizeMB).Round(time.Second), manual))
		return nil
	}
	for _, o := range g.Status.Resync {
		if o.Member != m && isRejoin(o.Rung) {
			lr.notes = append(lr.notes, fmt.Sprintf("%s: rejoin waits, %s is being rejoined (one replica at a time)", m, o.Member))
			return nil
		}
	}
	r.refresh(ctx, st) // the primary's writability and the replica's role, read now
	if !st.acceptsWrites(primary) {
		lr.needM(m, "ResyncNeedsRejoin", fmt.Sprintf("%s; %s does not accept writes now (no synchronized secondary for REQUIRED), and a replica is rejoined only from a writable primary; %s", stuck, primary, manual))
		return nil
	}
	if rc, _ := st.replicaCase(primary, m, "", false); rc == rcSynced || !st.detachable(m) {
		lr.notes = append(lr.notes, m+": rejoin not started (synchronized again, not observed, or not SECONDARY / RESOLVING)")
		return nil
	}
	if !hasLoc {
		if wait, why, err := r.seedingSlot(ctx, st, m); err != nil {
			return err
		} else if wait {
			lr.notes = append(lr.notes, m+": re-seed waits: "+why)
			return nil
		}
	}
	now := metav1.NewTime(r.now())
	rem := &g.Status.Resync[idx]
	rem.Rung, rem.Attempts, rem.RungStartedAt, rem.BackupFile = RungRejoinRemove, 0, &now, ""
	if hasLoc {
		rem.BackupFile = rejoinBackupTarget(st, m, r.now())
		// the replica's own row is the source of ITS position (read before REMOVE REPLICA)
		if s := st.snaps[m]; s != nil && s.Groups[st.ag] != nil {
			rem.FromLSN = s.Groups[st.ag].LocalHardenedLSN()
		}
		if rem.FromLSN == "" {
			rem.Rung, rem.RungStartedAt, rem.BackupFile = RungRoundsDone, &now, ""
			lr.needM(m, "ResyncNeedsRejoin", fmt.Sprintf("%s; its own last_hardened_lsn cannot be read, so the log restore set cannot be built; nothing is removed; %s", stuck, manual))
			return nil
		}
	}
	if err := r.saveRung(ctx, st, true); err != nil {
		return err
	}
	how := "keeping its copy (COPY_ONLY log backup + RESTORE LOG)"
	if !hasLoc {
		how = fmt.Sprintf("dropping its copy and seeding it again (opt-in; %d MB, expected about %s)", sizeMB, expectedSeedTime(sizeMB).Round(time.Second))
	}
	msg := fmt.Sprintf("%s; rejoining it %s", stuck, how)
	r.event(g, corev1.EventTypeWarning, "ReplicaRejoin", msg)
	lr.progress = true
	lr.notes = append(lr.notes, m+": "+msg+"; REMOVE REPLICA"+errNote(lr.exec(ctx, r, st, primary, RemoveReplicaSQL(st.ag, instanceset.PodName(st.set, m)))))
	return nil
}

// detachable: m is observed and reports SECONDARY or RESOLVING for this group, or has no replica
// row for it at all (the removed state); never merely "not PRIMARY" (review, guard b).
func (st *state) detachable(m string) bool {
	s := st.snaps[m]
	if s == nil {
		return false
	}
	gi := s.Groups[st.ag]
	return gi == nil || gi.LocalRole == roleSECONDARY || gi.LocalRole == roleRESOLVING
}

// rejoinStopped: a rejoin stopped for a person sends nothing; it is cleared once the replica is
// SYNCHRONIZED again.
func (r *Reconciler) rejoinStopped(ctx context.Context, st *state, primary string, idx int, lr *ladderResult) error {
	stopped := &st.g.Status.Resync[idx]
	if ri, ok := st.followerState(primary, stopped.Member); ok && synchronized(ri) {
		st.g.Status.Resync = slices.Delete(st.g.Status.Resync, idx, idx+1)
		return r.saveRung(ctx, st, false)
	}
	lr.needM(stopped.Member, stopped.Stopped, stopped.StoppedMessage)
	lr.blocking = true
	return nil
}

// rejoinStep advances a running rejoin by one sub-step, each judged from what the members report
// and saved (locked) before its statement.
func (r *Reconciler) rejoinStep(ctx context.Context, st *state, primary string, idx int, lr *ladderResult) error {
	if st.g.Status.Resync[idx].Stopped != "" {
		return r.rejoinStopped(ctx, st, primary, idx, lr)
	}
	g := st.g
	rem := &g.Status.Resync[idx]
	m := rem.Member
	pod := instanceset.PodName(st.set, m)
	db := g.Spec.DatabaseName
	preserve := rem.BackupFile != ""
	rungAge := r.now().Sub(rem.RungStartedAt.Time)
	_, seen := st.followerState(primary, m)
	ms := st.snaps[m]
	lr.progress = true
	advance := func(rung string, membership bool) error {
		now := metav1.NewTime(r.now())
		rem.Rung, rem.Attempts, rem.RungStartedAt = rung, 0, &now
		return r.saveRung(ctx, st, membership)
	}
	resend := func(member, batch, what string) error {
		return r.resendRung(ctx, st, primary, idx, member, batch, what, rungAge, lr)
	}
	def := ReplicaDef{ServerName: pod, EndpointURL: instanceset.EndpointURL(st.set, m), SessionTimeout: SessionTimeout(st.set)}
	detachOK := func() bool {
		ok := r.detachReady(ctx, st, primary, m, lr)
		ms = st.snaps[m]
		return ok
	}
	switch rem.Rung {
	case RungRejoinRemove:
		if seen {
			if err := resend(primary, RemoveReplicaSQL(st.ag, pod), "REMOVE REPLICA"); err != nil {
				return err
			}
			return nil
		}
		if !detachOK() {
			return nil
		}
		if preserve {
			if err := advance(RungRejoinDetach, true); err != nil {
				return err
			}
			lr.notes = append(lr.notes, m+": detached from the group, its database kept"+errNote(lr.exec(ctx, r, st, m, DropGroupSQL(st.ag, db))))
			return nil
		}
		if err := advance(RungRejoinDrop, true); err != nil {
			return err
		}
		lr.notes = append(lr.notes, m+": group and database copy dropped (opt-in)"+errNote(lr.exec(ctx, r, st, m, DropCopySQL(st.ag, db))))
	case RungRejoinDetach:
		if ms == nil {
			return nil
		}
		if ms.Groups[st.ag] != nil {
			if detachOK() {
				if err := resend(m, DropGroupSQL(st.ag, db), "DROP AVAILABILITY GROUP"); err != nil {
					return err
				}
			}
			return nil
		}
		if d, ok := ms.Databases[db]; !ok || d.State != stateRESTORING {
			lr.needM(m, "ResyncRejoinStalled", fmt.Sprintf("rejoin of %s: after DROP AVAILABILITY GROUP its database is %s, not RESTORING: the copy cannot be rolled forward; %s", m, nz(d.State, "missing"), rejoinManualText(st, primary, m)))
			return nil
		}
		if err := advance(RungRejoinBackup, false); err != nil {
			return err
		}
		return r.rejoinTail(ctx, st, primary, idx, lr)
	case RungRejoinBackup:
		if rungAge > rejoinStepTimeout && rem.JobID == "" {
			lr.needM(m, "ResyncRejoinStalled", fmt.Sprintf("rejoin of %s: the COPY_ONLY log backup on %s fails (%s); %s", m, primary, rem.BackupFile, rejoinManualText(st, primary, m)))
			return nil
		}
		return r.rejoinTail(ctx, st, primary, idx, lr)
	case RungRejoinChain:
		return r.rejoinChain(ctx, st, primary, idx, lr)
	case RungRejoinRest:
		return r.rejoinRestore(ctx, st, primary, idx, lr)
	case RungRejoinDrop:
		return r.rejoinDropped(ctx, st, primary, idx, lr)
	case RungRejoinAdd:
		if !seen {
			mode := sqlv1alpha1.SeedingAutomatic
			if preserve {
				mode = sqlv1alpha1.SeedingManual
			}
			if err := resend(primary, AddReplicaSQL(st.ag, string(mode), g.Spec.ReadableSecondary, def), "ADD REPLICA"); err != nil {
				return err
			}
			return nil
		}
		if err := advance(RungRejoinJoin, true); err != nil {
			return err
		}
		st.recordJoin(m)
		lr.notes = append(lr.notes, m+": JOIN"+errNote(lr.exec(ctx, r, st, m, JoinSQL(st.ag))))
	case RungRejoinJoin:
		if ms == nil || ms.Groups[st.ag] == nil {
			if err := resend(m, JoinSQL(st.ag), "JOIN"); err != nil {
				return err
			}
			return nil
		}
		if !preserve {
			lr.seeding = true
			return advance(RungRejoinSeed, false)
		}
		if err := advance(RungRejoinAttach, true); err != nil {
			return err
		}
		lr.notes = append(lr.notes, m+": joined; attaching its database"+errNote(lr.exec(ctx, r, st, m, RejoinDatabaseSQL(st.ag, db))))
	case RungRejoinAttach, RungRejoinCatch, RungRejoinSeed:
		return r.rejoinFinish(ctx, st, primary, idx, lr)
	}
	return nil
}

// rejoinDropped (opt-in drop-and-seed): once the copy is gone, ADD REPLICA with automatic seeding.
func (r *Reconciler) rejoinDropped(ctx context.Context, st *state, primary string, idx int, lr *ladderResult) error {
	g := st.g
	rem := &g.Status.Resync[idx]
	m := rem.Member
	db := g.Spec.DatabaseName
	ms := st.snaps[m]
	rungAge := r.now().Sub(rem.RungStartedAt.Time)
	lr.progress = true
	def := ReplicaDef{ServerName: instanceset.PodName(st.set, m), EndpointURL: instanceset.EndpointURL(st.set, m), SessionTimeout: SessionTimeout(st.set)}
	advance := func(rung string, membership bool) error { return r.advanceRung(ctx, st, idx, rung, membership) }
	detachOK := func() bool { return r.detachReady(ctx, st, primary, m, lr) }
	resend := func(member, batch, what string) error {
		return r.resendRung(ctx, st, primary, idx, member, batch, what, rungAge, lr)
	}
	if ms == nil {
		return nil
	}
	if _, hasDB := ms.Databases[db]; ms.Groups[st.ag] != nil || hasDB {
		if detachOK() {
			if err := resend(m, DropCopySQL(st.ag, db), "drop of the copy"); err != nil {
				return err
			}
		}
		return nil
	}
	if err := advance(RungRejoinAdd, true); err != nil {
		return err
	}
	lr.notes = append(lr.notes, m+": ADD REPLICA (automatic seeding)"+errNote(lr.exec(ctx, r, st, primary, AddReplicaSQL(st.ag, string(sqlv1alpha1.SeedingAutomatic), g.Spec.ReadableSecondary, def))))
	return nil
}

// resendRung sends the same statement again under the rung already saved, spaced and bounded; like
// the first send it is preceded by a locked status write (attempt counter, new generation: every
// resent statement is a membership statement) (review item 7). A conflict sends nothing.
func (r *Reconciler) resendRung(ctx context.Context, st *state, primary string, idx int, member, batch, what string, rungAge time.Duration, lr *ladderResult) error {
	rem := &st.g.Status.Resync[idx]
	m := rem.Member
	if rungAge > rejoinStepTimeout {
		lr.needM(m, "ResyncRejoinStalled", fmt.Sprintf("rejoin of %s: %s not in effect after %s; nothing more is sent; %s", m, what, rejoinStepTimeout, rejoinManualText(st, primary, m)))
		return nil
	}
	if rungAge < time.Duration(rem.Attempts+1)*resendEvery {
		lr.after(resendEvery)
		return nil
	}
	rem.Attempts++
	if err := r.saveRung(ctx, st, true); err != nil {
		return err
	}
	lr.notes = append(lr.notes, m+": "+what+" resent"+errNote(lr.exec(ctx, r, st, member, batch)))
	return nil
}

// detachReady re-reads the members before a detach / drop / restore on m: m must be observed
// SECONDARY, RESOLVING or removed, and the primary must accept writes.
func (r *Reconciler) detachReady(ctx context.Context, st *state, primary, m string, lr *ladderResult) bool {
	r.refresh(ctx, st)
	if !st.detachable(m) || !st.acceptsWrites(primary) {
		lr.notes = append(lr.notes, fmt.Sprintf("%s: waits: it must be observed SECONDARY / RESOLVING / removed and %s must accept writes", m, primary))
		return false
	}
	return true
}

// advanceRung records the next rung (locked, with a new generation for a membership statement).
func (r *Reconciler) advanceRung(ctx context.Context, st *state, idx int, rung string, membership bool) error {
	now := metav1.NewTime(r.now())
	rem := &st.g.Status.Resync[idx]
	rem.Rung, rem.Attempts, rem.RungStartedAt = rung, 0, &now
	return r.saveRung(ctx, st, membership)
}

// rejoinRestore restores the saved restore set file by file on the replica, each under its own bound.
func (r *Reconciler) rejoinRestore(ctx context.Context, st *state, primary string, idx int, lr *ladderResult) error {
	g := st.g
	rem := &g.Status.Resync[idx]
	m := rem.Member
	db := g.Spec.DatabaseName
	rungAge := r.now().Sub(rem.RungStartedAt.Time)
	ms := st.snaps[m]
	lr.progress = true
	def := ReplicaDef{ServerName: instanceset.PodName(st.set, m), EndpointURL: instanceset.EndpointURL(st.set, m), SessionTimeout: SessionTimeout(st.set)}
	advance := func(rung string, membership bool) error { return r.advanceRung(ctx, st, idx, rung, membership) }
	detachOK := func() bool { return r.detachReady(ctx, st, primary, m, lr) }
	if ms == nil {
		return nil
	}
	if rem.Restored >= int32(len(rem.RestoreFiles)) {
		if err := advance(RungRejoinAdd, true); err != nil {
			return err
		}
		lr.notes = append(lr.notes, m+": log restored; ADD REPLICA (manual seeding)"+errNote(lr.exec(ctx, r, st, primary, AddReplicaSQL(st.ag, string(sqlv1alpha1.SeedingManual), g.Spec.ReadableSecondary, def))))
		return nil
	}
	k := rem.Restored
	file := rem.RestoreFiles[k]
	var size int64
	if int(k) < len(rem.RestoreBytes) {
		size = rem.RestoreBytes[k]
	}
	rng := "?"
	if int(k) < len(rem.RestoreRanges) {
		rng = rem.RestoreRanges[k]
	}
	applied := func(how string) error {
		rem.Restored++
		rem.JobID, rem.JobKind, rem.JobStartedAt = "", "", nil
		if err := r.saveRung(ctx, st, false); err != nil {
			return err
		}
		lr.notes = append(lr.notes, fmt.Sprintf("%s: log backup %d/%d (LSN %s) restored%s", m, k+1, len(rem.RestoreFiles), rng, how))
		lr.after(time.Second)
		return nil
	}
	if rem.JobID != "" {
		known, done, err := r.jobRunner().get(rem.JobID)
		switch {
		case !known:
			// the operator restarted while the RESTORE ran: lost; its effect is read back from the
			// member's restore history before anything is sent again
			if ok, read := r.restoredOn(ctx, st, m, file); read && ok {
				return applied(" (job lost; confirmed from the member's restore history)")
			} else if !read {
				lr.notes = append(lr.notes, m+": RESTORE job lost and the restore history cannot be read yet")
				lr.after(resendEvery)
				return nil
			}
			rem.JobID, rem.JobKind, rem.JobStartedAt = "", "", nil
			if err := r.saveRung(ctx, st, false); err != nil {
				return err
			}
			lr.notes = append(lr.notes, m+": RESTORE job lost and not in the restore history: restarted")
			lr.after(time.Second)
			return nil
		case !done:
			lr.notes = append(lr.notes, fmt.Sprintf("%s: RESTORE LOG %d/%d running (since %s)", m, k+1, len(rem.RestoreFiles), rem.JobStartedAt.UTC().Format(time.RFC3339)))
			lr.after(2 * time.Second)
			return nil
		}
		r.jobRunner().forget(rem.JobID)
		rem.JobID, rem.JobKind, rem.JobStartedAt = "", "", nil
		switch {
		case err == nil:
			return applied("")
		case strings.Contains(err.Error(), "4326"):
			// "too early to apply" is not "already applied" on its face (review item 6). It is
			// accepted only when the member's own restore history shows the file restored, or when
			// the copy's known position (where the restore set reached: the previous file's last LSN,
			// or the copy's own last_hardened_lsn before it was detached) is at or past the file's
			// last LSN, so the file holds nothing the copy lacks. Otherwise the copy is ahead of or
			// diverged from the primary's chain, and the rejoin stops.
			if ok, read := r.restoredOn(ctx, st, m, file); read && ok {
				return applied(" (msg 4326; confirmed from the member's restore history)")
			}
			known, wasPrimary, fork := st.memberHistory(m)
			if ok, why := accept4326ByPosition(restorePosition(rem, int(k)), rangeLast(rng), known, wasPrimary, fork); ok {
				return applied(" (msg 4326; " + why + ")")
			}
			st.stopRejoin(rem, reasonCopyAheadOrDiverged, r.now(), fmt.Sprintf("file %s range %s, copy %s, before %s, fork %s", file, rng, rem.FromLSN, restorePosition(rem, int(k)), nz(fork, "unknown")),
				fmt.Sprintf("rejoin of %s: RESTORE LOG of %s (LSN %s) says the copy is already past it (msg 4326) but the member's restore history does not show it restored: "+
					"the copy (at LSN %s when it was detached, before this file at LSN %s; primary history known %v, former primary %v, its fork LSN %s) may be ahead of or diverged from %s's log chain; nothing more is restored%s; %s",
					m, file, rng, rem.FromLSN, restorePosition(rem, int(k)), known, wasPrimary, nz(fork, "unknown"), primary, errNote(err), rejoinManualText(st, primary, m)))
			lr.needM(m, rem.Stopped, rem.StoppedMessage)
			lr.blocking = true
			return r.saveRung(ctx, st, false)
		case strings.Contains(err.Error(), "4305"):
			st.stopRejoin(rem, reasonRestoreChainGap, r.now(), fmt.Sprintf("file %d/%d %s range %s, copy %s", k+1, len(rem.RestoreFiles), file, rng, rem.FromLSN),
				fmt.Sprintf("rejoin of %s: RESTORE LOG of file %d/%d (%s, LSN %s) is refused as too recent (msg 4305): the copy (at LSN %s when detached, %d file(s) restored since) "+
					"is behind the start of that backup: the set has a gap; nothing is skipped%s; %s",
					m, k+1, len(rem.RestoreFiles), file, rng, rem.FromLSN, k, errNote(err), rejoinManualText(st, primary, m)))
			lr.needM(m, rem.Stopped, rem.StoppedMessage)
			lr.blocking = true
			return r.saveRung(ctx, st, false)
		case rungAge > rejoinStepTimeout:
			lr.needM(m, "ResyncRejoinStalled", fmt.Sprintf("rejoin of %s: RESTORE LOG of %s fails%s; %s", m, file, errNote(err), rejoinManualText(st, primary, m)))
			return r.saveRung(ctx, st, false)
		}
		lr.notes = append(lr.notes, m+": RESTORE LOG failed, retried"+errNote(err))
		lr.after(resendEvery)
		return r.saveRung(ctx, st, false)
	}
	if !detachOK() {
		return nil
	}
	// start the RESTORE in a tracked background job (its ID saved first), never in the reconcile
	now := metav1.NewTime(r.now())
	rem.JobID = fmt.Sprintf("%s/%s/%s/restore-%d-%d", g.Namespace, g.Name, m, k, now.UnixNano())
	rem.JobKind, rem.JobStartedAt = "RestoreLog", &now
	if err := r.saveRung(ctx, st, false); err != nil {
		return err
	}
	lr.sent = true
	r.startJob(st, rem.JobID, m, RestoreLogSQL(st.ag, db, file), restoreBound(size))
	lr.notes = append(lr.notes, fmt.Sprintf("%s: RESTORE LOG %d/%d (LSN %s) started in the background", m, k+1, len(rem.RestoreFiles), rng))
	lr.after(time.Second)
	return nil
}

// rejoinFinish waits for the rejoined replica: SYNCHRONIZED ends its ladder (seeding mode back to
// AUTOMATIC after a manual rejoin).
func (r *Reconciler) rejoinFinish(ctx context.Context, st *state, primary string, idx int, lr *ladderResult) error {
	g := st.g
	rem := &g.Status.Resync[idx]
	m := rem.Member
	pod := instanceset.PodName(st.set, m)
	db := g.Spec.DatabaseName
	rungAge := r.now().Sub(rem.RungStartedAt.Time)
	lr.progress = true
	advance := func(rung string, membership bool) error { return r.advanceRung(ctx, st, idx, rung, membership) }
	detachOK := func() bool { return r.detachReady(ctx, st, primary, m, lr) }
	switch rem.Rung {
	case RungRejoinAttach, RungRejoinCatch:
		ri, ok := st.followerState(primary, m)
		if ok && synchronized(ri) {
			if seedingMode(g) == sqlv1alpha1.SeedingAutomatic {
				if err := advance(RungRejoinCatch, false); err != nil {
					return err
				}
				lr.notes = append(lr.notes, m+": SYNCHRONIZED; seeding mode back to AUTOMATIC"+errNote(lr.exec(ctx, r, st, primary, SeedingModeSQL(st.ag, pod, "AUTOMATIC"))))
			}
			st.g.Status.Resync = slices.Delete(st.g.Status.Resync, idx, idx+1)
			r.event(g, corev1.EventTypeNormal, "ReplicaRejoined", fmt.Sprintf("%s rejoined %s keeping its copy and is SYNCHRONIZED", m, st.ag))
			return r.saveRung(ctx, st, false)
		}
		if rem.Rung == RungRejoinAttach && rungAge > resendEvery && rem.Attempts == 0 && detachOK() {
			rem.Attempts++
			if err := r.saveRung(ctx, st, true); err != nil { // locked, like the first send (item 7)
				return err
			}
			lr.notes = append(lr.notes, m+": attach resent"+errNote(lr.exec(ctx, r, st, m, RejoinDatabaseSQL(st.ag, db))))
		}
		if rungAge > catchUpTimeout {
			lr.needM(m, "ResyncRejoinStalled", fmt.Sprintf("rejoin of %s: not SYNCHRONIZED on %s %s after the attach; %s", m, primary, rungAge.Round(time.Second), rejoinManualText(st, primary, m)))
		}
	case RungRejoinSeed:
		lr.seeding = true
		var sizeMB int64
		if s := st.snaps[primary]; s != nil {
			sizeMB = s.Databases[db].SizeMB
		}
		if ri, ok := st.followerState(primary, m); ok && synchronized(ri) {
			st.g.Status.Resync = slices.Delete(st.g.Status.Resync, idx, idx+1)
			r.event(g, corev1.EventTypeNormal, "ReplicaRejoined", fmt.Sprintf("%s re-seeded into %s and SYNCHRONIZED", m, st.ag))
			return r.saveRung(ctx, st, false)
		}
		if bound := 3*expectedSeedTime(sizeMB) + 5*time.Minute; rungAge > bound {
			lr.needM(m, "ResyncRejoinStalled", fmt.Sprintf("re-seed of %s: not SYNCHRONIZED on %s %s after JOIN (bound %s for %d MB); %s", m, primary, rungAge.Round(time.Second), bound, sizeMB, rejoinManualText(st, primary, m)))
		}
	}
	return nil
}

// rejoinTail takes the operator's COPY_ONLY tail log backup on the primary in a tracked background
// job (its ID saved first), once per file; then records RejoinRestoreSet (saved) and builds the
// restore set. A lost job (operator restart) is read back from msdb before a new file is taken.
func (r *Reconciler) rejoinTail(ctx context.Context, st *state, primary string, idx int, lr *ladderResult) error {
	g := st.g
	rem := &g.Status.Resync[idx]
	m := rem.Member
	lr.progress = true
	toChain := func() error {
		now := metav1.NewTime(r.now())
		rem.JobID, rem.JobKind, rem.JobStartedAt = "", "", nil
		rem.Rung, rem.Attempts, rem.RungStartedAt = RungRejoinChain, 0, &now
		if err := r.saveRung(ctx, st, false); err != nil {
			return err
		}
		return r.rejoinChain(ctx, st, primary, st.remedyIndex(m), lr)
	}
	if rem.JobID != "" {
		known, done, err := r.jobRunner().get(rem.JobID)
		switch {
		case !known:
			if r.backedUp(ctx, st, rem.BackupFile, rem.FromLSN) {
				return toChain() // the lost job's backup is in msdb
			}
			rem.JobID, rem.JobKind, rem.JobStartedAt = "", "", nil
			rem.BackupFile = rejoinBackupTarget(st, m, r.now()) // a new file, never the same one twice
			if err := r.saveRung(ctx, st, false); err != nil {
				return err
			}
			lr.notes = append(lr.notes, m+": tail backup job lost and not in msdb: a new file next pass")
			lr.after(time.Second)
			return nil
		case !done:
			lr.notes = append(lr.notes, m+": COPY_ONLY tail log backup running")
			lr.after(2 * time.Second)
			return nil
		}
		r.jobRunner().forget(rem.JobID)
		if err == nil {
			return toChain()
		}
		rem.JobID, rem.JobKind, rem.JobStartedAt = "", "", nil
		rem.BackupFile = rejoinBackupTarget(st, m, r.now())
		lr.notes = append(lr.notes, m+": COPY_ONLY tail log backup failed, retried to a new file"+errNote(err))
		lr.after(resendEvery)
		return r.saveRung(ctx, st, false)
	}
	now := metav1.NewTime(r.now())
	rem.JobID = fmt.Sprintf("%s/%s/%s/tail-%d", g.Namespace, g.Name, m, now.UnixNano())
	rem.JobKind, rem.JobStartedAt = "BackupLogTail", &now
	if rem.LeaseSince == nil {
		rem.LeaseSince = &now // the tail-to-attach stretch holds the seed Lease (bounded)
	}
	if err := r.saveRung(ctx, st, false); err != nil {
		return err
	}
	lr.sent = true
	r.startJob(st, rem.JobID, primary, BackupLogSQL(g.Spec.DatabaseName, rem.BackupFile), 5*time.Minute)
	lr.notes = append(lr.notes, m+": COPY_ONLY tail log backup started in the background")
	lr.after(time.Second)
	return nil
}

// rejoinChain builds the gapless restore set from msdb on every member that answers and saves it
// (locked) before the first RESTORE. A gap stops the rejoin with the group Blocked, re-checked on
// every pass (nothing is restored or skipped meanwhile, no new backup is taken).
func (r *Reconciler) rejoinChain(ctx context.Context, st *state, primary string, idx int, lr *ladderResult) error {
	g := st.g
	rem := &g.Status.Resync[idx]
	m := rem.Member
	lr.progress = true
	backups, err := r.logBackupsSince(ctx, st, rem.FromLSN)
	if err != nil {
		if r.now().Sub(rem.RungStartedAt.Time) > rejoinStepTimeout {
			lr.needM(m, "ResyncRejoinStalled", fmt.Sprintf("rejoin of %s: the log backup history cannot be read (%s); %s", m, err, rejoinManualText(st, primary, m)))
		}
		lr.after(resendEvery)
		return nil
	}
	set, gap := restoreSet(rem.FromLSN, backups, rem.BackupFile)
	if gap != "" {
		lr.needM(m, reasonRestoreChainGap, fmt.Sprintf("rejoin of %s (its copy at LSN %s): %s; nothing is restored or skipped; a person restores the missing log backups on %s WITH NORECOVERY, then the rest of the chain; %s",
			m, rem.FromLSN, gap, m, rejoinManualText(st, primary, m)))
		lr.blocking = true
		return nil
	}
	rem.RestoreFiles, rem.RestoreBytes, rem.RestoreRanges, rem.Restored = nil, nil, nil, 0
	for _, b := range set {
		rem.RestoreFiles = append(rem.RestoreFiles, b.From())
		rem.RestoreBytes = append(rem.RestoreBytes, b.Bytes)
		rem.RestoreRanges = append(rem.RestoreRanges, b.FirstLSN+"-"+b.LastLSN)
	}
	now := metav1.NewTime(r.now())
	rem.Rung, rem.Attempts, rem.RungStartedAt = RungRejoinRest, 0, &now
	if err := r.saveRung(ctx, st, false); err != nil {
		return err
	}
	lr.notes = append(lr.notes, fmt.Sprintf("%s: restore set of %d log backup(s) from LSN %s (regular chain + COPY_ONLY tail)", m, len(set), rem.FromLSN))
	lr.after(time.Second)
	return nil
}

// resync is the move's step after promotion: Done when, on the new primary, every other replica is
// CONNECTED, SYNCHRONIZED and not suspended. After resyncTimeout the move ends Done-degraded (review
// F2): the transition is closed with the new primary recorded, Protected=False and
// ResyncIncomplete=True say what remains, and the ladder continues in normal operation.
func (r *Reconciler) resync(ctx context.Context, st *state, t *sqlv1alpha1.GroupTransition, age time.Duration) (time.Duration, error) {
	g := st.g
	from, to := t.From, t.To
	if st.localRoles()[to] != rolePRIMARY {
		return 2 * time.Second, nil // not observed this pass; moveStep's guards handle another primary
	}
	lr := &ladderResult{}
	if st.resyncExit(to) != "" {
		var err error
		// the move's own resync; the backstop for an unclassified member applies after
		// distrustSeedingAfter (run 44284994153)
		if lr, err = r.ladder(ctx, st, to, from, true, age > distrustSeedingAfter); err != nil {
			return 0, err
		}
		if lr.sent {
			// Read the members again: the address decision of this reconcile (msg 988 until one
			// secondary is SYNCHRONIZED) and the exit condition use the state after the statements.
			r.refresh(ctx, st)
		}
		if hold, _ := st.rejoinHoldsLease(r.now()); lr.seeding || hold {
			if err := r.syncSeeding(ctx, st); err != nil {
				return 0, err
			}
		}
		st.reportResync(lr, to, r.now())
	}
	missing := st.resyncExit(to)
	// Done only after the exit condition held for the settle interval (persisted): run 44239666531
	// reported Done 0.8 s after the statements and the old primary was suspended ~22 s later.
	if missing == "" {
		if t.SettledSince == nil {
			now := metav1.NewTime(r.now())
			t.SettledSince = &now
			st.observe(t, "exit condition holds; settling", r.now())
			if err := r.persistTransition(ctx, st, t); err != nil {
				return 0, err
			}
		}
		if held := r.now().Sub(t.SettledSince.Time); held < r.resyncSettle() {
			setCond(g, CondMove, metav1.ConditionTrue, "Settling", fmt.Sprintf("%s -> %s: every replica SYNCHRONIZED on %s for %s; Done after %s", from, to, to, held.Round(time.Second), r.resyncSettle()))
			return min(5*time.Second, r.resyncSettle()-held), nil
		}
		st.observe(t, "Done", r.now())
		return r.endMove(ctx, st, to, "Done", fmt.Sprintf("%s -> %s; every replica SYNCHRONIZED on %s for %s; %s", from, to, to, r.resyncSettle(), t.Evidence), false)
	}
	if t.SettledSince != nil {
		t.SettledSince = nil // the condition broke: settle again from the next time it holds
		st.observe(t, "exit condition broke: "+missing, r.now())
		if err := r.persistTransition(ctx, st, t); err != nil {
			return 0, err
		}
	}
	if age > resyncBound(t) {
		st.observe(t, "resync bound reached: "+missing, r.now())
		if !st.acceptsWrites(to) {
			// Not Done-degraded: no secondary is synchronized and the primary refuses writes (msg
			// 988). The move ends without Done, the group is Blocked (WritesRefused) and the address
			// stays published (reads work and the application sees 988, not a connection failure).
			msg := writesRefusedText(st, to, missing)
			setCond(g, CondResyncIncomplete, metav1.ConditionTrue, ReasonWritesRefused, msg)
			if _, err := r.endMove(ctx, st, to, ReasonWritesRefused, msg, false); err != nil {
				return 0, err
			}
			return r.block(st, ReasonWritesRefused, msg)
		}
		msg := fmt.Sprintf("%s -> %s: %s is the primary and accepts writes; after %s not every replica is SYNCHRONIZED on %s: %s. The move ended degraded: "+
			"Protected=False, planned moves of this group are refused until every replica is SYNCHRONIZED; restarts of members that hold "+
			"no primary of it stay allowed; the operator keeps working on the replica(s) (bounded rounds, then the rejoin) and reports "+
			"the rest (ReplicaDisconnected, ResyncNeedsRejoin). %s", from, to, to, resyncBound(t), to, missing, strings.Join(lr.notes, "; "))
		setCond(g, CondResyncIncomplete, metav1.ConditionTrue, "MoveEndedDegraded", msg)
		return r.endMove(ctx, st, to, "DoneDegraded", msg, false)
	}
	if lr.blocking {
		setCond(g, CondMove, metav1.ConditionTrue, "Resynchronizing", fmt.Sprintf("%s -> %s promoted; %s", from, to, lr.needMsg))
		return r.block(st, lr.needReason, lr.needMsg)
	}
	note := strings.Join(lr.notes, "; ")
	if lr.needMsg != "" {
		note += "; needs a person: " + lr.needMsg
	}
	setCond(g, CondMove, metav1.ConditionTrue, "Resynchronizing", fmt.Sprintf("%s -> %s promoted; waiting for: %s; %s", from, to, missing, note))
	if lr.next > 0 {
		return lr.next, nil
	}
	return 2 * time.Second, nil
}

// writesRefusedText names the state "primary up, writes refused" and the manual options. The
// operator never lowers REQUIRED by itself.
func writesRefusedText(st *state, primary, missing string) string {
	return fmt.Sprintf("%s is PRIMARY but no secondary is SYNCHRONIZED (%s): with REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT >= 1 it refuses every commit (msg 988). "+
		"The address stays published (reads work; the application sees msg 988 rather than a connection failure). The operator never lowers REQUIRED by itself. "+
		"A person either brings one secondary back (the rejoin keeping its copy: %s), or, as an explicit decision to accept writes without a synchronized standby, "+
		"runs on %s %sALTER AVAILABILITY GROUP %s SET (REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT = 0) (the operator raises it again once a secondary is SYNCHRONIZED)",
		primary, missing, "REMOVE REPLICA, DROP AVAILABILITY GROUP on it, RESTORE LOG of the log chain since its position and a COPY_ONLY tail, ADD REPLICA with manual seeding, JOIN, SET HADR AVAILABILITY GROUP",
		primary, strings.ReplaceAll(externalCluster, "\n", " "), quoteName(st.ag))
}

// observe appends one line with both views of every replica and every member's sequence number to
// the move's observations (bounded), recorded with the next persisted step.
func (st *state) observe(t *sqlv1alpha1.GroupTransition, label string, now time.Time) {
	parts := make([]string, 0, len(st.members)+1)
	parts = append(parts, now.UTC().Format(time.RFC3339)+" "+t.Step+": "+label)
	for _, m := range st.members {
		own, seq := "unobserved", "-"
		if s := st.snaps[m]; s != nil && s.Groups[st.ag] != nil {
			own, seq = s.Groups[st.ag].Local().view(), s.Groups[st.ag].Sequence
		} else if s != nil {
			own = "no group"
		}
		pv := "-"
		if t.To != m {
			if ri, ok := st.followerState(t.To, m); ok {
				pv = ri.view()
			}
		}
		parts = append(parts, fmt.Sprintf("%s seq=%s own=[%s] on-%s=[%s]", m, seq, own, t.To, pv))
	}
	t.Observations = append(t.Observations, strings.Join(parts, "; "))
	if n := len(t.Observations); n > maxObservations {
		t.Observations = t.Observations[n-maxObservations:]
	}
}

const maxObservations = 20

// resyncSteady runs the ladder in normal operation (no transition). It acts only on replicas the
// primary shows CONNECTED and suspended (or RESOLVING and connected), bounded; a disconnected,
// unobserved or seeding replica is reported, never acted on (review F1). done=true while it sent a
// statement or waits between SET ROLE and RESUME.
func (r *Reconciler) resyncSteady(ctx context.Context, st *state) (time.Duration, bool, error) {
	prim := st.g.Status.Primary
	if st.localRoles()[prim] != rolePRIMARY {
		return 0, false, nil
	}
	lr, err := r.ladder(ctx, st, prim, "", r.AllowAutomaticResync, false)
	if err != nil {
		return 0, true, err
	}
	if len(st.g.Status.Resync) > 0 {
		if err := r.syncSeeding(ctx, st); err != nil { // keeps the seed Lease while the ladder works
			return 0, true, err
		}
	}
	st.reportResync(lr, prim, r.now())
	if lr.blocking {
		d, err := r.block(st, lr.needReason, lr.needMsg)
		return d, true, err
	}
	if (!lr.progress || lr.needReason != "") && st.g.Status.RequiredSynchronizedSecondaries >= 1 && !st.acceptsWrites(prim) && len(st.g.Status.Resync) > 0 {
		// the ladder has nothing left to try and the primary refuses writes: Blocked, never quiet
		d, err := r.block(st, ReasonWritesRefused, writesRefusedText(st, prim, st.resyncExit(prim)))
		return d, true, err
	}
	if lr.progress && lr.needReason == "" {
		if lr.next > 0 {
			return lr.next, true, nil
		}
		return 2 * time.Second, true, nil
	}
	return 0, false, nil
}

// reportResync sets ReplicaDisconnected (since when), ResyncNeedsRejoin, AutomaticRemedyOff (what it
// would send), ResyncFlapping and ReplicaSuspendedNotResumed from a ladder pass.
func (st *state) reportResync(lr *ladderResult, primary string, now time.Time) {
	g := st.g
	report := func(typ, reason string, lines []string, prefix string) {
		if len(lines) > 0 {
			msg := prefix + strings.Join(lines, "; ")
			if prev := findCond(st.orig, typ); prev == nil || prev.Message != msg {
				st.events = append(st.events, [3]string{corev1.EventTypeWarning, reason, msg})
			}
			setCond(g, typ, metav1.ConditionTrue, reason, msg)
		} else if c := findCond(g, typ); c != nil && c.Status == metav1.ConditionTrue {
			setCond(g, typ, metav1.ConditionFalse, "None", "")
		}
	}
	report(CondAutomaticRemedyOff, "ReportOnly", lr.wouldDo, "--allow-automatic-resync / --allow-automatic-rejoin off: nothing is sent; ")
	report(CondResyncFlapping, "FlapLimit", lr.flapping, "")
	report(CondReplicaSuspendedNotResumed, "SuspendedNotResumed", lr.reported, "")
	if len(lr.disconnected) > 0 {
		since := now
		if prev := findCond(st.orig, CondReplicaDisconnected); prev != nil && prev.Status == metav1.ConditionTrue {
			since = prev.LastTransitionTime.Time
		}
		setCond(g, CondReplicaDisconnected, metav1.ConditionTrue, "Disconnected", fmt.Sprintf(
			"%s since %s; nothing is sent to a replica the primary does not show connected (its endpoint, network or instance): "+
				"the operator reports it and acts once %s shows it CONNECTED", strings.Join(lr.disconnected, ", "), since.UTC().Format(time.RFC3339), primary))
	} else if c := findCond(g, CondReplicaDisconnected); c != nil && c.Status == metav1.ConditionTrue {
		setCond(g, CondReplicaDisconnected, metav1.ConditionFalse, "Connected", "")
	}
	if lr.needReason != "" {
		setCond(g, CondResyncNeedsRejoin, metav1.ConditionTrue, lr.needReason, lr.needMsg)
	} else if c := findCond(g, CondResyncNeedsRejoin); c != nil && c.Status == metav1.ConditionTrue {
		setCond(g, CondResyncNeedsRejoin, metav1.ConditionFalse, "None", "")
	}
}
