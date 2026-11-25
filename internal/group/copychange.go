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
	"fmt"
	"os"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

// Copy changes (docs/design/18-scale-out.md 5.3, 5.4; decision R6). AddCopy, MoveCopy and
// RemoveCopy are the group's own long-running membership transition, recorded in
// status.placement.change (not status.transition: the group's one-step transitions, JOIN and
// REQUIRED, keep running while the new copy seeds). Every step is written with the optimistic lock
// BEFORE its statement runs, every membership statement is preceded by a generation bump, and every
// step is (re)checked by observation before it is (re)sent, so an operator restart or a new leader
// continues from the recorded step. Until the new copy has settled the change can be undone (the
// way back removes the new copy); from RemoveSource on it only goes forward.
//
// MoveCopy S -> T: Planned, AddReplica (ADD REPLICA ON T on the primary, the set's SESSION_TIMEOUT
// and SEEDING_MODE = AUTOMATIC whatever the group's mode: seedingModeFor), Join (the group's own join path JOINs T with a seeding slot and the
// seed Lease), Seeding (until the primary shows T SYNCHRONIZED), Settle (T stays SYNCHRONIZED for
// spec.rebalance.settleSeconds), RemoveSource (REMOVE REPLICA ON S; the placement becomes
// members - S + T in the same write), DetachSource (DROP AVAILABILITY GROUP on S), DropSourceCopy
// (DROP DATABASE of S's RESTORING copy), Done. AddCopy is Planned .. Settle, then T joins the
// placement. RemoveCopy is Planned, RemoveSource .. Done.
//
// REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT is never changed by a copy change: a seeding replica
// is not waited for, and REMOVE REPLICA runs only when at least REQUIRED secondaries other than S
// are SYNCHRONIZED on the primary.

const (
	// copyMemberUnhealthy: the way back is taken once the target was unhealthy this long.
	copyMemberUnhealthy = 10 * time.Minute
	// copySeedNoProgress: the way back is taken when the seed transferred nothing new this long.
	copySeedNoProgress = 15 * time.Minute
	// copySeedMin is the shortest seeding bound; larger databases get 3 x size / 20 MB/s.
	copySeedMin = 30 * time.Minute
	// copyAddTimeout bounds the AddReplica step (the primary never defined the target).
	copyAddTimeout = 10 * time.Minute
	// copySourcePrimaryWait: the source became primary before RemoveSource; the change waits this
	// long (a planned move off it) and then takes the way back.
	copySourcePrimaryWait = time.Hour
	// copyLeftoverWait: a member that does not answer for its clean-up this long is left with its
	// copy; the change ends and the event names what a person drops.
	copyLeftoverWait = 10 * time.Minute
	// copySetRoleAfter: a joined target still RESOLVING this long gets SET (ROLE = SECONDARY).
	copySetRoleAfter = 30 * time.Second
	// defaultSettle is spec.rebalance.settleSeconds' default.
	defaultSettle = 30 * time.Second
)

// CopyMove condition reasons of an ended change.
const (
	copyDone       = "Done"
	copyRolledBack = "RolledBack"
)

// CopySeedingSQL reads, on the primary, the newest automatic seeding row toward a replica that
// started after a given UTC time (its state and failure) and the newest physical seeding progress
// of the database (bytes transferred and the database size). @p1 group, @p2 replica server, @p3
// database, @p4 UTC time (ISO 8601).
const CopySeedingSQL = `SET NOCOUNT ON;
SELECT ISNULL((SELECT TOP (1) ISNULL(s.current_state, N'') + N'|' + ISNULL(s.failure_state_desc, N'') + N'|' + ISNULL(CAST(s.error_code AS nvarchar(12)), N'')
        FROM sys.dm_hadr_automatic_seeding s
        JOIN sys.availability_groups ag ON ag.group_id = s.ag_id
        JOIN sys.availability_replicas ar ON ar.replica_id = s.ag_remote_replica_id
        WHERE ag.name = @p1 AND ar.replica_server_name = @p2 AND s.is_source = 1
          AND DATEADD(minute, -DATEPART(TZOFFSET, SYSDATETIMEOFFSET()), s.start_time) >= CONVERT(datetime2, @p4, 126)
        ORDER BY s.start_time DESC), N''),
       ISNULL((SELECT TOP (1) CAST(transferred_size_bytes AS nvarchar(30)) + N'|' + CAST(database_size_bytes AS nvarchar(30))
        FROM sys.dm_hadr_physical_seeding_stats WHERE local_database_name = @p3
        ORDER BY start_time_utc DESC), N'');`

// faultExit ends the process at a SQLOP_FAULT_AT step (T32 on dev); tests replace it.
var faultExit = func(step string) {
	fmt.Fprintf(os.Stderr, "SQLOP_FAULT_AT=%s: the operator stops right after recording the step\n", step)
	os.Exit(3)
}

func copyPreRemove(step string) bool {
	switch step {
	case sqlv1alpha1.CopyStepPlanned, sqlv1alpha1.CopyStepAddReplica, sqlv1alpha1.CopyStepJoin, sqlv1alpha1.CopyStepSeeding, sqlv1alpha1.CopyStepSettle:
		return true
	}
	return false
}

func copyAborting(step string) bool {
	switch step {
	case sqlv1alpha1.CopyStepAbortRemoveTarget, sqlv1alpha1.CopyStepAbortDetachTarget, sqlv1alpha1.CopyStepAbortDropTargetCopy:
		return true
	}
	return false
}

// targetInMembers: from Join to Settle the change's target is part of the group's membership (it
// is joined, seeded and watched like any replica); before, and on the way back, it is only read.
func targetInMembers(c *sqlv1alpha1.GroupCopyChange) bool {
	if c == nil || c.To == "" || c.Kind == sqlv1alpha1.CopyChangeRemove {
		return false
	}
	switch c.Step {
	case sqlv1alpha1.CopyStepJoin, sqlv1alpha1.CopyStepSeeding, sqlv1alpha1.CopyStepSettle:
		return true
	}
	return false
}

// changeMembers is the membership the reconcile works with: the placement plus the change's target
// from Join to Settle.
func changeMembers(g *sqlv1alpha1.SQLDatabaseGroup, members []string) []string {
	p := g.Status.Placement
	if p == nil || p.Change == nil || !targetInMembers(p.Change) || slices.Contains(members, p.Change.To) {
		return members
	}
	return append(slices.Clone(members), p.Change.To)
}

func (st *state) copyChange() *sqlv1alpha1.GroupCopyChange {
	if p := st.g.Status.Placement; p != nil {
		return p.Change
	}
	return nil
}

func settleFor(set *sqlv1alpha1.SQLInstanceSet) time.Duration {
	if rb := set.Spec.Rebalance; rb != nil && rb.SettleSeconds != nil {
		return time.Duration(*rb.SettleSeconds) * time.Second
	}
	return defaultSettle
}

func (r *Reconciler) copyStepAge(c *sqlv1alpha1.GroupCopyChange) time.Duration {
	switch {
	case c.StepStartedAt != nil:
		return r.now().Sub(c.StepStartedAt.Time)
	case c.StartedAt != nil:
		return r.now().Sub(c.StartedAt.Time)
	}
	return 0
}

func copyLabel(c *sqlv1alpha1.GroupCopyChange) string {
	switch c.Kind {
	case sqlv1alpha1.CopyChangeAdd:
		return fmt.Sprintf("AddCopy to %s", c.To)
	case sqlv1alpha1.CopyChangeRemove:
		return fmt.Sprintf("RemoveCopy from %s", c.From)
	}
	return fmt.Sprintf("MoveCopy %s -> %s", c.From, c.To)
}

func (r *Reconciler) copyCond(st *state, status metav1.ConditionStatus, reason, msg string) {
	if prev := findCond(st.orig, sqlv1alpha1.ConditionCopyMove); status == metav1.ConditionFalse && (prev == nil || prev.Reason != reason || prev.Message != msg) {
		typ := corev1.EventTypeNormal
		if reason != copyDone {
			typ = corev1.EventTypeWarning
		}
		r.event(st.g, typ, "CopyMove"+reason, msg)
	}
	setCond(st.g, sqlv1alpha1.ConditionCopyMove, status, reason, msg)
}

// primaryRow is the recorded primary's own view of the group, when it is observed PRIMARY.
func (st *state) primaryRow() *GroupInfo {
	snap := st.snaps[st.g.Status.Primary]
	if snap == nil || snap.Groups[st.ag] == nil || snap.Groups[st.ag].LocalRole != rolePRIMARY {
		return nil
	}
	return snap.Groups[st.ag]
}

// defines: the primary defines a replica on member m.
func (st *state) defines(gi *GroupInfo, m string) bool {
	_, ok := gi.Replicas[instanceset.PodName(st.set, m)]
	return ok
}

// syncedWithout counts the secondaries the primary shows connected, SYNCHRONIZED and not suspended,
// other than the primary and except.
func (st *state) syncedWithout(gi *GroupInfo, except string) int32 {
	var n int32
	skip := map[string]bool{instanceset.PodName(st.set, st.g.Status.Primary): true}
	if except != "" {
		skip[instanceset.PodName(st.set, except)] = true
	}
	for server, ri := range gi.Replicas {
		if !skip[server] && synchronized(ri) {
			n++
		}
	}
	return n
}

// removeReady: REMOVE REPLICA ON s may be sent now: s is not the primary, and without s at least
// REQUIRED (and at least one) secondaries are SYNCHRONIZED on the primary, so the primary never
// loses its commit quorum by the removal. "" means ready.
func (st *state) removeReady(gi *GroupInfo, s string) string {
	if s == st.g.Status.Primary {
		return fmt.Sprintf("%s is the primary; a planned move off it comes first", s)
	}
	need := max(Required(st.g), 1)
	if got := st.syncedWithout(gi, s); got < need {
		return fmt.Sprintf("without %s only %d secondaries are SYNCHRONIZED on the primary %s; %d are needed (REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT)", s, got, st.g.Status.Primary, need)
	}
	return ""
}

// recordStep writes the change at step (generation+1 first when bump) before the step's
// statement runs. With a fault point at that step (SQLOP_FAULT_AT, tests' crashAt) the process
// stops right after the write.
func (r *Reconciler) recordStep(ctx context.Context, st *state, step string, bump bool, mutate func(p *sqlv1alpha1.GroupPlacementStatus)) (bool, error) {
	p := st.g.Status.Placement.DeepCopy()
	now := metav1.NewTime(r.now())
	p.Change.Step = step
	p.Change.StepStartedAt = &now
	if mutate != nil {
		mutate(p)
	}
	c := metav1.Condition{Type: sqlv1alpha1.ConditionCopyMove, Status: metav1.ConditionTrue, Reason: "Running",
		Message: fmt.Sprintf("%s: step %s", copyLabel(p.Change), step)}
	if copyAborting(step) {
		c.Reason, c.Message = "RollingBack", fmt.Sprintf("%s: way back, step %s: %s", copyLabel(p.Change), step, p.Change.AbortReason)
	}
	if err := r.persistPlacement(ctx, st, p, bump, c); err != nil {
		return false, err
	}
	if r.crashAt != nil && r.crashAt("copy:"+step) {
		st.crashed = true
		return true, nil
	}
	if r.FaultAt != "" && r.FaultAt == step {
		faultExit(step)
	}
	return false, nil
}

// finishChange clears the change (and with members, records the new placement), with the outcome
// in the same locked write.
func (r *Reconciler) finishChange(ctx context.Context, st *state, members []string, abort *sqlv1alpha1.CopyChangeAbort, reason, msg string) (time.Duration, bool, error) {
	p := st.g.Status.Placement.DeepCopy()
	c := p.Change
	p.Change = nil
	if members != nil {
		sort.Strings(members)
		p.Members = members
		if !Fixed(st.g) {
			p.Source = sqlv1alpha1.PlacementFromPlanner
		} else {
			p.Source = sqlv1alpha1.PlacementFromSpec
		}
	}
	if abort != nil {
		p.LastAbort = abort
		st.clearJoinAttempt(abort.To) // a failed JOIN of the target is no longer pending
	}
	took := ""
	if c.StartedAt != nil {
		took = fmt.Sprintf(" in %s", r.now().Sub(c.StartedAt.Time).Round(time.Second))
	}
	full := fmt.Sprintf("%s ended%s (generation %d): %s", copyLabel(c), took, c.Generation, msg)
	cond := metav1.Condition{Type: sqlv1alpha1.ConditionCopyMove, Status: metav1.ConditionFalse, Reason: reason, Message: full}
	if err := r.persistPlacement(ctx, st, p, false, cond); err != nil {
		return 0, true, err
	}
	typ := corev1.EventTypeNormal
	if reason != copyDone {
		typ = corev1.EventTypeWarning
	}
	event := "CopyMoved"
	if reason == copyRolledBack {
		event = "CopyMoveRolledBack"
	}
	r.event(st.g, typ, event, full)
	if _, ok := st.g.Annotations[sqlv1alpha1.AnnotationAbortCopyMove]; ok {
		if err := r.dropAnnotations(ctx, st, sqlv1alpha1.AnnotationAbortCopyMove); err != nil {
			return 0, true, err
		}
	}
	r.forgetProgress(st)
	return time.Second, true, nil
}

// runCopyChange drives an open copy change by one step, or takes a new request. done=true ends the
// pass (a step was recorded or a statement sent); done=false lets the rest of the pass run (the
// join path joins the target, syncSeeding renews its slot and the seed Lease).
func (r *Reconciler) runCopyChange(ctx context.Context, st *state) (time.Duration, bool, error) {
	c := st.copyChange()
	if c == nil {
		return r.takeCopyRequest(ctx, st)
	}
	if err := r.dropServedRequest(ctx, st, c); err != nil {
		return 0, true, err
	}
	if !r.AllowCopyMoves {
		r.copyCond(st, metav1.ConditionTrue, "Paused", fmt.Sprintf("%s paused at step %s: the operator runs without --allow-copy-moves; nothing is sent until it does", copyLabel(c), c.Step))
		return 30 * time.Second, false, nil
	}
	gi := st.primaryRow()
	if gi == nil {
		// every step reads and acts on the current primary: the change pauses with the group
		r.copyCond(st, metav1.ConditionTrue, "Paused", fmt.Sprintf("%s paused at step %s: the primary %s is not observed as PRIMARY", copyLabel(c), c.Step, st.g.Status.Primary))
		return 15 * time.Second, false, nil
	}
	if copyPreRemove(c.Step) && c.To != "" && c.To == st.g.Status.Primary {
		// A person made the target primary during the change (a failover): it holds the database
		// now, so the change can only go forward; the target is never removed.
		return r.targetIsPrimary(ctx, st, gi, c)
	}
	if copyPreRemove(c.Step) {
		if why := r.abortCause(ctx, st, c); why != "" {
			return r.startAbort(ctx, st, why)
		}
	} else if v := st.g.Annotations[sqlv1alpha1.AnnotationAbortCopyMove]; v != "" && !copyAborting(c.Step) {
		r.event(st.g, corev1.EventTypeWarning, "CopyMoveAbortRefused", fmt.Sprintf("%s=%s refused: %s is past Settle (step %s); after RemoveSource it only goes forward",
			sqlv1alpha1.AnnotationAbortCopyMove, v, copyLabel(c), c.Step))
		if err := r.dropAnnotations(ctx, st, sqlv1alpha1.AnnotationAbortCopyMove); err != nil {
			return 0, true, err
		}
	}
	switch c.Step {
	case sqlv1alpha1.CopyStepPlanned:
		if c.Kind == sqlv1alpha1.CopyChangeRemove {
			return r.copyRemoveSource(ctx, st, gi, c)
		}
		return r.copyAddReplica(ctx, st, gi, c, true)
	case sqlv1alpha1.CopyStepAddReplica:
		return r.copyAddReplica(ctx, st, gi, c, false)
	case sqlv1alpha1.CopyStepJoin:
		return r.copyJoin(ctx, st, c)
	case sqlv1alpha1.CopyStepSeeding:
		return r.copySeeding(ctx, st, c)
	case sqlv1alpha1.CopyStepSettle:
		return r.copySettle(ctx, st, gi, c)
	case sqlv1alpha1.CopyStepRemoveSource:
		return r.copyRemoveSource(ctx, st, gi, c)
	case sqlv1alpha1.CopyStepDetachSource, sqlv1alpha1.CopyStepDropSourceCopy:
		return r.copyCleanSource(ctx, st, c)
	case sqlv1alpha1.CopyStepAbortRemoveTarget, sqlv1alpha1.CopyStepAbortDetachTarget, sqlv1alpha1.CopyStepAbortDropTargetCopy:
		return r.copyWayBack(ctx, st, gi, c)
	}
	d, err := r.block(st, "CopyMoveUnknownStep", fmt.Sprintf("%s is at a step this operator does not know (%s); nothing is sent", copyLabel(c), c.Step))
	return d, true, err
}

// copyAddReplica: record AddReplica (generation+1) and send ADD REPLICA ON T on the primary; on a
// resumed step, advance once the primary defines T.
func (r *Reconciler) copyAddReplica(ctx context.Context, st *state, gi *GroupInfo, c *sqlv1alpha1.GroupCopyChange, fresh bool) (time.Duration, bool, error) {
	t := c.To
	if !fresh && st.defines(gi, t) {
		if crashed, err := r.recordStep(ctx, st, sqlv1alpha1.CopyStepJoin, false, nil); err != nil || crashed {
			return time.Second, true, err
		}
		return time.Second, true, nil
	}
	if !fresh && r.copyStepAge(c) > copyAddTimeout {
		return r.startAbort(ctx, st, fmt.Sprintf("the primary %s did not define %s %s after ADD REPLICA", st.g.Status.Primary, t, copyAddTimeout))
	}
	if !st.configured[t] {
		r.copyCond(st, metav1.ConditionTrue, "Waiting", fmt.Sprintf("%s: member %s is not reachable and configured (endpoint and peer certificates); ADD REPLICA waits", copyLabel(c), t))
		return 15 * time.Second, false, nil
	}
	if fresh {
		// one seed onto a member at a time, a cool-down between seeds, none while it is under
		// pressure (SQLOP-24)
		why, err := r.seedGate(ctx, st, t)
		if err != nil {
			return 0, true, err
		}
		if why != "" {
			r.copyCond(st, metav1.ConditionTrue, "Waiting", fmt.Sprintf("%s: ADD REPLICA waits: %s", copyLabel(c), why))
			return 30 * time.Second, false, nil
		}
	}
	if fresh {
		if crashed, err := r.recordStep(ctx, st, sqlv1alpha1.CopyStepAddReplica, true, nil); err != nil || crashed {
			return time.Second, true, err
		}
	}
	def := ReplicaDef{ServerName: instanceset.PodName(st.set, t), EndpointURL: instanceset.EndpointURL(st.set, t), SessionTimeout: SessionTimeout(st.set)}
	// Always automatic seeding (seedingModeFor): JOIN then grants CREATE ANY DATABASE on the target
	// (JoinSQL) and the primary seeds it under a seeding slot and the seed Lease.
	if err := r.exec(ctx, st, st.g.Status.Primary, AddReplicaSQL(st.ag, string(st.seedingModeFor(t)), st.g.Spec.ReadableSecondary, def)); err != nil {
		r.copyCond(st, metav1.ConditionTrue, "Running", fmt.Sprintf("%s: ADD REPLICA ON %s on %s returned %v; the next pass reads the primary again", copyLabel(c), t, st.g.Status.Primary, err))
	}
	return 2 * time.Second, true, nil
}

// copyJoin: the target is a member now; the join path sends JOIN (with a seeding slot and the
// seed Lease). Here: SET (ROLE = SECONDARY) on a target that stays RESOLVING, and Seeding once it is
// SECONDARY.
func (r *Reconciler) copyJoin(ctx context.Context, st *state, c *sqlv1alpha1.GroupCopyChange) (time.Duration, bool, error) {
	t := c.To
	switch st.localRoles()[t] {
	case roleSECONDARY:
		if st.foreignGroup(t) != "" {
			return 0, false, nil // the join path blocks with the reason
		}
		crashed, err := r.recordStep(ctx, st, sqlv1alpha1.CopyStepSeeding, false, func(p *sqlv1alpha1.GroupPlacementStatus) {
			p.Change.Seeding = &sqlv1alpha1.CopyChangeSeeding{}
		})
		return time.Second, crashed || err == nil, err
	case roleRESOLVING:
		if r.copyStepAge(c) > copySetRoleAfter {
			if err := r.exec(ctx, st, t, SetRoleSecondarySQL(st.ag)); err != nil {
				r.copyCond(st, metav1.ConditionTrue, "Running", fmt.Sprintf("%s: %s joined but RESOLVING; SET (ROLE = SECONDARY) returned %v", copyLabel(c), t, err))
			}
			return 5 * time.Second, true, nil
		}
	}
	msg := fmt.Sprintf("%s: step Join: joining %s", copyLabel(c), t)
	if st.seedPaused != "" {
		msg += "; paused: " + st.seedPaused
	}
	r.copyCond(st, metav1.ConditionTrue, "Running", msg)
	return 0, false, nil
}

// copySeeding waits until the primary shows the target SYNCHRONIZED; progress is published.
func (r *Reconciler) copySeeding(ctx context.Context, st *state, c *sqlv1alpha1.GroupCopyChange) (time.Duration, bool, error) {
	t := c.To
	if ri := st.secondaryStates()[t]; synchronized(ri) {
		crashed, err := r.recordStep(ctx, st, sqlv1alpha1.CopyStepSettle, false, nil)
		if err == nil && !crashed {
			r.markSeedEnd(st, t)
		}
		return time.Second, crashed || err == nil, err
	}
	msg := fmt.Sprintf("%s: step Seeding: %s", copyLabel(c), nz(st.seedingStatus(st.g.Status.Primary, t), "waiting for "+t+" to be SYNCHRONIZED"))
	if s := c.Seeding; s != nil && s.Of > 0 {
		msg += fmt.Sprintf(" (%d of %d bytes)", s.Bytes, s.Of)
	}
	if st.seedPaused != "" {
		msg += "; paused: " + st.seedPaused
	}
	r.copyCond(st, metav1.ConditionTrue, "Running", msg)
	return 5 * time.Second, false, nil
}

// copySettle: the target must stay SYNCHRONIZED for the settle time; then AddCopy ends, and
// MoveCopy records RemoveSource with the new placement and sends REMOVE REPLICA ON S.
func (r *Reconciler) copySettle(ctx context.Context, st *state, gi *GroupInfo, c *sqlv1alpha1.GroupCopyChange) (time.Duration, bool, error) {
	t := c.To
	if !synchronized(st.secondaryStates()[t]) {
		crashed, err := r.recordStep(ctx, st, sqlv1alpha1.CopyStepSeeding, false, nil)
		return time.Second, crashed || err == nil, err
	}
	settle := settleFor(st.set)
	if age := r.copyStepAge(c); age < settle {
		r.copyCond(st, metav1.ConditionTrue, "Running", fmt.Sprintf("%s: step Settle: %s SYNCHRONIZED for %s of %s", copyLabel(c), t, age.Round(time.Second), settle))
		return max(settle-age, time.Second), false, nil
	}
	members := slices.Clone(st.g.Status.Placement.Members)
	if c.Kind == sqlv1alpha1.CopyChangeAdd {
		if d, wait := r.copySeedingModeBack(ctx, st, c); wait {
			return d, false, nil
		}
		return r.finishChange(ctx, st, append(members, t), nil, copyDone, fmt.Sprintf("%s holds a SYNCHRONIZED copy; placement %s", t, strings.Join(append(members, t), ", ")))
	}
	msg := st.removeReady(gi, c.From)
	if msg == "" {
		msg = st.othersSynchronized(gi, c)
	}
	if msg != "" {
		if r.copyStepAge(c) > settle+copySourcePrimaryWait {
			return r.startAbort(ctx, st, fmt.Sprintf("RemoveSource could not run for %s after Settle: %s", copySourcePrimaryWait, msg))
		}
		r.copyCond(st, metav1.ConditionTrue, "Waiting", fmt.Sprintf("%s: step Settle done; RemoveSource waits: %s", copyLabel(c), msg))
		return 15 * time.Second, false, nil
	}
	if d, wait := r.copySeedingModeBack(ctx, st, c); wait {
		return d, false, nil
	}
	return r.copyRemoveSource(ctx, st, gi, c)
}

// copySeedingModeBack: the target was added with automatic seeding (seedingModeFor). Once it has
// settled SYNCHRONIZED, a group whose mode is Manual gets the target's replica set back to
// SEEDING_MODE = MANUAL on the primary, before the change ends (AddCopy) or the source is removed
// (MoveCopy), so every replica of the group is seeded the way its spec says. Left AUTOMATIC, SQL
// Server would seed that replica again by itself whenever its database goes missing (a member
// rebuilt on an empty disk): a seed of the whole database outside the operator's seeding slots and
// seed Lease, which a Manual group's owner did not ask for. The statement is idempotent; a failure
// waits and is sent again on the next pass (nothing is recorded for it).
//
// When it is sent (review of #62): copySettle calls it only after the MoveCopy preconditions
// (removeReady, othersSynchronized) hold, so while RemoveSource waits (a third replica down, up to
// copySourcePrimaryWait) nothing is sent; copyRemoveSource checks the same on the same snapshot in
// that pass. It is sent again only when the status write right after it fails (the RemoveSource
// record, or finishChange of an AddCopy, on a conflict): one idempotent statement per failed write.
// The target keeps the GRANT CREATE ANY DATABASE its JOIN sent; that grant is harmless with MANUAL.
func (r *Reconciler) copySeedingModeBack(ctx context.Context, st *state, c *sqlv1alpha1.GroupCopyChange) (time.Duration, bool) {
	if seedingMode(st.g) != sqlv1alpha1.SeedingManual {
		return 0, false
	}
	pod := instanceset.PodName(st.set, c.To)
	if err := r.exec(ctx, st, st.g.Status.Primary, SeedingModeSQL(st.ag, pod, "MANUAL")); err != nil {
		r.copyCond(st, metav1.ConditionTrue, "Waiting", fmt.Sprintf("%s: step Settle done; setting %s back to SEEDING_MODE = MANUAL (the group's mode) on %s returned %v; sent again on the next pass",
			copyLabel(c), c.To, st.g.Status.Primary, err))
		return 15 * time.Second, true
	}
	return 0, false
}

// othersSynchronized: a MoveCopy removes its source only while every other replica of the group
// (the placement and the new copy, besides the primary and the source) is SYNCHRONIZED on the
// primary: with a third replica down, removing the source would leave one healthy secondary
// (review of #53, decision of the coordinator). "" = all SYNCHRONIZED.
func (st *state) othersSynchronized(gi *GroupInfo, c *sqlv1alpha1.GroupCopyChange) string {
	if c.Kind != sqlv1alpha1.CopyChangeMove {
		return ""
	}
	var missing []string
	for _, m := range append(slices.Clone(st.g.Status.Placement.Members), c.To) {
		if m == c.From || m == st.g.Status.Primary || slices.Contains(missing, m) {
			continue
		}
		if ri, ok := gi.Replicas[instanceset.PodName(st.set, m)]; !ok || !synchronized(ri) {
			missing = append(missing, m)
		}
	}
	if len(missing) == 0 {
		return ""
	}
	return fmt.Sprintf("replica(s) %s not SYNCHRONIZED on the primary %s; the source is removed only with every other replica SYNCHRONIZED",
		strings.Join(missing, ", "), st.g.Status.Primary)
}

// copyRemoveSource records RemoveSource (generation+1, placement members - S (+ T) in the same
// write) and sends REMOVE REPLICA ON S; resumed, it advances once the primary no longer defines S.
func (r *Reconciler) copyRemoveSource(ctx context.Context, st *state, gi *GroupInfo, c *sqlv1alpha1.GroupCopyChange) (time.Duration, bool, error) {
	s := c.From
	if c.Step == sqlv1alpha1.CopyStepRemoveSource && !st.defines(gi, s) {
		// generation +1: DROP AVAILABILITY GROUP on the source follows (design 5.3)
		crashed, err := r.recordStep(ctx, st, sqlv1alpha1.CopyStepDetachSource, true, nil)
		return time.Second, crashed || err == nil, err
	}
	msg := st.removeReady(gi, s)
	if msg == "" && c.Step != sqlv1alpha1.CopyStepRemoveSource {
		msg = st.othersSynchronized(gi, c)
	}
	if msg != "" {
		if c.Kind == sqlv1alpha1.CopyChangeRemove && c.Step == sqlv1alpha1.CopyStepPlanned && s == st.g.Status.Primary && r.copyStepAge(c) > copySourcePrimaryWait {
			// as for MoveCopy: a source that stays the primary this long ends the change (nothing was sent)
			return r.startAbort(ctx, st, fmt.Sprintf("the source %s is the primary for more than %s", s, copySourcePrimaryWait))
		}
		r.copyCond(st, metav1.ConditionTrue, "Waiting", fmt.Sprintf("%s: REMOVE REPLICA ON %s waits: %s", copyLabel(c), s, msg))
		return 15 * time.Second, false, nil
	}
	if c.Step != sqlv1alpha1.CopyStepRemoveSource {
		crashed, err := r.recordStep(ctx, st, sqlv1alpha1.CopyStepRemoveSource, true, func(p *sqlv1alpha1.GroupPlacementStatus) {
			next := slices.DeleteFunc(slices.Clone(p.Members), func(m string) bool { return m == s })
			if c.Kind == sqlv1alpha1.CopyChangeMove && !slices.Contains(next, c.To) {
				next = append(next, c.To)
			}
			sort.Strings(next)
			p.Members = next
			if !Fixed(st.g) {
				p.Source = sqlv1alpha1.PlacementFromPlanner
			}
			if p.PreferredPrimary == s {
				p.PreferredPrimary = st.g.Status.Primary
			}
		})
		if err != nil || crashed {
			return time.Second, true, err
		}
	}
	if err := r.exec(ctx, st, st.g.Status.Primary, RemoveReplicaSQL(st.ag, instanceset.PodName(st.set, s))); err != nil {
		r.copyCond(st, metav1.ConditionTrue, "Running", fmt.Sprintf("%s: REMOVE REPLICA ON %s returned %v; the next pass reads the primary again", copyLabel(c), s, err))
	}
	return 2 * time.Second, true, nil
}

// copyCleanSource detaches the removed source (DROP AVAILABILITY GROUP, guarded) and drops its
// RESTORING copy (guarded; never an ONLINE copy). A source that does not answer for
// copyLeftoverWait keeps its copy: the change ends Done and the event names the leftover.
func (r *Reconciler) copyCleanSource(ctx context.Context, st *state, c *sqlv1alpha1.GroupCopyChange) (time.Duration, bool, error) {
	s := c.From
	snap := st.snaps[s]
	if snap == nil {
		if r.copyStepAge(c) > copyLeftoverWait {
			return r.finishChange(ctx, st, nil, nil, copyDone, fmt.Sprintf("REMOVE REPLICA ON %s done; %s did not answer for %s, so its copy of %s (and the group %s on it) is left there: a person drops it once %s answers (DROP AVAILABILITY GROUP %s, then DROP DATABASE %s if RESTORING). The stale-copy check keeps the group off %s until then",
				s, s, copyLeftoverWait, st.g.Spec.DatabaseName, st.ag, s, quoteName(st.ag), quoteName(st.g.Spec.DatabaseName), s))
		}
		r.copyCond(st, metav1.ConditionTrue, "Waiting", fmt.Sprintf("%s: step %s: %s does not answer; its clean-up waits (at most %s)", copyLabel(c), c.Step, s, copyLeftoverWait))
		return 15 * time.Second, false, nil
	}
	if c.Step == sqlv1alpha1.CopyStepDetachSource {
		if gi := snap.Groups[st.ag]; gi != nil {
			if err := r.exec(ctx, st, s, DropGroupSQL(st.ag, st.g.Spec.DatabaseName)); err != nil {
				r.copyCond(st, metav1.ConditionTrue, "Running", fmt.Sprintf("%s: DROP AVAILABILITY GROUP on %s returned %v", copyLabel(c), s, err))
				if r.copyStepAge(c) > copyLeftoverWait {
					return r.finishChange(ctx, st, nil, nil, copyDone, fmt.Sprintf("REMOVE REPLICA ON %s done; detaching %s was refused for %s (%v): its group and copy are left for a person", s, s, copyLeftoverWait, err))
				}
			}
			return 2 * time.Second, true, nil
		}
		crashed, err := r.recordStep(ctx, st, sqlv1alpha1.CopyStepDropSourceCopy, false, nil)
		return time.Second, crashed || err == nil, err
	}
	db, ok := snap.Databases[st.g.Spec.DatabaseName]
	switch {
	case !ok:
		return r.finishChange(ctx, st, nil, nil, copyDone, fmt.Sprintf("the copy on %s is removed; placement %s", s, strings.Join(st.g.Status.Placement.Members, ", ")))
	case db.State == stateONLINE:
		return r.finishChange(ctx, st, nil, nil, copyDone, fmt.Sprintf("REMOVE REPLICA ON %s done; its database %s is ONLINE there and is never dropped by the operator: a person checks it", s, st.g.Spec.DatabaseName))
	}
	if err := r.exec(ctx, st, s, DropCopySQL(st.ag, st.g.Spec.DatabaseName)); err != nil {
		r.copyCond(st, metav1.ConditionTrue, "Running", fmt.Sprintf("%s: DROP DATABASE on %s returned %v", copyLabel(c), s, err))
		if r.copyStepAge(c) > copyLeftoverWait {
			return r.finishChange(ctx, st, nil, nil, copyDone, fmt.Sprintf("REMOVE REPLICA ON %s done; dropping its copy was refused for %s (%v): left for a person", s, copyLeftoverWait, err))
		}
	}
	return 2 * time.Second, true, nil
}

// abortCause says why a change before RemoveSource takes the way back ("" = it continues).
func (r *Reconciler) abortCause(ctx context.Context, st *state, c *sqlv1alpha1.GroupCopyChange) string {
	if v := st.g.Annotations[sqlv1alpha1.AnnotationAbortCopyMove]; v != "" {
		if v == strconv.FormatInt(c.Generation, 10) {
			return fmt.Sprintf("requested by annotation %s=%s", sqlv1alpha1.AnnotationAbortCopyMove, v)
		}
	}
	// The ladder on another replica takes the way back only while the new copy is not
	// SYNCHRONIZED: once it is, it may be the secondary that keeps the commit quorum, and the change
	// finishes forward.
	if c.To == "" || !synchronized(st.secondaryStates()[c.To]) {
		for _, rem := range st.g.Status.Resync {
			if rem.Member != c.To && rem.Rung != "" {
				return fmt.Sprintf("the re-synchronization ladder works on %s (rung %s)", rem.Member, rem.Rung)
			}
		}
	}
	if c.Kind == sqlv1alpha1.CopyChangeRemove || c.To == "" {
		return ""
	}
	t := c.To
	if a := st.joinAttempt(t); a != nil && a.Attempts >= maxJoinAttempts {
		return fmt.Sprintf("JOIN on %s failed %d times (last: %s)", t, a.Attempts, a.LastError)
	}
	if why := r.targetUnhealthy(st, c); why != "" {
		return why
	}
	if c.Step == sqlv1alpha1.CopyStepJoin || c.Step == sqlv1alpha1.CopyStepSeeding {
		// back-pressure on the target (SQLOP-24): long before the 10 min unhealthy rule
		if why := r.seedPressureCause(ctx, st, c); why != "" {
			return why
		}
	}
	if c.Step == sqlv1alpha1.CopyStepSeeding {
		return r.seedingAbortCause(ctx, st, c)
	}
	return ""
}

// targetUnhealthy: the target was unhealthy (no pod IP, not reachable, not readable) for
// copyMemberUnhealthy.
func (r *Reconciler) targetUnhealthy(st *state, c *sqlv1alpha1.GroupCopyChange) string {
	t := c.To
	var ms *sqlv1alpha1.MemberStatus
	for i := range st.set.Status.Members {
		if st.set.Status.Members[i].Name == t {
			ms = &st.set.Status.Members[i]
		}
	}
	bad := ms == nil || ms.PodIP == "" || !ms.Reachable || st.snaps[t] == nil
	if !bad {
		return ""
	}
	since := r.now().Add(-r.copyStepAge(c))
	if ms != nil && ms.UnhealthySince != nil && ms.UnhealthySince.After(since) {
		since = ms.UnhealthySince.Time
	}
	if d := r.now().Sub(since); d > copyMemberUnhealthy {
		return fmt.Sprintf("the target %s is unhealthy (no pod address, not reachable or not readable) for %s", t, d.Round(time.Second))
	}
	return ""
}

type seedMark struct {
	bytes int64
	at    time.Time
}

var seedProgress = struct {
	sync.Mutex
	m map[string]seedMark
}{m: map[string]seedMark{}}

func progressKey(st *state) string {
	c := st.copyChange()
	return fmt.Sprintf("%s/%s@%d", st.g.Namespace, st.g.Name, c.Generation)
}

func (r *Reconciler) forgetProgress(st *state) {
	seedProgress.Lock()
	defer seedProgress.Unlock()
	for k := range seedProgress.m {
		if strings.HasPrefix(k, st.g.Namespace+"/"+st.g.Name+"@") {
			delete(seedProgress.m, k)
		}
	}
}

// seedingAbortCause reads the seed's state and progress on the primary (CopySeedingSQL): a FAILED
// automatic seeding row, no new bytes for copySeedNoProgress (measured in this process: after a
// restart the clock starts again, which only delays the way back), or seeding past
// max(copySeedMin, 3 x size / 20 MB/s).
func (r *Reconciler) seedingAbortCause(ctx context.Context, st *state, c *sqlv1alpha1.GroupCopyChange) string {
	t := c.To
	age := r.copyStepAge(c)
	var sizeMB int64
	if snap := st.snaps[st.g.Status.Primary]; snap != nil {
		sizeMB = snap.Databases[st.g.Spec.DatabaseName].SizeMB
	}
	bound := max(copySeedMin, time.Duration(3*sizeMB/20)*time.Second)
	if age > bound {
		return fmt.Sprintf("seeding of %s runs for %s, longer than %s (3 x %d MB at 20 MB/s, at least %s)", t, age.Round(time.Second), bound, sizeMB, copySeedMin)
	}
	if r.Query == nil {
		return ""
	}
	since := r.now().Add(-age).Add(-time.Minute)
	if j := st.lastJoin(t); j != nil {
		since = j.At.Add(-time.Minute)
	}
	tg, ok := st.targets[st.g.Status.Primary]
	if !ok {
		return ""
	}
	rows, err := r.Query.Query(ctx, tg, CopySeedingSQL, st.ag, instanceset.PodName(st.set, t), st.g.Spec.DatabaseName, since.UTC().Format("2006-01-02T15:04:05"))
	if err != nil || len(rows) == 0 || len(rows[0]) < 2 {
		return ""
	}
	if parts := strings.Split(rows[0][0], "|"); len(parts) >= 2 && strings.EqualFold(parts[0], "FAILED") {
		return fmt.Sprintf("automatic seeding of %s failed on the primary (failure %s, error %s)", t, nz(parts[1], "unknown"), nz(strings.Join(parts[2:], ""), "-"))
	}
	if parts := strings.Split(rows[0][1], "|"); len(parts) == 2 {
		bytes, _ := strconv.ParseInt(parts[0], 10, 64)
		of, _ := strconv.ParseInt(parts[1], 10, 64)
		if c := st.copyChange(); c != nil {
			if c.Seeding == nil {
				c.Seeding = &sqlv1alpha1.CopyChangeSeeding{}
			}
			c.Seeding.Bytes, c.Seeding.Of = bytes, of
		}
		key := progressKey(st)
		seedProgress.Lock()
		defer seedProgress.Unlock()
		mk, seen := seedProgress.m[key]
		if !seen || bytes != mk.bytes {
			seedProgress.m[key] = seedMark{bytes: bytes, at: r.now()}
			return ""
		}
		if d := r.now().Sub(mk.at); d > copySeedNoProgress && !synchronized(st.secondaryStates()[t]) {
			return fmt.Sprintf("seeding of %s made no progress for %s (%d of %d bytes)", t, d.Round(time.Second), bytes, of)
		}
	}
	return ""
}

// startAbort records the way back (generation+1) with its reason.
func (r *Reconciler) startAbort(ctx context.Context, st *state, why string) (time.Duration, bool, error) {
	c := st.copyChange()
	if c.Kind == sqlv1alpha1.CopyChangeRemove || c.To == "" {
		// nothing was added: the way back is ending the change
		return r.finishChange(ctx, st, nil, &sqlv1alpha1.CopyChangeAbort{To: c.To, At: metav1.NewTime(r.now()), Reason: why}, copyRolledBack, why)
	}
	if pressure, _ := IsSeedPressureAbort(why); pressure {
		if la := st.g.Status.Placement.LastAbort; la != nil && la.To == c.To {
			if prev, _ := IsSeedPressureAbort(la.Reason); prev {
				// the second way back for pressure onto this target: the planner stops planning it
				why = SeedPressureRepeatPrefix + strings.TrimPrefix(why, SeedPressureAbortPrefix) +
					"; the second for this group and target: the planner does not plan it again until a person sizes the member's data volume for the I/O (Cinder IOPS scale with size) and removes lastAbort"
			}
		}
	}
	seeding := c.Step == sqlv1alpha1.CopyStepJoin || c.Step == sqlv1alpha1.CopyStepSeeding
	crashed, err := r.recordStep(ctx, st, sqlv1alpha1.CopyStepAbortRemoveTarget, true, func(p *sqlv1alpha1.GroupPlacementStatus) {
		p.Change.AbortReason = why
	})
	if seeding && err == nil && !crashed {
		r.markSeedEnd(st, c.To) // the seed is cancelled: the target gets its cool-down
	}
	return time.Second, crashed || err == nil, err
}

// copyWayBack removes the new copy: REMOVE REPLICA ON T on the primary, DROP AVAILABILITY GROUP on
// T, DROP DATABASE of T's RESTORING copy (both guarded); the recorded placement is unchanged.
func (r *Reconciler) copyWayBack(ctx context.Context, st *state, gi *GroupInfo, c *sqlv1alpha1.GroupCopyChange) (time.Duration, bool, error) {
	t := c.To
	if slices.Contains(st.g.Status.Placement.Members, t) {
		d, err := r.block(st, "CopyMoveInconsistent", fmt.Sprintf("%s takes the way back but %s is in the recorded placement; nothing is removed or dropped, a person checks", copyLabel(c), t))
		return d, true, err
	}
	abort := &sqlv1alpha1.CopyChangeAbort{To: t, At: metav1.NewTime(r.now()), Reason: c.AbortReason}
	switch c.Step {
	case sqlv1alpha1.CopyStepAbortRemoveTarget:
		if st.defines(gi, t) {
			if msg := st.wayBackRemoveReady(gi, t); msg != "" {
				r.copyCond(st, metav1.ConditionTrue, "RollingBack", fmt.Sprintf("%s: way back holds: %s", copyLabel(c), msg))
				return 15 * time.Second, false, nil
			}
			if err := r.exec(ctx, st, st.g.Status.Primary, RemoveReplicaSQL(st.ag, instanceset.PodName(st.set, t))); err != nil {
				r.copyCond(st, metav1.ConditionTrue, "RollingBack", fmt.Sprintf("%s: REMOVE REPLICA ON %s returned %v", copyLabel(c), t, err))
			}
			return 2 * time.Second, true, nil
		}
		crashed, err := r.recordStep(ctx, st, sqlv1alpha1.CopyStepAbortDetachTarget, false, nil)
		return time.Second, crashed || err == nil, err
	}
	snap := st.snaps[t]
	if snap == nil {
		if r.copyStepAge(c) > copyLeftoverWait {
			return r.finishChange(ctx, st, nil, abort, copyRolledBack, fmt.Sprintf("%s; %s is removed from the group but did not answer for %s: its group or copy may be left there for a person (the stale-copy check keeps the group off it)", c.AbortReason, t, copyLeftoverWait))
		}
		r.copyCond(st, metav1.ConditionTrue, "RollingBack", fmt.Sprintf("%s: way back waits for %s to answer (at most %s)", copyLabel(c), t, copyLeftoverWait))
		return 15 * time.Second, false, nil
	}
	if c.Step == sqlv1alpha1.CopyStepAbortDetachTarget {
		if snap.Groups[st.ag] != nil {
			if err := r.exec(ctx, st, t, DropGroupSQL(st.ag, st.g.Spec.DatabaseName)); err != nil {
				r.copyCond(st, metav1.ConditionTrue, "RollingBack", fmt.Sprintf("%s: DROP AVAILABILITY GROUP on %s returned %v", copyLabel(c), t, err))
			}
			return 2 * time.Second, true, nil
		}
		crashed, err := r.recordStep(ctx, st, sqlv1alpha1.CopyStepAbortDropTargetCopy, false, nil)
		return time.Second, crashed || err == nil, err
	}
	db, ok := snap.Databases[st.g.Spec.DatabaseName]
	switch {
	case !ok:
		return r.finishChange(ctx, st, nil, abort, copyRolledBack, c.AbortReason+"; the new copy on "+t+" is removed, the placement is unchanged")
	case db.State == stateONLINE:
		return r.finishChange(ctx, st, nil, abort, copyRolledBack, c.AbortReason+"; the database on "+t+" is ONLINE and is never dropped by the operator: a person checks it")
	}
	if err := r.exec(ctx, st, t, DropCopySQL(st.ag, st.g.Spec.DatabaseName)); err != nil {
		r.copyCond(st, metav1.ConditionTrue, "RollingBack", fmt.Sprintf("%s: DROP DATABASE on %s returned %v", copyLabel(c), t, err))
	}
	return 2 * time.Second, true, nil
}

// wayBackRemoveReady: REMOVE REPLICA ON the target may be sent on the way back: never when it is
// the primary, and while it is SYNCHRONIZED only when the commit quorum holds without it (it may
// be the only SYNCHRONIZED secondary: removing it would stop every commit). "" = ready.
func (st *state) wayBackRemoveReady(gi *GroupInfo, t string) string {
	if t == st.g.Status.Primary {
		return fmt.Sprintf("%s is the primary; it is never removed", t)
	}
	// the primary's own row: on the way back the target is no longer a placement member, so
	// secondaryStates (placement members only) does not show it
	if ri, ok := gi.Replicas[instanceset.PodName(st.set, t)]; ok && synchronized(ri) {
		return st.removeReady(gi, t)
	}
	return ""
}

// targetIsPrimary: the target became the primary before RemoveSource (a person's failover). It
// holds the database, so the change goes forward: AddCopy ends with the target in the placement;
// MoveCopy removes the source (when the quorum allows); an abort request is refused.
func (r *Reconciler) targetIsPrimary(ctx context.Context, st *state, gi *GroupInfo, c *sqlv1alpha1.GroupCopyChange) (time.Duration, bool, error) {
	if v := st.g.Annotations[sqlv1alpha1.AnnotationAbortCopyMove]; v != "" {
		r.event(st.g, corev1.EventTypeWarning, "CopyMoveAbortRefused", fmt.Sprintf("%s=%s refused: the target %s is the primary now; %s only goes forward",
			sqlv1alpha1.AnnotationAbortCopyMove, v, c.To, copyLabel(c)))
		if err := r.dropAnnotations(ctx, st, sqlv1alpha1.AnnotationAbortCopyMove); err != nil {
			return 0, true, err
		}
	}
	if c.Kind == sqlv1alpha1.CopyChangeAdd {
		members := append(slices.Clone(st.g.Status.Placement.Members), c.To)
		return r.finishChange(ctx, st, members, nil, copyDone, fmt.Sprintf("%s became the primary during the change; placement %s", c.To, strings.Join(members, ", ")))
	}
	return r.copyRemoveSource(ctx, st, gi, c)
}

// ---- requests ----

// parseCopyRequest reads the placement-request annotation <kind>:<from>:<to>:<id>.
func parseCopyRequest(v string) (kind, from, to, id string, ok bool) {
	parts := strings.Split(v, ":")
	if len(parts) != 4 {
		return "", "", "", "", false
	}
	kind, from, to, id = parts[0], parts[1], parts[2], parts[3]
	switch kind {
	case sqlv1alpha1.CopyChangeAdd:
		ok = to != "" && from == ""
	case sqlv1alpha1.CopyChangeMove:
		ok = to != "" && from != "" && to != from
	case sqlv1alpha1.CopyChangeRemove:
		ok = from != "" && to == ""
	}
	return kind, from, to, id, ok && id != ""
}

func requester(id string) string {
	switch {
	case strings.HasPrefix(id, "drain"):
		return sqlv1alpha1.CopyChangeByDrain
	case strings.HasPrefix(id, "spec"):
		return sqlv1alpha1.CopyChangeBySpec
	}
	return sqlv1alpha1.CopyChangeByPlanner
}

// CopyRequest formats the placement-request annotation value.
func CopyRequest(kind, from, to, id string) string { return kind + ":" + from + ":" + to + ":" + id }

// takeCopyRequest takes the planner's request (annotation placement-request): it checks the
// preconditions of step Planned from this pass's fresh observation and records the change under a
// new generation, or refuses it (condition, event). The annotation is removed either way.
func (r *Reconciler) takeCopyRequest(ctx context.Context, st *state) (time.Duration, bool, error) {
	g := st.g
	if _, ok := g.Annotations[sqlv1alpha1.AnnotationAbortCopyMove]; ok {
		if err := r.dropAnnotations(ctx, st, sqlv1alpha1.AnnotationAbortCopyMove); err != nil {
			return 0, true, err
		}
	}
	v, ok := g.Annotations[sqlv1alpha1.AnnotationPlacementRequest]
	if !ok {
		return 0, false, nil
	}
	kind, from, to, id, valid := parseCopyRequest(v)
	msg := ""
	if !valid {
		msg = fmt.Sprintf("annotation %s=%q is not <AddCopy|MoveCopy|RemoveCopy>:<from>:<to>:<id>", sqlv1alpha1.AnnotationPlacementRequest, v)
	} else {
		msg = r.copyRequestRefused(ctx, st, kind, from, to)
	}
	if msg != "" {
		// The refusal is recorded like an abort (target or source, time) before the annotation is
		// removed: the planner backs off from that target (or that group) for a while instead of
		// asking again every pass (review of #53).
		// A refusal about the target names it (the planner skips that target); any other refusal
		// (the group not ready, a backup Lease, the source, its own size unknown) names none: the
		// whole group backs off. It has its own slot (lastRefusal): lastAbort and its 6 h back-off
		// stay as they are (follow-up of #53).
		if p := g.Status.Placement; valid && p != nil && len(p.Members) > 0 {
			np := p.DeepCopy()
			np.LastRefusal = &sqlv1alpha1.CopyChangeAbort{To: st.refusalAbout, At: metav1.NewTime(r.now()), Reason: msg}
			if err := r.persistPlacement(ctx, st, np, false); err != nil {
				return 0, true, err
			}
		}
		r.copyCond(st, metav1.ConditionFalse, "Refused", fmt.Sprintf("request %s refused: %s", v, msg))
		if err := r.dropAnnotations(ctx, st, sqlv1alpha1.AnnotationPlacementRequest); err != nil {
			return 0, true, err
		}
		return 30 * time.Second, false, nil
	}
	now := metav1.NewTime(r.now())
	p := st.g.Status.Placement.DeepCopy()
	p.Change = &sqlv1alpha1.GroupCopyChange{Kind: kind, From: from, To: to, RequestedBy: requester(id), RequestID: id,
		Step: sqlv1alpha1.CopyStepPlanned, StartedAt: &now, StepStartedAt: &now}
	label := copyLabel(p.Change)
	if err := r.persistPlacement(ctx, st, p, true, metav1.Condition{Type: sqlv1alpha1.ConditionCopyMove, Status: metav1.ConditionTrue, Reason: "Running",
		Message: fmt.Sprintf("%s: step %s (request %s)", label, sqlv1alpha1.CopyStepPlanned, id)}); err != nil {
		return 0, true, err
	}
	r.event(g, corev1.EventTypeNormal, "CopyMoveStarted", fmt.Sprintf("%s (request %s, generation %d)", label, id, st.g.Status.Generation))
	// The change is recorded BEFORE the request annotation is removed: the planner counts either
	// as open, so no second request is sent in between (review of #53). A stop in between leaves
	// the annotation; the open change removes it (dropServedRequest).
	if r.crashAt != nil && r.crashAt("copy:"+sqlv1alpha1.CopyStepPlanned) {
		st.crashed = true
		return time.Second, true, nil
	}
	if r.FaultAt == sqlv1alpha1.CopyStepPlanned {
		faultExit(sqlv1alpha1.CopyStepPlanned)
	}
	return time.Second, true, r.dropAnnotations(ctx, st, sqlv1alpha1.AnnotationPlacementRequest)
}

// refusedPrefix marks a lastAbort written by an operator version that recorded refusals there
// (#53 before its follow-up): the planner still gives it the shorter back-off.
const refusedPrefix = "refused: "

// dropServedRequest removes a request annotation left beside an open change (the process stopped
// between recording the change and removing it, or a second request arrived): one change at a time.
func (r *Reconciler) dropServedRequest(ctx context.Context, st *state, c *sqlv1alpha1.GroupCopyChange) error {
	v, ok := st.g.Annotations[sqlv1alpha1.AnnotationPlacementRequest]
	if !ok {
		return nil
	}
	if _, _, _, id, _ := parseCopyRequest(v); id != c.RequestID {
		r.event(st.g, corev1.EventTypeWarning, "CopyMoveRequestIgnored", fmt.Sprintf("request %s ignored: %s is open (one copy change at a time)", v, copyLabel(c)))
	}
	return r.dropAnnotations(ctx, st, sqlv1alpha1.AnnotationPlacementRequest)
}

// observeMember reads a member outside the placement (the target of a request).
func (r *Reconciler) observeMember(ctx context.Context, st *state, m string) {
	if _, ok := st.snaps[m]; ok {
		return
	}
	for _, ms := range st.set.Status.Members {
		if ms.Name != m || ms.PodIP == "" {
			continue
		}
		t := instanceset.Target{Host: ms.PodIP, Port: SQLPort, User: "sa", Password: st.pw}
		st.targets[m] = t
		st.configured[m] = ms.Reachable && ms.Configured
		if snap, err := r.Snapshots.Snapshot(ctx, t); err == nil {
			st.snaps[m] = snap
		}
	}
}

// copyRequestRefused checks the preconditions of step Planned (design 5.3) from this pass's
// observation; "" accepts.
func (r *Reconciler) copyRequestRefused(ctx context.Context, st *state, kind, from, to string) string {
	g := st.g
	switch {
	case !r.AllowCopyMoves:
		return "the operator runs without --allow-copy-moves"
	case instanceset.Edition(st.set).IsStandard():
		return "Standard edition: basic groups hold at most 2 replicas, so a copy cannot be added before one is removed (design 18 6.8)"
	case g.Status.Placement == nil || len(g.Status.Placement.Members) == 0:
		return "the group's placement is not recorded yet"
	case g.Status.Transition != nil:
		return "transition " + g.Status.Transition.Kind + " is in progress"
	case len(g.Status.Resync) > 0:
		return "the re-synchronization ladder is working on a replica"
	case st.orig.Status.Phase != PhaseHealthy:
		return "the group is not Healthy (phase " + st.orig.Status.Phase + ")"
	case g.Annotations[AnnotationMovePrimaryTo] != "" || g.Annotations[AnnotationMovePrimaryOff] != "":
		return "a planned move is requested"
	}
	if c := findCond(g, CondResyncIncomplete); c != nil && c.Status == metav1.ConditionTrue {
		return "the last planned move ended degraded (ResyncIncomplete)"
	}
	return r.copyRequestRefusedFor(ctx, st, kind, from, to)
}

// copyRequestRefusedFor checks the request itself against the group's replicas and the target.
func (r *Reconciler) copyRequestRefusedFor(ctx context.Context, st *state, kind, from, to string) string {
	g := st.g
	members := g.Status.Placement.Members
	gi := st.primaryRow()
	if gi == nil {
		return "the primary " + g.Status.Primary + " is not observed as PRIMARY"
	}
	if gi.Required != Required(g) {
		return fmt.Sprintf("REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT in effect is %d, the spec asks %d", gi.Required, Required(g))
	}
	sec := st.secondaryStates()
	for _, m := range members {
		if m != g.Status.Primary && !synchronized(sec[m]) {
			return fmt.Sprintf("replica %s is not SYNCHRONIZED on the primary", m)
		}
	}
	if held, err := r.leaseHeld(ctx, g.Namespace, BackupLeaseName(g)); err != nil || held {
		return "the backup job holds " + BackupLeaseName(g)
	}
	if spec := g.Spec.Placement.Members; len(spec) > 0 {
		// a fixed placement changes only toward the person's list
		if (to != "" && !slices.Contains(spec, to)) || (from != "" && slices.Contains(spec, from)) {
			return fmt.Sprintf("the placement is fixed by spec (%s); only changes toward that list are executed", strings.Join(spec, ", "))
		}
	}
	switch kind {
	case sqlv1alpha1.CopyChangeAdd:
		if len(members) >= 3 {
			return fmt.Sprintf("the group already has %d copies", len(members))
		}
	case sqlv1alpha1.CopyChangeRemove:
		if len(members) <= 2 {
			return fmt.Sprintf("the group has %d copies; it never goes below 2", len(members))
		}
	}
	if msg := st.fromRefused(gi, kind, from); msg != "" {
		return msg
	}
	if to == "" {
		return ""
	}
	if msg := r.targetRefused(ctx, st, to); msg != "" {
		if !st.refusalGroupWide {
			st.refusalAbout = to // the refusal is about this target: back off from it only
		}
		return msg
	}
	return ""
}

// fromRefused checks the member a copy is removed from.
func (st *state) fromRefused(gi *GroupInfo, kind, from string) string {
	members := st.g.Status.Placement.Members
	if from != "" {
		if !slices.Contains(members, from) {
			return fmt.Sprintf("%s holds no copy of the group", from)
		}
		if msg := st.removeReady(gi, from); msg != "" && kind == sqlv1alpha1.CopyChangeRemove {
			return msg
		}
		if from == st.g.Status.Primary {
			return fmt.Sprintf("%s is the primary; a planned move off it comes first", from)
		}
	}
	return ""
}

// targetRefused checks the member that receives the new copy.
func (r *Reconciler) targetRefused(ctx context.Context, st *state, to string) string {
	g := st.g
	if slices.Contains(g.Status.Placement.Members, to) {
		return fmt.Sprintf("%s already holds a copy", to)
	}
	if !MemberActive(st.set, to) {
		return fmt.Sprintf("%s is not an Active member of SQLInstanceSet %s (joining, draining, drained or not listed)", to, st.set.Name)
	}
	for _, rm := range st.set.Status.RemovedMembers {
		if rm.Name == to {
			return fmt.Sprintf("%s was removed from the set", to)
		}
	}
	r.observeMember(ctx, st, to)
	snap := st.snaps[to]
	switch {
	case snap == nil:
		return fmt.Sprintf("%s cannot be read", to)
	case !st.configured[to]:
		return fmt.Sprintf("%s is not reachable and configured (instance set)", to)
	case snap.Groups[st.ag] != nil:
		return fmt.Sprintf("%s already has an availability group named %s; the operator never drops it", to, st.ag)
	}
	if _, ok := snap.Databases[g.Spec.DatabaseName]; ok {
		return fmt.Sprintf("a database named %s already exists on %s; the operator never drops or overwrites it (stale-copy check)", g.Spec.DatabaseName, to)
	}
	return r.targetCapacity(ctx, st, to)
}

// seedingSteps are the steps of a change whose new copy is not on its target's disk yet.
var seedingSteps = map[string]bool{sqlv1alpha1.CopyStepPlanned: true, sqlv1alpha1.CopyStepAddReplica: true,
	sqlv1alpha1.CopyStepJoin: true, sqlv1alpha1.CopyStepSeeding: true}

// databaseSizeMB is g's database size (data + log allocated) as the member holding its primary
// shows it in this pass's snapshot; ok=false when it was not read.
func (st *state) databaseSizeMB(g *sqlv1alpha1.SQLDatabaseGroup, primary string) (int64, bool) {
	snap := st.snaps[primary]
	if snap == nil {
		return 0, false
	}
	db, ok := snap.Databases[g.Spec.DatabaseName]
	return db.SizeMB, ok
}

// groupSizeMB reads another group's database size on its recorded primary (the shared snapshot
// cache: no extra batch when that member was read in this period).
func (r *Reconciler) groupSizeMB(ctx context.Context, st *state, o *sqlv1alpha1.SQLDatabaseGroup) (int64, bool) {
	if mb, ok := st.databaseSizeMB(o, o.Status.Primary); ok {
		return mb, true
	}
	for _, ms := range st.set.Status.Members {
		if ms.Name != o.Status.Primary || ms.PodIP == "" {
			continue
		}
		snap, err := r.Snapshots.Snapshot(ctx, instanceset.Target{Host: ms.PodIP, Port: SQLPort, User: "sa", Password: st.pw})
		if err != nil {
			return 0, false
		}
		db, ok := snap.Databases[o.Spec.DatabaseName]
		return db.SizeMB, ok
	}
	return 0, false
}

// Capacity limits of a copy target (design 5.3 Planned preconditions; spec.rebalance).
const (
	defaultMaxDataVolumePercent = 75
	defaultMaxCopiesPerMember   = 100
	// freeMargin: the target's free space must hold the database this many times over.
	freeMargin = 1.5
)

// VolumeSQL reads the data volume of an instance (the volume of master's data file, where the
// databases are): total and available bytes.
const VolumeSQL = `SET NOCOUNT ON;
SELECT TOP (1) CAST(vs.total_bytes AS nvarchar(30)), CAST(vs.available_bytes AS nvarchar(30))
FROM sys.master_files AS f CROSS APPLY sys.dm_os_volume_stats(f.database_id, f.file_id) AS vs
WHERE f.database_id = 1 AND f.type = 0;`

// ReadVolume returns a member's data volume (total, available bytes); ok=false when unknown.
func ReadVolume(ctx context.Context, q Querier, t instanceset.Target) (total, avail int64, ok bool) {
	if q == nil {
		return 0, 0, false
	}
	rows, err := q.Query(ctx, t, VolumeSQL)
	if err != nil || len(rows) == 0 || len(rows[0]) < 2 {
		return 0, 0, false
	}
	total, err1 := strconv.ParseInt(rows[0][0], 10, 64)
	avail, err2 := strconv.ParseInt(rows[0][1], 10, 64)
	if err1 != nil || err2 != nil || total <= 0 {
		return 0, 0, false
	}
	return total, avail, true
}

// targetCapacity refuses a target that holds spec.rebalance.maxCopiesPerMember copies, or whose
// data volume (read from the target itself) is unknown, cannot hold the database freeMargin times
// over, or would be fuller than spec.rebalance.maxDataVolumePercent with it (review of #53).
func (r *Reconciler) targetCapacity(ctx context.Context, st *state, to string) string {
	maxPct, maxCopies := int64(defaultMaxDataVolumePercent), defaultMaxCopiesPerMember
	if rb := st.set.Spec.Rebalance; rb != nil {
		if rb.MaxDataVolumePercent > 0 {
			maxPct = int64(rb.MaxDataVolumePercent)
		}
		if rb.MaxCopiesPerMember > 0 {
			maxCopies = int(rb.MaxCopiesPerMember)
		}
	}
	list := &sqlv1alpha1.SQLDatabaseGroupList{}
	if err := r.reader().List(ctx, list, client.InNamespace(st.g.Namespace)); err != nil {
		return "the groups of the set cannot be listed: " + err.Error()
	}
	copies := 0
	var incoming []*sqlv1alpha1.SQLDatabaseGroup
	for i := range list.Items {
		o := &list.Items[i]
		if o.Spec.InstanceSet != st.set.Name {
			continue
		}
		if holdsReplica(o, st.set, to) {
			copies++
		}
		// another open change still seeding a copy onto the same target takes its space too
		if p := o.Status.Placement; o.Name != st.g.Name && p != nil && p.Change != nil && p.Change.To == to && seedingSteps[p.Change.Step] {
			incoming = append(incoming, o)
		}
	}
	if copies >= maxCopies {
		return fmt.Sprintf("%s holds %d copies (spec.rebalance.maxCopiesPerMember %d)", to, copies, maxCopies)
	}
	sizeMB, ok := st.databaseSizeMB(st.g, st.g.Status.Primary)
	if !ok {
		st.refusalGroupWide = true // about this group's own database, not the target
		return fmt.Sprintf("the size of %s cannot be read on the primary %s; a copy of unknown size is not seeded", st.g.Spec.DatabaseName, st.g.Status.Primary)
	}
	var others []string
	for _, o := range incoming {
		mb, known := r.groupSizeMB(ctx, st, o)
		if !known {
			return fmt.Sprintf("%s is already receiving a copy of %s whose size cannot be read; a second copy waits", to, o.Spec.DatabaseName)
		}
		sizeMB += mb
		others = append(others, fmt.Sprintf("%s %d MB", o.Name, mb))
	}
	total, avail, ok := ReadVolume(ctx, r.Query, st.targets[to])
	if !ok {
		return fmt.Sprintf("the data volume of %s cannot be read (sys.dm_os_volume_stats); a copy is not seeded onto a disk whose free space is unknown", to)
	}
	size := sizeMB << 20
	pending := ""
	if len(others) > 0 {
		pending = " (with the copies still seeding onto it: " + strings.Join(others, ", ") + ")"
	}
	if float64(avail) < float64(size)*freeMargin {
		return fmt.Sprintf("%s has %d MB free on its data volume; the database%s (%d MB) needs %.1f times that", to, avail>>20, pending, sizeMB, freeMargin)
	}
	if pct := (total - avail + size) * 100 / total; pct > maxPct {
		return fmt.Sprintf("%s's data volume would be %d%% full with the copy (spec.rebalance.maxDataVolumePercent %d)", to, pct, maxPct)
	}
	return ""
}

// copyDriftIgnores are the members whose replica may or may not be defined while a change runs.
func (st *state) copyDriftIgnores() map[string]bool {
	out := map[string]bool{}
	if c := st.copyChange(); c != nil {
		for _, m := range []string{c.To, c.From} {
			if m != "" {
				out[m] = true
				out[instanceset.PodName(st.set, m)] = true
			}
		}
	}
	return out
}
