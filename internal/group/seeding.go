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
	"slices"
	"strings"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

// SeedLeaseDuration is the validity of the operator's seed Lease and of a seeding slot; both are
// renewed every reconcile while seeding runs (reconciles are at most 30 s apart).
const SeedLeaseDuration = 2 * time.Minute

// seedJoinGrace covers the time between JOIN and the first sys.dm_hadr_automatic_seeding row.
const seedJoinGrace = 2 * time.Minute

const (
	labelMember   = sqlv1alpha1.LabelMember
	labelSeedSlot = sqlv1alpha1.LabelSeedSlot
	operatorID    = "mssql-operator"
)

func maxSeeds(set *sqlv1alpha1.SQLInstanceSet) int {
	if n := int(set.Spec.Seeding.MaxConcurrentPerInstance); n > 0 {
		return n
	}
	return 2
}

func (r *Reconciler) leaseValid(l *coordinationv1.Lease) bool {
	if l.Spec.RenewTime == nil || l.Spec.LeaseDurationSeconds == nil {
		return false
	}
	return r.now().Before(l.Spec.RenewTime.Add(time.Duration(*l.Spec.LeaseDurationSeconds) * time.Second))
}

// seedingSlot decides whether a new automatic seed onto member may start now. The bound is
// authoritative: the group must take one of maxConcurrentPerInstance slot Leases of the member
// (create, or take over an expired one with the resourceVersion lock) before it JOINs; the API
// server serialises concurrent takers. No seed starts while the backup job holds its Lease.
func (r *Reconciler) seedingSlot(ctx context.Context, st *state, member string) (bool, string, error) {
	defer r.lockSet(st)() // the copy-change check reads other holders, then takes a slot (SQLOP-33)
	held, err := r.leaseHeld(ctx, st.g.Namespace, BackupLeaseName(st.g))
	if err != nil {
		return false, "", err
	}
	if held {
		return true, "the backup job holds " + BackupLeaseName(st.g) + "; seeding starts after the backup", nil
	}
	// SQLOP-24: no seed of any kind starts onto a member this process saw under pressure, and a
	// copy change's seed only when no other group seeds onto it (one at a time, whatever
	// maxConcurrentPerInstance allows: the slot Leases serialise two changes that passed seedGate
	// together)
	if why := r.underPressure(st, member); why != "" {
		return true, fmt.Sprintf("member %s is under pressure (%s); seeding onto it waits", member, why), nil
	}
	if c := st.copyChange(); c != nil && c.To == member {
		who, name, err := r.otherSlotHolder(ctx, st, member)
		if err != nil {
			return false, "", err
		}
		if who != "" {
			return true, fmt.Sprintf("%s holds seeding slot %s on %s; a copy change seeds onto a member only alone", who, name, member), nil
		}
	}
	max := maxSeeds(st.set)
	now := metav1.NewMicroTime(r.now())
	dur := int32(SeedLeaseDuration / time.Second)
	holder := st.g.Name
	var busy []string
	for i := range max {
		name := SeedSlotLeaseName(st.set.Name, member, i)
		l := &coordinationv1.Lease{}
		err := r.reader().Get(ctx, types.NamespacedName{Name: name, Namespace: st.g.Namespace}, l)
		switch {
		case apierrors.IsNotFound(err):
			l = &coordinationv1.Lease{
				ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: st.g.Namespace,
					Labels: map[string]string{LabelGroup: holder, labelMember: member, labelSeedSlot: "true"}},
				Spec: coordinationv1.LeaseSpec{HolderIdentity: &holder, LeaseDurationSeconds: &dur, AcquireTime: &now, RenewTime: &now},
			}
			decide(ctx) // a write decided from the snapshots: never from a stale view (SQLOP-33)
			if err := r.Create(ctx, l); err == nil {
				return false, "", nil
			} else if !apierrors.IsAlreadyExists(err) {
				return false, "", err
			}
			busy = append(busy, name+" (just taken)")
		case err != nil:
			return false, "", err
		case l.Spec.HolderIdentity != nil && *l.Spec.HolderIdentity == holder:
			return false, "", nil
		case !r.leaseValid(l):
			l.Labels = map[string]string{LabelGroup: holder, labelMember: member, labelSeedSlot: "true"}
			l.Spec = coordinationv1.LeaseSpec{HolderIdentity: &holder, LeaseDurationSeconds: &dur, AcquireTime: &now, RenewTime: &now}
			decide(ctx) // a write decided from the snapshots: never from a stale view (SQLOP-33)
			if err := r.Update(ctx, l); err == nil {
				return false, "", nil
			} else if !apierrors.IsConflict(err) {
				return false, "", err
			}
			busy = append(busy, name+" (just taken)")
		default:
			who := ""
			if l.Spec.HolderIdentity != nil {
				who = *l.Spec.HolderIdentity
			}
			busy = append(busy, name+" held by "+who)
		}
	}
	return true, fmt.Sprintf("all %d seeding slots of member %s are taken (spec.seeding.maxConcurrentPerInstance=%d): %v", max, member, max, busy), nil
}

// ensureSlot creates a seeding slot of m for this group in the first free index, or one past the
// limit (maxConcurrentPerInstance) when every slot is held: a seed that is already running is
// counted, never stopped, and no other holder's slot is taken over. nil when it already holds one.
func (r *Reconciler) ensureSlot(ctx context.Context, st *state, m string) (*coordinationv1.Lease, error) {
	now := metav1.NewMicroTime(r.now())
	dur := int32(SeedLeaseDuration / time.Second)
	holder := st.g.Name
	for i := 0; i <= maxSeeds(st.set); i++ {
		name := SeedSlotLeaseName(st.set.Name, m, i)
		l := &coordinationv1.Lease{}
		err := r.reader().Get(ctx, types.NamespacedName{Name: name, Namespace: st.g.Namespace}, l)
		switch {
		case apierrors.IsNotFound(err):
			l = &coordinationv1.Lease{
				ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: st.g.Namespace,
					Labels: map[string]string{LabelGroup: holder, labelMember: m, labelSeedSlot: "true"}},
				Spec: coordinationv1.LeaseSpec{HolderIdentity: &holder, LeaseDurationSeconds: &dur, AcquireTime: &now, RenewTime: &now},
			}
			decide(ctx) // a write decided from the snapshots: never from a stale view (SQLOP-33)
			if err := r.Create(ctx, l); err == nil {
				return l, nil
			} else if !apierrors.IsAlreadyExists(err) {
				return nil, err
			}
		case err != nil:
			return nil, err
		case l.Spec.HolderIdentity != nil && *l.Spec.HolderIdentity == holder:
			return nil, nil
		}
	}
	return nil, nil
}

func (r *Reconciler) leaseHeld(ctx context.Context, ns, name string) (bool, error) {
	l := &coordinationv1.Lease{}
	err := r.reader().Get(ctx, types.NamespacedName{Name: name, Namespace: ns}, l)
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return r.leaseValid(l), nil
}

// seedingMembers returns the members this group is seeding onto right now: being seeded or
// unclear (seedClassOf: an open row toward a member whose database is not joined on both views,
// or the views disagree), or joined less than seedJoinGrace ago (slot acquire time) and not
// SYNCHRONIZED yet. A member whose database is joined holds no slot and no seed Lease whatever
// rows are open (after a FORCE). ok=false when the primary was not observed (decide nothing).
func (st *state) seedingMembers(slots map[string]*coordinationv1.Lease, now time.Time) (map[string]bool, bool) {
	snap := st.snaps[st.g.Status.Primary]
	if snap == nil || snap.Groups[st.ag] == nil {
		return nil, false
	}
	sec := st.secondaryStates()
	out := map[string]bool{}
	for _, m := range st.members {
		if m == st.g.Status.Primary {
			continue
		}
		cls, why := st.seedClassOf(st.g.Status.Primary, m)
		switch cls {
		case seedYes:
			st.endUnclear(m)
			out[m] = true // being seeded: hold
			continue
		case seedUnclear:
			if st.holdUnclear(m, why, now) {
				out[m] = true // unclear: hold, at most maxLeaseHold per stretch
			}
			continue // released: no slot and no Lease, the join grace included
		}
		st.endUnclear(m)
		// the join grace bridges a JOIN that was sent until its seeding row appears; a member whose
		// last JOIN failed (status.joinAttempts) is not being seeded: no slot, no seed Lease during
		// its backoff
		if l := slots[m]; l != nil && l.Spec.AcquireTime != nil && now.Sub(l.Spec.AcquireTime.Time) < seedJoinGrace && sec[m].SyncState != stateSYNCED && st.joinAttempt(m) == nil {
			out[m] = true
		}
	}
	st.unclearCondition()
	return out, true
}

// holdUnclear: m reads unclear in this pass. Its stretch begins at the first such reading (wall
// clock) and ends with a clear one (endUnclear); the slot and the seed Lease are held for at most
// maxLeaseHold of it, then released for the rest of the stretch, with a warning event once.
// Holding protects a seed from a log backup; releasing protects the tenant's recovery point.
func (st *state) holdUnclear(m, why string, now time.Time) bool {
	u := st.unclear(m)
	if u == nil {
		st.g.Status.SeedingUnclear = append(st.g.Status.SeedingUnclear, sqlv1alpha1.UnclearSeeding{Member: m, Since: metav1.NewTime(now)})
		u = &st.g.Status.SeedingUnclear[len(st.g.Status.SeedingUnclear)-1]
	}
	if st.unclearWhy == nil {
		st.unclearWhy = map[string]string{}
	}
	st.unclearWhy[m] = why
	if u.Released {
		return false
	}
	if now.Sub(u.Since.Time) < maxLeaseHold {
		return true
	}
	u.Released = true
	st.events = append(st.events, [3]string{corev1.EventTypeWarning, "SeedingUnclearReleased", fmt.Sprintf(
		"%s read unclear for %s (%s): its seeding slot and the seed Lease are released, so log backups of %s run again. %s",
		m, maxLeaseHold, why, st.g.Spec.DatabaseName, unclearCheck(m))})
	return false
}

func unclearCheck(m string) string {
	return fmt.Sprintf("Check whether a seed really runs toward %s: the row's state on the primary (sys.dm_hadr_automatic_seeding) and "+
		"its transferred bytes (sys.dm_hadr_physical_seeding_stats). If it does, expect the next log backup to disturb it and %s to need a re-seed", m, m)
}

func (st *state) unclear(m string) *sqlv1alpha1.UnclearSeeding {
	for i := range st.g.Status.SeedingUnclear {
		if st.g.Status.SeedingUnclear[i].Member == m {
			return &st.g.Status.SeedingUnclear[i]
		}
	}
	return nil
}

// endUnclear ends m's unclear stretch (a clear reading: being seeded or not being seeded).
func (st *state) endUnclear(m string) {
	st.g.Status.SeedingUnclear = slices.DeleteFunc(st.g.Status.SeedingUnclear, func(u sqlv1alpha1.UnclearSeeding) bool { return u.Member == m })
}

// unclearCondition publishes which members read unclear in this pass, why, and until when their
// hold lasts (or that it was released, with what a person checks).
func (st *state) unclearCondition() {
	defer func() { st.unclearWhy = nil }()
	if len(st.unclearWhy) == 0 {
		if c := findCond(st.g, CondSeedingUnclear); c != nil && c.Status == metav1.ConditionTrue {
			setCond(st.g, CondSeedingUnclear, metav1.ConditionFalse, "None", "")
		}
		return
	}
	reason := "Holding"
	var parts []string
	for _, u := range st.g.Status.SeedingUnclear {
		why, ok := st.unclearWhy[u.Member]
		if !ok {
			continue
		}
		until := u.Since.Add(maxLeaseHold).UTC().Format(time.RFC3339)
		line := fmt.Sprintf("%s reads unclear since %s: %s; ", u.Member, u.Since.UTC().Format(time.RFC3339), why)
		if u.Released {
			reason = "HoldReleased"
			line += "its seeding slot and the seed Lease were released at " + until + " (log backups run); " + unclearCheck(u.Member)
		} else {
			line += "its seeding slot and the seed Lease are held until " + until
		}
		parts = append(parts, line)
	}
	setCond(st.g, CondSeedingUnclear, metav1.ConditionTrue, reason, strings.Join(parts, " | "))
}

// syncSeeding renews this group's seeding slots and its seed Lease while seeding actually runs and
// removes them otherwise. A member that is merely down or behind is not seeding: it neither holds
// a slot nor stops log backups.
func (r *Reconciler) syncSeeding(ctx context.Context, st *state) error {
	list := &coordinationv1.LeaseList{}
	if err := r.reader().List(ctx, list, client.InNamespace(st.g.Namespace), client.MatchingLabels{LabelGroup: st.g.Name, labelSeedSlot: "true"}); err != nil {
		return err
	}
	slots := map[string]*coordinationv1.Lease{}
	for i := range list.Items {
		l := &list.Items[i]
		if l.Spec.HolderIdentity != nil && *l.Spec.HolderIdentity == st.g.Name {
			slots[l.Labels[labelMember]] = l
		}
	}
	seeding, ok := st.seedingMembers(slots, r.now())
	if !ok {
		return nil
	}
	now := metav1.NewMicroTime(r.now())
	// A member being seeded by the definition without a slot of this group (its JOIN errored, its
	// slot was released, and the JOIN took effect a moment later) gets one again: it may exceed
	// the limit by that one seed; another member's slot is never taken for it.
	for m := range seeding {
		if cls, _ := st.seedClassOf(st.g.Status.Primary, m); slots[m] == nil && cls == seedYes { // never for "unclear"
			if l, err := r.ensureSlot(ctx, st, m); err != nil {
				return err
			} else if l != nil {
				slots[m] = l
			}
		}
	}
	for m, l := range slots {
		if seeding[m] {
			l.Spec.RenewTime = &now
			decide(ctx) // a write decided from the snapshots: never from a stale view (SQLOP-33)
			if err := r.Update(ctx, l); err != nil && !apierrors.IsConflict(err) {
				return err
			}
			continue
		}
		decide(ctx) // a write decided from the snapshots: never from a stale view (SQLOP-33)
		if err := r.Delete(ctx, l, client.Preconditions{ResourceVersion: &l.ResourceVersion}); err != nil && !apierrors.IsNotFound(err) && !apierrors.IsConflict(err) {
			return err
		}
	}
	// The seed Lease is also held while a rejoin runs from its tail backup to its attach (a log
	// backup in between makes the restore set longer; review item 2), bounded by maxLeaseHold; a
	// remedy waiting for a person holds nothing.
	hold, overdue := st.rejoinHoldsLease(r.now())
	if len(overdue) > 0 {
		setCond(st.g, CondSeedLeaseReleased, metav1.ConditionTrue, "MaxHoldReached", fmt.Sprintf(
			"the seed Lease is no longer held for the rejoin of %s: it ran past the maximum hold of %s; log backups of %s run again (a longer restore set is built from msdb)",
			strings.Join(overdue, ", "), maxLeaseHold, st.g.Spec.DatabaseName))
	} else if c := findCond(st.g, CondSeedLeaseReleased); c != nil && c.Status == metav1.ConditionTrue {
		setCond(st.g, CondSeedLeaseReleased, metav1.ConditionFalse, "None", "")
	}
	return r.syncSeedLease(ctx, st, len(seeding) > 0 || hold)
}

// syncSeedLease holds the seed Lease while this group is seeding and removes it otherwise. The log
// backup job (SQLOP-9) skips the database while the Lease is valid.
func (r *Reconciler) syncSeedLease(ctx context.Context, st *state, seeding bool) error {
	name := SeedLeaseName(st.g)
	l := &coordinationv1.Lease{}
	err := r.reader().Get(ctx, types.NamespacedName{Name: name, Namespace: st.g.Namespace}, l)
	exists := err == nil
	if err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	if !seeding {
		if exists && l.Labels[LabelGroup] == st.g.Name {
			decide(ctx) // a write decided from the snapshots: never from a stale view (SQLOP-33)
			return client.IgnoreNotFound(r.Delete(ctx, l))
		}
		return nil
	}
	now := metav1.NewMicroTime(r.now())
	dur := int32(SeedLeaseDuration / time.Second)
	holder := operatorID
	if !exists {
		l = &coordinationv1.Lease{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: st.g.Namespace, Labels: map[string]string{LabelGroup: st.g.Name}},
			Spec:       coordinationv1.LeaseSpec{HolderIdentity: &holder, LeaseDurationSeconds: &dur, AcquireTime: &now, RenewTime: &now},
		}
		decide(ctx) // a write decided from the snapshots: never from a stale view (SQLOP-33)
		return r.Create(ctx, l)
	}
	l.Spec.RenewTime = &now
	l.Spec.LeaseDurationSeconds = &dur
	decide(ctx) // a write decided from the snapshots: never from a stale view (SQLOP-33)
	return r.Update(ctx, l)
}

// Being seeded (review of PR #35). A member is BEING SEEDED when the primary has an open automatic
// seeding row toward it (no completion_time; any current_state except a terminal one, unknown
// states included; started after the member's last JOIN, minus 1 min of clock slack, the join time
// read from the member itself) AND its database is NOT yet joined to the group as BOTH views show
// it: the member's own (no local database-replica row, and the database absent, or RESTORING and
// not in the group) and the primary's (no row for it, or one NOT SYNCHRONIZING, not suspended,
// with no hardened LSN). A member whose database is joined (the primary shows it suspended,
// SYNCHRONIZING or SYNCHRONIZED, or with a hardened LSN, and the member reports the database in the
// group with its own row) is not being seeded, whatever rows are open: that is the old primary and
// the third replica after a FORCE_FAILOVER, toward which SQL Server opens new rows in
// CHECK_IF_SEEDING_NEEDED / CATCHUP, one of which stayed open past Done (run 44308245665, n = 1
// run, 3 moves). When the two views disagree or one cannot be read the answer is "unclear": the
// seeding slots and the seed Lease hold, and the ladder sends nothing to the member in that pass.
//
// UNVERIFIED on real SQL Server (the T01 capture samples it every second from each JOIN):
//   - which current_state values a genuine automatic seed passes through, and for how long;
//   - what the primary's and the member's DMVs show for the target during each of them (in
//     particular whether its database is in the group, group_database_id set, during CATCHUP);
//   - whether a seed target can ever show CONNECTED with SUSPEND_FROM_PARTNER;
//   - how long the rows opened at a FORCE stay open and whether they ever complete.
//
// Established (runs 44316883608, 44318389365, 44319913831, 44321328538: n = 4 runs, about 150 MB):
// a genuine seed goes PENDING, CHECK_IF_SEEDING_NEEDED, SENDING_FILE_LIST, LIMIT_CONCURRENT_BACKUPS
// (about 50 ms in all), SEEDING (1.4-2.6 s), JOIN (about 30 ms), CATCHUP (0.1-0.2 s), COMPLETED;
// meanwhile the primary shows it NOT SYNCHRONIZING, not suspended, and the member has no local row
// (or one INITIALIZING) with the database RESTORING. At a FORCE the row toward the replica that
// resumes ends CATCHUP -> COMPLETED in 3-5 s; the row toward the old primary stays
// CHECK_IF_SEEDING_NEEDED until the next FORCE (or the group's drop) and ends FAILED. Still thin:
// no sample of a seed target with a suspend reason (two samples per target).
type seedClass int

const (
	seedNo      seedClass = iota // not being seeded
	seedYes                      // being seeded
	seedUnclear                  // an open row, but the views disagree or one cannot be read
)

// seedTerminal are current_state values that end an operation (the snapshot reads open rows only).
var seedTerminal = map[string]bool{"COMPLETED": true, "FAILED": true}

// openSeedRow is the primary's open seeding row toward m of m's current incarnation.
func (st *state) openSeedRow(primary, m string) (SeedingInfo, bool) {
	ps := st.snaps[primary]
	if ps == nil || ps.Groups[st.ag] == nil {
		return SeedingInfo{}, false
	}
	row, ok := ps.Groups[st.ag].Seeding[instanceset.PodName(st.set, m)]
	if !ok || seedTerminal[row.State] {
		return SeedingInfo{}, false
	}
	if j := st.lastJoin(m); j != nil && !row.StartUTC.IsZero() && row.StartUTC.Before(j.At.Add(-time.Minute)) {
		return SeedingInfo{}, false // a row of an earlier incarnation
	}
	return row, true
}

// joinedView: 1 joined, 0 not joined, -1 unknown (unreadable or neither), 2 consistent with either
// (the primary's view decides), with what was seen.
func (st *state) ownJoined(m string) (int, string) {
	s := st.snaps[m]
	if s == nil {
		return -1, notReadable
	}
	local := ""
	if gi := s.Groups[st.ag]; gi != nil {
		local = gi.Local().SyncState
	}
	d, has := s.Databases[st.g.Spec.DatabaseName]
	desc := fmt.Sprintf("own row %s, database %s", nz(local, "none"), func() string {
		if !has {
			return "absent"
		}
		return fmt.Sprintf("%s in group %v", d.State, d.InGroup)
	}())
	switch {
	case local == syncINITIALIZING && (!has || d.State == stateRESTORING):
		// observed during SEEDING (run 44318389365): a local row INITIALIZING with the database
		// RESTORING, already in the group: still being seeded, not joined yet
		return 0, desc
	case local == syncNOT && has && d.State == stateRESTORING && d.InGroup:
		// observed during SEEDING (run 44328748099), but the same own view is what a joined
		// secondary can show after a FORCE (suspended, its copy RESTORING): it cannot tell the two
		// apart, so it defers to the primary's view (2)
		return 2, desc
	case local != "" && has && d.InGroup:
		return 1, desc
	case local == "" && (!has || (d.State == stateRESTORING && !d.InGroup)):
		return 0, desc
	}
	return -1, desc
}

func (st *state) primaryJoined(primary, m string) (int, string) {
	ps := st.snaps[primary]
	if ps == nil || ps.Groups[st.ag] == nil {
		return -1, notReadable
	}
	ri, ok := ps.Groups[st.ag].Replicas[instanceset.PodName(st.set, m)]
	if !ok {
		return 0, noRow
	}
	hardened := ri.LastHardened != "" && strings.TrimLeft(ri.LastHardened, "0") != ""
	if ri.Suspended || ri.SyncState == stateSYNCED || ri.SyncState == "SYNCHRONIZING" || hardened {
		return 1, ri.view()
	}
	return 0, ri.view()
}

// seedClassOf decides whether m is being seeded from primary; why describes the evidence.
func (st *state) seedClassOf(primary, m string) (seedClass, string) {
	row, ok := st.openSeedRow(primary, m)
	if !ok {
		return seedNo, ""
	}
	own, ownWhy := st.ownJoined(m)
	prim, primWhy := st.primaryJoined(primary, m)
	if own == 2 {
		own = prim // the member's own view is consistent with either: the primary's decides
	}
	joinAt := "join time unknown (no time filter)"
	if j := st.lastJoin(m); j != nil {
		joinAt = "joined " + j.At.UTC().Format(time.RFC3339)
	}
	why := fmt.Sprintf("open seeding row toward %s (state %s since %s; %s); its own view: %s; %s's view: %s",
		m, nz(row.State, "unknown"), row.StartUTC.Format(time.RFC3339), joinAt, ownWhy, primary, primWhy)
	switch {
	case own == 1 && prim == 1:
		return seedNo, why
	case own == 0 && prim == 0:
		return seedYes, why
	}
	return seedUnclear, why
}

// seedingStatus is what status.replicas[].seeding says (never "seeding" for a mere open row).
func (st *state) seedingStatus(primary, m string) string {
	cls, why := st.seedClassOf(primary, m)
	switch {
	case why == "":
		return ""
	case cls == seedYes:
		return "being seeded: " + why
	case cls == seedNo:
		return "not being seeded (database joined): " + why
	}
	return "unclear, held as being seeded for the seeding slots and the seed Lease: " + why
}

// lastJoin is when the operator last joined m (nil when it never did, e.g. a group adopted by an
// earlier version).
func (st *state) lastJoin(m string) *sqlv1alpha1.MemberJoin {
	for i := range st.g.Status.MemberJoins {
		if st.g.Status.MemberJoins[i].Member == m {
			return &st.g.Status.MemberJoins[i]
		}
	}
	return nil
}

// recordJoin records that the operator joins m in this pass (its new incarnation in the group),
// at the member's own SYSUTCDATETIME() read in this pass's snapshot. Without it the record is
// removed: a missing join time means no time filter.
func (st *state) recordJoin(m string) {
	var at time.Time
	if s := st.snaps[m]; s != nil {
		at = s.NowUTC
	}
	joins := st.g.Status.MemberJoins[:0:0]
	for _, j := range st.g.Status.MemberJoins {
		if j.Member != m {
			joins = append(joins, j)
		}
	}
	if !at.IsZero() {
		joins = append(joins, sqlv1alpha1.MemberJoin{Member: m, At: metav1.NewTime(at)})
	} else {
		// Safe (no time filter: an older row counts) but must be visible: an event now, and
		// status.replicas[].seeding says "join time unknown" while a row is open.
		st.events = append(st.events, [3]string{corev1.EventTypeWarning, "JoinTimeUnknown", fmt.Sprintf(
			"the instance time of %s could not be read in the pass that sends its JOIN (the snapshot's last result set was empty): no join time is recorded, so seeding rows of an earlier incarnation are not filtered out", m)})
	}
	st.g.Status.MemberJoins = joins
}
