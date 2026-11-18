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
	"strings"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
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
	held, err := r.leaseHeld(ctx, st.g.Namespace, BackupLeaseName(st.g))
	if err != nil {
		return false, "", err
	}
	if held {
		return true, "the backup job holds " + BackupLeaseName(st.g) + "; seeding starts after the backup", nil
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

// seedingMembers returns the members this group is seeding onto right now: the primary's
// sys.dm_hadr_automatic_seeding shows an operation without a completion time (bounded to
// MaxSeedHold in the query), or the member was joined less than seedJoinGrace ago (slot acquire
// time) and is not SYNCHRONIZED yet. ok=false when the primary was not observed (decide nothing).
func (st *state) seedingMembers(slots map[string]*coordinationv1.Lease, now time.Time) (map[string]bool, bool) {
	snap := st.snaps[st.g.Status.Primary]
	if snap == nil || snap.Groups[st.ag] == nil {
		return nil, false
	}
	gi := snap.Groups[st.ag]
	sec := st.secondaryStates()
	out := map[string]bool{}
	for _, m := range st.members {
		if m == st.g.Status.Primary {
			continue
		}
		if gi.SeedingTo[instanceset.PodName(st.set, m)] {
			out[m] = true
			continue
		}
		if l := slots[m]; l != nil && l.Spec.AcquireTime != nil && now.Sub(l.Spec.AcquireTime.Time) < seedJoinGrace && sec[m].SyncState != stateSYNCED {
			out[m] = true
		}
	}
	return out, true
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
	for m, l := range slots {
		if seeding[m] {
			l.Spec.RenewTime = &now
			if err := r.Update(ctx, l); err != nil && !apierrors.IsConflict(err) {
				return err
			}
			continue
		}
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
		return r.Create(ctx, l)
	}
	l.Spec.RenewTime = &now
	l.Spec.LeaseDurationSeconds = &dur
	return r.Update(ctx, l)
}
