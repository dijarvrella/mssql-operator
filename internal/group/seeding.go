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
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
)

// SeedLeaseDuration is the validity of the operator's seed Lease; it is renewed every reconcile
// while seeding runs (reconciles are at most 30 s apart).
const SeedLeaseDuration = 2 * time.Minute

// seedingOn counts the other groups of the set that are seeding onto member: their replica on it
// is joined but not yet SYNCHRONIZED (recorded state).
func (r *Reconciler) seedingOn(ctx context.Context, st *state, member string) (int, error) {
	list := &sqlv1alpha1.SQLDatabaseGroupList{}
	if err := r.reader().List(ctx, list, client.InNamespace(st.g.Namespace)); err != nil {
		return 0, err
	}
	n := 0
	for _, o := range list.Items {
		if o.Name == st.g.Name || o.Spec.InstanceSet != st.g.Spec.InstanceSet || seedingMode(&o) != sqlv1alpha1.SeedingAutomatic {
			continue
		}
		for _, rs := range o.Status.Replicas {
			if rs.Member == member && rs.Member != o.Status.Primary && rs.Joined && rs.SynchronizationState != stateSYNCED {
				n++
			}
		}
	}
	return n, nil
}

// seedingSlot decides whether a new automatic seed onto member may start now: below the set's
// per-member bound, and no backup of this database in progress (the backup job's Lease).
func (r *Reconciler) seedingSlot(ctx context.Context, st *state, member string) (bool, string, error) {
	max := int(st.set.Spec.Seeding.MaxConcurrentPerInstance)
	if max <= 0 {
		max = 2
	}
	n, err := r.seedingOn(ctx, st, member)
	if err != nil {
		return false, "", err
	}
	if n >= max {
		return true, fmt.Sprintf("%d seeding operations onto member %s already running (spec.seeding.maxConcurrentPerInstance=%d)", n, member, max), nil
	}
	held, err := r.leaseHeld(ctx, st.g.Namespace, BackupLeaseName(st.g))
	if err != nil {
		return false, "", err
	}
	if held {
		return true, "the backup job holds " + BackupLeaseName(st.g) + "; seeding starts after the backup", nil
	}
	return false, "", nil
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
	if l.Spec.RenewTime == nil || l.Spec.LeaseDurationSeconds == nil {
		return false, nil
	}
	return r.now().Before(l.Spec.RenewTime.Add(time.Duration(*l.Spec.LeaseDurationSeconds) * time.Second)), nil
}

// syncSeedLease holds the seed Lease while any automatically seeded secondary is joined but not
// SYNCHRONIZED, and removes it otherwise. The log backup job (SQLOP-9) skips the database while the
// Lease is valid; this replaces the DMV-based skip of the old CronJob as the primary signal.
func (r *Reconciler) syncSeedLease(ctx context.Context, st *state) error {
	seeding := false
	if seedingMode(st.g) == sqlv1alpha1.SeedingAutomatic {
		for _, ri := range st.secondaryStates() {
			if ri.SyncState != stateSYNCED {
				seeding = true
			}
		}
	}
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
	holder := "mssql-operator"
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
