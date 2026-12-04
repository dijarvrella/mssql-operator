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
	"sync"

	"k8s.io/apimachinery/pkg/api/equality"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
)

// ObservationOnly reports whether an update of a group changed nothing but what every pass reads
// again from the members: status.lastObserved (written by every pass that read all members) and
// the replicas' lastHardenedLSN (moves with every write of a live database). Nothing decides on
// such an update.
//
// SQLOP-33: the group controller watched its own groups without a predicate, so the status patch
// that ends every pass (lastObserved alone changes on a healthy group) queued the group again at
// once: 16 groups reconciled every ~3.3 s instead of every 30 s (production 2026-12-04, 116 of
// 127 watch events changed lastObserved only, the other 11 lastObserved and lastHardenedLSN), and
// each of those updates also queued every move that names the group.
func ObservationOnly(oldG, newG *sqlv1alpha1.SQLDatabaseGroup) bool {
	if oldG == nil || newG == nil {
		return false
	}
	return equality.Semantic.DeepEqual(withoutObservation(oldG), withoutObservation(newG))
}

func withoutObservation(g *sqlv1alpha1.SQLDatabaseGroup) *sqlv1alpha1.SQLDatabaseGroup {
	c := g.DeepCopy()
	c.ResourceVersion = ""
	c.ManagedFields = nil
	c.Status.LastObserved = nil
	for i := range c.Status.Replicas {
		c.Status.Replicas[i].LastHardenedLSN = ""
	}
	return c
}

// IgnoreObservationOnly drops group update events that are ObservationOnly. Every other change
// (spec, labels, annotations such as retry, reset-chain or move-primary-to, finalizers, the
// deletion, and any other status field: a transition step, the phase, the primary, a condition)
// still queues the group (or the moves that name it) at once.
func IgnoreObservationOnly() predicate.Predicate {
	return predicate.Funcs{
		UpdateFunc: func(e event.UpdateEvent) bool {
			o, ok1 := e.ObjectOld.(*sqlv1alpha1.SQLDatabaseGroup)
			n, ok2 := e.ObjectNew.(*sqlv1alpha1.SQLDatabaseGroup)
			if !ok1 || !ok2 {
				return true
			}
			return !ObservationOnly(o, n)
		},
	}
}

// setLocks serialises, per instance set, the few parts of a pass that read other groups (or their
// seeding slot Leases) and then act on what they read: taking or driving a copy change (one seed
// onto a member at a time, maxCopiesPerMember, the volume check), choosing a bootstrap placement
// (fewest copies) and taking a seeding slot. With one worker (before SQLOP-33) no two passes ran
// at once; with --group-concurrency above 1 these sections keep that guarantee. The rest of a pass
// (member reads, steps of the group's own transition, endpoint, logins) runs in parallel.
type setLocks struct {
	m sync.Map // "namespace/set" -> *sync.Mutex
}

// lockSet takes the lock of the group's instance set for the rest of the section and returns its
// release. A pass that already holds it (a section that calls another) gets a no-op release.
func (r *Reconciler) lockSet(st *state) func() {
	if st.setLocked {
		return func() {}
	}
	v, _ := r.sets.m.LoadOrStore(st.g.Namespace+"/"+st.g.Spec.InstanceSet, &sync.Mutex{})
	mu := v.(*sync.Mutex)
	mu.Lock()
	st.setLocked = true
	return func() {
		st.setLocked = false
		mu.Unlock()
	}
}
