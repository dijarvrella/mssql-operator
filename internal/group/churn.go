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
// SQLOP-33 (hotfix 2, the predicate of b3f337b on e8ad3a4): the group controller watched its own
// groups without a predicate, so the status patch that ends every pass (lastObserved alone changes
// on a healthy group) queued the group again at once. With one worker and controller-runtime's
// priority queue, the groups in that loop kept the worker busy and the groups queued at low
// priority by the initial list were never reconciled (production 2026-12-18: 44 of 86 groups).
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
