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
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/event"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
)

// SQLOP-48: the slow-member detector writes the set's status every few minutes; that must not queue
// the set's ~85 groups.
func TestSetHealthStatusQueuesNoGroup(t *testing.T) {
	old := &sqlv1alpha1.SQLInstanceSet{Status: sqlv1alpha1.SQLInstanceSetStatus{Members: []sqlv1alpha1.MemberStatus{{Name: "b", PodIP: "10.0.0.2"}}}}
	n := old.DeepCopy()
	n.Status.MemberHealth = []sqlv1alpha1.MemberHealthStatus{{Name: "b", Verdict: "Slow"}}
	n.Status.Conditions = []metav1.Condition{
		{Type: sqlv1alpha1.ConditionMemberSlow, Status: metav1.ConditionTrue, Reason: "Slow"},
		{Type: sqlv1alpha1.ConditionCommitPathReduced, Status: metav1.ConditionTrue, Reason: "AsynchronousCopies"},
	}
	if setChangeConcernsGroups().Update(event.UpdateEvent{ObjectOld: old, ObjectNew: n}) {
		t.Error("the detector's status write queues every group of the set")
	}
}
