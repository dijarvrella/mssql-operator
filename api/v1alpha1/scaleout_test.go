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

package v1alpha1

import (
	"encoding/json"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// The copy-change record survives a JSON round trip (it is what an operator restart resumes from)
// and its deep copy shares nothing with the original.
func TestGroupPlacementStatusRoundTripAndDeepCopy(t *testing.T) {
	now := metav1.Now().Rfc3339Copy()
	g := &SQLDatabaseGroup{Status: SQLDatabaseGroupStatus{Placement: &GroupPlacementStatus{
		Members: []string{"a", "b", "d"}, PreferredPrimary: "b", Source: PlacementFromPlanner,
		Change: &GroupCopyChange{Kind: CopyChangeMove, From: "c", To: "d", RequestedBy: CopyChangeByPlanner, RequestID: "r1",
			Step: CopyStepSeeding, Generation: 41, StartedAt: &now, StepStartedAt: &now,
			Seeding: &CopyChangeSeeding{Bytes: 10, Of: 100, Slot: "sqlop-seedslot-tier1-d-0"}},
		LastAbort: &CopyChangeAbort{To: "e", At: now, Reason: "seeding failed"},
	}}}
	raw, err := json.Marshal(g)
	if err != nil {
		t.Fatal(err)
	}
	back := &SQLDatabaseGroup{}
	if err := json.Unmarshal(raw, back); err != nil {
		t.Fatal(err)
	}
	p := back.Status.Placement
	if p == nil || p.Change == nil || p.Change.Step != CopyStepSeeding || p.Change.Generation != 41 || p.Change.Seeding.Of != 100 ||
		p.LastAbort.To != "e" || p.Source != PlacementFromPlanner || len(p.Members) != 3 {
		t.Fatalf("round trip lost data: %s", raw)
	}

	cp := g.DeepCopy()
	cp.Status.Placement.Members[0] = "x"
	cp.Status.Placement.Change.Seeding.Bytes = 99
	cp.Status.Placement.Change.Step = CopyStepRemoveSource
	cp.Status.Placement.LastAbort.Reason = "x"
	o := g.Status.Placement
	if o.Members[0] != "a" || o.Change.Seeding.Bytes != 10 || o.Change.Step != CopyStepSeeding || o.LastAbort.Reason != "seeding failed" {
		t.Fatalf("DeepCopy shares memory with the original")
	}
}

// An object stored before SQLOP-19 has none of the new fields; reading it gives nil/empty values,
// never defaults written into the object by the Go types.
func TestOldObjectsReadWithoutNewFields(t *testing.T) {
	set := &SQLInstanceSet{}
	if err := json.Unmarshal([]byte(`{"spec":{"members":[{"name":"a","nodeSelector":{"m":"a"}}]},"status":{"members":[{"name":"a"}]}}`), set); err != nil {
		t.Fatal(err)
	}
	if set.Spec.Placement != nil || set.Spec.Rebalance != nil || set.Spec.ScaleOut != nil || set.Status.Layout != nil ||
		set.Status.Members[0].Phase != "" || set.Status.Members[0].Copies != nil {
		t.Fatalf("new fields not empty on an old object: %+v", set)
	}
	raw, err := json.Marshal(set.Spec.Members[0])
	if err != nil {
		t.Fatal(err)
	}
	if string(raw) != `{"name":"a","nodeSelector":{"m":"a"}}` {
		t.Fatalf("a member serializes differently: %s", raw)
	}
}
