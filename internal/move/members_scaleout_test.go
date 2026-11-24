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
	"slices"
	"testing"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
)

// A move without its own member list restores onto min(3, Active members), the preferred primary
// first, in the set's order: never every member, never a member just appended (no status yet,
// Joining), never a draining one; recorded members win once there are any.
func TestMembersScaleOut(t *testing.T) {
	set := &sqlv1alpha1.SQLInstanceSet{}
	for _, n := range []string{"a", "a0", "b", "c", "d"} {
		set.Spec.Members = append(set.Spec.Members, sqlv1alpha1.InstanceSetMember{Name: n})
	}
	for _, n := range []string{"a", "b", "c", "d"} { // a0 was just appended
		set.Status.Members = append(set.Status.Members, sqlv1alpha1.MemberStatus{Name: n})
	}
	set.Spec.Members[2].Drain = true // b
	mv := &sqlv1alpha1.SQLDatabaseMove{}
	mv.Spec.Group.PreferredPrimary = "d"
	if got := Members(mv, set); !slices.Equal(got, []string{"a", "c", "d"}) {
		t.Fatalf("chosen %v", got)
	}
	mv.Status.Members = []sqlv1alpha1.MoveMemberStatus{{Member: "b"}, {Member: "c"}, {Member: "d"}}
	if got := Members(mv, set); !slices.Equal(got, []string{"b", "c", "d"}) {
		t.Fatalf("recorded members must win: %v", got)
	}
	mv.Spec.Group.Members = []string{"a", "d"}
	if got := Members(mv, set); !slices.Equal(got, []string{"a", "d"}) {
		t.Fatalf("spec members must win: %v", got)
	}
}
