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

package instanceset

import (
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
)

// withMembers gives the test set n members a, b, c, ... each pinned to its own node.
func withMembers(s *sqlv1alpha1.SQLInstanceSet, n int) {
	s.Spec.Members = nil
	for i := range n {
		name := string(rune('a' + i))
		s.Spec.Members = append(s.Spec.Members, sqlv1alpha1.InstanceSetMember{
			Name: name, NodeSelector: map[string]string{"sqlop.digitaldisruptors.tech/member": name}})
	}
}

// testPool is the label value of the test SQL node pool.
const testPool = "sql-ag"

func poolPlacement() *sqlv1alpha1.InstanceSetPlacement {
	return &sqlv1alpha1.InstanceSetPlacement{
		NodeSelector: map[string]string{"workload": testPool},
		Tolerations: []corev1.Toleration{{Key: "workload", Operator: corev1.TolerationOpEqual, Value: testPool,
			Effect: corev1.TaintEffectNoSchedule}},
	}
}

func hasProblem(problems []string, sub string) bool {
	for _, p := range problems {
		if strings.Contains(p, sub) {
			return true
		}
	}
	return false
}

// The scale-out member rules (accepted once the instance-set behaviour is built).
func TestValidateMembersScaleOut(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(s *sqlv1alpha1.SQLInstanceSet)
		want   string // "" = no problem
	}{
		{"three pinned members", func(*sqlv1alpha1.SQLInstanceSet) {}, ""},
		{"two members", func(s *sqlv1alpha1.SQLInstanceSet) { withMembers(s, 2) }, ""},
		{"sixteen members", func(s *sqlv1alpha1.SQLInstanceSet) { withMembers(s, 16) }, ""},
		{"one member", func(s *sqlv1alpha1.SQLInstanceSet) { withMembers(s, 1) }, "2 to 16 members, got 1"},
		{"seventeen members", func(s *sqlv1alpha1.SQLInstanceSet) { withMembers(s, 17) }, "2 to 16 members, got 17"},
		{"above maxMembers", func(s *sqlv1alpha1.SQLInstanceSet) {
			withMembers(s, 5)
			s.Spec.ScaleOut = &sqlv1alpha1.ScaleOutSpec{MaxMembers: 4}
		}, "exceed spec.scaleOut.maxMembers (4)"},
		{"duplicate name", func(s *sqlv1alpha1.SQLInstanceSet) { s.Spec.Members[2].Name = "a" }, "used twice"},
		{"pinned member without selector", func(s *sqlv1alpha1.SQLInstanceSet) { s.Spec.Members[1].NodeSelector = nil }, "needs a nodeSelector"},
		{"pinned members share a selector", func(s *sqlv1alpha1.SQLInstanceSet) {
			s.Spec.Members[1].NodeSelector = map[string]string{"sqlop.digitaldisruptors.tech/member": "a"}
		}, "same nodeSelector"},
		{"placement: members without selectors", func(s *sqlv1alpha1.SQLInstanceSet) {
			withMembers(s, 4)
			for i := range s.Spec.Members {
				s.Spec.Members[i].NodeSelector = nil
			}
			s.Spec.Placement = poolPlacement()
		}, ""},
		{"placement: overrides may repeat", func(s *sqlv1alpha1.SQLInstanceSet) {
			s.Spec.Placement = poolPlacement()
			for i := range s.Spec.Members {
				s.Spec.Members[i].NodeSelector = map[string]string{"node.k8s.ovh/type": "standard"}
			}
		}, ""},
		{"name of a removed member", func(s *sqlv1alpha1.SQLInstanceSet) {
			s.Status.RemovedMembers = []sqlv1alpha1.RemovedMember{{Name: "c", RemovedAt: metav1.Now()}}
		}, "belonged to a removed member"},
		{"member removed from the list", func(s *sqlv1alpha1.SQLInstanceSet) {
			s.Status.Members = []sqlv1alpha1.MemberStatus{{Name: "a"}, {Name: "b"}, {Name: "c"}}
			s.Spec.Members = s.Spec.Members[:2]
		}, `member "c" was removed from spec.members`},
		{"member renamed", func(s *sqlv1alpha1.SQLInstanceSet) {
			s.Status.Members = []sqlv1alpha1.MemberStatus{{Name: "a"}, {Name: "b"}, {Name: "c"}}
			s.Spec.Members[2].Name = "x"
		}, `member "c" was removed from spec.members`},
		{"member appended", func(s *sqlv1alpha1.SQLInstanceSet) {
			s.Status.Members = []sqlv1alpha1.MemberStatus{{Name: "a"}, {Name: "b"}, {Name: "c"}}
			withMembers(s, 4)
		}, ""},
	}
	for _, c := range cases {
		s := newTestSet("sqlop")
		c.mutate(s)
		p := ValidateMembers(s)
		switch {
		case c.want == "" && len(p) > 0:
			t.Errorf("%s: unexpected problems %v", c.name, p)
		case c.want != "" && !hasProblem(p, c.want):
			t.Errorf("%s: want a problem containing %q, got %v", c.name, c.want, p)
		}
	}
}

// SQLOP-19 STEP 3: 2..16 members and spec.placement are acted on; the planner's and SQLOP-20's
// settings are accepted.
func TestValidateAcceptsScaleOut(t *testing.T) {
	for _, n := range []int{2, 4, 16} {
		s := newTestSet("sqlop")
		withMembers(s, n)
		if p := Validate(s); len(p) != 0 {
			t.Errorf("%d members refused: %v", n, p)
		}
	}
	s := newTestSet("sqlop")
	s.Spec.Placement = poolPlacement()
	if p := Validate(s); len(p) != 0 {
		t.Errorf("placement refused: %v", p)
	}
	s = newTestSet("sqlop")
	one, settle := int32(1), int32(5)
	s.Spec.Rebalance = &sqlv1alpha1.RebalanceSpec{Enabled: true, MaxConcurrentMoves: 2, SettleSeconds: &settle}
	s.Spec.ScaleOut = &sqlv1alpha1.ScaleOutSpec{MaxMembers: 5}
	s.Spec.Maintenance.MaxCopyMovesPerWindow = &one
	s.Spec.Members[0].Drain = true
	if p := Validate(s); len(p) != 0 {
		t.Errorf("rebalance, scaleOut, window limits and drain must be accepted: %v", p)
	}
	// A Drained or Joining member may leave the list; an Active one may not.
	for phase, ok := range map[sqlv1alpha1.MemberPhase]bool{sqlv1alpha1.MemberDrained: true, sqlv1alpha1.MemberJoining: true,
		sqlv1alpha1.MemberActive: false, sqlv1alpha1.MemberDraining: false, "": false} {
		s := newTestSet("sqlop")
		s.Status.Members = []sqlv1alpha1.MemberStatus{{Name: "a", Phase: sqlv1alpha1.MemberActive}, {Name: "b", Phase: sqlv1alpha1.MemberActive},
			{Name: "c", Phase: sqlv1alpha1.MemberActive}, {Name: "d", Phase: phase}}
		if p := Validate(s); (len(p) == 0) != ok {
			t.Errorf("removing a member in phase %q: accepted=%v, want %v (%v)", phase, len(p) == 0, ok, p)
		}
	}
}

func TestScaleOutDefaults(t *testing.T) {
	s := newTestSet("sqlop")
	if Spread(s) != sqlv1alpha1.SpreadOnePerNode || MaxMembersOf(s) != 16 {
		t.Fatalf("defaults: spread %s, maxMembers %d", Spread(s), MaxMembersOf(s))
	}
	rb := Rebalance(s)
	if rb.Enabled || rb.MaxConcurrentMoves != 1 || *rb.SettleSeconds != 30 || rb.MaxDataVolumePercent != 75 || rb.MaxCopiesPerMember != 100 {
		t.Fatalf("rebalance defaults %+v", rb)
	}
	if p, c := WindowMoveLimits(s); p != 30 || c != 100 {
		t.Fatalf("window limits %d %d", p, c)
	}
	zero := int32(0)
	s.Spec.Placement = poolPlacement()
	s.Spec.Placement.Spread = sqlv1alpha1.SpreadPreferred
	s.Spec.Rebalance = &sqlv1alpha1.RebalanceSpec{Enabled: true, SettleSeconds: &zero, MaxCopiesPerMember: 7}
	s.Spec.Maintenance.MaxPrimaryMovesPerWindow = &zero
	rb = Rebalance(s)
	if Spread(s) != sqlv1alpha1.SpreadPreferred || !rb.Enabled || *rb.SettleSeconds != 0 || rb.MaxCopiesPerMember != 7 || rb.MaxConcurrentMoves != 1 {
		t.Fatalf("explicit values: spread %s, %+v", Spread(s), rb)
	}
	if p, _ := WindowMoveLimits(s); p != 0 {
		t.Fatalf("an explicit 0 primary moves per window must stay 0, got %d", p)
	}
	if s.Spec.Rebalance.MaxConcurrentMoves != 0 {
		t.Fatalf("Rebalance must not write the defaults into the spec")
	}
}

// A set that sets only the fields nobody acts on yet (planner and scale-out settings, window
// counters) and carries the new status fields renders exactly main's children.
func TestChildrenUnchangedByNewFields(t *testing.T) {
	s := newTestSet("sqlop")
	settle, lim := int32(10), int32(3)
	s.Spec.Rebalance = &sqlv1alpha1.RebalanceSpec{Enabled: true, MaxConcurrentMoves: 2, SettleSeconds: &settle,
		MaxDataVolumePercent: 70, MaxCopiesPerMember: 50}
	s.Spec.ScaleOut = &sqlv1alpha1.ScaleOutSpec{MaxMembers: 5}
	s.Spec.Maintenance.MaxPrimaryMovesPerWindow = &lim
	s.Spec.Maintenance.MaxCopyMovesPerWindow = &lim
	now := metav1.NewTime(time.Date(2026, 11, 24, 12, 0, 0, 0, time.UTC))
	copies := int32(6)
	s.Status.Members = []sqlv1alpha1.MemberStatus{{Name: "a", Phase: sqlv1alpha1.MemberActive, ActiveSince: &now, Pool: "sql-ag-r3-16", Copies: &copies}}
	s.Status.Layout = &sqlv1alpha1.LayoutStatus{Copies: map[string]int32{"a": 6}, Window: &sqlv1alpha1.LayoutWindow{Open: true, Until: &now}}
	s.Status.RemovedMembers = []sqlv1alpha1.RemovedMember{{Name: "z", RemovedAt: now}}
	compareGolden(t, "newTestSet with the SQLOP-19 fields nobody acts on", goldenChildren(t, s))
}

func TestDeepCopyNewFields(t *testing.T) {
	s := newTestSet("sqlop")
	settle := int32(10)
	s.Spec.Placement = poolPlacement()
	s.Spec.Rebalance = &sqlv1alpha1.RebalanceSpec{SettleSeconds: &settle}
	s.Status.Layout = &sqlv1alpha1.LayoutStatus{Copies: map[string]int32{"a": 1}}
	cp := s.DeepCopy()
	cp.Spec.Placement.NodeSelector["workload"] = "x"
	cp.Spec.Placement.Tolerations[0].Value = "x"
	*cp.Spec.Rebalance.SettleSeconds = 99
	cp.Status.Layout.Copies["a"] = 9
	if s.Spec.Placement.NodeSelector["workload"] != testPool || s.Spec.Placement.Tolerations[0].Value != testPool ||
		*s.Spec.Rebalance.SettleSeconds != 10 || s.Status.Layout.Copies["a"] != 1 {
		t.Fatalf("DeepCopy shares memory with the original")
	}
}
