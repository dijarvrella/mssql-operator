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
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
)

// Design 18 section 3: a placement set gets the pool selector with the member's override, the
// placement's tolerations, OnePerNode (required) or Preferred anti-affinity, and safe-to-evict=false
// in the pod template (R4). Without placement nothing of it appears (golden test for the bytes).
func TestPlacementScheduling(t *testing.T) {
	s := newTestSet("sqlop")
	sts := BuildStatefulSet(s, s.Spec.Members[0])
	if _, ok := sts.Spec.Template.Annotations[SafeToEvictAnnotation]; ok {
		t.Fatalf("a set without placement must not get the autoscaler annotation (it would restart every member)")
	}

	s.Spec.Placement = poolPlacement()
	s.Spec.Members[0].NodeSelector = map[string]string{"node.k8s.ovh/type": "standard"}
	s.Spec.Members[1].NodeSelector = nil
	a := BuildStatefulSet(s, s.Spec.Members[0]).Spec.Template
	b := BuildStatefulSet(s, s.Spec.Members[1]).Spec.Template
	if a.Annotations[SafeToEvictAnnotation] != SafeToEvictNever || b.Annotations[SafeToEvictAnnotation] != SafeToEvictNever {
		t.Fatalf("safe-to-evict must be in the template: %v", a.Annotations)
	}
	if a.Spec.NodeSelector["workload"] != testPool || a.Spec.NodeSelector["node.k8s.ovh/type"] != "standard" || len(a.Spec.NodeSelector) != 2 {
		t.Fatalf("pool selector with the member override expected: %v", a.Spec.NodeSelector)
	}
	if len(b.Spec.NodeSelector) != 1 || b.Spec.NodeSelector["workload"] != testPool {
		t.Fatalf("pool selector expected: %v", b.Spec.NodeSelector)
	}
	if len(a.Spec.Tolerations) != 1 || a.Spec.Tolerations[0].Value != testPool {
		t.Fatalf("placement tolerations expected: %v", a.Spec.Tolerations)
	}
	if aa := a.Spec.Affinity.PodAntiAffinity; len(aa.RequiredDuringSchedulingIgnoredDuringExecution) != 1 || len(aa.PreferredDuringSchedulingIgnoredDuringExecution) != 0 {
		t.Fatalf("OnePerNode is required anti-affinity: %+v", aa)
	}
	if s.Spec.Members[0].NodeSelector["workload"] != "" || s.Spec.Placement.NodeSelector["node.k8s.ovh/type"] != "" {
		t.Fatalf("rendering must not write into the spec")
	}

	s.Spec.Placement.Spread = sqlv1alpha1.SpreadPreferred
	s.Spec.Placement.Tolerations = nil
	p := BuildStatefulSet(s, s.Spec.Members[1]).Spec.Template
	aa := p.Spec.Affinity.PodAntiAffinity
	if len(aa.RequiredDuringSchedulingIgnoredDuringExecution) != 0 || len(aa.PreferredDuringSchedulingIgnoredDuringExecution) != 1 ||
		aa.PreferredDuringSchedulingIgnoredDuringExecution[0].Weight != 100 ||
		aa.PreferredDuringSchedulingIgnoredDuringExecution[0].PodAffinityTerm.TopologyKey != "kubernetes.io/hostname" {
		t.Fatalf("Preferred is preferred anti-affinity on the host name: %+v", aa)
	}
	if len(p.Spec.Tolerations) != 1 || p.Spec.Tolerations[0].Value != "sqlop" {
		t.Fatalf("without placement tolerations, spec.tolerations apply: %v", p.Spec.Tolerations)
	}
}

func invalid(s *sqlv1alpha1.SQLInstanceSet) {
	apimeta.SetStatusCondition(&s.Status.Conditions, metav1.Condition{Type: CondValid, Status: metav1.ConditionFalse, Reason: "SpecInvalid"})
}

func accepted(s *sqlv1alpha1.SQLInstanceSet, gen int64) {
	apimeta.SetStatusCondition(&s.Status.Conditions, metav1.Condition{Type: CondValid, Status: metav1.ConditionTrue, Reason: "SpecValid",
		ObservedGeneration: gen})
}

// Review of PR #52 (blocker): the spec reaches the other controllers only once the set controller
// accepted THIS generation; before that, and while it is invalid, they work with the last valid
// members. A name in the spec but not in a non-empty status is Joining.
func TestEffectiveAndServingMembers(t *testing.T) {
	s := newTestSet("sqlop")
	if eff := EffectiveMembers(s); len(eff) != 3 {
		t.Fatalf("a set never observed: its spec is the effective list: %+v", eff)
	}
	if got := ServingMembers(s); len(got) != 0 || Placeable(s, "a") {
		t.Fatalf("a member without a status entry is Joining (one rule with the groups' MemberActive): %v", got)
	}
	s.Generation = 5
	s.Status.Members = []sqlv1alpha1.MemberStatus{{Name: "a"}, {Name: "b"}, {Name: "c"}}
	s.Spec.Members[2].Name = "x"
	accepted(s, 4) // stale: the edit (generation 5) is not accepted yet
	if got := ServingMembers(s); !slices.Equal(got, []string{"a", "b", "c"}) {
		t.Fatalf("an edit not accepted yet must not reach the groups: %v", got)
	}
	accepted(s, 5)
	if eff := EffectiveMembers(s); len(eff) != 3 || eff[2].Name != "x" {
		t.Fatalf("an accepted spec is used as written: %+v", eff)
	}
	if got := ServingMembers(s); !slices.Equal(got, []string{"a", "b"}) {
		t.Fatalf("x is in the spec but not yet in the status: Joining, not serving: %v", got)
	}
	invalid(s)
	eff := EffectiveMembers(s)
	if len(eff) != 3 || eff[2].Name != "c" || eff[2].NodeSelector != nil || eff[0].NodeSelector["sqlop.digitaldisruptors.tech/member"] != "a" {
		t.Fatalf("an invalid spec: the last valid members, with their spec entry where the name is unchanged: %+v", eff)
	}

	s = newTestSet("sqlop")
	withMembers(s, 4)
	s.Status.Members = []sqlv1alpha1.MemberStatus{{Name: "a"}, {Name: "b", Phase: sqlv1alpha1.MemberActive}, {Name: "c", Phase: sqlv1alpha1.MemberDraining}}
	accepted(s, 0)
	if !IsJoining(s, "d") || IsJoining(s, "a") || IsJoining(s, "c") {
		t.Fatalf("a spec member not yet in status is Joining")
	}
	if got := ServingMembers(s); !slices.Equal(got, []string{"a", "b", "c"}) {
		t.Fatalf("serving members leave Joining out: %v", got)
	}
	if got := PlaceableMembers(s); !slices.Equal(got, []string{"a", "b"}) {
		t.Fatalf("placeable members leave Joining and Draining out: %v", got)
	}
	s.Status.Members = append(s.Status.Members, sqlv1alpha1.MemberStatus{Name: "d", Phase: sqlv1alpha1.MemberJoining})
	if !IsJoining(s, "d") || Placeable(s, "d") {
		t.Fatalf("a Joining member is not placeable")
	}
}

func TestInitPhase(t *testing.T) {
	now := time.Date(2026, 11, 24, 12, 0, 0, 0, time.UTC)
	for _, c := range []struct {
		name              string
		known, setExisted bool
		want              sqlv1alpha1.MemberPhase
	}{
		{"member of a new set", false, false, sqlv1alpha1.MemberActive},
		{"member of an existing set, older operator", true, true, sqlv1alpha1.MemberActive},
		{"member appended to a running set", false, true, sqlv1alpha1.MemberJoining},
	} {
		ms := sqlv1alpha1.MemberStatus{}
		initPhase(&ms, c.known, c.setExisted, now)
		if ms.Phase != c.want {
			t.Errorf("%s: phase %q, want %q", c.name, ms.Phase, c.want)
		}
	}
	ms := sqlv1alpha1.MemberStatus{Phase: sqlv1alpha1.MemberDraining}
	initPhase(&ms, false, true, now)
	if ms.Phase != sqlv1alpha1.MemberDraining {
		t.Fatalf("a recorded phase is kept")
	}
}

// Design 18, 4.3: the add-member gate.
func TestJoinGate(t *testing.T) {
	s := newTestSet("sqlop")
	withMembers(s, 4)
	healthy := MemberView{StatefulSetExists: true, PodExists: true, Ready: true, Reachable: true, Configured: true}
	statuses := func() []sqlv1alpha1.MemberStatus {
		return []sqlv1alpha1.MemberStatus{{Name: "a", Phase: sqlv1alpha1.MemberActive, Configured: true},
			{Name: "b", Phase: sqlv1alpha1.MemberActive, Configured: true}, {Name: "c", Phase: sqlv1alpha1.MemberActive, Configured: true},
			{Name: "d", Phase: sqlv1alpha1.MemberJoining, Configured: true, CredentialHash: "h"}}
	}
	views := []MemberView{healthy, healthy, healthy, healthy}
	acc := func() *sqlAccess {
		return &sqlAccess{certs: &corev1.ConfigMap{BinaryData: map[string][]byte{"a": []byte("1"), "b": []byte("2"), "c": []byte("3"), "d": []byte("4")}},
			versions: map[string]string{"a": "17.0.1", "b": "17.0.1", "c": "17.0.1", "d": "17.0.1"}}
	}
	if why := joinGate(s, statuses(), views, 3, acc()); why != "" {
		t.Fatalf("a healthy, trusted member must pass: %s", why)
	}
	cases := map[string]struct {
		mutate func(st []sqlv1alpha1.MemberStatus, v []MemberView, a *sqlAccess, s *sqlv1alpha1.SQLInstanceSet)
		want   string
	}{
		"not ready": {func(_ []sqlv1alpha1.MemberStatus, v []MemberView, _ *sqlAccess, _ *sqlv1alpha1.SQLInstanceSet) {
			v[3].Ready = false
		}, "ready, reachable and configured"},
		"no certificate": {func(_ []sqlv1alpha1.MemberStatus, _ []MemberView, a *sqlAccess, _ *sqlv1alpha1.SQLInstanceSet) {
			delete(a.certs.BinaryData, "d")
		}, "certificate to be stored"},
		"not trusted yet": {func(st []sqlv1alpha1.MemberStatus, _ []MemberView, _ *sqlAccess, _ *sqlv1alpha1.SQLInstanceSet) {
			st[1].Configured = false
		}, "member b to trust"},
		"other build": {func(_ []sqlv1alpha1.MemberStatus, _ []MemberView, a *sqlAccess, _ *sqlv1alpha1.SQLInstanceSet) {
			a.versions["d"] = "17.0.2"
		}, "runs SQL Server 17.0.2"},
		"credential": {func(_ []sqlv1alpha1.MemberStatus, _ []MemberView, a *sqlAccess, _ *sqlv1alpha1.SQLInstanceSet) {
			a.credential = &Credential{URL: "s3://x/y", AccessKey: "k", SecretKey: "s"}
		}, "backup credential"},
		"resource governor": {func(_ []sqlv1alpha1.MemberStatus, _ []MemberView, _ *sqlAccess, s *sqlv1alpha1.SQLInstanceSet) {
			s.Spec.ResourceGovernor = &sqlv1alpha1.ResourceGovernorSpec{}
			s.Status.ResourceGovernor = &sqlv1alpha1.ResourceGovernorStatus{Members: []sqlv1alpha1.ResourceGovernorMemberStatus{{Name: "d", State: "Pending"}}}
		}, "Resource Governor (state Pending)"},
	}
	for name, c := range cases {
		st, v, a, set := statuses(), append([]MemberView(nil), views...), acc(), s.DeepCopy()
		c.mutate(st, v, a, set)
		if why := joinGate(set, st, v, 3, a); !strings.Contains(why, c.want) {
			t.Errorf("%s: want %q, got %q", name, c.want, why)
		}
	}
	// Another Joining member that is not configured does not hold this one back.
	st := statuses()
	st[2].Phase, st[2].Configured = sqlv1alpha1.MemberJoining, false
	if why := joinGate(s, st, views, 3, acc()); why != "" {
		t.Fatalf("a Joining peer must not block: %s", why)
	}
}

// A Joining member never blocks the rollout's health gate.
func TestRolloutGateIgnoresJoining(t *testing.T) {
	healthy := MemberView{Name: "a", StatefulSetExists: true, PodExists: true, Ready: true, Reachable: true, Configured: true, RevisionKnown: true, UpToDate: true}
	b, c := healthy, healthy
	b.Name, c.Name = "b", "c"
	b.UpToDate = false // outdated: the rollout wants to restart it
	pending := MemberView{Name: "d", StatefulSetExists: true, Joining: true, Primaries: -1}
	if d := PlanRollout([]MemberView{healthy, b, c, pending}, nil); d.Action != ActionStart || d.Member != "b" {
		t.Fatalf("a Pending Joining member must not hold the rollout: %+v", d)
	}
	pending.Joining = false
	if d := PlanRollout([]MemberView{healthy, b, c, pending}, nil); d.Action != ActionWait {
		t.Fatalf("an unhealthy Active member holds the rollout: %+v", d)
	}
}

func TestUnschedulableAndSharedNode(t *testing.T) {
	p := &corev1.Pod{Status: corev1.PodStatus{Conditions: []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionFalse,
		Reason: corev1.PodReasonUnschedulable, Message: "0/5 nodes are available: 3 Insufficient memory"}}}}
	if got := unschedulableReason(p); got != "0/5 nodes are available: 3 Insufficient memory" {
		t.Fatalf("reason %q", got)
	}
	p.Spec.NodeName = "n1"
	if unschedulableReason(p) != "" {
		t.Fatalf("a scheduled pod has no reason")
	}

	r := &Reconciler{}
	s := newTestSet("sqlop")
	r.reportScheduling(s, []sqlv1alpha1.MemberStatus{{Name: "a", Node: "n1"}, {Name: "b", Node: "n1"}, {Name: "c", Node: "n2"},
		{Name: "d", Scheduling: "0/5 nodes are available"}})
	if c := apimeta.FindStatusCondition(s.Status.Conditions, sqlv1alpha1.ConditionMemberUnschedulable); c == nil || c.Status != metav1.ConditionTrue ||
		!strings.Contains(c.Message, "d: 0/5 nodes are available") {
		t.Fatalf("MemberUnschedulable %+v", c)
	}
	if c := apimeta.FindStatusCondition(s.Status.Conditions, sqlv1alpha1.ConditionMembersShareNode); c == nil || c.Status != metav1.ConditionTrue ||
		!strings.Contains(c.Message, "a, b on n1") {
		t.Fatalf("MembersShareNode %+v", c)
	}
	r.reportScheduling(s, []sqlv1alpha1.MemberStatus{{Name: "a", Node: "n1"}, {Name: "b", Node: "n2"}})
	for _, typ := range []string{sqlv1alpha1.ConditionMemberUnschedulable, sqlv1alpha1.ConditionMembersShareNode} {
		if c := apimeta.FindStatusCondition(s.Status.Conditions, typ); c == nil || c.Status != metav1.ConditionFalse {
			t.Fatalf("%s must clear: %+v", typ, c)
		}
	}
}

// Review of PR #52: the probe's count of user databases outside a group leaves out the system
// databases and the operator's own (Resource Governor's probe database is on every member).
func TestStandaloneDatabasesLeaveOutOperatorDatabases(t *testing.T) {
	if !strings.Contains(standaloneDatabasesSQL, "database_id > 4") || !strings.Contains(standaloneDatabasesSQL, "group_database_id IS NULL") {
		t.Fatalf("system databases and group databases must not count: %s", standaloneDatabasesSQL)
	}
	if !strings.Contains(standaloneDatabasesSQL, "name NOT IN (N'sqlop_rgprobe')") || RGProbeDatabase != "sqlop_rgprobe" {
		t.Fatalf("the Resource Governor probe database must not count: %s", standaloneDatabasesSQL)
	}
}
