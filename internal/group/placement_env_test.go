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
	"slices"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

const ipD = "10.2.0.14"

// overrideSet makes the reconciler read set (when non-nil) instead of the stored SQLInstanceSet:
// the set's member list is changed without depending on what the API's validation rules accept
// at the time (PR #48 keeps temporary refusals until recorded placement lands).
func (h *harness) overrideSet(set **sqlv1alpha1.SQLInstanceSet) {
	h.r.Client = interceptor.NewClient(k8sWatchClient, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if s, ok := obj.(*sqlv1alpha1.SQLInstanceSet); ok && *set != nil && key.Name == (*set).Name {
				(*set).DeepCopyInto(s)
				return nil
			}
			return c.Get(ctx, key, obj, opts...)
		},
	})
}

// healthyGroups bootstraps n groups (databases g0.. on b) and returns their names.
func (h *harness) healthyGroups(names ...string) {
	h.t.Helper()
	for _, n := range names {
		dbName := "OMS_" + n
		h.fake.addDBNamed(dbName)
		h.newGroup(n, "b", func(g *sqlv1alpha1.SQLDatabaseGroup) { g.Spec.DatabaseName = dbName })
	}
	for range 10 {
		for _, n := range names {
			h.reconcile(n)
		}
	}
	for _, n := range names {
		if g := h.group(n); g.Status.Phase != PhaseHealthy {
			h.t.Fatalf("%s not Healthy: %+v", n, g.Status)
		}
	}
}

type groupView struct {
	phase, primary string
	members        []string
	addrs          []string
	valid          string
}

func (h *harness) view(name string) groupView {
	g := h.group(name)
	v := groupView{phase: g.Status.Phase, primary: g.Status.Primary, addrs: addresses(h.slice(name))}
	if g.Status.Placement != nil {
		v.members = g.Status.Placement.Members
	}
	if c := cond(g, CondValid); c != nil {
		v.valid = string(c.Status)
	}
	return v
}

// Recorded placement (design 18 5.1, SQLOP-19 item 1): new groups record min(3, members) at
// bootstrap; a group bootstrapped by an older operator records the replicas its primary defines
// without any SQL; and renaming, removing or appending a member of the set changes no group's
// membership, health or client address, and sends no statement.
func TestEnvRecordedPlacementSurvivesSetMemberEdits(t *testing.T) {
	h := newHarness(t, "")
	names := []string{"g0", "g1", "g2"}
	h.healthyGroups(names...)
	for _, n := range names {
		g := h.group(n)
		p := g.Status.Placement
		if p == nil || !slices.Equal(p.Members, []string{"a", "b", "c"}) || p.Source != sqlv1alpha1.PlacementFromPlanner || p.PreferredPrimary != "b" {
			t.Fatalf("%s: placement at bootstrap %+v", n, p)
		}
	}

	// An older operator recorded nothing: the placement is recorded from the primary's replicas.
	g := h.group("g1")
	g.Status.Placement = nil
	if err := k8sClient.Status().Update(context.Background(), g); err != nil {
		t.Fatal(err)
	}
	before := len(h.fake.all())
	h.reconcileN("g1", 2)
	if p := h.group("g1").Status.Placement; p == nil || p.Source != sqlv1alpha1.PlacementObserved || !slices.Equal(p.Members, []string{"a", "b", "c"}) {
		t.Fatalf("observed placement %+v", p)
	}
	if got := h.fake.all()[before:]; len(got) != 0 {
		t.Fatalf("recording the placement sent statements: %v", got)
	}

	want := map[string]groupView{}
	for _, n := range names {
		want[n] = h.view(n)
	}
	var set *sqlv1alpha1.SQLInstanceSet
	h.overrideSet(&set)
	stored := &sqlv1alpha1.SQLInstanceSet{}
	if err := k8sClient.Get(context.Background(), client.ObjectKey{Name: "tier1", Namespace: h.ns}, stored); err != nil {
		t.Fatal(err)
	}
	// member d: a new, empty instance
	h.fake.add(ipD, instanceset.PodName(stored, "d"))
	edits := map[string]func(s *sqlv1alpha1.SQLInstanceSet){
		"rename c to x": func(s *sqlv1alpha1.SQLInstanceSet) {
			s.Spec.Members[2] = sqlv1alpha1.InstanceSetMember{Name: "x", NodeSelector: map[string]string{"m": "x"}}
		},
		"remove c": func(s *sqlv1alpha1.SQLInstanceSet) { s.Spec.Members = s.Spec.Members[:2] },
		"rename the primary's member b to y": func(s *sqlv1alpha1.SQLInstanceSet) {
			s.Spec.Members[1] = sqlv1alpha1.InstanceSetMember{Name: "y", NodeSelector: map[string]string{"m": "y"}}
		},
		"append d": func(s *sqlv1alpha1.SQLInstanceSet) {
			s.Spec.Members = append(s.Spec.Members, sqlv1alpha1.InstanceSetMember{Name: "d", NodeSelector: map[string]string{"m": "d"}})
			s.Status.Members = append(s.Status.Members, sqlv1alpha1.MemberStatus{Name: "d", PodIP: ipD, Ready: true, Reachable: true, Configured: true})
		},
	}
	for _, what := range []string{"rename c to x", "remove c", "rename the primary's member b to y", "append d"} {
		set = stored.DeepCopy()
		edits[what](set)
		before := len(h.fake.all())
		for range 4 {
			for _, n := range names {
				h.reconcile(n)
			}
		}
		for _, n := range names {
			if got := h.view(n); !slices.Equal(got.members, want[n].members) || got.phase != want[n].phase || got.primary != want[n].primary ||
				!slices.Equal(got.addrs, want[n].addrs) || got.valid != string(metav1.ConditionTrue) {
				t.Fatalf("%s: group %s changed: %+v, was %+v", what, n, got, want[n])
			}
		}
		if got := h.fake.all()[before:]; len(got) != 0 {
			t.Fatalf("%s: statements sent: %v", what, got)
		}
	}
	if got := h.fake.kinds(ipD); len(got) != 0 {
		t.Fatalf("statements on the appended member d: %v", got)
	}
}

// A new group on a 4-member set gets 3 copies (not 4): the preferred primary and the two members
// with the fewest copies.
func TestEnvBootstrapChoosesThreeOfFour(t *testing.T) {
	h := newHarness(t, "")
	set := h.group0Set()
	h.fake.add(ipD, instanceset.PodName(set, "d"))
	set.Spec.Members = append(set.Spec.Members, sqlv1alpha1.InstanceSetMember{Name: "d", NodeSelector: map[string]string{"m": "d"}})
	set.Status.Members = append(set.Status.Members, sqlv1alpha1.MemberStatus{Name: "d", PodIP: ipD, Ready: true, Reachable: true, Configured: true})
	cur := set
	h.overrideSet(&cur)
	h.healthyGroups("g0")
	p := h.group("g0").Status.Placement
	if p == nil || !slices.Equal(p.Members, []string{"a", "b", "c"}) {
		t.Fatalf("first group %+v", p)
	}
	h.healthyGroups("g1")
	// a, b, c hold one copy each, d none: d is chosen with b (the preferred primary) and a (name)
	if p := h.group("g1").Status.Placement; p == nil || !slices.Equal(p.Members, []string{"a", "b", "d"}) {
		t.Fatalf("second group %+v", p)
	}
	if got := h.fake.kinds(ipD); !slices.Contains(got, kJoin) {
		t.Fatalf("d not joined for g1: %v", got)
	}
}

func (h *harness) group0Set() *sqlv1alpha1.SQLInstanceSet {
	h.t.Helper()
	s := &sqlv1alpha1.SQLInstanceSet{}
	if err := k8sClient.Get(context.Background(), client.ObjectKey{Name: "tier1", Namespace: h.ns}, s); err != nil {
		h.t.Fatal(err)
	}
	return s
}

// Review of PR #53, major 1: a group recorded during a rejoin, between the ladder's REMOVE and ADD
// rungs, keeps the member being rejoined in its placement (the ladder only walks placement
// members; leaving it out would strand the rejoin).
func TestEnvObservedPlacementKeepsRejoiningMember(t *testing.T) {
	h := newHarness(t, "")
	h.healthyGroups("g0")
	g := h.group("g0")
	ag := AGName(g)
	h.fake.mu.Lock()
	p := h.fake.byHost[ipB].ags[ag]
	p.servers = slices.DeleteFunc(slices.Clone(p.servers), func(s string) bool { return s == instanceset.PodName(h.set, "c") })
	h.fake.mu.Unlock()
	g.Status.Placement = nil
	g.Status.Resync = []sqlv1alpha1.ReplicaRemedy{{Member: "c", Rung: RungRejoinDetach}}
	if err := k8sClient.Status().Update(context.Background(), g); err != nil {
		t.Fatal(err)
	}
	h.reconcile("g0")
	g = h.group("g0")
	if pl := g.Status.Placement; pl == nil || !slices.Equal(pl.Members, []string{"a", "b", "c"}) || pl.Source != sqlv1alpha1.PlacementObserved {
		t.Fatalf("placement recorded during a rejoin: %+v", pl)
	}
	if c := cond(g, CondBlocked); c != nil && c.Status == metav1.ConditionTrue && c.Reason == "MembershipChangeNotSupported" {
		t.Fatalf("the rejoining member reads as drift: %+v", c)
	}
}

// Review of PR #53, minor: a member the spec lists but the set has no status for yet (just
// appended) is Joining: a new group is not placed on it, and a move does not choose it.
func TestEnvJustAppendedMemberIsNotChosen(t *testing.T) {
	h := newHarness(t, "")
	set := h.group0Set()
	set.Spec.Members = append(set.Spec.Members, sqlv1alpha1.InstanceSetMember{Name: "a0", NodeSelector: map[string]string{"m": "a0"}})
	if MemberActive(set, "a0") || !MemberActive(set, "a") {
		t.Fatalf("MemberActive: a0 %v a %v", MemberActive(set, "a0"), MemberActive(set, "a"))
	}
	// a0 sorts before c (every member holds 0 copies) but has no status: the group goes to a, b, c
	cur := set
	h.overrideSet(&cur)
	h.healthyGroups("g0")
	if p := h.group("g0").Status.Placement; p == nil || !slices.Equal(p.Members, []string{"a", "b", "c"}) {
		t.Fatalf("placement %+v", p)
	}
}

// Review of PR #55, nit 1: the pass that records the placement judges the observation against the
// recorded members: a recorded replica that was not read leaves lastObserved as it was.
func TestEnvRecordingPassKeepsLastObservedWhenAReplicaIsUnread(t *testing.T) {
	h := newHarness(t, "")
	h.healthyGroups("g0")
	g := h.group("g0")
	before := g.Status.LastObserved.DeepCopy()
	g.Status.Placement = nil
	if err := k8sClient.Status().Update(context.Background(), g); err != nil {
		t.Fatal(err)
	}
	h.fake.mu.Lock()
	h.fake.byHost[ipC].down = true // c holds a replica but does not answer
	h.fake.mu.Unlock()
	h.now = h.now.Add(time.Hour)
	h.reconcile("g0")
	g = h.group("g0")
	if p := g.Status.Placement; p == nil || !slices.Equal(p.Members, []string{"a", "b", "c"}) {
		t.Fatalf("placement %+v", p)
	}
	if g.Status.LastObserved == nil || !g.Status.LastObserved.Equal(before) {
		t.Fatalf("lastObserved moved to %v although c was not read (was %v)", g.Status.LastObserved, before)
	}
	h.fake.mu.Lock()
	h.fake.byHost[ipC].down = false
	h.fake.mu.Unlock()
	h.reconcile("g0")
	if lo := h.group("g0").Status.LastObserved; lo == nil || !lo.Time.Equal(h.now) {
		t.Fatalf("lastObserved %v, want %v once every recorded replica was read", lo, h.now)
	}
}

// Review of PR #55, nit 3: only a rejoin rung adds a member the primary does not define; a
// leftover entry of another rung does not (the group would then block on drift).
func TestEnvObservedPlacementIgnoresNonRejoinEntries(t *testing.T) {
	h := newHarness(t, "")
	h.healthyGroups("g0")
	g := h.group("g0")
	ag := AGName(g)
	h.fake.mu.Lock()
	p := h.fake.byHost[ipB].ags[ag]
	p.servers = slices.DeleteFunc(slices.Clone(p.servers), func(s string) bool { return s == instanceset.PodName(h.set, "c") })
	h.fake.mu.Unlock()
	g.Status.Placement = nil
	g.Status.Resync = []sqlv1alpha1.ReplicaRemedy{{Member: "c", Rung: RungResume}}
	if err := k8sClient.Status().Update(context.Background(), g); err != nil {
		t.Fatal(err)
	}
	h.reconcile("g0")
	g = h.group("g0")
	if pl := g.Status.Placement; pl == nil || !slices.Equal(pl.Members, []string{"a", "b"}) {
		t.Fatalf("placement %+v", pl)
	}
	if c := cond(g, CondBlocked); c != nil && c.Status == metav1.ConditionTrue && c.Reason == "MembershipChangeNotSupported" {
		t.Fatalf("blocked on drift: %+v", c)
	}
}

// Review of PR #55, nit 2: an edit of a fixed group's list that the group does not act on is
// visible: condition PlacementDiffersFromSpec with both lists, and a warning event; cleared when
// the lists agree again.
func TestEnvPlacementDiffersFromSpec(t *testing.T) {
	h := newHarness(t, "")
	h.fake.addDB(ipB, stateONLINE)
	h.newGroup("g", "b", func(g *sqlv1alpha1.SQLDatabaseGroup) { g.Spec.Placement.Members = []string{"a", "b"} })
	h.reconcileN("g", 6)
	if c := cond(h.group("g"), CondPlacementDiffersFromSpec); c != nil && c.Status == metav1.ConditionTrue {
		t.Fatalf("set before any edit: %+v", c)
	}
	edit := func(ms ...string) {
		g := h.group("g")
		g.Spec.Placement.Members = ms
		if err := k8sClient.Update(context.Background(), g); err != nil {
			t.Fatal(err)
		}
		h.reconcileN("g", 2)
	}
	edit("a", "b", "c")
	c := cond(h.group("g"), CondPlacementDiffersFromSpec)
	if c == nil || c.Status != metav1.ConditionTrue || !strings.Contains(c.Message, "is a, b, c") || !strings.Contains(c.Message, "recorded on a, b") {
		t.Fatalf("condition %+v", c)
	}
	if !strings.Contains(h.rec.all(), CondPlacementDiffersFromSpec) {
		t.Fatalf("no event: %s", h.rec.all())
	}
	edit("b", "a")
	if c := cond(h.group("g"), CondPlacementDiffersFromSpec); c == nil || c.Status != metav1.ConditionFalse {
		t.Fatalf("not cleared: %+v", c)
	}
}
