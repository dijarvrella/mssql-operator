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

	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

// Review point 2 of design 18 (SQLOP-19): a member renamed in a stored spec makes the set invalid;
// the groups keep working from the last valid members: a healthy group stays Healthy, its address
// stays, nothing is sent, and a group that lists the old name explicitly stays valid.
func TestEnvInvalidSetKeepsGroupsWorking(t *testing.T) {
	h := newHarness(t, "")
	ctx := context.Background()
	h.fake.addDB(ipB, stateONLINE)
	h.newGroup("skoolkraft", "b", nil)
	h.reconcileN("skoolkraft", 8)
	g := h.group("skoolkraft")
	if g.Status.Phase != PhaseHealthy || g.Status.Primary != "b" {
		t.Fatalf("status %+v", g.Status)
	}
	addrs := addresses(h.slice("skoolkraft"))
	n := len(h.fake.all())

	set := &sqlv1alpha1.SQLInstanceSet{}
	key := types.NamespacedName{Name: "tier1", Namespace: h.ns}
	if err := k8sClient.Get(ctx, key, set); err != nil {
		t.Fatal(err)
	}
	set.Spec.Members[2].Name = "x"
	if err := k8sClient.Update(ctx, set); err != nil {
		t.Fatalf("the API stores a rename: %v", err)
	}
	apimeta.SetStatusCondition(&set.Status.Conditions, metav1.Condition{Type: instanceset.CondValid, Status: metav1.ConditionFalse,
		Reason: "SpecInvalid", Message: `member "c" was removed from spec.members`})
	if err := k8sClient.Status().Update(ctx, set); err != nil {
		t.Fatal(err)
	}

	h.reconcileN("skoolkraft", 4)
	g = h.group("skoolkraft")
	if g.Status.Phase != PhaseHealthy || g.Status.Primary != "b" {
		t.Fatalf("the group must stay Healthy on b: %+v", g.Status)
	}
	if c := cond(g, CondValid); c == nil || c.Status != metav1.ConditionTrue {
		t.Fatalf("the group must stay valid: %+v", c)
	}
	if got := addresses(h.slice("skoolkraft")); !slices.Equal(got, addrs) {
		t.Fatalf("the address must stay %v, got %v", addrs, got)
	}
	if all := h.fake.all(); len(all) != n {
		t.Fatalf("nothing may be sent: %v", all[n:])
	}
	if err := k8sClient.Get(ctx, key, set); err != nil {
		t.Fatal(err)
	}
	if got := Members(g, set); !slices.Equal(got, []string{"a", "b", "c"}) {
		t.Fatalf("default placement from the last valid members: %v", got)
	}
	fixed := g.DeepCopy()
	fixed.Spec.Placement.Members = []string{"a", "b", "c"}
	if p := Validate(fixed, set); len(p) != 0 {
		t.Fatalf("a group listing the old name stays valid while the set is invalid: %v", p)
	}
}

// Design 18, 7.1: drain progress from the groups' recorded state.
func TestEnvDrainProgress(t *testing.T) {
	h := newHarness(t, "")
	ctx := context.Background()
	h.fake.addDB(ipB, stateONLINE)
	h.newGroup("skoolkraft", "b", nil)
	h.reconcileN("skoolkraft", 8)
	set := &sqlv1alpha1.SQLInstanceSet{}
	if err := k8sClient.Get(ctx, types.NamespacedName{Name: "tier1", Namespace: h.ns}, set); err != nil {
		t.Fatal(err)
	}
	c := Coordinator{Reader: k8sClient, Writer: k8sClient, Now: func() time.Time { return h.now }}
	done, why, err := c.DrainProgress(ctx, set, "b")
	if err != nil || done || !strings.Contains(why, "1 primary replica(s) on b (skoolkraft); the rebalance planner moves them") {
		t.Fatalf("primary on b: %v %v %q", done, err, why)
	}
	if g := h.group("skoolkraft"); g.Annotations[AnnotationMovePrimaryOff] != "" {
		t.Fatalf("drain progress only reports; it requests no move: %v", g.Annotations)
	}
	done, why, err = c.DrainProgress(ctx, set, "a")
	if err != nil || done || !strings.Contains(why, "still hold a copy on a (skoolkraft)") {
		t.Fatalf("copy on a: %v %v %q", done, err, why)
	}
	done, why, err = c.DrainProgress(ctx, set, "z")
	if err != nil || !done || why != "" {
		t.Fatalf("nothing on z: %v %v %q", done, err, why)
	}
}

// Review of PR #52 (blocker): a spec edit (rename, removal, append) requeues every group at once,
// before the set controller has looked at it. Run the group pass first: the group keeps working
// from the last valid members (its address, health and no statement), because the stored Valid
// condition describes the previous generation.
func TestEnvGroupPassBeforeSetPass(t *testing.T) {
	h := newHarness(t, "")
	ctx := context.Background()
	h.fake.addDB(ipB, stateONLINE)
	h.newGroup("skoolkraft", "b", nil)
	h.reconcileN("skoolkraft", 8)
	key := types.NamespacedName{Name: "tier1", Namespace: h.ns}
	accept := func() {
		set := &sqlv1alpha1.SQLInstanceSet{}
		if err := k8sClient.Get(ctx, key, set); err != nil {
			t.Fatal(err)
		}
		apimeta.SetStatusCondition(&set.Status.Conditions, metav1.Condition{Type: instanceset.CondValid, Status: metav1.ConditionTrue,
			Reason: "SpecValid", ObservedGeneration: set.Generation})
		if err := k8sClient.Status().Update(ctx, set); err != nil {
			t.Fatal(err)
		}
	}
	edit := func(mutate func(*sqlv1alpha1.SQLInstanceSet)) {
		set := &sqlv1alpha1.SQLInstanceSet{}
		if err := k8sClient.Get(ctx, key, set); err != nil {
			t.Fatal(err)
		}
		mutate(set)
		if err := k8sClient.Update(ctx, set); err != nil {
			t.Fatal(err)
		}
	}
	threeMembers := func(s *sqlv1alpha1.SQLInstanceSet) {
		s.Spec.Members = []sqlv1alpha1.InstanceSetMember{{Name: "a", NodeSelector: map[string]string{"m": "a"}},
			{Name: "b", NodeSelector: map[string]string{"m": "b"}}, {Name: "c", NodeSelector: map[string]string{"m": "c"}}}
	}
	accept()
	h.reconcile("skoolkraft")
	addrs := addresses(h.slice("skoolkraft"))
	n := len(h.fake.all())
	for name, mutate := range map[string]func(*sqlv1alpha1.SQLInstanceSet){
		"rename c to x": func(s *sqlv1alpha1.SQLInstanceSet) { s.Spec.Members[2].Name = "x" },
		"remove c":      func(s *sqlv1alpha1.SQLInstanceSet) { s.Spec.Members = s.Spec.Members[:2] },
		"append d": func(s *sqlv1alpha1.SQLInstanceSet) {
			s.Spec.Members = append(s.Spec.Members, sqlv1alpha1.InstanceSetMember{Name: "d", NodeSelector: map[string]string{"m": "d"}})
		},
	} {
		edit(mutate)
		h.reconcileN("skoolkraft", 3)
		g := h.group("skoolkraft")
		if g.Status.Phase != PhaseHealthy || g.Status.Primary != "b" {
			t.Fatalf("%s: the group must stay Healthy on b: %+v", name, g.Status)
		}
		if c := cond(g, CondValid); c == nil || c.Status != metav1.ConditionTrue {
			t.Fatalf("%s: the group must stay valid: %+v", name, c)
		}
		if got := addresses(h.slice("skoolkraft")); !slices.Equal(got, addrs) {
			t.Fatalf("%s: the address must stay %v, got %v", name, addrs, got)
		}
		if all := h.fake.all(); len(all) != n {
			t.Fatalf("%s: nothing may be sent: %v", name, all[n:])
		}
		edit(threeMembers)
		accept()
	}
}

// Review of PR #52: an instance set whose status lists no member leaves no serving member; the
// logins are then not ready (nothing was checked), so no credential is created and no rotation
// switches the tenant Secret.
func TestEnvLoginsNotReadyWithoutServingMember(t *testing.T) {
	h := newHarness(t, "")
	ctx := context.Background()
	h.loginGroup(nil)
	h.reconcileN("g", 10)
	if c := cond(h.group("g"), CondLogins); c == nil || c.Status != metav1.ConditionTrue {
		t.Fatalf("LoginsReady expected first: %+v", c)
	}
	set := &sqlv1alpha1.SQLInstanceSet{}
	if err := k8sClient.Get(ctx, types.NamespacedName{Name: "tier1", Namespace: h.ns}, set); err != nil {
		t.Fatal(err)
	}
	set.Status.Members = nil
	if err := k8sClient.Status().Update(ctx, set); err != nil {
		t.Fatal(err)
	}
	h.reconcileN("g", 2)
	if c := cond(h.group("g"), CondLogins); c == nil || c.Status == metav1.ConditionTrue || !strings.Contains(c.Message, "no serving member") {
		t.Fatalf("without a serving member the logins are not ready: %+v", c)
	}
}
