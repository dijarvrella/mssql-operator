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
	"strings"
	"sync"
	"testing"
	"time"

	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

// recordedGroup creates a group whose status says Healthy with the given recorded placement and
// primary (what the group reconciler would have written).
func (h *harness) recordedGroup(name, primary string, members ...string) {
	h.t.Helper()
	h.newGroup(name, primary, func(g *sqlv1alpha1.SQLDatabaseGroup) { g.Spec.DatabaseName = "OMS_" + name })
	g := h.group(name)
	now := metav1.NewTime(h.now)
	g.Status.Phase, g.Status.Primary, g.Status.LastObserved, g.Status.RequiredSynchronizedSecondaries = PhaseHealthy, primary, &now, 1
	g.Status.AvailabilityGroupName = "AG_" + name
	g.Status.Placement = &sqlv1alpha1.GroupPlacementStatus{Members: members, PreferredPrimary: primary, Source: sqlv1alpha1.PlacementFromPlanner}
	g.Status.Replicas = nil
	for _, m := range members {
		g.Status.Replicas = append(g.Status.Replicas, sqlv1alpha1.GroupReplicaStatus{Member: m, Joined: true, Connected: true, SynchronizationState: stateSYNCED})
	}
	if err := k8sClient.Status().Update(context.Background(), g); err != nil {
		h.t.Fatal(err)
	}
}

func (h *harness) rebalance(b *Rebalancer) *sqlv1alpha1.SQLInstanceSet {
	h.t.Helper()
	if _, err := b.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Name: "tier1", Namespace: h.ns}}); err != nil {
		h.t.Fatal(err)
	}
	return h.group0Set()
}

func (h *harness) patchSet(mut func(*sqlv1alpha1.SQLInstanceSet), status bool) {
	h.t.Helper()
	s := h.group0Set()
	mut(s)
	var err error
	if status {
		err = k8sClient.Status().Update(context.Background(), s)
	} else {
		err = k8sClient.Update(context.Background(), s)
	}
	if err != nil {
		h.t.Fatal(err)
	}
}

func requests(h *harness, names ...string) []string {
	var out []string
	for _, n := range names {
		g := h.group(n)
		if v := g.Annotations[sqlv1alpha1.AnnotationPlacementRequest]; v != "" {
			out = append(out, n+"="+v)
		}
		if v := g.Annotations[AnnotationMovePrimaryTo]; v != "" {
			out = append(out, n+" move-primary-to="+v)
		}
	}
	return out
}

// T37 (runner): with the switches off, a rollout open or a member unhealthy, nothing is requested
// and the reason is on the set; protection needs no window; primary moves need a window (or
// rebalance-now) and the planned-move switches; one action at a time.
func TestEnvRebalanceGatesAndRequests(t *testing.T) {
	h := newHarness(t, "")
	names := []string{"g0", "g1", "g2", "g3", "g4", "g5"}
	for _, n := range names[:5] {
		h.recordedGroup(n, "a", "a", "b", "c")
	}
	h.recordedGroup("g5", "a", "a", "b") // short of one copy
	q := &countingQuerier{}
	b := &Rebalancer{Client: k8sClient, Now: func() time.Time { return h.now }, Query: q}
	condOf := func(s *sqlv1alpha1.SQLInstanceSet, typ string) *metav1.Condition {
		return apimeta.FindStatusCondition(s.Status.Conditions, typ)
	}
	expectHeld := func(what, typ, reason string) {
		t.Helper()
		s := h.rebalance(b)
		if c := condOf(s, typ); c == nil || c.Status != metav1.ConditionTrue || c.Reason != reason {
			t.Fatalf("%s: %s = %+v", what, typ, c)
		}
		if r := requests(h, names...); len(r) != 0 {
			t.Fatalf("%s: requested %v", what, r)
		}
	}
	expectHeld("flag off", sqlv1alpha1.ConditionRebalanceOff, "FlagOff")
	b.AllowCopyMoves = true
	expectHeld("spec off", sqlv1alpha1.ConditionRebalanceOff, "SpecOff")
	h.patchSet(func(s *sqlv1alpha1.SQLInstanceSet) {
		s.Spec.Rebalance = &sqlv1alpha1.RebalanceSpec{Enabled: true, MaxConcurrentMoves: 1}
	}, false)
	h.patchSet(func(s *sqlv1alpha1.SQLInstanceSet) {
		s.Status.Rollout = &sqlv1alpha1.RolloutStatus{Member: "a", Revision: "r1", Phase: "Preparing"}
	}, true)
	expectHeld("rollout", sqlv1alpha1.ConditionLayoutUneven, "RolloutOpen")
	h.patchSet(func(s *sqlv1alpha1.SQLInstanceSet) {
		s.Status.Rollout = nil
		s.Status.Members[2].Ready = false
	}, true)
	expectHeld("member unhealthy", sqlv1alpha1.ConditionLayoutUneven, "MemberNotActive")
	h.patchSet(func(s *sqlv1alpha1.SQLInstanceSet) { s.Status.Members[2].Ready = true }, true)
	// review of #53: with the switches off or the planner held, nothing is sent to SQL
	if n := q.calls(); n != 0 {
		t.Fatalf("%d SQL queries while the planner was off or held", n)
	}

	// protection: g5 gets its third copy, outside any window
	s := h.rebalance(b)
	if r := requests(h, names...); len(r) != 1 || !strings.HasPrefix(r[0], "g5=AddCopy::c:planner-") {
		t.Fatalf("protection: %v", r)
	}
	if q.calls() == 0 {
		t.Fatalf("the members' data volumes were not read before acting")
	}
	if c := condOf(s, sqlv1alpha1.ConditionRebalanceOff); c == nil || c.Status != metav1.ConditionFalse {
		t.Fatalf("RebalanceOff %+v", c)
	}
	// one at a time
	expectHeldButKeep := func() {
		s := h.rebalance(b)
		if c := condOf(s, sqlv1alpha1.ConditionLayoutUneven); c == nil || c.Reason != "MovesInFlight" {
			t.Fatalf("in flight: %+v", c)
		}
	}
	expectHeldButKeep()

	// the group completed it
	g := h.group("g5")
	delete(g.Annotations, sqlv1alpha1.AnnotationPlacementRequest)
	if err := k8sClient.Update(context.Background(), g); err != nil {
		t.Fatal(err)
	}
	h.recordedGroupStatus("g5", "a", "a", "b", "c")

	// primaries all on a: outside a window nothing; with rebalance-now, primary moves are off
	expectHeld("outside a window", sqlv1alpha1.ConditionLayoutUneven, "OutsideWindow")
	h.patchSet(func(s *sqlv1alpha1.SQLInstanceSet) {
		if s.Annotations == nil {
			s.Annotations = map[string]string{}
		}
		s.Annotations[sqlv1alpha1.AnnotationRebalanceNow] = h.now.Add(-time.Minute).UTC().Format(time.RFC3339)
	}, false)
	expectHeld("primary moves off", sqlv1alpha1.ConditionLayoutUneven, "PrimaryMovesDisabled")
	b.AllowPlannedMoves = true
	h.patchSet(func(s *sqlv1alpha1.SQLInstanceSet) { s.Spec.Failover.PlannedMoves = true }, false)
	s = h.rebalance(b)
	if r := requests(h, names...); len(r) != 1 || !strings.Contains(r[0], "move-primary-to=b") {
		t.Fatalf("primary move: %v", r)
	}
	if s.Status.Layout == nil || s.Status.Layout.Window == nil || !s.Status.Layout.Window.Open || s.Status.Layout.Window.PrimaryMoves != 1 || s.Status.Layout.Primaries["a"] != 6 {
		t.Fatalf("layout %+v", s.Status.Layout)
	}
	// a stale rebalance-now gives no window (it is reported, not removed)
	h.now = h.now.Add(2 * time.Hour)
	for _, n := range names {
		h.recordedGroupStatus(n, "a", "a", "b", "c")
	}
	g0 := h.group(requestedGroup(h, names))
	delete(g0.Annotations, AnnotationMovePrimaryTo)
	if err := k8sClient.Update(context.Background(), g0); err != nil {
		t.Fatal(err)
	}
	s = h.rebalance(b)
	if c := condOf(s, sqlv1alpha1.ConditionLayoutUneven); c == nil || !strings.Contains(c.Message, "more than an hour old") {
		t.Fatalf("stale rebalance-now not reported: %+v", c)
	}
	if r := requests(h, names...); len(r) != 0 {
		t.Fatalf("stale rebalance-now acted: %v", r)
	}
}

func requestedGroup(h *harness, names []string) string {
	for _, n := range names {
		if h.group(n).Annotations[AnnotationMovePrimaryTo] != "" {
			return n
		}
	}
	h.t.Fatalf("no group with a primary move request")
	return ""
}

// recordedGroupStatus rewrites a group's recorded state (fresh observation time).
func (h *harness) recordedGroupStatus(name, primary string, members ...string) {
	h.t.Helper()
	g := h.group(name)
	now := metav1.NewTime(h.now)
	g.Status.LastObserved = &now
	g.Status.Primary = primary
	g.Status.Placement = &sqlv1alpha1.GroupPlacementStatus{Members: members, PreferredPrimary: primary, Source: sqlv1alpha1.PlacementFromPlanner}
	g.Status.Replicas = nil
	for _, m := range members {
		g.Status.Replicas = append(g.Status.Replicas, sqlv1alpha1.GroupReplicaStatus{Member: m, Joined: true, Connected: true, SynchronizationState: stateSYNCED})
	}
	if err := k8sClient.Status().Update(context.Background(), g); err != nil {
		h.t.Fatal(fmt.Errorf("%s: %w", name, err))
	}
}

// countingQuerier answers VolumeSQL with a half-free volume and counts every query.
type countingQuerier struct {
	mu sync.Mutex
	n  int
}

func (q *countingQuerier) Query(_ context.Context, _ instanceset.Target, _ string, _ ...any) ([][]string, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.n++
	return [][]string{{"1000000000", "500000000"}}, nil
}

func (q *countingQuerier) calls() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.n
}

// dev 2026-11-25: the planner never received database sizes, so "smallest first" was "first by
// name". The runner reads them from the recorded primary (DatabaseSizesSQL) before it acts: of
// two groups short of a copy, the smaller (g1) gets its copy first although g0 sorts first by name.
func TestEnvRebalanceSmallestDatabaseFirst(t *testing.T) {
	h := newHarness(t, "")
	h.recordedGroup("g0", "a", "a", "b")
	h.recordedGroup("g1", "a", "a", "b")
	h.fake.mu.Lock()
	h.fake.byHost[ipA].dbs["OMS_g0"] = DatabaseInfo{Name: "OMS_g0", State: stateONLINE, SizeMB: 9000}
	h.fake.byHost[ipA].dbs["OMS_g1"] = DatabaseInfo{Name: "OMS_g1", State: stateONLINE, SizeMB: 40}
	h.fake.mu.Unlock()
	h.patchSet(func(s *sqlv1alpha1.SQLInstanceSet) {
		s.Spec.Rebalance = &sqlv1alpha1.RebalanceSpec{Enabled: true, MaxConcurrentMoves: 1}
	}, false)
	b := &Rebalancer{Client: k8sClient, Now: func() time.Time { return h.now }, Query: h.fake, AllowCopyMoves: true}
	h.rebalance(b)
	if r := requests(h, "g0", "g1"); len(r) != 1 || !strings.HasPrefix(r[0], "g1=AddCopy::c:planner-") {
		t.Fatalf("the smaller database first: %v", r)
	}
}
