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

// Regression tests for the review of PR #13 (blockers B1-B3, the planned-move gate, should-fix
// items 1-6 and the extras). The first four are adapted from the reviewer's throwaway tests.

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/event"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
	"github.com/dijarvrella/mssql-operator/internal/rg"
)

func (h *harness) healthyMoveSetup() {
	h.t.Helper()
	h.fake.addDB(ipB, stateONLINE)
	h.newGroup("g", "b", nil)
	h.reconcileN("g", 8)
	if g := h.group("g"); g.Status.Primary != "b" || g.Status.RequiredSynchronizedSecondaries != 1 {
		h.t.Fatalf("setup: primary=%s required=%d phase=%s", g.Status.Primary, g.Status.RequiredSynchronizedSecondaries, g.Status.Phase)
	}
	h.setPlannedMoves()
	h.annotate(AnnotationMovePrimaryTo, "c")
}

func (h *harness) setMember(name string, mutate func(*sqlv1alpha1.MemberStatus)) {
	h.t.Helper()
	set := &sqlv1alpha1.SQLInstanceSet{}
	_ = k8sClient.Get(context.Background(), types.NamespacedName{Name: "tier1", Namespace: h.ns}, set)
	for i := range set.Status.Members {
		if set.Status.Members[i].Name == name {
			mutate(&set.Status.Members[i])
		}
	}
	if err := k8sClient.Status().Update(context.Background(), set); err != nil {
		h.t.Fatal(err)
	}
}

func (h *harness) down(host string, d bool) {
	h.fake.mu.Lock()
	h.fake.byHost[host].down = d
	h.fake.mu.Unlock()
}

func blocked(g *sqlv1alpha1.SQLDatabaseGroup, reason string) bool {
	c := cond(g, CondBlocked)
	return c != nil && c.Status == metav1.ConditionTrue && c.Reason == reason
}

// B1 (reviewer G1): the target lost sync after the move started and before OFFLINE: nothing is
// sent to the old primary, nothing is promoted, the move is aborted.
func TestReviewMovePromotesTargetThatLostSync(t *testing.T) {
	h := newHarness(t, "")
	h.healthyMoveSetup()
	h.reconcile("g") // start: transition recorded with target c SYNCHRONIZED
	if tr := h.group("g").Status.Transition; tr == nil || tr.Kind != KindPlannedMove {
		t.Fatalf("setup: transition %+v", tr)
	}
	h.fake.mu.Lock()
	h.fake.disconnect[instanceset.PodName(h.set, "c")] = true
	h.fake.mu.Unlock()
	h.fake.write(AGName(h.group("g")), 10) // b keeps committing with a only
	h.reconcileN("g", 6)
	if slices.Contains(h.fake.kinds(ipC), kForce) || slices.Contains(h.fake.kinds(ipB), kOffline) {
		t.Fatalf("no OFFLINE and no FORCE once the target is no longer SYNCHRONIZED: %v", h.fake.all())
	}
	if c := cond(h.group("g"), CondMove); c == nil || c.Reason != ReasonMoveAborted || !strings.Contains(c.Message, "before OFFLINE") {
		t.Fatalf("abort before OFFLINE expected: %+v", c)
	}
	if a := addresses(h.slice("g")); !slices.Equal(a, []string{ipB}) {
		t.Fatalf("the address returns to b: %v", a)
	}
}

// B1: the target reports SYNCHRONIZED but is behind after OFFLINE (its local last hardened LSN is
// lower than the old primary's): never promoted, Blocked TargetBehind, sticky.
func TestReviewTargetBehindAfterOfflineIsNotPromoted(t *testing.T) {
	h := newHarness(t, "")
	h.r.StepsPerReconcile = 1 // observe each step of the move
	h.healthyMoveSetup()
	h.reconcileN("g", 2) // start, then check + OFFLINE
	if !slices.Contains(h.fake.kinds(ipB), kOffline) {
		t.Fatalf("setup: OFFLINE expected: %v", h.fake.all())
	}
	ag := AGName(h.group("g"))
	h.fake.mu.Lock()
	h.fake.byHost[ipC].ags[ag].lsn -= 5
	h.fake.mu.Unlock()
	h.reconcileN("g", 3)
	if slices.Contains(h.fake.kinds(ipC), kForce) {
		t.Fatalf("a target behind the old primary must not be promoted: %v %+v", h.fake.all(), h.group("g").Status.Transition)
	}
	h.now = h.now.Add(2 * offlineTimeout)
	h.reconcileN("g", 3)
	g := h.group("g")
	if !blocked(g, "TargetBehind") || !strings.Contains(cond(g, CondBlocked).Message, "FORCE_FAILOVER_ALLOW_DATA_LOSS") {
		t.Fatalf("TargetBehind with manual statements expected: %+v", cond(g, CondBlocked))
	}
	if slices.Contains(h.fake.kinds(ipC), kForce) || len(addresses(h.slice("g"))) != 0 {
		t.Fatalf("no promotion, no address")
	}
	if !strings.Contains(g.Status.Transition.Evidence, "before OFFLINE") {
		t.Fatalf("LSN evidence must be recorded: %q", g.Status.Transition.Evidence)
	}
}

// B1: a third replica ahead of the target blocks the promotion too.
func TestReviewThirdReplicaAheadBlocksPromotion(t *testing.T) {
	h := newHarness(t, "")
	h.r.StepsPerReconcile = 1 // observe each step of the move
	h.healthyMoveSetup()
	h.reconcileN("g", 2)
	ag := AGName(h.group("g"))
	h.fake.mu.Lock()
	h.fake.byHost[ipA].ags[ag].lsn += 7 // a hardened more than c (and b)
	h.fake.byHost[ipB].ags[ag].lsn += 7
	h.fake.mu.Unlock()
	h.now = h.now.Add(2 * offlineTimeout)
	h.reconcileN("g", 3)
	if slices.Contains(h.fake.kinds(ipC), kForce) || !blocked(h.group("g"), "TargetBehind") {
		t.Fatalf("target behind a candidate copy must not be promoted: %v %+v", h.fake.all(), cond(h.group("g"), CondBlocked))
	}
}

// B3 (reviewer G2): FORCE fails: it is resent while the step is young, then a sticky Blocked
// with the manual statements; a person's FORCE lets the move finish.
func TestReviewStalledPromoteStaysVisible(t *testing.T) {
	h := newHarness(t, "")
	h.tick = 3 * time.Second // the ladder's rungs time out in real time
	h.healthyMoveSetup()
	h.fake.failOn = "FORCE_FAILOVER"
	h.reconcileN("g", 4)
	h.now = h.now.Add(2 * offlineTimeout)
	h.reconcileN("g", 2)
	h.fake.failOn = ""
	n := len(h.fake.kinds(ipC))
	h.reconcileN("g", 4)
	g := h.group("g")
	if !blocked(g, "PlannedMoveStalled") || !strings.Contains(cond(g, CondBlocked).Message, "on c (the highest") {
		t.Fatalf("sticky PlannedMoveStalled naming the manual statements expected: phase %s %+v", g.Status.Phase, cond(g, CondBlocked))
	}
	if len(h.fake.kinds(ipC)) != n {
		t.Fatalf("after the step timeout nothing is resent: %v", h.fake.kinds(ipC)[n:])
	}
	if len(addresses(h.slice("g"))) != 0 {
		t.Fatalf("nobody primary: no address")
	}
	// A person promotes c by hand; the move completes.
	if err := h.fake.Exec(context.Background(), instanceset.Target{Host: ipC}, ForceFailoverSQL(AGName(g))); err != nil {
		t.Fatal(err)
	}
	h.reconcileN("g", 6)
	g = h.group("g")
	if g.Status.Primary != "c" || g.Status.Transition != nil || blocked(g, "PlannedMoveStalled") {
		t.Fatalf("after the manual promotion: primary %s transition %+v blocked %+v", g.Status.Primary, g.Status.Transition, cond(g, CondBlocked))
	}
	if a := addresses(h.slice("g")); !slices.Equal(a, []string{ipC}) {
		t.Fatalf("address on c: %v", a)
	}
}

// B3 (reviewer G3): old primary unreachable after OFFLINE: after the step timeout a sticky
// Blocked; nothing promoted.
func TestReviewOldPrimaryUnreachableAfterOffline(t *testing.T) {
	h := newHarness(t, "")
	h.tick = 3 * time.Second  // the ladder's rungs time out in real time
	h.r.StepsPerReconcile = 1 // observe each step of the move
	h.healthyMoveSetup()
	h.reconcileN("g", 2) // start + OFFLINE
	h.down(ipB, true)
	h.reconcileN("g", 2)
	if c := cond(h.group("g"), CondBlocked); c != nil && c.Status == metav1.ConditionTrue {
		t.Fatalf("no block before the step timeout: %+v", c)
	}
	h.now = h.now.Add(10 * offlineTimeout)
	h.reconcileN("g", 5)
	g := h.group("g")
	if !blocked(g, "OldPrimaryUnobserved") || slices.Contains(h.fake.kinds(ipC), kForce) {
		t.Fatalf("OldPrimaryUnobserved and no promotion expected: %+v %v", cond(g, CondBlocked), h.fake.all())
	}
	// b comes back RESOLVING: the move resumes from the observed roles and completes.
	h.down(ipB, false)
	h.reconcileN("g", 8)
	g = h.group("g")
	if g.Status.Primary != "c" || g.Status.Transition != nil {
		t.Fatalf("resumed move: primary %s transition %+v blocked %+v", g.Status.Primary, g.Status.Transition, cond(g, CondBlocked))
	}
}

// B3: a restart between recording Offline and sending it (OFFLINE never sent): the old primary is
// observed PRIMARY, the target is checked again and OFFLINE is sent; the move completes.
func TestReviewResumeAfterRestartBeforeOfflineSent(t *testing.T) {
	h := newHarness(t, "")
	h.tick = 3 * time.Second // the ladder's rungs time out in real time
	h.healthyMoveSetup()
	h.reconcile("g") // start
	g := h.group("g")
	tr := *g.Status.Transition
	tr.Step = StepOffline
	now := metav1.NewTime(h.now)
	tr.StepStartedAt = &now
	g.Status.Transition = &tr
	if err := k8sClient.Status().Update(context.Background(), g); err != nil {
		t.Fatal(err)
	}
	h.reconcileN("g", 10)
	g = h.group("g")
	if g.Status.Primary != "c" || g.Status.Transition != nil {
		t.Fatalf("move resumed and completed expected: %+v %+v", g.Status, h.fake.all())
	}
}

// B3: aborted moves after OFFLINE was sent never claim "no role changed" unless the old primary
// is observed PRIMARY; the abort is only taken from Offline with b observed PRIMARY.
func TestReviewAbortOnlyWhenOldPrimaryObservedPrimary(t *testing.T) {
	h := newHarness(t, "")
	h.healthyMoveSetup()
	h.reconcileN("g", 2) // OFFLINE: b RESOLVING
	ag := AGName(h.group("g"))
	h.fake.mu.Lock()
	h.fake.byHost[ipC].ags[ag].lsn -= 1 // c behind, waits
	h.fake.mu.Unlock()
	h.now = h.now.Add(2 * offlineTimeout)
	h.reconcileN("g", 2)
	if c := cond(h.group("g"), CondMove); c != nil && c.Reason == ReasonMoveAborted {
		t.Fatalf("no abort once b left PRIMARY: %+v", c)
	}
}

// B2 (reviewer G4): the instance set marks the primary's member not Configured: the address stays.
func TestReviewEndpointEmptiedOnInstanceSetFlag(t *testing.T) {
	h := newHarness(t, "")
	h.fake.addDB(ipB, stateONLINE)
	h.newGroup("g", "b", nil)
	h.reconcileN("g", 8)
	h.setMember("b", func(m *sqlv1alpha1.MemberStatus) { m.Configured, m.Reachable = false, false })
	h.reconcileN("g", 2)
	if a := addresses(h.slice("g")); !slices.Equal(a, []string{ipB}) {
		t.Fatalf("the address must stay on the healthy primary: %v", a)
	}
	if g := h.group("g"); g.Status.Phase == PhaseBlocked {
		t.Fatalf("not blocked: %+v", cond(g, CondBlocked))
	}
}

// B2: the primary does not answer at all: the address is kept, PrimaryUnobserved says since when.
func TestReviewUnobservedPrimaryKeepsAddress(t *testing.T) {
	h := newHarness(t, "")
	h.fake.addDB(ipB, stateONLINE)
	h.newGroup("g", "b", nil)
	h.reconcileN("g", 8)
	h.down(ipB, true)
	h.reconcileN("g", 3)
	g := h.group("g")
	if a := addresses(h.slice("g")); !slices.Equal(a, []string{ipB}) {
		t.Fatalf("failure to observe is not evidence: address kept, got %v", a)
	}
	c := cond(g, CondPrimaryUnobserved)
	if c == nil || c.Status != metav1.ConditionTrue || !strings.Contains(c.Message, "since") || !strings.Contains(c.Message, "AutomaticFailover") {
		t.Fatalf("PrimaryUnobserved expected: %+v", c)
	}
	n := len(h.fake.all())
	h.reconcileN("g", 2)
	if len(h.fake.all()) != n {
		t.Fatalf("no statement while the primary is unobserved: %v", h.fake.all()[n:])
	}
	h.down(ipB, false)
	h.reconcile("g")
	if c := cond(h.group("g"), CondPrimaryUnobserved); c.Status != metav1.ConditionFalse {
		t.Fatalf("cleared when b answers: %+v", c)
	}
}

// B2: positive evidence withdraws: the recorded primary answers and is RESOLVING (nobody primary).
func TestReviewRecordedPrimaryNotPrimaryWithdraws(t *testing.T) {
	h := newHarness(t, "")
	h.fake.addDB(ipB, stateONLINE)
	h.newGroup("g", "b", nil)
	h.reconcileN("g", 8)
	ag := AGName(h.group("g"))
	h.fake.mu.Lock()
	h.fake.byHost[ipB].ags[ag].role = roleRESOLVING
	h.fake.mu.Unlock()
	h.reconcileN("g", 2)
	g := h.group("g")
	if len(addresses(h.slice("g"))) != 0 || !blocked(g, "NoPrimary") || !strings.Contains(cond(g, CondBlocked).Message, "Manual recovery") {
		t.Fatalf("withdraw + NoPrimary with manual steps expected: %v %+v", addresses(h.slice("g")), cond(g, CondBlocked))
	}
}

// B2: another member claims PRIMARY while the recorded primary cannot be read: withdraw, block,
// do not follow the claim.
func TestReviewClaimElsewhereWhileRecordedUnobserved(t *testing.T) {
	h := newHarness(t, "")
	h.fake.addDB(ipB, stateONLINE)
	h.newGroup("g", "b", nil)
	h.reconcileN("g", 8)
	ag := AGName(h.group("g"))
	h.down(ipB, true)
	h.fake.mu.Lock()
	h.fake.byHost[ipC].ags[ag].role = rolePRIMARY
	h.fake.mu.Unlock()
	h.reconcileN("g", 2)
	g := h.group("g")
	if g.Status.Primary != "b" || !blocked(g, "PrimaryClaimedElsewhere") || len(addresses(h.slice("g"))) != 0 {
		t.Fatalf("expected recorded b kept, Blocked, no address: %s %+v %v", g.Status.Primary, cond(g, CondBlocked), addresses(h.slice("g")))
	}
}

// Gate: spec.failover.plannedMoves=true without --allow-planned-moves is refused, pointing at T01,
// by the group and by the coordinator.
func TestReviewPlannedMovesNeedOperatorFlag(t *testing.T) {
	h := newHarness(t, "")
	h.healthyMoveSetup()
	h.r.AllowPlannedMoves = false
	n := len(h.fake.all())
	h.reconcileN("g", 3)
	if len(h.fake.all()) != n {
		t.Fatalf("no statement without the flag: %v", h.fake.all()[n:])
	}
	if c := cond(h.group("g"), CondMove); c == nil || c.Reason != reasonRefused || !strings.Contains(c.Message, "--allow-planned-moves") || !strings.Contains(c.Message, "T01") {
		t.Fatalf("refusal pointing to T01 expected: %+v", c)
	}
	set := &sqlv1alpha1.SQLInstanceSet{}
	_ = k8sClient.Get(context.Background(), types.NamespacedName{Name: "tier1", Namespace: h.ns}, set)
	co := Coordinator{Reader: k8sClient, Writer: k8sClient, Now: func() time.Time { return h.now }}
	ready, why, _ := co.PrepareRestart(context.Background(), set, instanceset.MemberView{Name: "b", Primaries: 1})
	if ready || !strings.Contains(why, "--allow-planned-moves") {
		t.Fatalf("coordinator must refuse without the flag: %q", why)
	}
	if _, ok := h.group("g").Annotations[AnnotationMovePrimaryOff]; ok {
		t.Fatalf("no move requested without the flag")
	}
}

// Item 1: two groups for one database, and two database names mapping to one AG name.
func TestReviewOneGroupPerDatabaseAndAGName(t *testing.T) {
	h := newHarness(t, "")
	h.fake.addDB(ipB, stateONLINE)
	h.newGroup("first", "b", nil)
	h.reconcileN("first", 8)
	time.Sleep(1100 * time.Millisecond) // creationTimestamp has second resolution
	h.newGroup("second", "b", nil)      // same database
	n := len(h.fake.all())
	h.reconcileN("second", 3)
	g := h.group("second")
	if c := cond(g, CondConflict); c == nil || c.Status != metav1.ConditionTrue || !strings.Contains(c.Message, "first") {
		t.Fatalf("Conflict expected on the newer group: %+v", c)
	}
	if len(h.fake.all()) != n {
		t.Fatalf("the newer group does nothing: %v", h.fake.all()[n:])
	}
	if err := k8sClient.Get(context.Background(), types.NamespacedName{Name: "sql-second", Namespace: h.ns}, &corev1.Service{}); !apierrors.IsNotFound(err) {
		t.Fatalf("no Service for the conflicting group: %v", err)
	}
	if c := cond(h.group("first"), CondConflict); c != nil && c.Status == metav1.ConditionTrue {
		h.reconcile("first")
	}
	h.reconcile("first")
	if c := cond(h.group("first"), CondConflict); c == nil || c.Status != metav1.ConditionFalse {
		t.Fatalf("the older group is not in conflict: %+v", c)
	}
	// AG name collision: OMS-X and OMS_X both map to AG_OMS_X.
	h.newGroup("dash", "b", func(g *sqlv1alpha1.SQLDatabaseGroup) { g.Spec.DatabaseName = "OMS-X" })
	h.reconcile("dash")
	time.Sleep(1100 * time.Millisecond)
	h.newGroup("under", "b", func(g *sqlv1alpha1.SQLDatabaseGroup) { g.Spec.DatabaseName = "OMS_X" })
	h.reconcile("under")
	if c := cond(h.group("under"), CondConflict); c == nil || c.Status != metav1.ConditionTrue || !strings.Contains(c.Message, "AG_OMS_X") {
		t.Fatalf("AG name conflict expected: %+v", c)
	}
}

// Item 2: the AG name is recorded at bootstrap and the spec field cannot change afterwards; an
// empty -> value change on a bootstrapped group is refused by the API server.
func TestReviewAGNameFixedAfterBootstrap(t *testing.T) {
	h := newHarness(t, "")
	h.fake.addDB(ipB, stateONLINE)
	h.newGroup("g", "b", nil)
	before := h.group("g")
	before.Spec.AvailabilityGroupName = "AG_Early"
	if err := k8sClient.Update(context.Background(), before); err != nil {
		t.Fatalf("before bootstrap the name may still be set: %v", err)
	}
	before = h.group("g")
	before.Spec.AvailabilityGroupName = ""
	if err := k8sClient.Update(context.Background(), before); err == nil {
		t.Fatalf("a set name is immutable")
	}
	h.newGroup("h", "b", func(g *sqlv1alpha1.SQLDatabaseGroup) { g.Spec.DatabaseName = "OMS_Other" })
	h.fake.addDBNamed("OMS_Other")
	h.reconcileN("h", 3)
	g := h.group("h")
	if g.Status.AvailabilityGroupName != "AG_OMS_Other" {
		t.Fatalf("recorded name expected: %q", g.Status.AvailabilityGroupName)
	}
	g.Spec.AvailabilityGroupName = "AG_Something"
	if err := k8sClient.Update(context.Background(), g); err == nil || !strings.Contains(err.Error(), "CREATE AVAILABILITY GROUP was attempted") {
		t.Fatalf("empty -> value after bootstrap must be refused: %v", err)
	}
}

// Item 3: a foreign Service with our name: no EndpointSlice is ever written for it, the condition
// persists across reconciles.
func TestReviewForeignServiceGetsNoAddress(t *testing.T) {
	h := newHarness(t, "")
	if err := k8sClient.Create(context.Background(), &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: "sql-g", Namespace: h.ns},
		Spec:       corev1.ServiceSpec{Ports: []corev1.ServicePort{{Name: "x", Port: 1433}}},
	}); err != nil {
		t.Fatal(err)
	}
	h.fake.addDB(ipB, stateONLINE)
	h.newGroup("g", "b", nil)
	h.reconcileN("g", 8)
	err := k8sClient.Get(context.Background(), types.NamespacedName{Name: "sql-g-primary", Namespace: h.ns}, &discoveryv1.EndpointSlice{})
	if !apierrors.IsNotFound(err) {
		t.Fatalf("no EndpointSlice for a foreign Service: %v", err)
	}
	if c := cond(h.group("g"), CondAdoption); c == nil || c.Status != metav1.ConditionTrue {
		t.Fatalf("AdoptionRequired must persist: %+v", c)
	}
}

// Item 4: the Aborted marker is written with the transition clear, so a conflict on the final
// status patch cannot lose it.
func TestReviewAbortMarkerSurvivesFinalPatchConflict(t *testing.T) {
	h := newHarness(t, "")
	h.healthyMoveSetup()
	h.reconcile("g") // start
	h.fake.mu.Lock()
	h.fake.disconnect[instanceset.PodName(h.set, "c")] = true
	h.fake.mu.Unlock()
	h.r.Client = interceptor.NewClient(k8sWatchClient, interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, c client.Client, sub string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			if g, ok := obj.(*sqlv1alpha1.SQLDatabaseGroup); ok && blocked(g, "PlannedMoveAborted") {
				return apierrors.NewConflict(sqlv1alpha1.GroupVersion.WithResource("sqldatabasegroups").GroupResource(), g.Name, errors.New("injected"))
			}
			return c.SubResource(sub).Patch(ctx, obj, patch, opts...)
		},
	})
	h.reconcile("g")
	g := h.group("g")
	if c := cond(g, CondMove); c == nil || c.Reason != ReasonMoveAborted || g.Status.Transition != nil {
		t.Fatalf("abort marker must be stored with the cleared transition: %+v %+v", c, g.Status.Transition)
	}
}

// Item 5: 85 groups queue for member a with maxConcurrentPerInstance=2: exactly 2 JOINs.
func TestReviewSeedingBoundHoldsWith85Groups(t *testing.T) {
	h := newHarness(t, "")
	set := &sqlv1alpha1.SQLInstanceSet{}
	_ = k8sClient.Get(context.Background(), types.NamespacedName{Name: "tier1", Namespace: h.ns}, set)
	set.Spec.Seeding.MaxConcurrentPerInstance = 2
	if err := k8sClient.Update(context.Background(), set); err != nil {
		t.Fatal(err)
	}
	h.fake.seedDone = false
	names := make([]string, 0, 85)
	for i := range 85 {
		name := fmt.Sprintf("t%02d", i)
		dbName := fmt.Sprintf("OMS_T%02d", i)
		h.fake.addDBNamed(dbName)
		h.newGroup(name, "b", func(g *sqlv1alpha1.SQLDatabaseGroup) {
			g.Spec.DatabaseName = dbName
			g.Spec.Placement.Members = []string{"a", "b"}
		})
		names = append(names, name)
	}
	for range 3 {
		for _, n := range names {
			h.reconcile(n)
		}
	}
	joins := 0
	for _, k := range h.fake.kinds(ipA) {
		if k == "JOIN" {
			joins++
		}
	}
	if joins != 2 {
		t.Fatalf("85 groups, bound 2: %d JOINs on a", joins)
	}
	queued := 0
	for _, n := range names {
		if c := cond(h.group(n), CondSeedingQueue); c != nil && c.Status == metav1.ConditionTrue {
			queued++
		}
	}
	if queued != 83 {
		t.Fatalf("83 groups must wait with SeedingQueued, got %d", queued)
	}
}

// Item 6: the seed Lease is held only while seeding runs; a member that is down is not seeding.
func TestReviewSeedLeaseNotHeldForDownMember(t *testing.T) {
	h := newHarness(t, "")
	h.fake.addDB(ipB, stateONLINE)
	h.newGroup("g", "b", nil)
	h.reconcileN("g", 8)
	h.down(ipA, true)
	h.now = h.now.Add(10 * time.Minute) // past the join grace
	h.reconcileN("g", 3)
	err := k8sClient.Get(context.Background(), types.NamespacedName{Name: SeedLeaseName(h.group("g")), Namespace: h.ns}, &coordinationv1.Lease{})
	if !apierrors.IsNotFound(err) {
		t.Fatalf("no seed Lease for a member that is down: %v", err)
	}
}

// Extra: WritesBlocked when REQUIRED cannot be met, with the manual step.
func TestReviewWritesBlocked(t *testing.T) {
	h := newHarness(t, "")
	h.fake.addDB(ipB, stateONLINE)
	h.newGroup("g", "b", nil)
	h.reconcileN("g", 8)
	h.down(ipA, true)
	h.down(ipC, true)
	h.reconcileN("g", 2)
	c := cond(h.group("g"), CondWritesBlocked)
	if c == nil || c.Status != metav1.ConditionTrue || !strings.Contains(c.Message, "REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT = 0") {
		t.Fatalf("WritesBlocked with the manual step expected: %+v", c)
	}
	if a := addresses(h.slice("g")); !slices.Equal(a, []string{ipB}) {
		t.Fatalf("the primary keeps its address: %v", a)
	}
}

// Extra: maxParallelRoleChanges bounds the coordinator's requests.
func TestReviewCoordinatorMaxParallelRoleChanges(t *testing.T) {
	h := newHarness(t, "")
	set := &sqlv1alpha1.SQLInstanceSet{}
	_ = k8sClient.Get(context.Background(), types.NamespacedName{Name: "tier1", Namespace: h.ns}, set)
	set.Spec.Failover.MaxParallelRoleChanges = 1
	set.Spec.Failover.PlannedMoves = true
	if err := k8sClient.Update(context.Background(), set); err != nil {
		t.Fatal(err)
	}
	for _, n := range []string{"g1", "g2", "g3"} {
		dbName := "OMS_" + n
		h.fake.addDBNamed(dbName)
		h.newGroup(n, "b", func(g *sqlv1alpha1.SQLDatabaseGroup) { g.Spec.DatabaseName = dbName })
		h.reconcileN(n, 8)
	}
	co := Coordinator{Reader: k8sClient, Writer: k8sClient, Now: func() time.Time { return h.now }, AllowPlannedMoves: true}
	_ = k8sClient.Get(context.Background(), types.NamespacedName{Name: "tier1", Namespace: h.ns}, set)
	ready, why, err := co.PrepareRestart(context.Background(), set, instanceset.MemberView{Name: "b", Primaries: 3})
	if err != nil || ready {
		t.Fatalf("not ready: %q %v", why, err)
	}
	annotated := 0
	for _, n := range []string{"g1", "g2", "g3"} {
		if h.group(n).Annotations[AnnotationMovePrimaryOff] == "b" {
			annotated++
		}
	}
	if annotated != 1 {
		t.Fatalf("maxParallelRoleChanges=1: %d moves requested (%s)", annotated, why)
	}
}

// Extra: instance set status changes that do not concern groups do not fan out.
func TestSetChangePredicate(t *testing.T) {
	p := setChangeConcernsGroups()
	base := &sqlv1alpha1.SQLInstanceSet{ObjectMeta: metav1.ObjectMeta{Generation: 1}}
	base.Status.Members = []sqlv1alpha1.MemberStatus{{Name: "a", PodIP: "10.0.0.1", Reachable: true}}
	probe := base.DeepCopy()
	probe.Status.Members[0].Reachable = false
	probe.Status.Phase = "Degraded"
	if p.Update(event.UpdateEvent{ObjectOld: base, ObjectNew: probe}) {
		t.Errorf("a probe result must not requeue every group")
	}
	ip := base.DeepCopy()
	ip.Status.Members[0].PodIP = "10.0.0.9"
	if !p.Update(event.UpdateEvent{ObjectOld: base, ObjectNew: ip}) {
		t.Errorf("a pod IP change must requeue the groups")
	}
	spec := base.DeepCopy()
	spec.Generation = 2
	if !p.Update(event.UpdateEvent{ObjectOld: base, ObjectNew: spec}) {
		t.Errorf("a spec change must requeue the groups")
	}
}

func TestCompareLSN(t *testing.T) {
	for _, c := range []struct {
		a, b string
		want int
	}{{"44000000033600001", "44000000033600001", 0}, {"9", "10", -1}, {"0044", "44", 0}, {"45000000000000001", "44999999999999999", 1}} {
		if got := CompareLSN(c.a, c.b); got != c.want {
			t.Errorf("CompareLSN(%s,%s)=%d want %d", c.a, c.b, got, c.want)
		}
	}
}

// SQLOP-14: with Resource Governor in the spec, a member whose OBSERVED configuration lacks the
// current classifier (or this group's workload group) is not joined, and no group is created while a
// member lacks it; other members' states do not matter.
func TestReviewJoinWaitsForResourceGovernor(t *testing.T) {
	h := newHarness(t, "")
	set := &sqlv1alpha1.SQLInstanceSet{}
	_ = k8sClient.Get(context.Background(), types.NamespacedName{Name: "tier1", Namespace: h.ns}, set)
	set.Spec.ResourceGovernor = &sqlv1alpha1.ResourceGovernorSpec{Enabled: true, DefaultClass: "small",
		Classes: []sqlv1alpha1.ResourceClassSpec{{Name: "small", Pool: "rgp_small"}}, Pools: []sqlv1alpha1.ResourcePoolSpec{{Name: "rgp_small"}}}
	if err := k8sClient.Update(context.Background(), set); err != nil {
		t.Fatal(err)
	}
	ready := ResourceGovernorInfo{Enabled: true, Classifier: "dbo." + rg.ClassifierName, ClassifierVersion: rg.ClassifierVersion(), Groups: map[string]string{}}
	setRG := func(host string, info ResourceGovernorInfo) {
		h.fake.mu.Lock()
		h.fake.byHost[host].rg = info
		h.fake.mu.Unlock()
	}
	setRG(ipB, ready)
	setRG(ipC, ready)
	h.fake.addDB(ipB, stateONLINE)
	h.newGroup("g", "b", nil)
	h.reconcileN("g", 3)
	if len(h.fake.all()) != 0 {
		t.Fatalf("no CREATE while a member lacks the configuration: %v", h.fake.all())
	}
	setRG(ipA, ready)
	h.reconcileN("g", 8)
	if !slices.Contains(h.fake.kinds(ipB), "CREATE") || !slices.Contains(h.fake.kinds(ipA), kJoin) {
		t.Fatalf("created and joined once every member has the configuration: %v", h.fake.all())
	}
	// A rebuilt member a without the configuration: not joined, JoinWaiting says why.
	ag := AGName(h.group("g"))
	h.fake.mu.Lock()
	delete(h.fake.byHost[ipA].ags, ag)
	delete(h.fake.byHost[ipA].dbs, db)
	h.fake.mu.Unlock()
	setRG(ipA, ResourceGovernorInfo{Groups: map[string]string{}})
	n := h.count(ipA, kJoin)
	h.reconcileN("g", 3)
	if h.count(ipA, kJoin) != n {
		t.Fatalf("no JOIN on a member without the configuration")
	}
	if c := cond(h.group("g"), CondJoinWaiting); c == nil || c.Status != metav1.ConditionTrue || !strings.Contains(c.Message, "not enabled") {
		t.Fatalf("JoinWaiting expected: %+v", c)
	}
	setRG(ipA, ready)
	h.reconcileN("g", 3)
	if h.count(ipA, kJoin) == n {
		t.Fatalf("joined once the member has the configuration")
	}
}

// With a tenant login, the member must also hold the group's own workload group in its class pool.
func TestReviewJoinNeedsTheGroupsWorkloadGroup(t *testing.T) {
	h := newHarness(t, "")
	set := &sqlv1alpha1.SQLInstanceSet{}
	_ = k8sClient.Get(context.Background(), types.NamespacedName{Name: "tier1", Namespace: h.ns}, set)
	set.Spec.ResourceGovernor = &sqlv1alpha1.ResourceGovernorSpec{Enabled: true, DefaultClass: "small",
		Classes: []sqlv1alpha1.ResourceClassSpec{{Name: "small", Pool: "rgp_small"}}, Pools: []sqlv1alpha1.ResourcePoolSpec{{Name: "rgp_small"}}}
	if err := k8sClient.Update(context.Background(), set); err != nil {
		t.Fatal(err)
	}
	full := ResourceGovernorInfo{Enabled: true, Classifier: "dbo." + rg.ClassifierName, ClassifierVersion: rg.ClassifierVersion(), Groups: map[string]string{loginName: "rgp_small"}}
	missing := full
	missing.Groups = map[string]string{}
	h.fake.mu.Lock()
	h.fake.byHost[ipA].rg, h.fake.byHost[ipB].rg, h.fake.byHost[ipC].rg = missing, full, full
	h.fake.mu.Unlock()
	h.loginGroup(nil)
	h.reconcileN("g", 12)
	if slices.Contains(h.fake.kinds(ipA), kJoin) {
		t.Fatalf("a lacks the group's workload group: not joined")
	}
	if c := cond(h.group("g"), CondJoinWaiting); c == nil || !strings.Contains(c.Message, "workload group "+loginName+" in pool rgp_small") {
		t.Fatalf("JoinWaiting naming the workload group expected: %+v", c)
	}
}

// R3-2: when the operator itself switched the tier off and every member reports it disabled,
// joins and bootstraps proceed; members that differ still block; a pending reconfiguration blocks.
func TestReviewJoinWhileTierOffByOperator(t *testing.T) {
	h := newHarness(t, "")
	set := &sqlv1alpha1.SQLInstanceSet{}
	_ = k8sClient.Get(context.Background(), types.NamespacedName{Name: "tier1", Namespace: h.ns}, set)
	set.Spec.ResourceGovernor = &sqlv1alpha1.ResourceGovernorSpec{Enabled: true, DefaultClass: "small",
		Classes: []sqlv1alpha1.ResourceClassSpec{{Name: "small", Pool: "rgp_small"}}, Pools: []sqlv1alpha1.ResourcePoolSpec{{Name: "rgp_small"}}}
	if err := k8sClient.Update(context.Background(), set); err != nil {
		t.Fatal(err)
	}
	off := ResourceGovernorInfo{Groups: map[string]string{}}
	on := ResourceGovernorInfo{Enabled: true, Classifier: "dbo." + rg.ClassifierName, ClassifierVersion: rg.ClassifierVersion(), Groups: map[string]string{}}
	h.fake.mu.Lock()
	h.fake.byHost[ipA].rg, h.fake.byHost[ipB].rg, h.fake.byHost[ipC].rg = off, off, on
	h.fake.mu.Unlock()
	setOff := func(v bool) {
		s := &sqlv1alpha1.SQLInstanceSet{}
		_ = k8sClient.Get(context.Background(), types.NamespacedName{Name: "tier1", Namespace: h.ns}, s)
		s.Status.ResourceGovernor = &sqlv1alpha1.ResourceGovernorStatus{OffByOperator: v}
		if err := k8sClient.Status().Update(context.Background(), s); err != nil {
			t.Fatal(err)
		}
	}
	setOff(false)
	h.fake.addDB(ipB, stateONLINE)
	h.newGroup("g", "b", nil)
	h.reconcileN("g", 3)
	if len(h.fake.all()) != 0 {
		t.Fatalf("members off without the operator's recorded decision: no CREATE")
	}
	// Recorded decision, but c still enabled: members differ -> still refused.
	setOff(true)
	h.reconcileN("g", 3)
	if len(h.fake.all()) != 0 {
		t.Fatalf("members differ: still no CREATE: %v", h.fake.all())
	}
	h.fake.mu.Lock()
	h.fake.byHost[ipC].rg = off
	h.fake.mu.Unlock()
	h.reconcileN("g", 8)
	if !slices.Contains(h.fake.kinds(ipB), "CREATE") || !slices.Contains(h.fake.kinds(ipA), kJoin) {
		t.Fatalf("tier consistently off by the operator: created and joined: %v", h.fake.all())
	}
	// A pending reconfiguration on an enabled member blocks a join there.
	setOff(false)
	pending := on
	pending.Pending = true
	h.fake.mu.Lock()
	h.fake.byHost[ipA].rg, h.fake.byHost[ipB].rg, h.fake.byHost[ipC].rg = pending, on, on
	delete(h.fake.byHost[ipA].ags, AGName(h.group("g")))
	delete(h.fake.byHost[ipA].dbs, db)
	h.fake.mu.Unlock()
	n := h.count(ipA, kJoin)
	h.reconcileN("g", 3)
	if h.count(ipA, kJoin) != n {
		t.Fatalf("no JOIN while a reconfiguration is pending on the member")
	}
	if c := cond(h.group("g"), CondJoinWaiting); c == nil || !strings.Contains(c.Message, "pending") {
		t.Fatalf("JoinWaiting names the pending reconfiguration: %+v", c)
	}
}
