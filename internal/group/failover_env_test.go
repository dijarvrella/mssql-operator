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
	"k8s.io/apimachinery/pkg/types"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
)

// SQLOP-6: automatic failover against the fake cluster and an envtest API server.

// failoverHarness builds a healthy three-replica group with primary b and switches automatic
// failover on (spec.failover.automatic defaults to true; the flag is the Reconciler's field).
func failoverHarness(t *testing.T, flag bool) (*harness, string) {
	t.Helper()
	h := newHarness(t, "")
	h.fake.addDB(ipB, stateONLINE)
	h.newGroup("g", "b", nil)
	h.reconcileN("g", 8)
	g := h.group("g")
	if g.Status.Primary != "b" || g.Status.Phase != PhaseHealthy {
		t.Fatalf("setup: primary %q phase %q", g.Status.Primary, g.Status.Phase)
	}
	h.r.AllowAutomaticFailover = flag
	ag := g.Status.AvailabilityGroupName
	h.fake.write(ag, 50)
	h.reconcile("g") // the primary's last word: a and c SYNCHRONIZED, promotable
	for _, rs := range h.group("g").Status.Replicas {
		if rs.Member != "b" && !rs.Promotable {
			t.Fatalf("setup: %s not promotable: %+v", rs.Member, rs)
		}
	}
	return h, ag
}

func (h *harness) forces() []string {
	var out []string
	for _, host := range []string{ipA, ipB, ipC} {
		for _, k := range h.fake.kinds(host) {
			if k == kForce || k == kFailover {
				out = append(out, host+":"+k)
			}
		}
	}
	return out
}

// runFor reconciles with a 1 s clock step until done or n passes.
func (h *harness) runFor(n int, done func(*sqlv1alpha1.SQLDatabaseGroup) bool) *sqlv1alpha1.SQLDatabaseGroup {
	h.t.Helper()
	h.tick = time.Second
	defer func() { h.tick = 0 }()
	for range n {
		h.reconcile("g")
		if g := h.group("g"); done != nil && done(g) {
			return g
		}
	}
	return h.group("g")
}

func TestEnvAutomaticFailoverPrimaryLost(t *testing.T) {
	h, ag := failoverHarness(t, true)
	h.fake.mu.Lock()
	h.fake.byHost[ipB].down = true
	h.fake.mu.Unlock()

	// First pass: the trigger holds, the confirmation window has not passed; nothing is sent.
	h.reconcile("g")
	g := h.group("g")
	if c := cond(g, CondFailoverSuspect); c == nil || c.Status != metav1.ConditionTrue || c.Reason != TriggerPrimaryLost {
		t.Fatalf("FailoverSuspect %+v", c)
	}
	if f := h.forces(); len(f) != 0 {
		t.Fatalf("promoted before the confirmation window: %v", f)
	}
	gen := g.Status.Generation

	g = h.runFor(60, func(g *sqlv1alpha1.SQLDatabaseGroup) bool {
		es := addresses(h.slice("g"))
		return g.Status.Primary == "a" && len(es) == 1 && es[0] == ipA
	})
	if f := h.forces(); !slices.Equal(f, []string{ipA + ":" + kForce}) {
		t.Fatalf("expected exactly one FORCE_FAILOVER on a (equal LSNs, preferred b lost, then name order): %v", f)
	}
	if g.Status.Primary != "a" || g.Status.Generation <= gen {
		t.Fatalf("primary %q generation %d (was %d)", g.Status.Primary, g.Status.Generation, gen)
	}
	if es := addresses(h.slice("g")); !slices.Equal(es, []string{ipA}) {
		t.Fatalf("address %v", es)
	}
	if c := cond(g, CondEpochChanged); c != nil && c.Status == metav1.ConditionTrue {
		t.Fatalf("the operator's own failover must explain the epoch change: %+v", c)
	}
	if err := h.fake.tryWrite(ag); err != nil {
		t.Fatalf("new primary refuses writes: %v", err)
	}

	// The old primary returns restarted in place: RESOLVING. It is set SECONDARY, resumed, and the
	// failover ends Done with every replica SYNCHRONIZED on a.
	h.fake.mu.Lock()
	h.fake.byHost[ipB].down = false
	h.fake.byHost[ipB].ags[ag].role = roleRESOLVING
	h.fake.mu.Unlock()
	g = h.runFor(200, func(g *sqlv1alpha1.SQLDatabaseGroup) bool {
		return g.Status.Transition == nil && g.Status.Phase == PhaseHealthy
	})
	if g.Status.Transition != nil || g.Status.Phase != PhaseHealthy || g.Status.Primary != "a" {
		t.Fatalf("not converged: phase %q transition %+v primary %q conditions %+v", g.Status.Phase, g.Status.Transition, g.Status.Primary, g.Status.Conditions)
	}
	if !slices.Contains(h.fake.kinds(ipB), kSetRole) {
		t.Fatalf("returned old primary got no SET ROLE: %v", h.fake.kinds(ipB))
	}
	if f := h.forces(); len(f) != 1 {
		t.Fatalf("FORCE sent more than once: %v", f)
	}
}

func TestEnvAutomaticFailoverRestartedInPlace(t *testing.T) {
	h, ag := failoverHarness(t, true)
	// The primary's SQL process restarted: it answers RESOLVING; nobody is PRIMARY (dev crusters-test).
	h.fake.mu.Lock()
	h.fake.byHost[ipB].ags[ag].role = roleRESOLVING
	h.fake.mu.Unlock()
	g := h.runFor(60, func(g *sqlv1alpha1.SQLDatabaseGroup) bool {
		es := addresses(h.slice("g"))
		return len(es) == 1 && g.Status.Primary != "b"
	})
	if g.Status.Primary == "b" || g.Status.Primary == "" {
		t.Fatalf("no automatic promotion: primary %q conditions %+v", g.Status.Primary, g.Status.Conditions)
	}
	if c := cond(g, CondBlocked); c != nil && c.Status == metav1.ConditionTrue {
		t.Fatalf("Blocked %+v", c)
	}
	g = h.runFor(200, func(g *sqlv1alpha1.SQLDatabaseGroup) bool {
		return g.Status.Transition == nil && g.Status.Phase == PhaseHealthy
	})
	if g.Status.Phase != PhaseHealthy {
		t.Fatalf("not converged: %q %+v", g.Status.Phase, g.Status.Conditions)
	}
}

func TestEnvAutomaticFailoverOffWithoutFlag(t *testing.T) {
	h, _ := failoverHarness(t, false)
	h.fake.mu.Lock()
	h.fake.byHost[ipB].down = true
	h.fake.mu.Unlock()
	g := h.runFor(40, nil)
	if f := h.forces(); len(f) != 0 {
		t.Fatalf("promotion without --allow-automatic-failover: %v", f)
	}
	c := cond(g, CondAutomaticFailover)
	if c == nil || c.Status != metav1.ConditionFalse || c.Reason != "RefusedWithoutFlag" || !strings.Contains(c.Message, "NOT active") {
		t.Fatalf("AutomaticFailover %+v", c)
	}
	// spec.failover.automatic: false with the flag: still nothing, reason DisabledBySpec.
	h.r.AllowAutomaticFailover = true
	set := &sqlv1alpha1.SQLInstanceSet{}
	if err := k8sClient.Get(context.Background(), types.NamespacedName{Name: "tier1", Namespace: h.ns}, set); err != nil {
		t.Fatal(err)
	}
	off := false
	set.Spec.Failover.Automatic = &off
	if err := k8sClient.Update(context.Background(), set); err != nil {
		t.Fatal(err)
	}
	g = h.runFor(20, nil)
	if f := h.forces(); len(f) != 0 {
		t.Fatalf("promotion with spec.failover.automatic=false: %v", f)
	}
	if c := cond(g, CondAutomaticFailover); c == nil || c.Reason != "DisabledBySpec" {
		t.Fatalf("AutomaticFailover %+v", c)
	}
}

// The operator cannot reach the primary but the secondaries still see it CONNECTED: a path
// problem, not a lost primary. Nothing is promoted.
func TestEnvAutomaticFailoverOperatorPathCut(t *testing.T) {
	h, _ := failoverHarness(t, true)
	h.fake.mu.Lock()
	h.fake.opCut = map[string]bool{ipB: true}
	h.fake.mu.Unlock()
	g := h.runFor(40, nil)
	if f := h.forces(); len(f) != 0 {
		t.Fatalf("promotion while the secondaries still see the primary: %v", f)
	}
	if c := cond(g, CondFailoverSuspect); c != nil && c.Status == metav1.ConditionTrue {
		t.Fatalf("FailoverSuspect %+v", c)
	}
}

// A promotable copy that cannot be read may be the most advanced: nothing is promoted until it
// answers; then the higher LSN wins.
func TestEnvAutomaticFailoverWaitsForEveryPromotableCopy(t *testing.T) {
	h, ag := failoverHarness(t, true)
	h.fake.mu.Lock()
	h.fake.byHost[ipB].down = true
	h.fake.byHost[ipC].down = true
	h.fake.mu.Unlock()
	g := h.runFor(30, nil)
	if f := h.forces(); len(f) != 0 {
		t.Fatalf("promoted while promotable copy c could not be read: %v", f)
	}
	if c := cond(g, CondAutomaticFailover); c == nil || c.Reason != "Waiting" || !strings.Contains(c.Message, "c cannot be read") {
		t.Fatalf("AutomaticFailover %+v", c)
	}
	// c returns ahead of a: c is promoted.
	h.fake.mu.Lock()
	h.fake.byHost[ipC].down = false
	h.fake.byHost[ipC].ags[ag].lsn += 7
	h.fake.mu.Unlock()
	g = h.runFor(60, func(g *sqlv1alpha1.SQLDatabaseGroup) bool { return g.Status.Primary == "c" })
	if f := h.forces(); !slices.Equal(f, []string{ipC + ":" + kForce}) {
		t.Fatalf("expected FORCE on c (higher LSN): %v; primary %q", f, g.Status.Primary)
	}
}

// A copy on a higher epoch than recorded: someone else changed roles; a person decides.
func TestEnvAutomaticFailoverRefusesHigherEpoch(t *testing.T) {
	h, ag := failoverHarness(t, true)
	h.fake.mu.Lock()
	h.fake.byHost[ipB].down = true
	h.fake.byHost[ipA].ags[ag].seq += 1 << 32
	h.fake.mu.Unlock()
	g := h.runFor(30, nil)
	if f := h.forces(); len(f) != 0 {
		t.Fatalf("promoted with a copy on a higher epoch: %v", f)
	}
	if c := cond(g, CondAutomaticFailover); c == nil || c.Reason != "NeedsPerson" {
		t.Fatalf("AutomaticFailover %+v", c)
	}
}
