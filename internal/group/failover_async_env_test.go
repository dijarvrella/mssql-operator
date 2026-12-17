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
	"slices"
	"strings"
	"testing"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

// SQLOP-6 with an asynchronous copy (the production state since 2026-12-15: every copy on one
// member is ASYNCHRONOUS_COMMIT; design 19 3.3, N2). Group: primary b, copies a and c. Without the
// mode rule the target is a (equal LSNs, name order).

// A person makes a asynchronous and the primary dies before any pass: status still says a is
// promotable. The decision reads the mode itself: c is promoted, a never gets FORCE_FAILOVER.
func TestEnvAutomaticFailoverNeverPicksAsyncCopySwitchedAfterLastPass(t *testing.T) {
	h, _ := failoverHarness(t, true)
	srvA := instanceset.PodName(h.set, "a")
	h.setFake(func(c *fakeCluster) {
		c.async = map[string]bool{srvA: true}
		c.byHost[ipB].down = true
	})
	if p := h.promotable(); !p["a"] {
		t.Fatalf("setup: the stale status must still say a is promotable: %v", p)
	}
	g := h.runFor(60, func(g *sqlv1alpha1.SQLDatabaseGroup) bool { return g.Status.Primary != "b" })
	if f := h.forces(); !slices.Equal(f, []string{ipC + ":" + kForce}) || g.Status.Primary != "c" {
		t.Fatalf("want one FORCE_FAILOVER on the synchronous copy c, got %v, primary %q", f, g.Status.Primary)
	}
}

// The copy is switched to asynchronous after the target was chosen, before FORCE_FAILOVER: the
// read right before the statement refuses it.
func TestEnvAutomaticFailoverAsyncSwitchBetweenDecisionAndForce(t *testing.T) {
	h, _ := failoverHarness(t, true)
	srvA := instanceset.PodName(h.set, "a")
	h.r.crashAt = func(at string) bool {
		if at == "failover:decided" {
			h.setFake(func(c *fakeCluster) { c.async = map[string]bool{srvA: true} })
		}
		return false
	}
	h.setFake(func(c *fakeCluster) { c.byHost[ipB].down = true })
	g := h.runFor(60, func(g *sqlv1alpha1.SQLDatabaseGroup) bool { return g.Status.Primary != "b" })
	if f := h.forces(); !slices.Equal(f, []string{ipC + ":" + kForce}) || g.Status.Primary != "c" {
		t.Fatalf("want one FORCE_FAILOVER on c only, got %v, primary %q", f, g.Status.Primary)
	}
}

// An asynchronous copy that is ahead of the synchronous one, or is the only one left to promote:
// nothing is promoted, a person decides.
func TestEnvAutomaticFailoverAsyncCopyNeedsPerson(t *testing.T) {
	for name, change := range map[string]func(h *harness, ag string){
		"async ahead": func(h *harness, ag string) {
			srvA := instanceset.PodName(h.set, "a")
			h.setFake(func(c *fakeCluster) {
				c.async = map[string]bool{srvA: true}
				c.byHost[ipA].ags[ag].lsn += 3
			})
		},
		"every copy async": func(h *harness, _ string) {
			srvA, srvC := instanceset.PodName(h.set, "a"), instanceset.PodName(h.set, "c")
			h.setFake(func(c *fakeCluster) { c.async = map[string]bool{srvA: true, srvC: true} })
		},
	} {
		t.Run(name, func(t *testing.T) {
			h, ag := failoverHarness(t, true)
			change(h, ag)
			h.setFake(func(c *fakeCluster) { c.byHost[ipB].down = true })
			g := h.runFor(30, nil)
			if f := h.forces(); len(f) != 0 {
				t.Fatalf("promoted: %v", f)
			}
			if c := cond(g, CondAutomaticFailover); c == nil || c.Reason != failoverNeedsPerson || !strings.Contains(c.Message, modeAsync) {
				t.Fatalf("AutomaticFailover %+v", c)
			}
		})
	}
}

// A pass that reads the primary while a is asynchronous records a as not promotable.
func TestEnvAsyncCopyIsNotPromotable(t *testing.T) {
	h, _ := failoverHarness(t, true)
	srvA := instanceset.PodName(h.set, "a")
	h.setFake(func(c *fakeCluster) { c.async = map[string]bool{srvA: true} })
	h.reconcile("g")
	if p := h.promotable(); p["a"] || !p["c"] {
		t.Fatalf("promotable %v, want c only", p)
	}
}
