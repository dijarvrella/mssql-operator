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

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

// SQLOP-6 with an asynchronous copy (the production state since 2026-12-15: every copy on one
// member is ASYNCHRONOUS_COMMIT; design 19 3.3, N2). Group: primary b, copies a and c. Without the
// mode rule the target is a (equal LSNs, name order).

// refusedForAsync: nothing was promoted and the condition names the asynchronous copy.
func (h *harness) refusedForAsync(g *sqlv1alpha1.SQLDatabaseGroup, want string) {
	h.t.Helper()
	if f := h.forces(); len(f) != 0 || g.Status.Primary != "b" {
		h.t.Fatalf("promoted: %v, primary %q", f, g.Status.Primary)
	}
	c := cond(g, CondAutomaticFailover)
	if c == nil || c.Reason != failoverNeedsPerson || !strings.Contains(c.Message, modeAsync) || !strings.Contains(c.Message, want) {
		h.t.Fatalf("AutomaticFailover %+v, want %s naming %s and %q", c, failoverNeedsPerson, modeAsync, want)
	}
	if b := cond(g, CondBlocked); b == nil || b.Status != metav1.ConditionTrue {
		h.t.Fatalf("Blocked %+v", b)
	}
}

// A person makes a asynchronous and the primary is lost before any pass: status still says a is
// promotable. The decision reads the mode itself: a is never promoted. Neither is c: without
// another synchronous copy its database would not open (real-SQL run 50152671653).
func TestEnvAutomaticFailoverAsyncCopySwitchedAfterLastPass(t *testing.T) {
	h, _ := failoverHarness(t, true)
	srvA := instanceset.PodName(h.set, "a")
	h.setFake(func(c *fakeCluster) {
		c.async = map[string]bool{srvA: true}
		c.byHost[ipB].down = true
	})
	if p := h.promotable(); !p["a"] {
		t.Fatalf("setup: the stale status must still say a is promotable: %v", p)
	}
	h.refusedForAsync(h.runFor(30, nil), "promoting c would not bring writes back")
}

// The primary restarted in place and answers: it is the other synchronous copy, so the promotion
// brings writes back. The synchronous c is promoted, never the asynchronous a.
func TestEnvAutomaticFailoverPicksSyncCopyWhenOldPrimaryAnswers(t *testing.T) {
	h, ag := failoverHarness(t, true)
	srvA := instanceset.PodName(h.set, "a")
	h.setFake(func(c *fakeCluster) {
		c.async = map[string]bool{srvA: true}
		c.byHost[ipB].ags[ag].role = roleRESOLVING
	})
	g := h.runFor(60, func(g *sqlv1alpha1.SQLDatabaseGroup) bool { return g.Status.Primary != "b" })
	if f := h.forces(); !slices.Equal(f, []string{ipC + ":" + kForce}) || g.Status.Primary != "c" {
		t.Fatalf("want one FORCE_FAILOVER on the synchronous copy c, got %v, primary %q", f, g.Status.Primary)
	}
}

// A copy is switched to asynchronous after the target (a, by name) was chosen, before
// FORCE_FAILOVER: the read right before the statement refuses it, whether the target itself or the
// only other synchronous copy was switched.
func TestEnvAutomaticFailoverAsyncSwitchBetweenDecisionAndForce(t *testing.T) {
	for name, member := range map[string]string{"the target": "a", "its only synchronous partner": "c"} {
		t.Run(name, func(t *testing.T) {
			h, _ := failoverHarness(t, true)
			srv := instanceset.PodName(h.set, member)
			decided := 0
			h.r.crashAt = func(at string) bool {
				if at == "failover:decided" {
					decided++
					h.setFake(func(c *fakeCluster) { c.async = map[string]bool{srv: true} })
				}
				return false
			}
			h.setFake(func(c *fakeCluster) { c.byHost[ipB].down = true })
			g := h.runFor(60, nil)
			if decided == 0 {
				t.Fatal("no failover was decided")
			}
			h.refusedForAsync(g, "would not bring writes back")
		})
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
