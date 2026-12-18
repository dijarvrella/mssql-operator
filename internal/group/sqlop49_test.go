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

// SQLOP-49 (issue #89): prod 2026-12-18, a planned move c -> b on a group whose source c had
// failing member checks withdrew the client address, then found c unobserved and aborted; the
// abort recorded no address, so the rule "no address until the recorded primary answers as
// PRIMARY" kept the slice empty (and reverted a person's patch) until status and slice were
// patched by hand. These tests replay that sequence on the envtest harness (b is the source here).

import (
	"context"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

// sliceWrites records every address list the operator writes to an EndpointSlice.
type sliceWrites struct {
	mu     sync.Mutex
	writes [][]string
}

func (s *sliceWrites) client() client.Client {
	rec := func(obj client.Object) {
		if es, ok := obj.(*discoveryv1.EndpointSlice); ok {
			s.mu.Lock()
			s.writes = append(s.writes, addresses(es))
			s.mu.Unlock()
		}
	}
	return interceptor.NewClient(k8sWatchClient, interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			err := c.Create(ctx, obj, opts...)
			if err == nil {
				rec(obj)
			}
			return err
		},
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			err := c.Update(ctx, obj, opts...)
			if err == nil {
				rec(obj)
			}
			return err
		},
	})
}

func (s *sliceWrites) emptied() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.ContainsFunc(s.writes, func(a []string) bool { return len(a) == 0 })
}

// restart replaces the reconciler as a new operator process would start: a fresh member-check
// cache and no per-process memory; the cluster objects and the members stay as they are.
func (h *harness) restart() {
	h.t.Helper()
	old := h.r
	h.cache = &SnapshotCache{Observer: h.fake, TTL: time.Nanosecond, Now: func() time.Time { return time.Now() }}
	h.r = &Reconciler{Client: old.Client, Snapshots: h.cache, Exec: h.fake, Query: h.fake, Recorder: h.rec, Now: old.Now,
		ResyncSettle: old.ResyncSettle, AllowPlannedMoves: old.AllowPlannedMoves, StepsPerReconcile: old.StepsPerReconcile}
}

func (h *harness) mustAddress(when string, want ...string) {
	h.t.Helper()
	if a := addresses(h.slice("g")); !slices.Equal(a, want) {
		h.t.Fatalf("%s: slice %v, want %v (status.endpointTarget %q, transition %+v, move %+v)", when, a, want,
			h.group("g").Status.EndpointTarget, h.group("g").Status.Transition, cond(h.group("g"), CondMove))
	}
}

// The prod sequence: the move starts while the source answers, then the source stops answering
// before the first step. The move aborts without ever emptying the slice, the address stays on the
// source in the abort pass and in every pass after it, and nothing is sent.
func TestSQLOP49AbortWhileSourceUnobservedKeepsAddress(t *testing.T) {
	h := newHarness(t, "")
	h.healthyMoveSetup() // b primary, move to c requested
	h.reconcile("g")     // start: transition recorded (step EmptyEndpoint)
	if tr := h.group("g").Status.Transition; tr == nil || tr.Kind != KindPlannedMove || tr.Step != StepEmptyEndpoint {
		t.Fatalf("setup: transition %+v", tr)
	}
	h.mustAddress("after the start", ipB)
	w := &sliceWrites{}
	h.r.Client = w.client()
	h.down(ipB, true) // b's member checks time out from here on
	n := len(h.fake.all())
	h.reconcile("g") // the abort pass
	g := h.group("g")
	if c := cond(g, CondMove); c == nil || c.Reason != ReasonMoveAborted || g.Status.Transition != nil {
		t.Fatalf("the move is aborted in this pass: %+v %+v", c, g.Status.Transition)
	}
	h.mustAddress("after the abort pass", ipB)
	if g.Status.EndpointTarget != ipB {
		t.Fatalf("status.endpointTarget records the address: %q", g.Status.EndpointTarget)
	}
	h.reconcileN("g", 4) // b still does not answer
	h.mustAddress("passes after the abort, b unobserved", ipB)
	if w.emptied() {
		t.Fatalf("the slice was emptied on the way: %v", w.writes)
	}
	if extra := h.fake.all()[n:]; len(extra) != 0 {
		t.Fatalf("nothing is sent once the source is unobserved: %v", extra)
	}
	// b answers again: nothing changed roles, it stays the primary with its address.
	h.down(ipB, false)
	h.reconcileN("g", 2)
	h.mustAddress("b answers again", ipB)
	if g := h.group("g"); g.Status.Primary != "b" {
		t.Fatalf("b stays the primary: %+v", g.Status)
	}
}

// The source's latest member check failed (another group's pass or the background check saw it)
// while this pass still holds an earlier answer: the move is not started at all.
func TestSQLOP49NoStartWhileSourceChecksFail(t *testing.T) {
	h := newHarness(t, "")
	h.healthyMoveSetup()
	h.cache.TTL = time.Hour // this pass reads the answers cached by the setup
	now := time.Now()
	h.cache.mu.Lock()
	h.cache.hist[h.memberID("b")+"|"+ipB] = &checkHistory{failingSince: now.Add(-40 * time.Second), failures: 3, lastCheck: now}
	h.cache.mu.Unlock()
	h.reconcileN("g", 2)
	g := h.group("g")
	if g.Status.Transition != nil {
		t.Fatalf("no move starts while the source's checks fail: %+v", g.Status.Transition)
	}
	if c := cond(g, CondMove); c == nil || c.Reason != reasonRefused || !strings.Contains(c.Message, "member checks of b are failing") {
		t.Fatalf("refused, naming the failing checks: %+v", c)
	}
	h.mustAddress("refused move", ipB)
}

func (h *harness) memberID(m string) string { return h.ns + "/tier1/" + m }

// A process stop at each point of the withdrawal and the abort: the address was withdrawn (the
// source answered), the process stopped before OFFLINE was recorded, and the source stopped
// answering. Whichever point the next process stops at, the address is back on the source and is
// never left empty once the abort pass has run.
func TestSQLOP49RestartMidAbort(t *testing.T) {
	for _, second := range []string{"", "move:addressRestored", "move:abortRecorded"} {
		t.Run("then-"+strings.TrimPrefix(nz(second, "none"), "move:"), func(t *testing.T) {
			h := newHarness(t, "")
			h.healthyMoveSetup()
			h.reconcile("g") // start
			crashed := false
			h.r.crashAt = func(p string) bool {
				if p == "move:withdrawn" && !crashed {
					crashed = true
					return true
				}
				return false
			}
			h.reconcile("g") // withdraws the address, then the process stops
			if !crashed {
				t.Fatalf("the crash point move:withdrawn was not reached: %+v", h.group("g").Status.Transition)
			}
			h.mustAddress("withdrawn before the stop")
			h.down(ipB, true)
			h.restart()
			if second != "" {
				hit := false
				h.r.crashAt = func(p string) bool {
					if p == second && !hit {
						hit = true
						return true
					}
					return false
				}
				h.reconcile("g")
				if !hit {
					t.Fatalf("the crash point %s was not reached", second)
				}
				h.mustAddress("after the stop at "+second, ipB)
				h.restart()
			}
			h.reconcileN("g", 4)
			g := h.group("g")
			if c := cond(g, CondMove); c == nil || c.Reason != ReasonMoveAborted || g.Status.Transition != nil {
				t.Fatalf("the move ends aborted: %+v %+v", c, g.Status.Transition)
			}
			h.mustAddress("after the restarts", ipB)
			if g.Status.EndpointTarget != ipB || g.Status.Primary != "b" {
				t.Fatalf("recorded: endpointTarget %q primary %q", g.Status.EndpointTarget, g.Status.Primary)
			}
			if k := h.fake.kinds(ipB); slices.Contains(k, kOffline) || slices.Contains(h.fake.kinds(ipC), kForce) {
				t.Fatalf("no OFFLINE and no FORCE: %v", h.fake.all())
			}
		})
	}
}

// A group left with no recorded address after an aborted move (as the prod operator left it) gets
// the address back from the withdrawal note while the source still has that IP, and not when the
// source has another IP or answers as something other than PRIMARY.
func TestSQLOP49WithdrawalNoteRestoresAddress(t *testing.T) {
	for _, tc := range []struct {
		name, note string
		resolving  bool
		want       []string
	}{
		{"same-ip", "b=" + ipB, false, []string{ipB}},
		{"other-ip", "b=10.9.9.9", false, []string{}},
		{"other-member", "c=" + ipB, false, []string{}},
		{"source-answers-resolving", "b=" + ipB, true, []string{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, "")
			h.fake.addDB(ipB, stateONLINE)
			h.newGroup("g", "b", nil)
			h.reconcileN("g", 8)
			ctx := context.Background()
			es := h.slice("g")
			es.Endpoints = nil
			es.Annotations = map[string]string{AnnotationWithdrawnForMove: tc.note}
			if err := k8sClient.Update(ctx, es); err != nil {
				t.Fatal(err)
			}
			g := h.group("g")
			g.Status.EndpointTarget = ""
			setCond(g, CondMove, metav1.ConditionFalse, ReasonMoveAborted, "check before OFFLINE failed: source b is not observed as PRIMARY")
			if err := k8sClient.Status().Update(ctx, g); err != nil {
				t.Fatal(err)
			}
			if tc.resolving {
				ag := AGName(g)
				h.fake.mu.Lock()
				h.fake.byHost[ipB].ags[ag].role = roleRESOLVING
				h.fake.mu.Unlock()
			} else {
				h.down(ipB, true)
			}
			h.reconcileN("g", 3)
			h.mustAddress(tc.name, tc.want...)
			if len(tc.want) > 0 {
				if es := h.slice("g"); es.Annotations[AnnotationWithdrawnForMove] != "" {
					t.Fatalf("the note is removed with the address: %v", es.Annotations)
				}
				if es := h.slice("g"); es.Endpoints[0].TargetRef == nil || es.Endpoints[0].TargetRef.Name != instanceset.PodName(h.set, "b") {
					t.Fatalf("the address names b's pod: %+v", es.Endpoints[0].TargetRef)
				}
			}
		})
	}
}
