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

// SQLOP-50 (issue #90), area move-gates: the start, refusal, abort and retry of planned moves
// (catalog _work/sqlop-50/catalog.json). Each test names its scenario. These tests use only names
// that exist on the base (sqlop-49-abort-endpoint), so they can be run against it: every test
// below except TestSQLOP50FrozenSourceAfterOfflineNoForce fails there.

import (
	"context"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

// healthyNoRequest: b primary, planned moves allowed, no move requested yet.
func (h *harness) healthyNoRequest() {
	h.t.Helper()
	h.fake.addDB(ipB, stateONLINE)
	h.newGroup("g", "b", nil)
	h.reconcileN("g", 8)
	if g := h.group("g"); g.Status.Primary != "b" || g.Status.Phase != PhaseHealthy {
		h.t.Fatalf("setup: primary=%s phase=%s", g.Status.Primary, g.Status.Phase)
	}
	h.setPlannedMoves()
}

func (h *harness) started() int { return strings.Count(h.rec.all(), "PlannedMoveStarted") }

// cacheClock lets a test move the member-check cache's clock (its failure history) forward with
// the reconciler's.
func (h *harness) cacheClock() *atomic.Int64 {
	off := &atomic.Int64{}
	h.cache.Now = func() time.Time { return time.Now().Add(time.Duration(off.Load())) }
	return off
}

func (h *harness) annotateGroup(name, key, value string) {
	h.t.Helper()
	g := h.group(name)
	if g.Annotations == nil {
		g.Annotations = map[string]string{}
	}
	g.Annotations[key] = value
	if err := k8sClient.Update(context.Background(), g); err != nil {
		h.t.Fatal(err)
	}
}

func (h *harness) setVerdict(member, verdict string) {
	h.t.Helper()
	ctx := context.Background()
	set := &sqlv1alpha1.SQLInstanceSet{}
	if err := k8sClient.Get(ctx, types.NamespacedName{Name: "tier1", Namespace: h.ns}, set); err != nil {
		h.t.Fatal(err)
	}
	out := set.Status.MemberHealth[:0]
	for _, mh := range set.Status.MemberHealth {
		if mh.Name != member {
			out = append(out, mh)
		}
	}
	set.Status.MemberHealth = append(out, sqlv1alpha1.MemberHealthStatus{Name: member, Verdict: verdict, Since: metav1.Now()})
	if err := k8sClient.Status().Update(ctx, set); err != nil {
		h.t.Fatal(err)
	}
}

// SC-08 B/C (and SC-09, SC-10): the start decided on a cached reading (up to the cache's TTL
// old) in which the source still answered. The source no longer answers: the move must not start
// at all (base: started, then aborted on the next pass's fresh read).
func TestSQLOP50StartDecidesOnFreshReading(t *testing.T) {
	h := newHarness(t, "")
	h.healthyMoveSetup() // b primary, move to c requested
	h.cache.TTL = time.Hour
	h.down(ipB, true)
	h.reconcileN("g", 3)
	g := h.group("g")
	if n := h.started(); n != 0 || g.Status.Transition != nil {
		t.Fatalf("no move starts on a cached reading of a source that no longer answers: started %d, transition %+v\n%s", n, g.Status.Transition, h.rec.all())
	}
	if c := cond(g, CondMove); c == nil || (c.Reason != reasonRefused && c.Reason != "Waiting") {
		t.Fatalf("the request is refused or waits, with a reason: %+v", c)
	}
	h.mustAddress("no move", ipB)
}

// asyncView reports a replica as ASYNCHRONOUS_COMMIT on every view while it still reads
// SYNCHRONIZED: the moment after a person's MODIFY REPLICA (SC-16), or a DMV read that raced it.
type asyncView struct {
	Observer
	server string
}

func (o asyncView) Snapshot(ctx context.Context, t instanceset.Target) (*MemberSnapshot, error) {
	s, err := o.Observer.Snapshot(ctx, t)
	if s != nil {
		for _, gi := range s.Groups {
			if ri, ok := gi.Replicas[o.server]; ok {
				ri.Mode = modeAsync
				gi.Replicas[o.server] = ri
			}
		}
	}
	return s, err
}

// SC-16: a hand-switched asynchronous copy is never a move target, whatever its synchronization
// state reads; the refusal names the mode.
func TestSQLOP50AsyncCopyNeverMoveTarget(t *testing.T) {
	h := newHarness(t, "")
	h.healthyMoveSetup() // move to c
	h.cache.Observer = asyncView{Observer: h.fake, server: instanceset.PodName(h.set, "c")}
	h.reconcileN("g", 4)
	g := h.group("g")
	if k := h.fake.kinds(ipB); slices.Contains(k, kOffline) || slices.Contains(h.fake.kinds(ipC), kForce) {
		t.Fatalf("no OFFLINE / FORCE toward an asynchronous copy: %v", h.fake.all())
	}
	if h.started() != 0 || g.Status.Primary != "b" {
		t.Fatalf("not started: %d, primary %s", h.started(), g.Status.Primary)
	}
	if c := cond(g, CondMove); c == nil || c.Reason != reasonRefused || !strings.Contains(c.Message, "ASYNCHRONOUS_COMMIT") {
		t.Fatalf("refused naming the availability mode: %+v", c)
	}
	h.mustAddress("refused", ipB)
}

// SC-15 (move part): a move onto a member the slow-member detector judges Slow is refused.
func TestSQLOP50SlowMemberNeverMoveTarget(t *testing.T) {
	h := newHarness(t, "")
	h.healthyMoveSetup() // move to c
	h.setVerdict("c", "Slow")
	h.reconcileN("g", 3)
	g := h.group("g")
	if h.started() != 0 || g.Status.Primary != "b" || slices.Contains(h.fake.kinds(ipB), kOffline) {
		t.Fatalf("no move onto a Slow member: started %d primary %s %v", h.started(), g.Status.Primary, h.fake.all())
	}
	if c := cond(g, CondMove); c == nil || c.Reason != reasonRefused || !strings.Contains(c.Message, "Slow") {
		t.Fatalf("refused naming Slow: %+v", c)
	}
	h.mustAddress("refused", ipB)
}

// SC-101: the restart coordinator's move-off does not pick a Slow member (the first synchronized
// one in member order here) when a healthy one is there.
func TestSQLOP50MoveOffSkipsSlowMember(t *testing.T) {
	h := newHarness(t, "")
	h.r.StepsPerReconcile = 1
	h.healthyNoRequest()
	h.setVerdict("a", "Slow")
	h.annotate(AnnotationMovePrimaryOff, "b")
	h.reconcile("g")
	g := h.group("g")
	if tr := g.Status.Transition; tr == nil || tr.To != "c" {
		t.Fatalf("move-off goes to the healthy member c, not the Slow a: %+v %+v", tr, cond(g, CondMove))
	}
}

// SC-82 / SC-10: moves requested by annotation obey spec.failover.maxParallelRoleChanges.
func TestSQLOP50AnnotationMovesObeySetLimit(t *testing.T) {
	h := newHarness(t, "")
	h.r.StepsPerReconcile = 1
	names := []string{"g0", "g1", "g2"}
	h.healthyGroups(names...)
	h.setPlannedMoves()
	h.updateSet(func(s *sqlv1alpha1.SQLInstanceSet) { s.Spec.Failover.MaxParallelRoleChanges = 1 })
	for _, n := range names {
		h.annotateGroup(n, AnnotationMovePrimaryTo, "c")
	}
	open := func() int {
		n := 0
		for _, name := range names {
			if tr := h.group(name).Status.Transition; tr != nil && tr.Kind == KindPlannedMove {
				n++
			}
		}
		return n
	}
	for _, n := range names {
		h.reconcile(n)
		if o := open(); o > 1 {
			t.Fatalf("%d planned moves open with maxParallelRoleChanges=1\n%s", o, h.rec.all())
		}
	}
	h.tick = time.Second // the re-synchronization after each promotion waits on time
	for range 60 {
		for _, n := range names {
			h.reconcile(n)
			if o := open(); o > 1 {
				t.Fatalf("%d planned moves open with maxParallelRoleChanges=1", o)
			}
		}
	}
	for _, n := range names {
		if g := h.group(n); g.Status.Primary != "c" || g.Status.Transition != nil {
			t.Fatalf("%s: every waiting move runs in turn: primary %s transition %+v move %+v", n, g.Status.Primary, g.Status.Transition, cond(g, CondMove))
		}
	}
}

// failMovePatch refuses (403, as an admission policy would) every group patch of the annotations
// that leaves no move-primary-to while on is set (SC-11). A merge patch that empties the
// annotations does not name the key, so the result is judged, not the patch.
func failMovePatch(on *atomic.Bool) client.Client {
	return interceptor.NewClient(k8sWatchClient, interceptor.Funcs{
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			if g, ok := obj.(*sqlv1alpha1.SQLDatabaseGroup); ok && on.Load() {
				if data, err := patch.Data(obj); err == nil && strings.Contains(string(data), "annotations") && g.Annotations[AnnotationMovePrimaryTo] == "" {
					return apierrors.NewForbidden(schema.GroupResource{Group: "sqlop.digitaldisruptors.tech", Resource: "sqldatabasegroups"}, g.Name, errString("denied by policy"))
				}
			}
			return c.Patch(ctx, obj, patch, opts...)
		},
	})
}

type errString string

func (e errString) Error() string { return string(e) }

// SC-11: the abort's annotation removal is refused. The request is the consumed one: the same
// move is never started again by itself, and the address stays on the source.
func TestSQLOP50AbortedRequestNotRestartedWhenRemovalFails(t *testing.T) {
	h := newHarness(t, "")
	h.healthyMoveSetup()
	h.reconcile("g") // start
	if h.started() != 1 {
		t.Fatalf("setup: %s", h.rec.all())
	}
	deny := &atomic.Bool{}
	deny.Store(true)
	h.r.Client = failMovePatch(deny)
	h.down(ipB, true)
	// the abort pass: its error (if any) is not the test's concern, the outcome is
	_, _ = h.r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Name: "g", Namespace: h.ns}})
	if g := h.group("g"); g.Status.Transition != nil {
		t.Fatalf("setup: the move is aborted: %+v", g.Status.Transition)
	}
	h.down(ipB, false)
	for range 6 {
		_, _ = h.r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Name: "g", Namespace: h.ns}})
		h.now = h.now.Add(10 * time.Second)
	}
	if n := h.started(); n != 1 {
		t.Fatalf("the aborted request is not started again: PlannedMoveStarted %d\n%s", n, h.rec.all())
	}
	h.mustAddress("removal refused", ipB)
	deny.Store(false)
	h.reconcileN("g", 3)
	g := h.group("g")
	if _, ok := g.Annotations[AnnotationMovePrimaryTo]; ok {
		t.Fatalf("the consumed request is removed once the patch is allowed: %v", g.Annotations)
	}
	if n := h.started(); n != 1 || g.Status.Primary != "b" || slices.Contains(h.fake.kinds(ipB), kOffline) {
		t.Fatalf("nothing restarted: started %d primary %s %v", n, g.Status.Primary, h.fake.all())
	}
	h.mustAddress("after", ipB)
}

// SC-09: a person (or a script) re-requests the move at once after an abort; it waits the backoff
// with a visible reason and is then taken (base: started again at once).
func TestSQLOP50ReRequestAfterAbortWaits(t *testing.T) {
	h := newHarness(t, "")
	clock := h.cacheClock()
	h.healthyMoveSetup()
	h.reconcile("g") // start
	h.down(ipB, true)
	h.reconcile("g") // abort
	if g := h.group("g"); g.Status.Transition != nil || h.started() != 1 {
		t.Fatalf("setup: %+v", g.Status.Transition)
	}
	h.down(ipB, false)
	h.reconcile("g")
	h.annotate(AnnotationMovePrimaryTo, "c")
	for range 4 {
		h.reconcile("g")
		h.now = h.now.Add(30 * time.Second)
		clock.Add(int64(30 * time.Second))
	}
	g := h.group("g")
	if n := h.started(); n != 1 || g.Status.Transition != nil {
		t.Fatalf("a re-request within the backoff waits: started %d transition %+v\n%s", n, g.Status.Transition, h.rec.all())
	}
	if c := cond(g, CondMove); c == nil || c.Reason != "Waiting" || !strings.Contains(c.Message, "aborted") {
		t.Fatalf("the wait is visible: %+v", c)
	}
	if g.Annotations[AnnotationMovePrimaryTo] != "c" {
		t.Fatalf("the request is kept while it waits: %v", g.Annotations)
	}
	h.now = h.now.Add(5 * time.Minute)
	clock.Add(int64(5 * time.Minute))
	h.reconcileN("g", 6)
	if g := h.group("g"); g.Status.Primary != "c" {
		t.Fatalf("taken after the backoff: primary %s move %+v", g.Status.Primary, cond(g, CondMove))
	}
}

// SC-09: the rebalance planner does not ask again for a group whose planned move was just aborted.
func TestSQLOP50RebalancerSkipsGroupAfterAbort(t *testing.T) {
	h := newHarness(t, "")
	h.healthyNoRequest()
	if !groupEligible(h.group("g"), h.now) {
		t.Fatalf("setup: eligible before: %+v", h.group("g").Status)
	}
	h.annotate(AnnotationMovePrimaryTo, "c")
	h.reconcile("g") // start
	h.down(ipB, true)
	h.reconcile("g") // abort
	h.down(ipB, false)
	h.reconcileN("g", 3)
	g := h.group("g")
	if g.Status.Phase != PhaseHealthy || g.Status.Transition != nil {
		t.Fatalf("setup: healthy again after the abort: %s %+v", g.Status.Phase, g.Status.Transition)
	}
	if groupEligible(g, h.now) {
		t.Fatalf("a group whose move was aborted a moment ago is not eligible for the planner")
	}
	later := metav1.NewTime(h.now.Add(31 * time.Minute))
	g.Status.LastObserved = &later
	if !groupEligible(g, later.Time) {
		t.Fatalf("eligible again after the pause")
	}
}

// SC-08 variant A: the move is requested while the recorded primary does not answer: nothing is
// written to the slice and the group says why the move does not start.
func TestSQLOP50RequestWhileSourceUnobservedIsReported(t *testing.T) {
	h := newHarness(t, "")
	h.healthyNoRequest()
	h.down(ipB, true)
	h.reconcileN("g", 2)
	w := &sliceWrites{}
	h.r.Client = w.client()
	h.annotate(AnnotationMovePrimaryTo, "c")
	h.reconcileN("g", 2)
	g := h.group("g")
	if c := cond(g, CondMove); c == nil || !strings.Contains(c.Message, "not observed") {
		t.Fatalf("the request's condition says the source is not observed: %+v", c)
	}
	if !strings.Contains(h.rec.all(), "not observed") || h.started() != 0 {
		t.Fatalf("an event says so, nothing started:\n%s", h.rec.all())
	}
	if w.emptied() {
		t.Fatalf("the slice is not emptied: %v", w.writes)
	}
	h.mustAddress("source unobserved", ipB)
}

// SC-99: a request to move the primary to itself is refused with a message (base: removed
// silently).
func TestSQLOP50MoveToCurrentPrimaryRefused(t *testing.T) {
	h := newHarness(t, "")
	h.healthyNoRequest()
	h.annotate(AnnotationMovePrimaryTo, "b")
	h.reconcileN("g", 2)
	if !strings.Contains(h.rec.all(), "MoveRefused") || !strings.Contains(h.rec.all(), "already the primary") {
		t.Fatalf("a Warning names the refused request:\n%s", h.rec.all())
	}
	g := h.group("g")
	if _, ok := g.Annotations[AnnotationMovePrimaryTo]; ok || g.Status.Transition != nil || h.started() != 0 {
		t.Fatalf("removed, nothing started: %v %+v", g.Annotations, g.Status.Transition)
	}
	h.mustAddress("self", ipB)
}

// SC-98 / SC-100: the request is changed to another member while the move runs; the move ends as
// recorded (FORCE never redirected) and the dropped request is named in a Warning.
func TestSQLOP50ChangedRequestMidMoveIsReported(t *testing.T) {
	h := newHarness(t, "")
	h.r.StepsPerReconcile = 1
	h.healthyMoveSetup() // b -> c
	for range 10 {
		h.reconcile("g")
		if tr := h.group("g").Status.Transition; tr != nil && (tr.Step == StepPromote || tr.Step == StepResync) {
			break
		}
	}
	if tr := h.group("g").Status.Transition; tr == nil || tr.To != "c" {
		t.Fatalf("setup: move to c in progress: %+v", tr)
	}
	h.annotate(AnnotationMovePrimaryTo, "a")
	for range 30 {
		h.reconcile("g")
		h.now = h.now.Add(2 * time.Second)
		if h.group("g").Status.Transition == nil {
			break
		}
	}
	g := h.group("g")
	if g.Status.Transition != nil || g.Status.Primary != "c" {
		t.Fatalf("the move ends on c as recorded: %+v primary %s", g.Status.Transition, g.Status.Primary)
	}
	all := h.rec.all()
	if !strings.Contains(all, "MoveRequestDropped") || !strings.Contains(all, AnnotationMovePrimaryTo+"=a") {
		if g.Status.Primary != "a" {
			t.Fatalf("the request to a is neither run nor named as dropped:\n%s", all)
		}
	}
}

// SC-96: a new operator process whose clock runs 90 s ahead takes over a move recorded at
// OldPrimaryOffline (OFFLINE not in effect yet). It must not abort at once on the other
// process's timestamp; the move completes.
func TestSQLOP50TakeoverWithClockAheadDoesNotTimeOut(t *testing.T) {
	h := newHarness(t, "")
	h.r.StepsPerReconcile = 1
	h.healthyMoveSetup()
	h.fake.mu.Lock()
	h.fake.ignoreNext[kOffline] = 1 // OFFLINE accepted, no effect: b stays PRIMARY
	h.fake.mu.Unlock()
	h.reconcile("g") // start
	h.reconcile("g") // EmptyEndpoint: withdraw, record OFFLINE, send it
	if tr := h.group("g").Status.Transition; tr == nil || tr.Step != StepOffline {
		t.Fatalf("setup: step OldPrimaryOffline: %+v", tr)
	}
	h.restart()
	h.now = h.now.Add(90 * time.Second) // the new process's clock
	h.reconcile("g")
	g := h.group("g")
	if c := cond(g, CondMove); c != nil && c.Reason == ReasonMoveAborted {
		t.Fatalf("no timeout abort right after the takeover: %+v", c)
	}
	for range 20 {
		h.reconcile("g")
		h.now = h.now.Add(2 * time.Second)
	}
	g = h.group("g")
	if g.Status.Primary != "c" || g.Status.Transition != nil {
		t.Fatalf("the move completes: primary %s transition %+v move %+v blocked %+v", g.Status.Primary, g.Status.Transition, cond(g, CondMove), cond(g, CondBlocked))
	}
}

// SC-07 (regression, passes on the base): the source freezes after OFFLINE was recorded and sent
// without effect. Nothing is promoted (OldPrimaryUnobserved), and when it thaws as PRIMARY the
// move aborts with the address back on it.
func TestSQLOP50FrozenSourceAfterOfflineNoForce(t *testing.T) {
	h := newHarness(t, "")
	h.r.StepsPerReconcile = 1
	h.healthyMoveSetup()
	h.fake.mu.Lock()
	h.fake.ignoreNext[kOffline] = 1
	h.fake.mu.Unlock()
	h.reconcile("g")
	h.reconcile("g")
	h.down(ipB, true) // frozen
	h.reconcile("g")
	h.now = h.now.Add(offlineTimeout + time.Second)
	h.reconcile("g")
	if g := h.group("g"); !blocked(g, "OldPrimaryUnobserved") {
		t.Fatalf("OldPrimaryUnobserved while frozen: %+v", cond(g, CondBlocked))
	}
	h.down(ipB, false) // thaws as PRIMARY
	h.reconcileN("g", 3)
	g := h.group("g")
	if slices.Contains(h.fake.kinds(ipC), kForce) || g.Status.Primary != "b" || g.Status.Transition != nil {
		t.Fatalf("no FORCE, b stays primary: %v %+v", h.fake.all(), g.Status)
	}
	h.mustAddress("thawed", ipB)
}
