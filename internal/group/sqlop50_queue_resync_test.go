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

// SQLOP-50 (issue #90), area queue-resync: scenarios SC-21, SC-22, SC-23, SC-41, SC-50, SC-52,
// SC-71, SC-73 of the catalog (_work/sqlop-50/catalog.json). Every test here fails on
// sqlop-49-abort-endpoint (4d5a1d9).

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/controller/priorityqueue"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

// toResync runs the move b -> c of healthyMoveSetup until it waits in Resynchronize with c's
// address published (the frozen clock keeps it Settling there).
func (h *harness) toResync() {
	h.t.Helper()
	h.r.AllowAutomaticResync = true // --allow-automatic-resync
	h.tick = 3 * time.Second        // the ladder's rungs time out in real time
	h.healthyMoveSetup()
	srvA := instanceset.PodName(h.set, "a")
	h.fake.onExec = func(host, kind string) {
		if kind == kForce { // a cut off right after the promotion: the move waits in Resynchronize
			h.fake.disconnect[srvA] = true
		}
	}
	for range 10 {
		h.reconcile("g")
		g := h.group("g")
		if tr := g.Status.Transition; tr != nil && tr.Step == StepResync && slices.Equal(addresses(h.slice("g")), []string{ipC}) {
			h.fake.onExec = nil
			if g.Status.Primary != "c" || g.Status.EndpointTarget != ipC {
				h.t.Fatalf("setup: in Resynchronize the primary is c, published: %s %q", g.Status.Primary, g.Status.EndpointTarget)
			}
			return
		}
	}
	h.t.Fatalf("setup: the move did not reach %s with c published: %+v, slice %v", StepResync, h.group("g").Status.Transition, addresses(h.slice("g")))
}

func (h *harness) setRole(ip, role string) {
	h.t.Helper()
	ag := AGName(h.group("g"))
	h.fake.mu.Lock()
	h.fake.byHost[ip].ags[ag].role = role
	h.fake.mu.Unlock()
}

// SC-41: the move has promoted c and published its address; then the operator cannot read c (its
// checks time out, the server itself is fine). The address stays on c in every pass, nothing is
// sent, and after the resync bound the group is Blocked (PromotedPrimaryLost) with the recovery
// text instead of waiting in Resynchronize forever. When c answers again the move ends.
func TestSQLOP50ResyncKeepsAddressWhileNewPrimaryUnobserved(t *testing.T) {
	h := newHarness(t, "")
	h.toResync()
	w := &sliceWrites{}
	h.r.Client = w.client()
	n := len(h.fake.all())
	h.down(ipC, true)
	for i := range 5 {
		h.reconcile("g")
		h.mustAddress(fmt.Sprintf("c unobserved in Resynchronize, pass %d", i+1), ipC)
	}
	if w.emptied() {
		t.Fatalf("the slice was emptied while c did not answer: %v", w.writes)
	}
	g := h.group("g")
	if g.Status.Transition == nil || g.Status.Transition.Step != StepResync {
		t.Fatalf("within the bound the move waits in %s: %+v", StepResync, g.Status.Transition)
	}
	if c := cond(g, CondPrimaryUnobserved); c == nil || c.Status != metav1.ConditionTrue || c.Reason != reasonNotObserved {
		t.Fatalf("PrimaryUnobserved names c: %+v", c)
	}
	// past the resync bound, c still unobserved: Blocked, bounded, the address kept
	h.now = h.now.Add(resyncTimeout + time.Second)
	res := h.reconcile("g")
	g = h.group("g")
	if !blocked(g, reasonPromotedPrimaryLost) {
		t.Fatalf("past the resync bound: Blocked %s expected, got %+v (transition %+v)", reasonPromotedPrimaryLost, cond(g, CondBlocked), g.Status.Transition)
	}
	if c := cond(g, CondBlocked); !strings.Contains(c.Message, "does not promote b again") || !strings.Contains(c.Message, "cannot be read by the operator") {
		t.Fatalf("the Blocked text names the move and the manual recovery: %s", c.Message)
	}
	if res.RequeueAfter > blockedNoPrimaryRecheck {
		t.Fatalf("blocked with nobody observed primary: requeue %s, want <= %s", res.RequeueAfter, blockedNoPrimaryRecheck)
	}
	h.mustAddress("Blocked past the bound, c unobserved with the same IP", ipC)
	h.reconcileN("g", 3)
	h.mustAddress("Blocked, later passes", ipC)
	if extra := h.fake.all()[n:]; len(extra) != 0 {
		t.Fatalf("nothing is sent while c does not answer: %v", extra)
	}
	// c answers again: the block clears and the move ends (the replicas are synchronized)
	h.down(ipC, false)
	h.reconcileN("g", 3)
	g = h.group("g")
	if g.Status.Transition != nil || g.Status.Primary != "c" {
		t.Fatalf("c answers again: the move ends with c primary: %+v %s", g.Status.Transition, g.Status.Primary)
	}
	if c := cond(g, CondBlocked); c != nil && c.Status == metav1.ConditionTrue {
		t.Fatalf("the block clears once c is observed PRIMARY: %+v", c)
	}
	h.mustAddress("after c answered", ipC)
	if w.emptied() {
		t.Fatalf("the slice was emptied on the way: %v", w.writes)
	}
}

// SC-71: c's checks fail and answer by turns during Resynchronize. The address does not follow
// each check: it stays on c (no empty write at all).
func TestSQLOP50ResyncAddressDoesNotFlap(t *testing.T) {
	h := newHarness(t, "")
	h.toResync()
	w := &sliceWrites{}
	h.r.Client = w.client()
	for i := range 12 {
		h.down(ipC, i%2 == 0)
		h.reconcile("g")
		h.mustAddress("intermittent checks of c", ipC)
	}
	if len(w.writes) != 0 {
		t.Fatalf("the slice was rewritten while c's checks flapped: %v", w.writes)
	}
}

// SC-73: the new primary's pod is gone during Resynchronize (no pod IP), or c comes back in place
// RESOLVING: nobody is primary. The address is withdrawn at once (positive evidence), the group is
// Blocked within the resync bound with the recovery text and a short recheck, and nothing is sent:
// the old primary b is never promoted again by the operator.
func TestSQLOP50ResyncNewPrimaryLost(t *testing.T) {
	for _, tc := range []string{"pod-gone", "back-resolving"} {
		t.Run(tc, func(t *testing.T) {
			h := newHarness(t, "")
			h.toResync()
			n := len(h.fake.all())
			switch tc {
			case "pod-gone":
				h.setMember("c", func(m *sqlv1alpha1.MemberStatus) { m.PodIP = ""; m.Ready = false; m.Reachable = false })
			case "back-resolving":
				h.setRole(ipC, roleRESOLVING)
			}
			h.reconcile("g")
			h.mustAddress("nobody is primary")
			if tr := h.group("g").Status.Transition; tr == nil || tr.Step != StepResync {
				t.Fatalf("within the bound the move waits: %+v", tr)
			}
			h.now = h.now.Add(resyncTimeout + time.Second)
			res := h.reconcile("g")
			g := h.group("g")
			if !blocked(g, reasonPromotedPrimaryLost) {
				t.Fatalf("past the resync bound: Blocked %s expected, got %+v, phase %s", reasonPromotedPrimaryLost, cond(g, CondBlocked), g.Status.Phase)
			}
			if c := cond(g, CondBlocked); !strings.Contains(c.Message, "Manual recovery") {
				t.Fatalf("the Blocked text carries the manual recovery: %s", c.Message)
			}
			if res.RequeueAfter > blockedNoPrimaryRecheck {
				t.Fatalf("requeue %s, want <= %s", res.RequeueAfter, blockedNoPrimaryRecheck)
			}
			h.reconcileN("g", 3)
			h.mustAddress("still nobody primary")
			if g := h.group("g"); !blocked(g, reasonPromotedPrimaryLost) || g.Status.Phase != PhaseBlocked {
				t.Fatalf("the block stays while nobody is primary: %+v %s", cond(g, CondBlocked), g.Status.Phase)
			}
			if extra := h.fake.all()[n:]; len(extra) != 0 {
				t.Fatalf("nothing is sent while nobody is primary (b is not promoted again): %v", extra)
			}
			if tc == "back-resolving" {
				// a person makes c PRIMARY again: the address is republished on the next pass
				h.setRole(ipC, rolePRIMARY)
				h.reconcileN("g", 2)
				h.mustAddress("c PRIMARY again", ipC)
				if c := cond(h.group("g"), CondBlocked); c != nil && c.Status == metav1.ConditionTrue {
					t.Fatalf("the block clears: %+v", c)
				}
			}
		})
	}
}

// SC-50, SC-52: the primary's SQL process restarts in place (same IP) and comes back RESOLVING,
// idle or right after a planned move was recorded. The address is withdrawn while it answers
// non-PRIMARY, the group is Blocked NoPrimary, and it is read again within blockedNoPrimaryRecheck
// (it was a minute): a person's recovery is republished at once. Nothing is sent.
func TestSQLOP50InPlaceCrashRecheckedSoon(t *testing.T) {
	for _, tc := range []string{"idle", "at-EmptyEndpoint"} {
		t.Run(tc, func(t *testing.T) {
			h := newHarness(t, "")
			h.healthyMoveSetup() // b primary; a move to c requested
			if tc == "idle" {
				g := h.group("g")
				delete(g.Annotations, AnnotationMovePrimaryTo)
				if err := k8sClient.Update(context.Background(), g); err != nil {
					t.Fatal(err)
				}
			} else {
				h.reconcile("g") // the move is recorded at EmptyEndpoint
				if tr := h.group("g").Status.Transition; tr == nil || tr.Step != StepEmptyEndpoint {
					t.Fatalf("setup: %+v", tr)
				}
				h.down(ipB, true) // killed: the step aborts, the address stays on b
				h.reconcile("g")
				if g := h.group("g"); g.Status.Transition != nil {
					t.Fatalf("the move aborts while b is down: %+v", g.Status.Transition)
				}
				h.mustAddress("b down after the abort", ipB)
				h.down(ipB, false)
			}
			n := len(h.fake.all())
			h.setRole(ipB, roleRESOLVING)
			res := h.reconcile("g")
			g := h.group("g")
			h.mustAddress("b answers RESOLVING")
			if !blocked(g, "NoPrimary") {
				t.Fatalf("Blocked NoPrimary expected: %+v", cond(g, CondBlocked))
			}
			if res.RequeueAfter != blockedNoPrimaryRecheck {
				t.Fatalf("NoPrimary: requeue %s, want %s", res.RequeueAfter, blockedNoPrimaryRecheck)
			}
			if extra := h.fake.all()[n:]; len(extra) != 0 {
				t.Fatalf("nothing is sent: %v", extra)
			}
			h.setRole(ipB, rolePRIMARY) // a person's recovery
			h.reconcile("g")
			h.mustAddress("b PRIMARY again", ipB)
		})
	}
}

// SC-22: the result of every pass carries its queue priority, so a group first queued from the
// initial list (-100) competes at 0 from its first requeue on, and a group with a move requested
// or open at PriorityUrgent.
func TestSQLOP50ResultCarriesPriority(t *testing.T) {
	h := newHarness(t, "")
	h.fake.addDB(ipB, stateONLINE)
	h.newGroup("g", "b", nil)
	h.reconcileN("g", 8)
	res := h.reconcile("g")
	if res.Priority == nil || *res.Priority != 0 {
		t.Fatalf("a healthy group's requeue carries priority 0, got %v", res.Priority)
	}
	h.setPlannedMoves()
	h.annotate(AnnotationMovePrimaryTo, "c")
	res = h.reconcile("g") // the move starts
	if res.Priority == nil || *res.Priority != PriorityUrgent {
		t.Fatalf("a group with a move requested or open: priority %d, got %v", PriorityUrgent, res.Priority)
	}
	res = h.reconcile("g")
	if tr := h.group("g").Status.Transition; tr != nil && (res.Priority == nil || *res.Priority != PriorityUrgent) {
		t.Fatalf("an open move: priority %d, got %v", PriorityUrgent, res.Priority)
	}
}

// fakePQ records what was added to a priority queue.
type fakePQ struct {
	workqueue.TypedRateLimitingInterface[reconcile.Request]
	mu    sync.Mutex
	added []int
}

func (q *fakePQ) AddWithOpts(o priorityqueue.AddOpts, items ...reconcile.Request) {
	q.mu.Lock()
	defer q.mu.Unlock()
	p := 0
	if o.Priority != nil {
		p = *o.Priority
	}
	for range items {
		q.added = append(q.added, p)
	}
}

func (q *fakePQ) GetWithPriority() (reconcile.Request, int, bool) {
	return reconcile.Request{}, 0, true
}

// SC-22, SC-23: the group's own status writes do not queue it again (every pass returns its own
// requeue); a change of anything else does, a move request at PriorityUrgent; an emptied or deleted
// slice queues its group at PriorityUrgent (SC-21).
func TestSQLOP50GroupEventsQueue(t *testing.T) {
	ctx := context.Background()
	base := &sqlv1alpha1.SQLDatabaseGroup{ObjectMeta: metav1.ObjectMeta{Name: "g", Namespace: "ns", ResourceVersion: "1"}}
	base.Status.Phase = PhaseHealthy
	q := &fakePQ{}
	hd := groupEvents()

	status := base.DeepCopy()
	status.ResourceVersion = "2"
	status.Status.Conditions = []metav1.Condition{{Type: CondMove, Status: metav1.ConditionFalse, Reason: reasonRefused, Message: "changed"}}
	status.Status.Phase = PhaseBlocked
	hd.Update(ctx, event.UpdateEvent{ObjectOld: base, ObjectNew: status}, q)
	if len(q.added) != 0 {
		t.Fatalf("a status-only update queued the group: %v", q.added)
	}
	ann := status.DeepCopy()
	ann.ResourceVersion = "3"
	ann.Annotations = map[string]string{"x": "y"}
	hd.Update(ctx, event.UpdateEvent{ObjectOld: status, ObjectNew: ann}, q)
	mv := ann.DeepCopy()
	mv.ResourceVersion = "4"
	mv.Annotations[AnnotationMovePrimaryTo] = "c"
	hd.Update(ctx, event.UpdateEvent{ObjectOld: ann, ObjectNew: mv}, q)
	if !slices.Equal(q.added, []int{0, PriorityUrgent}) {
		t.Fatalf("an annotation change queues at 0, a move request at %d: %v", PriorityUrgent, q.added)
	}

	q = &fakePQ{}
	sh := sliceEvents()
	lbl := map[string]string{LabelGroup: "g"}
	full := &discoveryv1.EndpointSlice{ObjectMeta: metav1.ObjectMeta{Name: "s", Namespace: "ns", Labels: lbl},
		Endpoints: []discoveryv1.Endpoint{{Addresses: []string{ipA}}}}
	empty := &discoveryv1.EndpointSlice{ObjectMeta: metav1.ObjectMeta{Name: "s", Namespace: "ns", Labels: lbl}}
	sh.Update(ctx, event.UpdateEvent{ObjectOld: empty, ObjectNew: full}, q)
	sh.Update(ctx, event.UpdateEvent{ObjectOld: full, ObjectNew: empty}, q)
	sh.Delete(ctx, event.DeleteEvent{Object: full}, q)
	if !slices.Equal(q.added, []int{0, PriorityUrgent, PriorityUrgent}) {
		t.Fatalf("slice events: an address 0, no address or deleted %d: %v", PriorityUrgent, q.added)
	}
}

// SC-22: a refused move repeated every pass writes its condition once: the text names the failing
// member but no duration (it was "(for 37s)", a new status write and a new queue entry each pass).
func TestSQLOP50RefusalTextIsStable(t *testing.T) {
	h := newHarness(t, "")
	h.healthyMoveSetup()
	h.cache.TTL = time.Hour // passes read the answers cached by the setup
	clock := time.Now()
	h.cache.Now = func() time.Time { return clock }
	h.cache.mu.Lock()
	h.cache.hist[h.memberID("b")+"|"+ipB] = &checkHistory{failingSince: clock.Add(-40 * time.Second), failures: 3, lastCheck: clock}
	h.cache.mu.Unlock()
	h.reconcile("g")
	first := cond(h.group("g"), CondMove)
	if first == nil || first.Reason != reasonRefused {
		t.Fatalf("refused: %+v", first)
	}
	rv := h.group("g").ResourceVersion
	for range 3 {
		clock = clock.Add(7 * time.Second)
		h.reconcile("g")
	}
	g := h.group("g")
	if c := cond(g, CondMove); c.Message != first.Message {
		t.Fatalf("the refusal text changed between passes: %q -> %q", first.Message, c.Message)
	}
	if g.ResourceVersion != rv {
		t.Fatalf("a repeated refusal rewrote the group (resourceVersion %s -> %s)", rv, g.ResourceVersion)
	}
}

// SC-21: a secondary's checks fail within the grace, so every pass of the group is held. A person
// (or another writer) empties the slice meanwhile: the held pass still puts the address of the
// recorded primary back (it answers as the one PRIMARY), and decides nothing else.
func TestSQLOP50HeldPassRepairsAddress(t *testing.T) {
	h := newHarness(t, "")
	h.healthyThree()
	h.cache.Grace = 60 * time.Second
	h.cache.Now = func() time.Time { return h.now }
	for _, ip := range []string{ipA, ipB, ipC} {
		h.cache.Invalidate(ip)
	}
	h.tick = time.Second
	h.reconcile("g")
	h.mustAddress("setup", ipB)
	n := len(h.fake.all())
	h.down(ipC, true) // a slow secondary
	es := h.slice("g")
	es.Endpoints = nil
	if err := k8sClient.Update(context.Background(), es); err != nil {
		t.Fatal(err)
	}
	h.mustAddress("emptied by hand")
	res := h.reconcile("g")
	if res.RequeueAfter != heldRecheck {
		g := h.group("g")
		t.Fatalf("the pass is held (c within the grace): requeue %s; held=%v failing=%+v phase=%s", res.RequeueAfter, h.cache.Held(h.memberID("c"), ipC), cond(g, CondMemberCheckFailing), g.Status.Phase)
	}
	h.mustAddress("held pass with the primary b answering", ipB)
	if g := h.group("g"); g.Status.EndpointTarget != ipB {
		t.Fatalf("status.endpointTarget records the repair: %q", g.Status.EndpointTarget)
	}
	if extra := h.fake.all()[n:]; len(extra) != 0 {
		t.Fatalf("a held pass sends nothing: %v", extra)
	}
}

// slowObserver answers each check after a delay and counts the checks that run at once.
type slowObserver struct {
	inner      Observer
	delay      time.Duration
	now, peak  atomic.Int32
	readsTotal atomic.Int32
}

func (o *slowObserver) Snapshot(ctx context.Context, t instanceset.Target) (*MemberSnapshot, error) {
	n := o.now.Add(1)
	defer o.now.Add(-1)
	for {
		p := o.peak.Load()
		if n <= p || o.peak.CompareAndSwap(p, n) {
			break
		}
	}
	o.readsTotal.Add(1)
	time.Sleep(o.delay)
	return o.inner.Snapshot(ctx, t)
}

// SC-21, SC-23: a move step's fresh read of the members runs them at once: a member whose check
// takes long costs the step that member's time, not the sum over the members.
func TestSQLOP50RefreshReadsMembersInParallel(t *testing.T) {
	fake := newFakeCluster()
	set := &sqlv1alpha1.SQLInstanceSet{ObjectMeta: metav1.ObjectMeta{Name: "tier1", Namespace: "ns"}}
	for ip, m := range map[string]string{ipA: "a", ipB: "b", ipC: "c"} {
		fake.add(ip, instanceset.PodName(set, m))
	}
	obs := &slowObserver{inner: fake, delay: 300 * time.Millisecond}
	r := &Reconciler{Snapshots: &SnapshotCache{Observer: obs, TTL: time.Nanosecond, MaxConcurrent: 3}}
	st := &state{set: set, members: []string{"a", "b", "c"}, snaps: map[string]*MemberSnapshot{},
		targets: map[string]instanceset.Target{"a": {Host: ipA}, "b": {Host: ipB}, "c": {Host: ipC}}}
	start := time.Now()
	r.refresh(context.Background(), st)
	took := time.Since(start)
	if obs.readsTotal.Load() != 3 || len(st.snaps) != 3 {
		t.Fatalf("every member read: %d reads, %d snapshots", obs.readsTotal.Load(), len(st.snaps))
	}
	if obs.peak.Load() < 2 || took >= 800*time.Millisecond {
		t.Fatalf("the members are read at once: peak %d concurrent, took %s (serial: 900ms)", obs.peak.Load(), took)
	}
}
