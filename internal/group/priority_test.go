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
	"slices"
	"sync"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/priorityqueue"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
)

// tierReader answers the reads of the priorities: one set and its groups.
type tierReader struct {
	client.Reader
	set    sqlv1alpha1.SQLInstanceSet
	groups []*sqlv1alpha1.SQLDatabaseGroup
}

func (r *tierReader) Get(_ context.Context, _ client.ObjectKey, o client.Object, _ ...client.GetOption) error {
	r.set.DeepCopyInto(o.(*sqlv1alpha1.SQLInstanceSet))
	return nil
}

func (r *tierReader) List(_ context.Context, l client.ObjectList, _ ...client.ListOption) error {
	for _, g := range r.groups {
		l.(*sqlv1alpha1.SQLDatabaseGroupList).Items = append(l.(*sqlv1alpha1.SQLDatabaseGroupList).Items, *g.DeepCopy())
	}
	return nil
}

// served is a bootstrapped group with its primary on b and its address published.
func served(name string, mutate ...func(*sqlv1alpha1.SQLDatabaseGroup)) *sqlv1alpha1.SQLDatabaseGroup {
	g := &sqlv1alpha1.SQLDatabaseGroup{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "sqlop", Annotations: map[string]string{}}}
	g.Spec.InstanceSet = "tier1"
	g.Status.AvailabilityGroupName, g.Status.Primary, g.Status.EndpointTarget = "AG_"+name, "b", ipB
	for _, f := range mutate {
		f(g)
	}
	return g
}

func asks(to string) func(*sqlv1alpha1.SQLDatabaseGroup) {
	return func(g *sqlv1alpha1.SQLDatabaseGroup) { g.Annotations[AnnotationMovePrimaryTo] = to }
}

func moving(step string) func(*sqlv1alpha1.SQLDatabaseGroup) {
	return func(g *sqlv1alpha1.SQLDatabaseGroup) {
		now := metav1.Now()
		g.Status.Transition = &sqlv1alpha1.GroupTransition{Kind: KindPlannedMove, From: "b", To: "a", Step: step, StepStartedAt: &now}
	}
}

func moveCond(reason string) func(*sqlv1alpha1.SQLDatabaseGroup) {
	return func(g *sqlv1alpha1.SQLDatabaseGroup) { setCond(g, CondMove, metav1.ConditionFalse, reason, "x") }
}

func priorityReconciler(limit int32, groups ...*sqlv1alpha1.SQLDatabaseGroup) *Reconciler {
	rd := &tierReader{groups: groups}
	rd.set.Spec.Failover.MaxParallelRoleChanges = limit
	return &Reconciler{MovePriority: true, Groups: rd, APIReader: rd}
}

func TestSQLOP33GroupPriority(t *testing.T) {
	ctx := context.Background()
	for _, c := range []struct {
		name string
		g    *sqlv1alpha1.SQLDatabaseGroup
		rest []*sqlv1alpha1.SQLDatabaseGroup
		want int
	}{
		{"served", served("g"), nil, 0},
		{"not bootstrapped", served("g", func(g *sqlv1alpha1.SQLDatabaseGroup) {
			g.Status.AvailabilityGroupName, g.Status.EndpointTarget = "", ""
		}), nil, 0},
		{"no address", served("g", func(g *sqlv1alpha1.SQLDatabaseGroup) { g.Status.EndpointTarget = "" }), nil, priorityUrgent},
		{"primary unobserved", served("g", func(g *sqlv1alpha1.SQLDatabaseGroup) {
			setCond(g, CondPrimaryUnobserved, metav1.ConditionTrue, "x", "")
		}), nil, priorityUrgent},
		{"primary not PRIMARY", served("g", func(g *sqlv1alpha1.SQLDatabaseGroup) {
			g.Status.Replicas = []sqlv1alpha1.GroupReplicaStatus{{Member: "b", Role: roleRESOLVING}}
		}), nil, priorityUrgent},
		{"a conflicting object has no address", served("g", func(g *sqlv1alpha1.SQLDatabaseGroup) {
			g.Status.EndpointTarget = ""
			setCond(g, CondConflict, metav1.ConditionTrue, "x", "")
		}), nil, 0},
		{"asked", served("g", asks("a")), nil, priorityUrgent},
		{"asked for where it is", served("g", asks("b")), nil, 0},
		{"asked off its member", served("g", func(g *sqlv1alpha1.SQLDatabaseGroup) { g.Annotations[AnnotationMovePrimaryOff] = "b" }), nil, priorityUrgent},
		{"asked and refused", served("g", asks("a"), moveCond(reasonRefused)), nil, priorityMoveWaiting},
		{"asked and waiting", served("g", asks("a"), moveCond(reasonMoveWaiting)), nil, priorityMoveWaiting},
		{"third to ask, 2 allowed", served("g", asks("a")), []*sqlv1alpha1.SQLDatabaseGroup{served("e", asks("a")), served("f", asks("a"))}, priorityMoveWaiting},
		{"the earlier one was refused", served("g", asks("a")), []*sqlv1alpha1.SQLDatabaseGroup{served("e", asks("a")), served("f", asks("a"), moveCond(reasonRefused))}, priorityUrgent},
		{"two others move", served("g", asks("a")), []*sqlv1alpha1.SQLDatabaseGroup{served("x", moving(StepOffline)), served("y", moving(StepPromote))}, priorityMoveWaiting},
		{"two others are past the promotion", served("g", asks("a")), []*sqlv1alpha1.SQLDatabaseGroup{served("x", moving(StepResync)), served("y", moving(StepResync))}, priorityUrgent},
		{"moving", served("g", moving(StepOffline)), nil, priorityUrgent},
		{"resynchronizing, address published", served("g", moving(StepResync)), nil, priorityMoveWaiting},
		{"resynchronizing, no address", served("g", moving(StepResync), func(g *sqlv1alpha1.SQLDatabaseGroup) { g.Status.EndpointTarget = "" }), nil, priorityUrgent},
	} {
		r := priorityReconciler(2, append(c.rest, c.g)...)
		if got := r.priorityOf(ctx, c.g); got != c.want {
			t.Errorf("%s: priority %d, want %d", c.name, got, c.want)
		}
		// the requeue of the pass: always set, so a raised group comes down again
		if res := r.withPriority(ctx, c.g, ctrl.Result{RequeueAfter: time.Second}); res.Priority == nil || *res.Priority != c.want || res.RequeueAfter != time.Second {
			t.Errorf("%s: requeue %+v, want priority %d", c.name, res, c.want)
		}
		r.MovePriority = false
		if res := r.withPriority(ctx, c.g, ctrl.Result{}); res.Priority != nil {
			t.Errorf("%s: without the flag the priority must not be set", c.name)
		}
	}
}

func drain(q priorityqueue.PriorityQueue[reconcile.Request], n int) []string {
	out := make([]string, 0, n)
	for range n {
		it, p, _ := q.GetWithPriority()
		q.Done(it)
		out = append(out, fmt.Sprintf("%s@%d", it.Name, p))
	}
	return out
}

func TestSQLOP33GroupQueueOrder(t *testing.T) {
	ctx := context.Background()
	q := priorityqueue.New[reconcile.Request]("sqlop33b-test")
	defer q.ShutDown()
	routine, late := served("routine"), served("late")
	w1, w2, w3 := served("w1", asks("a"), moveCond(reasonMoveWaiting)), served("w2", asks("a"), moveCond(reasonMoveWaiting)), served("w3", asks("a"), moveCond(reasonMoveWaiting))
	before, after := served("done", moving(StepPromote)), served("done", moving(StepResync))
	// "again" was refused once; the new request does not inherit that outcome
	old, again := served("again", moveCond(reasonRefused)), served("again", moveCond(reasonRefused), asks("a"))
	r := priorityReconciler(2, routine, late, w1, w2, w3, after, again)
	addAt(q, routine, 0)
	overdueEvents().Generic(ctx, event.GenericEvent{Object: late}, q)
	longLate := served("longlate")
	longLate.Annotations[annotationLongOverdue] = "true"
	overdueEvents().Generic(ctx, event.GenericEvent{Object: longLate}, q)
	h := r.moveEvents()
	h.Update(ctx, event.UpdateEvent{ObjectOld: routine, ObjectNew: served("routine", moveCond("None"))}, q) // a status change raises nothing
	h.Update(ctx, event.UpdateEvent{ObjectOld: old, ObjectNew: again}, q)
	h.Update(ctx, event.UpdateEvent{ObjectOld: before, ObjectNew: after}, q) // frees a place on b and a
	got := drain(q, 6)
	if want := []string{"longlate@100", "again@100", "w1@100", "w2@100", "late@60", "routine@0"}; !slices.Equal(got, want) {
		t.Fatalf("order %v, want %v", got, want)
	}
	h.Create(ctx, event.CreateEvent{Object: served("m", moving(StepOffline))}, q) // an operator restart in the middle of a move
	if got := drain(q, 1); got[0] != "m@100" {
		t.Fatalf("after a restart: %v", got)
	}
}

// Groups no pass has reached since the operator started become overdue too: they wait at the
// initial list's priority, below every group requeued at 0.
func TestSQLOP33Overdue(t *testing.T) {
	p := &passLog{}
	k := func(n string) types.NamespacedName { return types.NamespacedName{Name: n} }
	t0 := time.Now()
	all := []types.NamespacedName{k("never"), k("seen")}
	if late, _ := p.overdue(all, t0, overdueAfter); len(late) != 0 {
		t.Fatalf("at the start: %v", late)
	}
	p.done(k("seen"), t0.Add(80*time.Second))
	p.done(k("deleted"), t0)
	late, oldest := p.overdue(all, t0.Add(95*time.Second), 90*time.Second)
	if len(late) != 1 || late[0] != k("never") || oldest != 95*time.Second {
		t.Fatalf("overdue %v, oldest %s", late, oldest)
	}
	if p.since(k("never"), t0.Add(95*time.Second)) != 95*time.Second || p.since(k("seen"), t0.Add(95*time.Second)) != 15*time.Second {
		t.Fatal("since")
	}
	if len(p.last) != 1 {
		t.Fatalf("a deleted group is still remembered: %v", p.last)
	}
}

func TestSQLOP33MovesPerMemberDefault(t *testing.T) {
	for _, c := range []struct {
		r    *Reconciler
		want int
	}{{&Reconciler{}, 0}, {&Reconciler{MaxConcurrentReconciles: 1}, 0}, {&Reconciler{MaxConcurrentReconciles: 4}, 2},
		{&Reconciler{MovePriority: true}, 2}, {&Reconciler{MaxConcurrentReconciles: 4, MaxMovesPerMember: 1}, 1}} {
		if got := c.r.movesPerMember(); got != c.want {
			t.Errorf("flag %d, workers %d, priority %v: limit %d, want %d", c.r.MaxMovesPerMember, c.r.MaxConcurrentReconciles, c.r.MovePriority, got, c.want)
		}
	}
}

// Risk 6: ten moves off b asked at once, ten passes in parallel: two start, the others wait and say
// so; they run as the first ones finish, never more than two switching on a member.
func TestEnvSQLOP33MovesPerMemberBound(t *testing.T) {
	h := newHarness(t, "")
	h.setPlannedMoves()
	h.r.MaxMovesPerMember = 2
	names := make([]string, 0, 10)
	for i := range 10 {
		name, dbName := fmt.Sprintf("m%02d", i), fmt.Sprintf("OMS_M%02d", i)
		h.fake.addDBNamed(dbName)
		h.newGroup(name, "b", func(g *sqlv1alpha1.SQLDatabaseGroup) { g.Spec.DatabaseName = dbName })
		names = append(names, name)
		h.reconcileN(name, 8)
	}
	for _, n := range names {
		g := h.group(n)
		orig := g.DeepCopy()
		g.Annotations = map[string]string{AnnotationMovePrimaryTo: "a"}
		if err := k8sClient.Patch(context.Background(), g, client.MergeFrom(orig)); err != nil {
			t.Fatal(err)
		}
	}
	pass := func() (switching, waiting, done int) {
		var wg sync.WaitGroup
		for _, n := range names {
			wg.Go(func() {
				if _, err := h.r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKey{Namespace: h.ns, Name: n}}); err != nil {
					t.Errorf("%s: %v", n, err)
				}
			})
		}
		wg.Wait()
		for _, n := range names {
			g := h.group(n)
			c := findCond(g, CondMove)
			switch {
			case h.r.moveSwitching(g):
				switching++
			case c != nil && c.Reason == reasonMoveWaiting:
				waiting++
			case g.Status.Primary == "a" && g.Status.Transition == nil:
				done++
			}
		}
		return
	}
	if s, w, _ := pass(); s != 2 || w != 8 {
		t.Fatalf("after the first parallel pass: %d switching, %d waiting; want 2 and 8", s, w)
	}
	for range 120 {
		h.now = h.now.Add(3 * time.Second)
		s, _, d := pass()
		if s > 2 {
			t.Fatalf("%d moves switch on b at once", s)
		}
		if d == len(names) {
			return
		}
	}
	t.Fatal("not every move finished")
}

// (c) A step reads the members it decides on: the two it switches and the copies it compares
// before FORCE. A copy that is not SYNCHRONIZED is not compared and not read.
func TestSQLOP33StepMembers(t *testing.T) {
	st := &state{members: []string{"a", "b", "c", "d"}}
	step := func(s string) *sqlv1alpha1.GroupTransition {
		return &sqlv1alpha1.GroupTransition{Kind: KindPlannedMove, From: "b", To: "c", Step: s, Candidates: []string{"a"}}
	}
	r := &Reconciler{MovePriority: true}
	for s, want := range map[string][]string{StepOffline: {"b", "c", "a"}, StepPromote: {"b", "c", "a"}, StepResync: st.members, StepResume: st.members} {
		if got := r.stepMembers(st, step(s)); !slices.Equal(got, want) {
			t.Errorf("%s reads %v, want %v", s, got, want)
		}
	}
	if got := (&Reconciler{}).stepMembers(st, step(StepOffline)); !slices.Equal(got, st.members) {
		t.Errorf("without the flag: %v, want every member", got)
	}
}
