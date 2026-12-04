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
	"sync"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
)

// SQLOP-33 (a): the update events a group's own steady-state passes produce are dropped by the
// predicate of the group's watch (and of the moves' watch of groups); spec, annotation and other
// status changes are not.

func TestSQLOP33ObservationOnly(t *testing.T) {
	t0 := metav1.NewTime(time.Date(2026, 12, 4, 21, 0, 0, 0, time.UTC))
	t1 := metav1.NewTime(t0.Add(3 * time.Second))
	base := &sqlv1alpha1.SQLDatabaseGroup{ObjectMeta: metav1.ObjectMeta{Name: "g", Namespace: "sqlop", ResourceVersion: "1", Generation: 1}}
	base.Status.Phase = PhaseHealthy
	base.Status.Primary = "b"
	base.Status.LastObserved = &t0
	base.Status.Replicas = []sqlv1alpha1.GroupReplicaStatus{{Member: "a", LastHardenedLSN: "100"}, {Member: "b", LastHardenedLSN: "100"}}
	pred := IgnoreObservationOnly()
	upd := func(mut func(*sqlv1alpha1.SQLDatabaseGroup)) bool {
		n := base.DeepCopy()
		n.ResourceVersion = "2"
		mut(n)
		return pred.Update(event.UpdateEvent{ObjectOld: base, ObjectNew: n})
	}
	dropped := map[string]func(*sqlv1alpha1.SQLDatabaseGroup){
		"lastObserved": func(g *sqlv1alpha1.SQLDatabaseGroup) { g.Status.LastObserved = &t1 },
		"lastObserved+hardened": func(g *sqlv1alpha1.SQLDatabaseGroup) {
			g.Status.LastObserved = &t1
			g.Status.Replicas[1].LastHardenedLSN = "200"
		},
		"resourceVersion only": func(*sqlv1alpha1.SQLDatabaseGroup) {},
		"managedFields+observed": func(g *sqlv1alpha1.SQLDatabaseGroup) {
			g.ManagedFields = []metav1.ManagedFieldsEntry{{Manager: "x"}}
			g.Status.LastObserved = &t1
		},
		"lastObserved cleared":    func(g *sqlv1alpha1.SQLDatabaseGroup) { g.Status.LastObserved = nil },
		"hardened of one replica": func(g *sqlv1alpha1.SQLDatabaseGroup) { g.Status.Replicas[0].LastHardenedLSN = "" },
	}
	for name, mut := range dropped {
		if upd(mut) {
			t.Errorf("%s: queued, want dropped", name)
		}
	}
	queued := map[string]func(*sqlv1alpha1.SQLDatabaseGroup){
		"spec": func(g *sqlv1alpha1.SQLDatabaseGroup) { g.Generation = 2; g.Spec.DatabaseName = "x" },
		"retry annotation": func(g *sqlv1alpha1.SQLDatabaseGroup) {
			g.Annotations = map[string]string{"sqlop.digitaldisruptors.tech/retry": "1"}
		},
		"move-primary-to": func(g *sqlv1alpha1.SQLDatabaseGroup) { g.Annotations = map[string]string{AnnotationMovePrimaryTo: "a"} },
		"label":           func(g *sqlv1alpha1.SQLDatabaseGroup) { g.Labels = map[string]string{"x": "y"} },
		"deletion":        func(g *sqlv1alpha1.SQLDatabaseGroup) { g.DeletionTimestamp = &t1 },
		"finalizer":       func(g *sqlv1alpha1.SQLDatabaseGroup) { g.Finalizers = []string{"x"} },
		"phase":           func(g *sqlv1alpha1.SQLDatabaseGroup) { g.Status.Phase = PhaseBlocked; g.Status.LastObserved = &t1 },
		"primary":         func(g *sqlv1alpha1.SQLDatabaseGroup) { g.Status.Primary = "a" },
		"transition step": func(g *sqlv1alpha1.SQLDatabaseGroup) {
			g.Status.Transition = &sqlv1alpha1.GroupTransition{Kind: KindPlannedMove, Step: "x"}
		},
		"replica role":    func(g *sqlv1alpha1.SQLDatabaseGroup) { g.Status.Replicas[0].Role = "SECONDARY" },
		"condition":       func(g *sqlv1alpha1.SQLDatabaseGroup) { setCond(g, CondReady, metav1.ConditionFalse, "x", "y") },
		"synchronization": func(g *sqlv1alpha1.SQLDatabaseGroup) { g.Status.Replicas[0].SynchronizationState = "NOT SYNCHRONIZING" },
	}
	for name, mut := range queued {
		if !upd(mut) {
			t.Errorf("%s: dropped, want queued", name)
		}
	}
	if !pred.Create(event.CreateEvent{Object: base}) || !pred.Delete(event.DeleteEvent{Object: base}) || !pred.Generic(event.GenericEvent{Object: base}) {
		t.Errorf("create, delete and generic events must pass")
	}
}

// The real API server's events of steady-state passes of a healthy group (the clock moves 5 s per
// pass, the primary takes writes): every pass writes status (lastObserved, so the watch without a
// predicate queued the group again at once, which was the production hot loop) and the predicate
// drops every one of those events; an annotation set by a person passes.
func TestEnvSQLOP33OwnStatusPatchQueuesNothing(t *testing.T) {
	h := newHarness(t, "")
	h.tick = 5 * time.Second
	h.fake.addDB(ipB, stateONLINE)
	h.newGroup("g", "b", nil)
	h.reconcileN("g", 10)
	g := h.group("g")
	if g.Status.Phase != PhaseHealthy {
		t.Fatalf("phase %s", g.Status.Phase)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	w, err := k8sWatchClient.Watch(ctx, &sqlv1alpha1.SQLDatabaseGroupList{}, client.InNamespace(h.ns), client.MatchingFields{"metadata.name": "g"})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Stop()
	collect := func(n int) []*sqlv1alpha1.SQLDatabaseGroup {
		var out []*sqlv1alpha1.SQLDatabaseGroup
		timeout := time.After(10 * time.Second)
		for len(out) < n {
			select {
			case ev := <-w.ResultChan():
				if obj, ok := ev.Object.(*sqlv1alpha1.SQLDatabaseGroup); ok && (ev.Type == watch.Modified || ev.Type == watch.Added) {
					out = append(out, obj)
				}
			case <-timeout:
				return out
			}
		}
		return out
	}
	start := collect(1) // the watch's initial ADDED
	if len(start) != 1 {
		t.Fatal("no initial event")
	}
	ag := AGName(g)
	const passes = 6
	for i := range passes {
		if i%2 == 0 {
			h.fake.write(ag, 7) // the live database's log moves on: lastHardenedLSN changes
		}
		h.reconcile("g")
	}
	evs := collect(passes)
	if len(evs) < passes-1 {
		t.Fatalf("%d status writes in %d passes; each pass is expected to write lastObserved", len(evs), passes)
	}
	pred := IgnoreObservationOnly()
	prev := start[0]
	for i, cur := range evs {
		if cur.Status.LastObserved == nil || !prev.Status.LastObserved.Before(cur.Status.LastObserved) {
			t.Errorf("event %d: lastObserved did not move (%v)", i, cur.Status.LastObserved)
		}
		if pred.Update(event.UpdateEvent{ObjectOld: prev, ObjectNew: cur}) {
			t.Errorf("event %d of a steady-state pass would queue the group again", i)
		}
		prev = cur
	}
	h.annotate("example.com/note", "x")
	evs = collect(1)
	if len(evs) != 1 || !pred.Update(event.UpdateEvent{ObjectOld: prev, ObjectNew: evs[0]}) {
		t.Fatalf("an annotation change must queue the group")
	}
}

// SQLOP-33 (concurrency): with several workers, passes of DIFFERENT groups run at once. 24 groups
// reconciled by 8 parallel workers (one pass per group at a time, as controller-runtime
// guarantees) still start exactly maxConcurrentPerInstance=2 seeds onto member a, and the race
// detector sees no shared state written without a lock (go test -race).
func TestEnvSQLOP33ParallelGroupsKeepSeedingBound(t *testing.T) {
	h := newHarness(t, "")
	set := &sqlv1alpha1.SQLInstanceSet{}
	_ = k8sClient.Get(context.Background(), types.NamespacedName{Name: "tier1", Namespace: h.ns}, set)
	set.Spec.Seeding.MaxConcurrentPerInstance = 2
	if err := k8sClient.Update(context.Background(), set); err != nil {
		t.Fatal(err)
	}
	h.fake.seedDone = false
	names := make([]string, 0, 24)
	for i := range 24 {
		name := fmt.Sprintf("p%02d", i)
		dbName := fmt.Sprintf("OMS_P%02d", i)
		h.fake.addDBNamed(dbName)
		h.newGroup(name, "b", func(g *sqlv1alpha1.SQLDatabaseGroup) {
			g.Spec.DatabaseName = dbName
			g.Spec.Placement.Members = []string{"a", "b"}
		})
		names = append(names, name)
	}
	for range 4 {
		work := make(chan string)
		var wg sync.WaitGroup
		for range 8 {
			wg.Go(func() {
				for n := range work {
					if _, err := h.r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Name: n, Namespace: h.ns}}); err != nil {
						t.Errorf("reconcile %s: %v", n, err)
					}
				}
			})
		}
		for _, n := range names {
			work <- n
		}
		close(work)
		wg.Wait()
	}
	joins := 0
	for _, k := range h.fake.kinds(ipA) {
		if k == "JOIN" {
			joins++
		}
	}
	if joins != 2 {
		t.Fatalf("24 groups in parallel, bound 2: %d JOINs on a", joins)
	}
	bootstrapped := 0
	for _, n := range names {
		if h.group(n).Status.Generation > 0 {
			bootstrapped++
		}
	}
	if bootstrapped != len(names) {
		t.Fatalf("%d of %d groups bootstrapped", bootstrapped, len(names))
	}
}
