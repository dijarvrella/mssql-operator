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
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/event"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
)

// SQLOP-33 hotfix 2: the update events of a group's own steady-state passes are dropped by the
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
		"phase":           func(g *sqlv1alpha1.SQLDatabaseGroup) { g.Status.Phase = PhaseSeeding; g.Status.LastObserved = &t1 },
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

// hotfix2Groups is the production fleet size (2026-12-18).
const hotfix2Groups = 86

// TestEnvSQLOP33AllGroupsServedUnderManager runs the group controller as production does (its own
// SetupWithManager, one worker, controller-runtime's priority queue, the leader's initial list of
// every group at low priority) over 86 healthy groups. Every group must be reconciled within
// hotfix2ServedWithin of the start, and none may run in a loop: a group writes lastObserved about
// once per 30 s requeue, not after every pass (on e8ad3a4 without the predicate each pass queued
// the group again at once; in production 42 groups looped every ~10.5 s and 44 were never served).
func TestEnvSQLOP33AllGroupsServedUnderManager(t *testing.T) {
	if testing.Short() {
		t.Skip("runs the manager for about 70 s")
	}
	h := newHarness(t, "")
	h.r.Now = time.Now // real time: lastObserved must move as it does in production
	h.fake.now = time.Now
	names := make([]string, 0, hotfix2Groups)
	for i := range hotfix2Groups {
		name := fmt.Sprintf("t%02d", i)
		dbName := fmt.Sprintf("OMS_T%02d", i)
		h.fake.addDBNamed(dbName)
		h.newGroup(name, "b", func(g *sqlv1alpha1.SQLDatabaseGroup) { g.Spec.DatabaseName = dbName })
		names = append(names, name)
	}
	// Bring every group to Healthy with direct passes (the fleet as the new leader finds it).
	// (seeding is bounded per member, so the last groups need more rounds)
	pending := names
	for round := 0; len(pending) > 0; round++ {
		if round == 200 {
			g := h.group(pending[0])
			t.Fatalf("%d groups not Healthy before the manager starts, e.g. %s: phase %s", len(pending), pending[0], g.Status.Phase)
		}
		var next []string
		for _, n := range pending {
			h.reconcile(n)
			if h.group(n).Status.Phase != PhaseHealthy {
				next = append(next, n)
			}
		}
		pending = next
	}

	scheme := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(scheme)
	_ = sqlv1alpha1.AddToScheme(scheme)
	skip := true
	mgr, err := ctrl.NewManager(testCfg, ctrl.Options{
		Scheme:                 scheme,
		Metrics:                metricsserver.Options{BindAddress: "0"},
		HealthProbeBindAddress: "0",
		Cache:                  cache.Options{DefaultNamespaces: map[string]cache.Config{h.ns: {}}},
		Controller:             config.Controller{SkipNameValidation: &skip},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := h.r.SetupWithManager(mgr); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	w, err := k8sWatchClient.Watch(ctx, &sqlv1alpha1.SQLDatabaseGroupList{}, client.InNamespace(h.ns))
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	writes := map[string]int{}
	served := map[string]time.Duration{}
	start := time.Now()
	startSec := metav1.NewTime(start.Truncate(time.Second))
	done := make(chan error, 1)
	go func() { done <- mgr.Start(ctx) }()
	defer func() {
		cancel()
		w.Stop()
		<-done
	}()

	const window = 70 * time.Second
	last := map[string]*metav1.Time{}
	timeout := time.After(window)
loop:
	for {
		select {
		case ev := <-w.ResultChan():
			g, ok := ev.Object.(*sqlv1alpha1.SQLDatabaseGroup)
			if !ok || (ev.Type != watch.Modified && ev.Type != watch.Added) {
				continue
			}
			lo := g.Status.LastObserved
			if lo == nil || lo.Before(&startSec) {
				continue
			}
			if p := last[g.Name]; p == nil || p.Before(lo) {
				writes[g.Name]++
				last[g.Name] = lo.DeepCopy()
			}
			if _, ok := served[g.Name]; !ok {
				served[g.Name] = time.Since(start)
			}
		case <-timeout:
			break loop
		}
	}

	const servedWithin = 20 * time.Second
	var slowest time.Duration
	for _, n := range names {
		d, ok := served[n]
		if !ok {
			t.Errorf("%s: never reconciled in %s", n, window)
			continue
		}
		slowest = max(slowest, d)
		if d > servedWithin {
			t.Errorf("%s: first served %s after the start, want within %s", n, d.Round(time.Millisecond), servedWithin)
		}
	}
	// One write per pass at most; passes come every 30 s (healthy) after the first, so at most
	// 1 + 70/30 = 3 in the window. Allow 5 for an instance-set event; a looping group writes once
	// per cycle (every few seconds), i.e. 10 or more.
	maxWrites, total := 0, 0
	for _, n := range names {
		maxWrites = max(maxWrites, writes[n])
		total += writes[n]
		if writes[n] > 5 {
			t.Errorf("%s: %d lastObserved writes in %s; the group is being queued by its own status patch", n, writes[n], window)
		}
	}
	now := time.Now()
	stale := 0
	for _, n := range names {
		g := h.group(n)
		if g.Status.LastObserved == nil || now.Sub(g.Status.LastObserved.Time) > 60*time.Second {
			stale++
		}
		if g.Status.Phase != PhaseHealthy {
			t.Errorf("%s: phase %s", n, g.Status.Phase)
		}
	}
	if stale > 0 {
		t.Errorf("%d groups with lastObserved older than 60 s", stale)
	}
	t.Logf("%d groups: all served within %s (slowest %s); lastObserved writes per group: max %d, total %d in %s",
		len(names), servedWithin, slowest.Round(time.Millisecond), maxWrites, total, window)
}
