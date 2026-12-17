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
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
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
		"lastObserved cleared": func(g *sqlv1alpha1.SQLDatabaseGroup) { g.Status.LastObserved = nil },
		"promotableObservedAt": func(g *sqlv1alpha1.SQLDatabaseGroup) {
			g.Status.LastObserved, g.Status.PromotableObservedAt = &t1, &t1
		},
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

// SQLOP-33 review (IMPORTANT 1): a cutover's StepGroup runs while the tenant is stopped and waits
// for the group to read Healthy with every member joined and SYNCHRONIZED. With the self-trigger
// gone, a not-Healthy group would be read again only after 10 s, from a snapshot up to the cache
// TTL old. While a move that names the group is cutting over, every pass reads the members fresh
// and asks for the next pass within cutoverPoll (2 s), 250 ms after a pass that sent a statement:
// SYNCHRONIZED is seen by the first pass after it happens (which sets REQUIRED), the pass 250 ms
// later reads Healthy, so StepGroup sees the group ready within ~2.3 s instead of 10 s or more.
func TestEnvSQLOP33CutoverWaitingGroupConvergesFast(t *testing.T) {
	h := newHarness(t, "")
	h.fake.seedDone = false
	h.fake.addDB(ipB, stateONLINE)
	h.newGroup("g", "b", nil)
	h.reconcileN("g", 8)
	if g := h.group("g"); g.Status.Phase == PhaseHealthy {
		t.Fatalf("the secondaries were expected to be still synchronizing: %+v", g.Status.Replicas)
	}
	h.cache.TTL = time.Hour // a cached snapshot stays stale for the whole test
	h.reconcile("g")        // and is now cached
	h.fake.mu.Lock()
	h.fake.seedDone = true // both secondaries are SYNCHRONIZED from now on
	h.fake.mu.Unlock()

	// Control, no move waits: the normal requeue (10 s, not Healthy), from the cached snapshot.
	if res := h.reconcile("g"); res.RequeueAfter != 10*time.Second {
		t.Fatalf("without a cutover: requeue %s, want 10s", res.RequeueAfter)
	}
	if g := h.group("g"); g.Status.Phase == PhaseHealthy {
		t.Fatalf("control: the cached snapshot was expected to hide SYNCHRONIZED")
	}

	// A move that names the group is cutting over.
	mv := &sqlv1alpha1.SQLDatabaseMove{
		ObjectMeta: metav1.ObjectMeta{Name: "move-g", Namespace: h.ns},
		Spec: sqlv1alpha1.SQLDatabaseMoveSpec{
			InstanceSet: "tier1", DatabaseName: db,
			Source: sqlv1alpha1.MoveSource{Endpoint: "oms-ag", AvailabilityGroup: "OMS_AG"},
			Backup: sqlv1alpha1.MoveBackupSpec{URLPrefix: "/var/opt/mssql/backup/x/"},
			Group:  sqlv1alpha1.MoveGroupSpec{Name: "g", PreferredPrimary: "b"},
		},
	}
	if err := k8sClient.Create(context.Background(), mv); err != nil {
		t.Fatal(err)
	}
	mv.Status.Phase = "CuttingOver"
	if err := k8sClient.Status().Update(context.Background(), mv); err != nil {
		t.Fatal(err)
	}
	passes := 0
	for h.group("g").Status.Phase != PhaseHealthy {
		passes++
		if passes > 2 {
			t.Fatalf("not Healthy after %d passes (%d s at the cutover poll): %+v", passes-1, 2*(passes-1), h.group("g").Status.Replicas)
		}
		before := len(h.fake.all())
		res := h.reconcile("g")
		t.Logf("pass %d: requeue %s, phase %s, statements %v", passes, res.RequeueAfter, h.group("g").Status.Phase, h.fake.all()[before:])
		want := cutoverPoll
		if len(h.fake.all()) > before {
			want = cutoverAfterStatement // a statement was sent: its effect is read at once
		}
		if res.RequeueAfter > want {
			t.Fatalf("pass %d during a cutover: requeue %s, want <= %s", passes, res.RequeueAfter, want)
		}
	}
	for _, rs := range h.group("g").Status.Replicas {
		if !rs.Joined || (rs.Member != "b" && rs.SynchronizationState != "SYNCHRONIZED") {
			t.Fatalf("Healthy but %s is %+v", rs.Member, rs)
		}
	}
	t.Logf("Healthy after %d pass(es) at the %s cutover poll", passes, cutoverPoll)
}

// parallel runs one pass of each named group at once (one pass per group at a time, as
// controller-runtime guarantees with several workers), with the harness clock held still.
func (h *harness) parallel(names ...string) {
	h.t.Helper()
	var wg sync.WaitGroup
	for _, n := range names {
		wg.Go(func() {
			if _, err := h.r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Name: n, Namespace: h.ns}}); err != nil {
				h.t.Errorf("reconcile %s: %v", n, err)
			}
		})
	}
	wg.Wait()
}

// SQLOP-33 review (5a): the bootstrap placement is chosen from the other groups' copies (fewest
// copies first) and recorded under the instance set's lock. 12 groups on a Standard set (two
// copies: the preferred primary b and one of a, c) bootstrapped by parallel passes spread their
// second copy evenly over a and c; without the lock, passes that read the same counts pick the
// same member.
func TestEnvSQLOP33ParallelBootstrapSpreadsPlacements(t *testing.T) {
	h := newHarness(t, sqlv1alpha1.EditionStandardDeveloper)
	names := make([]string, 0, 12)
	for i := range 12 {
		name, dbName := fmt.Sprintf("s%02d", i), fmt.Sprintf("OMS_S%02d", i)
		h.fake.addDBNamed(dbName)
		h.newGroup(name, "b", func(g *sqlv1alpha1.SQLDatabaseGroup) { g.Spec.DatabaseName = dbName })
		names = append(names, name)
	}
	for range 3 {
		h.parallel(names...)
	}
	copies := map[string]int{}
	for _, n := range names {
		p := h.group(n).Status.Placement
		if p == nil {
			t.Fatalf("%s: no placement recorded", n)
		}
		for _, m := range p.Members {
			copies[m]++
		}
	}
	if copies["b"] != 12 || copies["a"]+copies["c"] != 12 || copies["a"]-copies["c"] > 1 || copies["c"]-copies["a"] > 1 {
		t.Fatalf("placements not spread by fewest copies: %v", copies)
	}
}

// SQLOP-33 review (5b): two groups asked at once to move a copy onto the same member d. The
// admission (maxCopiesPerMember, the volume) and the one-seed-at-a-time gate read the other
// groups and then record the step: with parallel passes, never two copies seed onto d together.
func TestEnvSQLOP33ParallelCopyChangesSeedOneAtATime(t *testing.T) {
	c := newCopyHarness(t, nil)
	c.tick = 0
	ctx := context.Background()
	c.fake.mu.Lock()
	c.fake.byHost[ipB].dbs[dbG2] = DatabaseInfo{Name: dbG2, State: stateONLINE, RecoveryModel: "FULL", Updateability: updRW, LogChain: true, SizeMB: 10}
	c.fake.mu.Unlock()
	c.newGroup("g2", "b", func(g *sqlv1alpha1.SQLDatabaseGroup) {
		g.Spec.DatabaseName = dbG2
		g.Spec.Placement.Members = []string{"a", "b", "c"}
	})
	c.reconcileN("g2", 8)
	if g2 := c.group("g2"); g2.Status.Phase != PhaseHealthy {
		t.Fatalf("setup g2: %+v", g2.Status)
	}
	g2 := c.group("g2")
	g2.Spec.Placement.Members = nil
	if err := k8sClient.Update(ctx, g2); err != nil {
		t.Fatal(err)
	}
	for _, n := range []string{"g", "g2"} {
		g := c.group(n)
		if g.Annotations == nil {
			g.Annotations = map[string]string{}
		}
		g.Annotations[sqlv1alpha1.AnnotationPlacementRequest] = CopyRequest(sqlv1alpha1.CopyChangeMove, "c", "d", "planner-"+n)
		if err := k8sClient.Update(ctx, g); err != nil {
			t.Fatal(err)
		}
	}
	seeding := func(g *sqlv1alpha1.SQLDatabaseGroup) bool {
		p := g.Status.Placement
		if p == nil || p.Change == nil || p.Change.To != "d" {
			return false
		}
		switch p.Change.Step {
		case sqlv1alpha1.CopyStepAddReplica, sqlv1alpha1.CopyStepJoin, sqlv1alpha1.CopyStepSeeding:
			return true
		}
		return false
	}
	seen := 0
	for round := range 40 {
		c.parallel("g", "g2")
		n := 0
		for _, name := range []string{"g", "g2"} {
			if seeding(c.group(name)) {
				n++
			}
		}
		if n > 1 {
			t.Fatalf("round %d: two copies seed onto d at once", round)
		}
		seen += n
	}
	if seen == 0 {
		t.Fatalf("no copy ever seeded onto d: g %+v, g2 %+v", c.group("g").Status.Placement, c.group("g2").Status.Placement)
	}
}

// SQLOP-33: each worker can have its statement open on one slow member at once; with the fixed
// two connections the third would wait in the pool and use up its bound without being sent.
func TestSQLOP33PoolHoldsAConnectionPerWorker(t *testing.T) {
	for _, tc := range []struct{ workers, want int }{{0, 2}, {1, 2}, {4, 4}} {
		p := &Pool{MaxConns: tc.workers}
		db, err := p.db(instanceset.Target{Host: "127.0.0.1", Port: 1433, User: "sa", Password: "p"}, execTimeout)
		if err != nil {
			t.Fatal(err)
		}
		if got := db.Stats().MaxOpenConnections; got != tc.want {
			t.Errorf("%d workers: %d connections per member, want %d", tc.workers, got, tc.want)
		}
		_ = db.Close()
	}
}

// movesReader answers the move list; any other use is a nil dereference.
type movesReader struct {
	client.Reader
	moves []sqlv1alpha1.SQLDatabaseMove
	lists int
}

func (m *movesReader) List(_ context.Context, list client.ObjectList, _ ...client.ListOption) error {
	m.lists++
	list.(*sqlv1alpha1.SQLDatabaseMoveList).Items = m.moves
	return nil
}

// SQLOP-33: the move list every pass needs comes from the manager's cache, not the API server.
func TestSQLOP33CutoverWaitingReadsMovesFromTheCache(t *testing.T) {
	mv := sqlv1alpha1.SQLDatabaseMove{}
	mv.Spec.Group.Name = "g"
	mv.Spec.Cutover.Requested = true
	cached, api := &movesReader{moves: []sqlv1alpha1.SQLDatabaseMove{mv}}, &movesReader{}
	r := &Reconciler{APIReader: api, Moves: cached}
	g := &sqlv1alpha1.SQLDatabaseGroup{}
	g.Name = "g"
	if !r.cutoverWaiting(context.Background(), g) {
		t.Error("the group's move has a requested cutover: cutoverWaiting must be true")
	}
	if cached.lists != 1 || api.lists != 0 {
		t.Errorf("lists: %d from the cache, %d from the API server; want 1 and 0", cached.lists, api.lists)
	}
}
