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

package move

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/controller/priorityqueue"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
)

// SQLOP-33: a move whose tenant waits (cutover, rollback) is queued ahead of the Following moves
// by every path that queues a move.

const demo3 = "demo-3"

func sqlop33Move(name, group, phase string, mutate func(*sqlv1alpha1.SQLDatabaseMove)) *sqlv1alpha1.SQLDatabaseMove {
	mv := &sqlv1alpha1.SQLDatabaseMove{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "sqlop"}}
	mv.Spec.Group.Name = group
	mv.Spec.InstanceSet = "tier1"
	mv.Spec.DatabaseName = "OMS_" + name
	mv.Status.Phase = phase
	if mutate != nil {
		mutate(mv)
	}
	return mv
}

func cuttingOver(mv *sqlv1alpha1.SQLDatabaseMove) {
	mv.Spec.Cutover.Requested = true
	mv.Status.Cutover = &sqlv1alpha1.MoveCutoverStatus{Step: StepCatchUp}
}

func newPQ(t *testing.T) priorityqueue.PriorityQueue[reconcile.Request] {
	t.Helper()
	q := priorityqueue.New[reconcile.Request]("sqlop33-test")
	t.Cleanup(q.ShutDown)
	return q
}

// next takes the next ready item; the queue hands out the highest priority first.
func next(t *testing.T, q priorityqueue.PriorityQueue[reconcile.Request]) (string, int) {
	t.Helper()
	item, prio, shutdown := q.GetWithPriority()
	if shutdown {
		t.Fatal("queue shut down")
	}
	q.Done(item)
	return item.Name, prio
}

func TestSQLOP33Urgent(t *testing.T) {
	cases := []struct {
		name string
		mv   *sqlv1alpha1.SQLDatabaseMove
		want bool
	}{
		{"following", sqlop33Move("a", "g", PhaseFollowing, nil), false},
		{"restoring", sqlop33Move("a", "g", PhaseRestoring, nil), false},
		{"ready", sqlop33Move("a", "g", PhaseReadyForCutover, nil), false},
		{"cutover requested", sqlop33Move("a", "g", PhaseReadyForCutover, func(m *sqlv1alpha1.SQLDatabaseMove) { m.Spec.Cutover.Requested = true }), true},
		{"cutting over", sqlop33Move("a", "g", PhaseCuttingOver, nil), true},
		{"cutover blocked", sqlop33Move("a", "g", PhaseBlocked, cuttingOver), true},
		{"rollback requested", sqlop33Move("a", "g", PhaseFollowing, func(m *sqlv1alpha1.SQLDatabaseMove) { m.Spec.Rollback.Requested = true }), true},
		{"rolling back", sqlop33Move("a", "g", PhaseRollingBack, nil), true},
		{"cut over", sqlop33Move("a", "g", PhaseCutOver, cuttingOver), false},
		{"rollback after cut over", sqlop33Move("a", "g", PhaseCutOver, func(m *sqlv1alpha1.SQLDatabaseMove) {
			cuttingOver(m)
			m.Spec.Rollback.Requested = true
		}), true},
		{"rollback running after cut over", sqlop33Move("a", "g", PhaseCutOver, func(m *sqlv1alpha1.SQLDatabaseMove) {
			cuttingOver(m)
			m.Status.Rollback = &sqlv1alpha1.MoveRollbackStatus{}
		}), true},
		{"rolled back", sqlop33Move("a", "g", PhaseRolledBack, func(m *sqlv1alpha1.SQLDatabaseMove) { m.Spec.Rollback.Requested = true }), false},
		{"finalized", sqlop33Move("a", "g", PhaseFinalized, cuttingOver), false},
	}
	for _, c := range cases {
		if got := Urgent(c.mv); got != c.want {
			t.Errorf("%s: Urgent=%v, want %v", c.name, got, c.want)
		}
	}
}

// The move's own events: ten Following moves are queued first, the cutting-over move last; the
// next worker takes the cutting-over move.
func TestSQLOP33MoveEventsQueueCutoverFirst(t *testing.T) {
	q := newPQ(t)
	h := moveEvents()
	ctx := context.Background()
	for i := range 10 {
		h.Create(ctx, event.CreateEvent{Object: sqlop33Move(fmt.Sprintf("f%02d", i), "g", PhaseFollowing, nil)}, q)
	}
	old := sqlop33Move(demo3, "g", PhaseCuttingOver, cuttingOver)
	cur := old.DeepCopy()
	cur.ResourceVersion = "2"
	h.Update(ctx, event.UpdateEvent{ObjectOld: old, ObjectNew: cur}, q)
	if name, prio := next(t, q); name != demo3 || prio != PriorityUrgent {
		t.Fatalf("first item %s (priority %d), want demo-3 at %d", name, prio, PriorityUrgent)
	}
	if name, prio := next(t, q); name == demo3 || prio != 0 {
		t.Fatalf("second item %s (priority %d), want a Following move at 0", name, prio)
	}
}

func sqlop33Client(t *testing.T, objs ...client.Object) client.Client {
	t.Helper()
	sch := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(sch)
	_ = sqlv1alpha1.AddToScheme(sch)
	return fake.NewClientBuilder().WithScheme(sch).WithObjects(objs...).WithStatusSubresource(&sqlv1alpha1.SQLDatabaseMove{}).Build()
}

// A group event queues the moves that name the group; the cutting-over one is taken first.
func TestSQLOP33GroupEventsQueueCutoverFirst(t *testing.T) {
	objs := make([]client.Object, 0, 10)
	for i := range 8 {
		objs = append(objs, sqlop33Move(fmt.Sprintf("f%02d", i), "g", PhaseFollowing, nil))
	}
	objs = append(objs, sqlop33Move("other", "h", PhaseCuttingOver, cuttingOver), sqlop33Move(demo3, "g", PhaseCuttingOver, cuttingOver))
	q := newPQ(t)
	g := &sqlv1alpha1.SQLDatabaseGroup{ObjectMeta: metav1.ObjectMeta{Name: "g", Namespace: "sqlop"}}
	groupEvents(sqlop33Client(t, objs...)).Generic(context.Background(), event.GenericEvent{Object: g}, q)
	if n := q.Len(); n != 9 {
		t.Fatalf("queued %d moves, want the 9 that name group g", n)
	}
	if name, prio := next(t, q); name != demo3 || prio != PriorityUrgent {
		t.Fatalf("first item %s (priority %d), want demo-3 at %d", name, prio, PriorityUrgent)
	}
}

// A finished statement (by key only) of a cutting-over move is queued ahead of Following moves.
func TestSQLOP33FinishedStatementQueuesCutoverFirst(t *testing.T) {
	q := newPQ(t)
	for i := range 5 {
		q.Add(reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "sqlop", Name: fmt.Sprintf("f%02d", i)}})
	}
	h := byKeyEvents(sqlop33Client(t, sqlop33Move(demo3, "g", PhaseCuttingOver, cuttingOver)))
	stub := &sqlv1alpha1.SQLDatabaseMove{ObjectMeta: metav1.ObjectMeta{Namespace: "sqlop", Name: demo3}}
	h.Generic(context.Background(), event.GenericEvent{Object: stub}, q)
	if name, prio := next(t, q); name != demo3 || prio != PriorityUrgent {
		t.Fatalf("first item %s (priority %d), want demo-3 at %d", name, prio, PriorityUrgent)
	}
}

// The requeue of a pass carries the move's priority (a cutover's 2-3 s polls stay urgent, a
// Following move's 30 s poll does not).
func TestSQLOP33ReconcileResultCarriesPriority(t *testing.T) {
	urgent := sqlop33Move(demo3, "g", PhaseCuttingOver, cuttingOver)
	following := sqlop33Move("f00", "g", PhaseFollowing, nil)
	kc := sqlop33Client(t, urgent, following)
	r := &Reconciler{Client: kc}
	for name, want := range map[string]int{demo3: PriorityUrgent, "f00": 0} {
		// no SQLInstanceSet: the pass ends early (Invalid, requeue in a minute)
		res, err := r.Reconcile(context.Background(), reconcile.Request{NamespacedName: types.NamespacedName{Namespace: "sqlop", Name: name}})
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if res.Priority == nil || *res.Priority != want {
			t.Fatalf("%s: priority %v, want %d", name, res.Priority, want)
		}
		if res.RequeueAfter == 0 {
			t.Fatalf("%s: no requeue", name)
		}
	}
}

// SQLOP-33 (review of #76): with several move workers, full restores of DIFFERENT moves onto the
// SAME member must not both pass the disk budget on the same reservations. The volume holds one
// 10 GiB restore; eight moves try at once (go test -race): exactly one takes a slot, the others
// are refused by the budget, which counts the winner's reservation.
func TestEnvSQLOP33ParallelFullRestoresKeepDiskBudget(t *testing.T) {
	h := newHarness(t, nil)
	ctx := context.Background()
	set := &sqlv1alpha1.SQLInstanceSet{}
	if err := k8sClient.Get(ctx, types.NamespacedName{Name: "tier1", Namespace: h.ns}, set); err != nil {
		t.Fatal(err)
	}
	files := []FileInfo{{Type: "D", Size: 10 << 30}}
	sp := &Space{DataFree: 15 << 30, LogFree: 15 << 30, SameVolume: true}
	var mu sync.Mutex
	won, refused := 0, 0
	var wg sync.WaitGroup
	for i := range 8 {
		wg.Go(func() {
			mv := sqlop33Move(fmt.Sprintf("p%d", i), "g", PhaseRestoring, nil)
			mv.Namespace = h.ns
			st := &state{mv: mv, set: set, now: h.clock()}
			why, ok, _, err := h.r.reserveRestore(ctx, st, "a", sp, files, nil, nil)
			mu.Lock()
			defer mu.Unlock()
			switch {
			case err != nil:
				t.Errorf("move %d: %v", i, err)
			case ok:
				won++
			case why != "":
				refused++
			}
		})
	}
	wg.Wait()
	if won != 1 || refused != 7 {
		t.Fatalf("one 10 GiB restore fits: %d took a slot, %d refused by the budget", won, refused)
	}
}

// SQLOP-33 review (IMPORTANT 2): a differential's slot carries its reservation too, so it is taken
// under the same member lock as a full's budget check. A full and a differential race onto one
// member many times; whenever the full took its slot, the differential's reservation was written
// after it (a lower resourceVersion would mean the full passed the budget on a read that missed a
// reservation already on its way).
func TestEnvSQLOP33FullAndDiffSlotsAreOrdered(t *testing.T) {
	h := newHarness(t, nil)
	ctx := context.Background()
	set := &sqlv1alpha1.SQLInstanceSet{}
	if err := k8sClient.Get(ctx, types.NamespacedName{Name: "tier1", Namespace: h.ns}, set); err != nil {
		t.Fatal(err)
	}
	files := []FileInfo{{Type: "D", Size: 10 << 30}}
	sp := &Space{DataFree: 15 << 30, LogFree: 15 << 30, SameVolume: true}
	fullWon := 0
	for i := range 30 {
		member := fmt.Sprintf("m%02d", i)
		full := sqlop33Move(fmt.Sprintf("full%02d", i), "g", PhaseRestoring, nil)
		diff := sqlop33Move(fmt.Sprintf("diff%02d", i), "g", PhaseFollowing, nil)
		full.Namespace, diff.Namespace = h.ns, h.ns
		var fullOK bool
		var wg sync.WaitGroup
		start := make(chan struct{})
		wg.Go(func() {
			<-start
			_, ok, _, err := h.r.reserveRestore(ctx, &state{mv: full, set: set, now: h.clock()}, member, sp, files, nil, nil)
			if err != nil {
				t.Error(err)
			}
			fullOK = ok
		})
		wg.Go(func() {
			<-start
			if _, _, err := h.r.takeSlotLocked(ctx, &state{mv: diff, set: set, now: h.clock()}, member, 10<<30); err != nil {
				t.Error(err)
			}
		})
		close(start)
		wg.Wait()
		if !fullOK {
			continue
		}
		fullWon++
		list := &coordinationv1.LeaseList{}
		if err := k8sClient.List(ctx, list, client.InNamespace(h.ns), client.MatchingLabels{labelMember: member}); err != nil {
			t.Fatal(err)
		}
		rv := map[string]int64{}
		for _, l := range list.Items {
			n, _ := strconv.ParseInt(l.ResourceVersion, 10, 64)
			rv[*l.Spec.HolderIdentity] = n
		}
		if rv[holder(diff)] != 0 && rv[holder(diff)] < rv[holder(full)] {
			t.Fatalf("iteration %d: the full passed the budget although the differential's reservation (rv %d) was written before its slot (rv %d)", i, rv[holder(diff)], rv[holder(full)])
		}
	}
	t.Logf("the full took its slot in %d of 30 races", fullWon)
}

// SQLOP-33 review (4): the per-member cap of restore statements holds with parallel passes:
// Reserve counts and holds a place in one step; Start fills the place, Unreserve drops an unused one.
func TestSQLOP33RunnerReserveCapsJobsPerMember(t *testing.T) {
	r := &Runner{}
	var mu sync.Mutex
	got := 0
	var wg sync.WaitGroup
	for i := range 12 {
		wg.Go(func() {
			if r.Reserve(fmt.Sprintf("sqlop/mv%02d@tier1/a", i), "@tier1/a", maxJobsPerMember) {
				mu.Lock()
				got++
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	if got != maxJobsPerMember || r.Count("@tier1/a") != maxJobsPerMember {
		t.Fatalf("%d places held (count %d), want %d", got, r.Count("@tier1/a"), maxJobsPerMember)
	}
	if !r.Reserve("sqlop/x@tier1/b", "@tier1/b", maxJobsPerMember) {
		t.Fatal("another member has its own cap")
	}
	// one place is used, one dropped
	done := make(chan struct{})
	var key string
	for k := range r.jobs {
		if k != "sqlop/x@tier1/b" {
			key = k
			break
		}
	}
	if !r.Start(key, "restore", 1, time.Now(), func(context.Context) error { <-done; return nil }) {
		t.Fatal("Start must fill a reserved place")
	}
	r.Unreserve(key) // no-op: started
	if j, ok := r.Get(key); !ok || !j.Running() || j.Desc != "restore" {
		t.Fatalf("started job lost: %+v %v", j, ok)
	}
	r.Unreserve("sqlop/x@tier1/b")
	if r.Count("@tier1/b") != 0 {
		t.Fatal("an unused place must be dropped")
	}
	close(done)
}

// blockingCopySQL holds CopyFiles of one database until release is closed, after checking that
// no pass holds the member's lock while it reads (the read is a SQL round trip).
type blockingCopySQL struct {
	SQL
	t       *testing.T
	r       *Reconciler
	lockKey string
	db      string
	entered chan struct{}
	release chan struct{}
	shrink  int64 // the copy's files are this much smaller than the backup's (growth to reserve)
}

func (b *blockingCopySQL) CopyFiles(ctx context.Context, t Target, db string) ([]FileInfo, error) {
	if v, ok := b.r.memberLocks.Load(b.lockKey); ok {
		mu := v.(*sync.Mutex)
		if !mu.TryLock() {
			b.t.Errorf("CopyFiles of %s called while the member lock is held", db)
		} else {
			mu.Unlock()
		}
	}
	if db == b.db {
		close(b.entered)
		select {
		case <-b.release:
		case <-time.After(20 * time.Second):
			b.t.Errorf("CopyFiles of %s was never released", db)
		}
	}
	files, err := b.SQL.CopyFiles(ctx, t, db)
	for i := range files {
		files[i].Size -= b.shrink
	}
	return files, err
}

// SQLOP-33 after the rebase onto #76: two moves restore a full WITH REPLACE over their own copies
// on one member at the same time. (a) The REPLACE credit is inside the atomic budget check: each
// reserves only the growth over its copy (0.5 GiB), so both fit on a volume that holds neither
// without the credit. (b) The copy's files are read before the member lock is taken: move 1 is
// held inside CopyFiles while move 2 checks its budget and takes its slot on the same member.
func TestEnvSQLOP33ParallelReplaceRestoresCreditCopyOutsideLock(t *testing.T) {
	h := newHarness(t, nil)
	ctx := context.Background()
	set := &sqlv1alpha1.SQLInstanceSet{}
	if err := k8sClient.Get(ctx, types.NamespacedName{Name: "tier1", Namespace: h.ns}, set); err != nil {
		t.Fatal(err)
	}
	files := []FileInfo{{LogicalName: "data", Type: "D", FileID: 1, Size: 10 << 30}, {LogicalName: "log", Type: "L", FileID: 2, Size: 2 << 30}}
	mv1 := sqlop33Move("r1", "g1", PhaseRestoring, func(mv *sqlv1alpha1.SQLDatabaseMove) { mv.Spec.MinFreeGiB = 5 })
	mv2 := sqlop33Move("r2", "g2", PhaseRestoring, func(mv *sqlv1alpha1.SQLDatabaseMove) { mv.Spec.MinFreeGiB = 5 })
	h.fake.mu.Lock()
	h.fake.host(ipB).files = files
	for _, mv := range []*sqlv1alpha1.SQLDatabaseMove{mv1, mv2} {
		mv.Namespace = h.ns
		h.fake.host(ipB).dbs[mv.Spec.DatabaseName] = &fakeDB{state: stateRESTORING}
	}
	h.fake.mu.Unlock()
	// 6 GiB free, 5 GiB kept free: room for 1 GiB of growth, never for a 12 GiB restore.
	sp := &Space{DataDir: "/var/opt/mssql/data/", LogDir: "/var/opt/mssql/data/", DataFree: 6 << 30, LogFree: 6 << 30, SameVolume: true}
	bs := &blockingCopySQL{SQL: h.fake, t: t, r: h.r, lockKey: h.ns + "/tier1/b", db: mv1.Spec.DatabaseName,
		entered: make(chan struct{}), release: make(chan struct{}), shrink: 256 << 20}
	h.r.SQL = bs
	target := Target{Host: ipB}
	reserve := func(mv *sqlv1alpha1.SQLDatabaseMove) (string, bool, string, error) {
		moves, err := MoveClauses(mv.Spec.DatabaseName, files, sp.DataDir, sp.LogDir)
		if err != nil {
			return "", false, "", err
		}
		if _, why := budget(sp, files, moves, nil, 0, mv.Spec.MinFreeGiB); why == "" {
			t.Errorf("%s: fits without the REPLACE credit; the test proves nothing", mv.Name)
		}
		return h.r.reserveFull(ctx, &state{mv: mv, set: set, now: h.clock()}, "b", target, sp, files, moves, true)
	}
	type result struct {
		why, busy string
		ok        bool
		err       error
	}
	first := make(chan result, 1)
	go func() {
		why, ok, busy, err := reserve(mv1)
		first <- result{why, busy, ok, err}
	}()
	select {
	case <-bs.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("move 1 never read its copy")
	}
	second := make(chan result, 1)
	go func() {
		why, ok, busy, err := reserve(mv2)
		second <- result{why, busy, ok, err}
	}()
	var r2 result
	select {
	case r2 = <-second:
	case <-time.After(10 * time.Second):
		close(bs.release)
		t.Fatal("move 2 could not take its slot while move 1 read its copy: the member lock is held across CopyFiles")
	}
	close(bs.release)
	r1 := <-first
	for i, r := range []result{r1, r2} {
		if r.err != nil || !r.ok || r.why != "" {
			t.Fatalf("move %d: ok=%v why=%q busy=%q err=%v; with the REPLACE credit both fit", i+1, r.ok, r.why, r.busy, r.err)
		}
	}
	other := sqlop33Move("r3", "g3", PhaseRestoring, nil)
	other.Namespace = h.ns
	_, reserved, err := h.r.slotState(ctx, &state{mv: other, set: set, now: h.clock()}, "b")
	if err != nil {
		t.Fatal(err)
	}
	if reserved != 1<<30 {
		t.Fatalf("reserved on b: %d, want 1 GiB (0.5 GiB growth per move)", reserved)
	}
}
