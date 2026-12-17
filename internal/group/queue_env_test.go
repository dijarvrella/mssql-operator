//go:build queue

package group

import (
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

// T-Q1 (SQLOP-33): the production queue of 2026-12-15 with the real manager, queue, handlers and
// predicates: 85 groups on one set, each with a copy on every member, member checks of 150 ms on a
// and c and 400-900 ms on b, whose checks are contended (1222) 9 times of 10 while contended is set.
// Times are about 1:10 of production's, the requeue intervals (30 s, 10 s) are not scaled.
// Run: go test -tags queue -run TestQueueIncident ./internal/group (QUEUE_FLAG=off: without
// --group-move-priority, reported only; QUEUE_WORKERS: --group-concurrency).

type slowObserver struct {
	fake      *fakeCluster
	contended atomic.Bool
	checksB   atomic.Int32
}

func (o *slowObserver) Snapshot(ctx context.Context, t instanceset.Target) (*MemberSnapshot, error) {
	if t.Host != ipB {
		time.Sleep(150 * time.Millisecond)
		return o.fake.Snapshot(ctx, t)
	}
	n := o.checksB.Add(1)
	time.Sleep(time.Duration(400+rand.IntN(500)) * time.Millisecond)
	if o.contended.Load() && n%10 != 0 {
		return nil, contendedErr
	}
	return o.fake.Snapshot(ctx, t)
}

func queueMetric(t *testing.T, name, label string) float64 {
	t.Helper()
	mfs, err := ctrlmetrics.Registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	var v float64
	for _, mf := range mfs {
		if mf.GetName() != name {
			continue
		}
		for _, m := range mf.GetMetric() {
			for _, l := range m.GetLabel() {
				if l.GetName() == label && l.GetValue() == "sqldatabasegroup" {
					v += m.GetGauge().GetValue() + m.GetCounter().GetValue() + m.GetHistogram().GetSampleSum()
				}
			}
		}
	}
	return v
}

func TestQueueIncident(t *testing.T) {
	if testing.Short() {
		t.Skip("takes minutes")
	}
	on := os.Getenv("QUEUE_FLAG") != "off"
	workers := 1
	_, _ = fmt.Sscan(os.Getenv("QUEUE_WORKERS"), &workers)
	h := newHarness(t, "")
	h.updateSet(func(s *sqlv1alpha1.SQLInstanceSet) {
		s.Spec.Failover.MaxParallelRoleChanges = 2
		s.Spec.Seeding.MaxConcurrentPerInstance = 5 // the most the API allows; the setup seeds 85 groups
	})
	h.setPlannedMoves()
	ips := map[string]string{"a": ipA, "b": ipB, "c": ipC}
	var names []string
	byMember := map[string][]string{}
	for i := range 85 {
		m := "b"
		switch {
		case i < 30:
			m = "a"
		case i < 62:
			m = "c"
		}
		name, dbName := fmt.Sprintf("q%02d", i), fmt.Sprintf("OMS_Q%02d", i)
		h.fake.byHost[ips[m]].dbs[dbName] = DatabaseInfo{Name: dbName, State: stateONLINE, RecoveryModel: "FULL", Updateability: updRW, LogChain: true}
		h.newGroup(name, m, func(g *sqlv1alpha1.SQLDatabaseGroup) { g.Spec.DatabaseName = dbName })
		names, byMember[m] = append(names, name), append(byMember[m], name)
	}
	healthy := 0
	for round := 0; round < 120 && healthy < len(names); round++ {
		h.now = h.now.Add(time.Minute)
		work := make(chan string)
		var wg sync.WaitGroup
		for range 8 {
			wg.Go(func() {
				for n := range work {
					if _, err := h.r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKey{Namespace: h.ns, Name: n}}); err != nil {
						t.Errorf("%s: %v", n, err)
					}
				}
			})
		}
		for _, n := range names {
			work <- n
		}
		close(work)
		wg.Wait()
		healthy = 0
		for _, n := range names {
			if h.group(n).Status.Phase == PhaseHealthy {
				healthy++
			}
		}
	}
	if healthy < len(names) {
		for _, n := range names {
			if g := h.group(n); g.Status.Phase != PhaseHealthy {
				t.Logf("%s %s replicas %+v", n, g.Status.Phase, g.Status.Replicas)
				for _, c := range g.Status.Conditions {
					if c.Status == "True" || c.Type == CondReady {
						t.Logf("  %s %s %s %.300s", c.Type, c.Status, c.Reason, c.Message)
					}
				}
				break
			}
		}
		t.Fatalf("setup: %d of %d groups Healthy", healthy, len(names))
	}

	// the operator starts
	h.fake.now = nil
	obs := &slowObserver{fake: h.fake}
	r := &Reconciler{Snapshots: &SnapshotCache{Observer: obs, TTL: 500 * time.Millisecond, Grace: 6 * time.Second, Log: func(string, ...any) {}},
		Exec: h.fake, Query: h.fake, Recorder: h.rec, AllowPlannedMoves: true, AllowAutomaticResync: true, ResyncSettle: time.Second,
		ResumeWaits: []time.Duration{200 * time.Millisecond, time.Second}, MovePriority: on, MaxConcurrentReconciles: workers}
	h.fake.recoverFor = 200 * time.Millisecond
	skip := true
	mgr, err := ctrl.NewManager(testCfg, ctrl.Options{Scheme: k8sClient.Scheme(), Metrics: metricsserver.Options{BindAddress: "0"},
		Controller: config.Controller{SkipNameValidation: &skip}})
	if err != nil {
		t.Fatal(err)
	}
	if err := r.SetupWithManager(mgr); err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	go func() { _ = mgr.Start(ctx) }()

	// switching moves per member, sampled for the whole test
	var most atomic.Int32
	go func() {
		for ctx.Err() == nil {
			list := &sqlv1alpha1.SQLDatabaseGroupList{}
			if err := k8sClient.List(ctx, list, client.InNamespace(h.ns)); err == nil {
				n := map[string]int32{}
				for i := range list.Items {
					if g := &list.Items[i]; r.moveSwitching(g) {
						n[g.Status.Transition.From]++
						n[g.Status.Transition.To]++
					}
				}
				for _, v := range n {
					most.Store(max(most.Load(), v))
				}
			}
			time.Sleep(50 * time.Millisecond)
		}
	}()
	ask := func(name, to string) {
		t.Helper()
		g := h.group(name)
		orig := g.DeepCopy()
		if g.Annotations == nil {
			g.Annotations = map[string]string{}
		}
		g.Annotations[AnnotationMovePrimaryTo] = to
		if err := k8sClient.Patch(ctx, g, client.MergeFrom(orig)); err != nil {
			t.Fatal(err)
		}
	}
	until := func(limit time.Duration, f func() bool) (time.Duration, bool) {
		start := time.Now()
		for time.Since(start) < limit {
			if f() {
				return time.Since(start), true
			}
			time.Sleep(50 * time.Millisecond)
		}
		return time.Since(start), false
	}
	move := func(name, to string, limit time.Duration) (started, done time.Duration, ok bool) {
		ask(name, to)
		began := time.Now()
		gen := h.group(name).Status.Generation
		if _, ok = until(limit, func() bool { return h.group(name).Status.Generation > gen }); !ok {
			return time.Since(began), 0, false
		}
		started = time.Since(began)
		_, ok = until(limit, func() bool { g := h.group(name); return g.Status.Primary == to && g.Status.EndpointTarget == ips[to] })
		return started, time.Since(began), ok
	}
	load := func(d time.Duration) (busy, depth float64) {
		b0 := queueMetric(t, "workqueue_work_duration_seconds", "name")
		n := 0
		for start := time.Now(); time.Since(start) < d; time.Sleep(500 * time.Millisecond) {
			depth += queueMetric(t, "workqueue_depth", "name")
			n++
		}
		return (queueMetric(t, "workqueue_work_duration_seconds", "name") - b0) / d.Seconds() / float64(workers), depth / float64(n)
	}

	// 1. b contended: the queue is full
	obs.contended.Store(true)
	time.Sleep(10 * time.Second)
	busy, depth := load(30 * time.Second)
	t.Logf("flag %v, %d worker(s), b contended: busy %.2f, depth %.1f", on, workers, busy, depth)
	if workers == 1 && busy < 0.85 {
		t.Errorf("the incident's load is not reproduced: busy %.2f", busy)
	}

	// 2. moves while b is contended (they need PR 2: reported, not judged)
	s, d, ok := move(byMember["a"][0], "c", 40*time.Second)
	t.Logf("b contended: a -> c started %s, done %s, ok %v", s.Round(10*time.Millisecond), d.Round(10*time.Millisecond), ok)
	s, d, ok = move(byMember["b"][0], "a", 40*time.Second)
	t.Logf("b contended: b -> a started %s, done %s, ok %v", s.Round(10*time.Millisecond), d.Round(10*time.Millisecond), ok)
	for _, n := range []string{byMember["a"][0], byMember["b"][0]} {
		g := h.group(n)
		bl := ""
		if c := findCond(g, CondBlocked); c != nil && c.Status == "True" {
			bl = c.Reason
		}
		t.Logf("  %s: phase %s, primary %s, address %q, transition %v, blocked %s", n, g.Status.Phase, g.Status.Primary, g.Status.EndpointTarget,
			g.Status.Transition != nil, bl)
	}

	// 3. b slow but answering: three moves between healthy members, one after another
	obs.contended.Store(false)
	time.Sleep(10 * time.Second)
	busy, depth = load(20 * time.Second)
	t.Logf("b slow: busy %.2f, depth %.1f", busy, depth)
	for _, n := range byMember["a"][1:4] {
		s, d, ok = move(n, "c", 3*time.Minute)
		t.Logf("b slow: %s a -> c started %s, done %s, ok %v", n, s.Round(10*time.Millisecond), d.Round(10*time.Millisecond), ok)
		if on && (!ok || s > 10*time.Second) {
			t.Errorf("%s: started after %s, ok %v; want within 10s", n, s, ok)
		}
	}

	// 4. evacuation of b: 20 requests at once, and a group that loses and regains its address
	most.Store(0)
	evac := byMember["b"][2:22]
	began := time.Now()
	for _, n := range evac {
		ask(n, "a")
	}
	victim := byMember["c"][0]
	vdb := h.group(victim).Spec.DatabaseName
	setState := func(s string) {
		h.fake.mu.Lock()
		defer h.fake.mu.Unlock()
		v := h.fake.byHost[ipC].dbs[vdb]
		v.State = s
		h.fake.byHost[ipC].dbs[vdb] = v
	}
	setState("OFFLINE")
	gone, ok1 := until(3*time.Minute, func() bool { return h.group(victim).Status.EndpointTarget == "" })
	setState(stateONLINE)
	back, ok2 := until(3*time.Minute, func() bool { return h.group(victim).Status.EndpointTarget != "" })
	t.Logf("evacuation: address withdrawn after %s (%v), back after %s (%v)", gone.Round(time.Millisecond), ok1, back.Round(time.Millisecond), ok2)
	if on && (!ok2 || back > 30*time.Second) {
		t.Errorf("a group without an address waited %s behind the evacuation; want within 30s", back)
	}
	left := len(evac)
	_, ok = until(8*time.Minute, func() bool {
		left = 0
		for _, n := range evac {
			if h.group(n).Status.Primary != "a" {
				left++
			}
		}
		return left == 0
	})
	// every group was observed within 2 min of the end of the evacuation (the setup's observations
	// carry the fake clock's time, weeks ago: a group not observed since the operator started shows)
	var oldest time.Duration
	for _, n := range names {
		g := h.group(n)
		age := time.Hour
		if g.Status.LastObserved != nil {
			age = time.Since(g.Status.LastObserved.Time)
		}
		if age > 90*time.Second {
			t.Logf("  %s observed %s ago, last pass %s ago, phase %s", n, age.Round(time.Second),
				r.passes.since(client.ObjectKeyFromObject(g), time.Now()).Round(time.Second), g.Status.Phase)
		}
		oldest = max(oldest, age)
	}
	t.Logf("evacuation: %d of %d moved in %s; oldest observation %s; at most %d switching moves on one member",
		len(evac)-left, len(evac), time.Since(began).Round(time.Second), oldest.Round(time.Second), most.Load())
	if on {
		if !ok {
			t.Errorf("%d moves not done", left)
		}
		if oldest > 2*time.Minute {
			t.Errorf("a group was not observed for %s; want under 2m", oldest)
		}
		if most.Load() > defaultMovesPerMember {
			t.Errorf("%d moves switched on one member at once, limit %d", most.Load(), defaultMovesPerMember)
		}
	}

	// 5. the queue after the moves
	time.Sleep(20 * time.Second)
	busy, depth = load(30 * time.Second)
	t.Logf("afterwards (b slow): busy %.2f, depth %.1f, member b checked %d times in all", busy, depth, obs.checksB.Load())
}
