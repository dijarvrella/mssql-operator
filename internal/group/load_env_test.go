//go:build load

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
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

// loadObserver answers the member check of the fake cluster after a delay per member, like the
// production members (2026-12-18): the read of a member grows with its availability groups. A read
// drawn at or above the check's 10 s bound, or a member listed in timeout, times out at 10 s.
// pending: availability groups whose REQUIRED the primary shows as 0 again on every read, so each
// pass of those groups has a decision to make (SET REQUIRED; the statement invalidates the
// member's cached check), as groups whose phase or REQUIRED had to change in production.
type loadObserver struct {
	fake    *fakeCluster
	delay   map[string][2]time.Duration // host -> [min, max]
	timeout map[string]bool
	pending map[string][]string // host -> availability groups
}

func (o *loadObserver) Snapshot(ctx context.Context, t instanceset.Target) (*MemberSnapshot, error) {
	d := o.delay[t.Host]
	wait := d[0] + time.Duration(rand.Int64N(int64(d[1]-d[0])+1))
	if o.timeout[t.Host] || wait >= snapshotTimeout {
		time.Sleep(snapshotTimeout)
		return nil, &CheckError{Reason: CheckTimeout, Phase: "query", Elapsed: snapshotTimeout, Limit: snapshotTimeout, Err: errors.New("connection failed")}
	}
	time.Sleep(wait)
	if ags := o.pending[t.Host]; len(ags) > 0 {
		o.fake.mu.Lock()
		for _, ag := range ags {
			if a := o.fake.byHost[t.Host].ags[ag]; a != nil {
				a.required = 0
			}
		}
		o.fake.mu.Unlock()
	}
	return o.fake.Snapshot(ctx, t)
}

func reconcileMetric(t *testing.T, name string) (count, sum float64) {
	t.Helper()
	mfs, err := ctrlmetrics.Registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, mf := range mfs {
		if mf.GetName() != name {
			continue
		}
		for _, m := range mf.GetMetric() {
			for _, l := range m.GetLabel() {
				if l.GetName() == "controller" && l.GetValue() == "sqldatabasegroup" {
					count += m.GetCounter().GetValue() + float64(m.GetHistogram().GetSampleCount())
					sum += m.GetHistogram().GetSampleSum()
				}
			}
		}
	}
	return count, sum
}

// TestGroupThroughputUnderSlowMembers (SQLOP-33, production regression of 2026-12-18): 86 groups on
// three members whose member check takes seconds (a 42 primaries, c 38, b 6), one group worker,
// the production cache (TTL 5 s, 3 checks at once, grace 60 s). LOAD_PROFILE:
//   - old: the check times measured on production with e8ad3a4 (a 2.5 s, b 1 s, c 1.5 s);
//   - slow: the times measured with d20e4cf (a 8-10 s, b 3-4 s, c 5-8 s);
//   - timeout: slow, and a never answers within 10 s;
//   - prod-old / prod-84: the ranges behind the p95s measured in production with e8ad3a4 and #84
//     (a read drawn at 10 s or more times out);
//   - fixed: the check of #86 (well under a second).
//
// LOAD_PENDING=n gives n groups a decision on every pass (see loadObserver.pending).
//
// LOAD_BACKGROUND=1 runs it with the fix (SnapshotCache.Background). It reports group reconciles per minute, the mean reconcile time and how many groups were observed
// during the measured window. LOAD_MIN_PER_MINUTE (default 0) makes a rate below it fail.
func TestGroupThroughputUnderSlowMembers(t *testing.T) {
	profile := os.Getenv("LOAD_PROFILE")
	if profile == "" {
		profile = "slow"
	}
	window := 2 * time.Minute
	if v := os.Getenv("LOAD_WINDOW"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			t.Fatal(err)
		}
		window = d
	}
	h := newHarness(t, "")
	h.updateSet(func(s *sqlv1alpha1.SQLInstanceSet) { s.Spec.Seeding.MaxConcurrentPerInstance = 5 })
	ips := map[string]string{"a": ipA, "b": ipB, "c": ipC}
	var names []string
	for i := range 86 {
		m := "b"
		switch {
		case i < 42:
			m = "a"
		case i < 80:
			m = "c"
		}
		name, dbName := fmt.Sprintf("l%02d", i), fmt.Sprintf("OMS_L%02d", i)
		h.fake.byHost[ips[m]].dbs[dbName] = DatabaseInfo{Name: dbName, State: stateONLINE, RecoveryModel: "FULL", Updateability: updRW, LogChain: true}
		h.newGroup(name, m, func(g *sqlv1alpha1.SQLDatabaseGroup) { g.Spec.DatabaseName = dbName })
		names = append(names, name)
	}
	healthy := 0
	for round := 0; round < 120 && healthy < len(names); round++ {
		h.now = h.now.Add(time.Minute)
		work := make(chan string)
		var wg sync.WaitGroup
		for range 8 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for n := range work {
					if _, err := h.r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKey{Namespace: h.ns, Name: n}}); err != nil {
						t.Errorf("%s: %v", n, err)
					}
				}
			}()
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
		t.Fatalf("setup: %d of %d groups Healthy", healthy, len(names))
	}

	h.fake.now = nil // the operator runs on the real clock from here
	obs := &loadObserver{fake: h.fake, timeout: map[string]bool{}}
	switch profile {
	case "prod-old": // e8ad3a4 01:05-03:45Z: check p95 a 4.1-6.8 s, b 1.9 s, c 2.0-4.3 s
		obs.delay = map[string][2]time.Duration{ipA: {1500 * time.Millisecond, 7 * time.Second}, ipB: {800 * time.Millisecond, 2 * time.Second}, ipC: {time.Second, 4300 * time.Millisecond}}
	case "prod-84": // #84 04:05-04:45Z: p95 a 14.5 s (timeouts at 10 s), b 3.9 s, c 7.4-7.6 s
		obs.delay = map[string][2]time.Duration{ipA: {7 * time.Second, 14500 * time.Millisecond}, ipB: {3 * time.Second, 3900 * time.Millisecond}, ipC: {4 * time.Second, 7600 * time.Millisecond}}
	case "fixed": // the member check reading each view once (#86): well under a second on every member
		obs.delay = map[string][2]time.Duration{ipA: {300 * time.Millisecond, 800 * time.Millisecond}, ipB: {100 * time.Millisecond, 300 * time.Millisecond}, ipC: {200 * time.Millisecond, 500 * time.Millisecond}}
	case "old":
		obs.delay = map[string][2]time.Duration{ipA: {2 * time.Second, 3 * time.Second}, ipB: {800 * time.Millisecond, 1200 * time.Millisecond}, ipC: {time.Second, 2 * time.Second}}
	case "slow", "timeout":
		obs.delay = map[string][2]time.Duration{ipA: {8 * time.Second, 9500 * time.Millisecond}, ipB: {3 * time.Second, 4 * time.Second}, ipC: {5 * time.Second, 8 * time.Second}}
		obs.timeout[ipA] = profile == "timeout"
	default:
		t.Fatalf("LOAD_PROFILE %q: want old, slow, timeout, prod-old, prod-84 or fixed", profile)
	}
	pendingGroups := 0
	if v := os.Getenv("LOAD_PENDING"); v != "" { // groups with a decision every pass (a- and c-led)
		_, _ = fmt.Sscan(v, &pendingGroups)
	}
	obs.pending = map[string][]string{}
	for i := 0; i < pendingGroups && i < 80; i++ {
		g := h.group(names[i])
		host := ipA
		if g.Status.Primary == "c" {
			host = ipC
		}
		obs.pending[host] = append(obs.pending[host], AGName(g))
	}
	background := os.Getenv("LOAD_BACKGROUND") == "1" // the fix (--member-check-background)
	r := &Reconciler{Snapshots: &SnapshotCache{Observer: obs, TTL: 5 * time.Second, MaxConcurrent: 3, Grace: 60 * time.Second, Log: func(string, ...any) {}, Background: background},
		Exec: h.fake, Query: h.fake, Recorder: h.rec, AllowPlannedMoves: true}
	skip := true
	mgr, err := ctrl.NewManager(testCfg, ctrl.Options{Scheme: k8sClient.Scheme(), Metrics: metricsserver.Options{BindAddress: "0"},
		Controller: config.Controller{SkipNameValidation: &skip}})
	if err != nil {
		t.Fatal(err)
	}
	if err := r.SetupWithManager(mgr); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go func() { _ = mgr.Start(ctx) }()

	time.Sleep(30 * time.Second) // start-up: the initial list is worked off
	reruns0 := testutil.ToFloat64(staleReruns)
	c0, s0 := reconcileMetric(t, "controller_runtime_reconcile_total")
	_, ts0 := reconcileMetric(t, "controller_runtime_reconcile_time_seconds")
	_ = s0
	start := time.Now()
	time.Sleep(window)
	c1, _ := reconcileMetric(t, "controller_runtime_reconcile_total")
	_, ts1 := reconcileMetric(t, "controller_runtime_reconcile_time_seconds")
	n := c1 - c0
	observed := 0
	for _, name := range names {
		if g := h.group(name); g.Status.LastObserved != nil && !g.Status.LastObserved.Time.Before(start) {
			observed++
		}
	}
	perMin := n / window.Minutes()
	mean := 0.0
	if n > 0 {
		mean = (ts1 - ts0) / n
	}
	t.Logf("pending %d, profile %s background %v: %.0f group reconciles in %s = %.1f per minute, mean reconcile %.2f s, %d of %d groups observed in the window, %.0f passes run again on fresh checks",
		pendingGroups, profile, background, n, window, perMin, mean, observed, len(names), testutil.ToFloat64(staleReruns)-reruns0)
	var minRate float64
	if v := os.Getenv("LOAD_MIN_PER_MINUTE"); v != "" {
		_, _ = fmt.Sscan(v, &minRate)
	}
	if perMin < minRate {
		t.Fatalf("%.1f group reconciles per minute, want at least %.0f", perMin, minRate)
	}
}
