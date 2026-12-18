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

	"k8s.io/apimachinery/pkg/types"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

// watchHarness is failoverHarness with the failover watch running against the fake cluster; wakes
// receives the groups it queues.
func watchHarness(t *testing.T) (*harness, chan types.NamespacedName) {
	t.Helper()
	h, _ := failoverHarness(t, true)
	wakes := make(chan types.NamespacedName, 100)
	h.r.failWatch = newFailoverWatch(h.fake, h.cache.Invalidate)
	h.r.failWatch.wake = func(k types.NamespacedName) { wakes <- k }
	h.reconcile("g") // registers the group
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); h.r.failWatch.run(ctx) }()
	t.Cleanup(func() { cancel(); <-done })
	return h, wakes
}

func noWake(t *testing.T, wakes chan types.NamespacedName, d time.Duration, why string) {
	t.Helper()
	select {
	case k := <-wakes:
		t.Fatalf("woke %s: %s", k, why)
	case <-time.After(d):
	}
}

// Detection does not depend on how often a Healthy group is reconciled (SQLOP-33 makes that 30 s):
// no pass runs here, and the watch queues the group within two of its ticks.
func TestFailoverWatchWakesALostPrimary(t *testing.T) {
	h, wakes := watchHarness(t)
	noWake(t, wakes, failoverWatchEvery+500*time.Millisecond, "the primary is well")
	h.setFake(func(c *fakeCluster) { c.byHost[ipB].down = true })
	select {
	case k := <-wakes:
		if k.Name != "g" || k.Namespace != h.ns {
			t.Fatalf("woke %s", k)
		}
	case <-time.After(2*failoverWatchEvery + time.Second):
		t.Fatal("a lost primary did not queue its group")
	}
	set := &sqlv1alpha1.SQLInstanceSet{}
	if err := k8sClient.Get(context.Background(), types.NamespacedName{Name: "tier1", Namespace: h.ns}, set); err != nil {
		t.Fatal(err)
	}
	if p := h.r.requeuePriority(&state{g: h.group("g"), set: set, members: []string{"a", "b", "c"}}); p == nil || *p != failoverQueuePriority {
		t.Fatalf("priority %v while the primary looks lost", p)
	}
}

// What is no trigger for a pass does not wake one: the operator's path to the primary is cut while
// its secondaries are connected; a secondary is lost; one of the peers cannot be read.
func TestFailoverWatchStaysQuietWithoutATrigger(t *testing.T) {
	h, wakes := watchHarness(t)
	h.setFake(func(c *fakeCluster) { c.opCut = map[string]bool{ipB: true} })
	noWake(t, wakes, 2*failoverWatchEvery, "both peers report CONNECTED")
	h.setFake(func(c *fakeCluster) { c.opCut = nil; c.byHost[ipC].down = true })
	noWake(t, wakes, 2*failoverWatchEvery, "only a secondary is lost")
	h.setFake(func(c *fakeCluster) { c.byHost[ipB].down = true })
	noWake(t, wakes, 2*failoverWatchEvery, "a peer cannot be read")
}

// Automatic failover switched off, or a transition: the group is not watched.
func TestFailoverWatchOnlyArmedGroups(t *testing.T) {
	h, _ := watchHarness(t)
	watched := func() bool {
		h.r.failWatch.mu.Lock()
		defer h.r.failWatch.mu.Unlock()
		return len(h.r.failWatch.groups) == 1
	}
	if !watched() {
		t.Fatal("an armed Healthy group must be watched")
	}
	h.r.AllowAutomaticFailover = false
	h.reconcile("g")
	if watched() {
		t.Fatal("watched without --allow-automatic-failover")
	}
}

// Case C/F of the real-SQL part: the primary hangs (its reads never return). A pass that is already
// waiting for it is released when the watch sees it lost, and the failover completes while every
// read of the hung member is still open.
func TestEnvAutomaticFailoverHungPrimaryDoesNotHoldPasses(t *testing.T) {
	h, wakes := watchHarness(t)
	gate := make(chan struct{})
	defer close(gate)
	h.setFake(func(c *fakeCluster) { c.hang = map[string]chan struct{}{ipB: gate} })
	inPass := make(chan time.Duration, 1)
	go func() {
		start := time.Now()
		h.reconcile("g") // the peers still say CONNECTED; this read of b hangs
		inPass <- time.Since(start)
	}()
	time.Sleep(300 * time.Millisecond)
	// the session timeout passes: the peers report DISCONNECTED (b itself still claims PRIMARY)
	srvB := instanceset.PodName(h.set, "b")
	h.setFake(func(c *fakeCluster) { c.disconnect = map[string]bool{srvB: true} })
	select {
	case <-wakes:
	case <-time.After(10 * time.Second):
		t.Fatal("no wake for a hung primary")
	}
	select {
	case d := <-inPass:
		t.Logf("the waiting pass ended after %s", d)
	case <-time.After(2 * time.Second):
		t.Fatal("the pass that was reading the hung primary was not released")
	}
	if f := h.forces(); len(f) != 0 {
		t.Fatalf("promoted in the released pass, before the confirmation window: %v", f)
	}
	start := time.Now()
	g := h.runFor(30, func(g *sqlv1alpha1.SQLDatabaseGroup) bool { return g.Status.Primary == "a" })
	if g.Status.Primary != "a" || len(h.forces()) != 1 {
		t.Fatalf("no failover away from a hung primary: primary %q forces %v conditions %+v", g.Status.Primary, h.forces(), g.Status.Conditions)
	}
	// 4 s for the decision's fresh read of b, the rest are 0.5 s waits
	if d := time.Since(start); d > 15*time.Second {
		t.Fatalf("the passes waited %s for the hung member", d)
	}
}

// A read a caller left is not a failed check: nothing is recorded until the check itself ends, the
// next callers get an answer at once, and the check's result then counts.
func TestSnapshotCacheLeftReadIsUnfinishedNotFailed(t *testing.T) {
	// Both check modes: waiting checks and #84's background checks (the default since SQLOP-33).
	for _, background := range []bool{false, true} {
		t.Run(fmt.Sprintf("background=%v", background), func(t *testing.T) {
			obs := &hangObserver{}
			c := &SnapshotCache{Observer: obs, TTL: time.Nanosecond, Grace: time.Minute, Background: background}
			tgt := instanceset.Target{Host: "10.0.0.3"}
			if _, err := c.SnapshotMember(context.Background(), tgt, "m"); err != nil {
				t.Fatal(err)
			}
			gate := make(chan struct{})
			obs.mu.Lock()
			obs.gate = gate
			obs.mu.Unlock()
			ctx, cancel := context.WithTimeoutCause(context.Background(), 20*time.Millisecond, errNotWaitedFor)
			defer cancel()
			_, err := c.SnapshotMember(ctx, tgt, "m")
			if err == nil || !c.Unfinished("m", tgt.Host, err) || !c.LastFailed(tgt.Host) {
				t.Fatalf("left read: err %v unfinished %v lastFailed %v", err, c.Unfinished("m", tgt.Host, err), c.LastFailed(tgt.Host))
			}
			if failing, _, _, _ := c.CheckState("m", tgt.Host); failing {
				t.Fatal("a check that has not ended was recorded as failed")
			}
			start := time.Now()
			if _, err := c.SnapshotMember(context.Background(), tgt, "m"); err == nil || time.Since(start) > time.Second {
				t.Fatalf("a caller during the open check waited %s (err %v)", time.Since(start), err)
			}
			close(gate)
			for deadline := time.Now().Add(5 * time.Second); c.LastFailed(tgt.Host); time.Sleep(time.Millisecond) {
				if time.Now().After(deadline) {
					t.Fatal("the check's own answer did not replace the left read")
				}
			}
		})
	}
}

// Review of a895bdf, finding 2: during a copy change a replica outside the recorded three (its
// source or target) may still be connected to the primary and is not in the trigger's view, so
// the gate refuses; with neither, the gate is open.
func TestFailoverGateRefusesDuringCopyChange(t *testing.T) {
	set := &sqlv1alpha1.SQLInstanceSet{Spec: sqlv1alpha1.SQLInstanceSetSpec{Edition: sqlv1alpha1.EditionEnterpriseDeveloper}}
	set.Spec.Failover.AutomaticOptIn = true
	r := &Reconciler{AllowAutomaticFailover: true}
	g := &sqlv1alpha1.SQLDatabaseGroup{}
	g.Name = "g"
	open := &state{set: set, g: g, members: []string{"a", "b", "c"}}
	if reason, msg := r.failoverGate(open); reason != "" {
		t.Fatalf("gate closed without a copy change: %s %s", reason, msg)
	}
	withExtra := &state{set: set, g: g, members: []string{"a", "b", "c"}, extra: []string{"d"}}
	if reason, _ := r.failoverGate(withExtra); reason != failoverCopyChange {
		t.Fatalf("extra replica d: gate reason %q", reason)
	}
	gc := g.DeepCopy()
	gc.Status.Placement = &sqlv1alpha1.GroupPlacementStatus{Change: &sqlv1alpha1.GroupCopyChange{}}
	withChange := &state{set: set, g: gc, members: []string{"a", "b", "c"}}
	if reason, _ := r.failoverGate(withChange); reason != failoverCopyChange {
		t.Fatalf("recorded copy change: gate reason %q", reason)
	}
}
