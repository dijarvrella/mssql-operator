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
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

// gateObserver answers a check only when the test releases it; it counts the reads it started and
// numbers each snapshot (Sessions["read"] carries the read's number).
type gateObserver struct {
	started atomic.Int32
	release chan struct{}
}

func (o *gateObserver) Snapshot(_ context.Context, _ instanceset.Target) (*MemberSnapshot, error) {
	n := o.started.Add(1)
	<-o.release
	return &MemberSnapshot{Sessions: map[string]int{"read": int(n)}}, nil
}

type testClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *testClock) now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.t }
func (c *testClock) add(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); !cond(); {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// SQLOP-33 production regression of 2026-12-18: with --member-check-background a pass never waits
// for the read of a member whose snapshot is merely older than TTL; one read per member runs in the
// background; a pass that invalidated the member (after a statement) waits for a read that started
// after the invalidation; a snapshot older than MaxStale is waited for.
func TestSQLOP33BackgroundCheck(t *testing.T) {
	clk := &testClock{t: time.Date(2026, 12, 18, 0, 0, 0, 0, time.UTC)}
	obs := &gateObserver{release: make(chan struct{})}
	c := &SnapshotCache{Observer: obs, TTL: 5 * time.Second, MaxStale: 30 * time.Second, MaxConcurrent: 3, Background: true,
		Now: clk.now, Log: func(string, ...any) {}}
	tg := instanceset.Target{Host: "10.0.0.1"}
	ctx := context.Background()
	// get is a group pass (it may report from a stale check); the other callers wait (below).
	get := func() (*MemberSnapshot, error) {
		return c.SnapshotMember(withPassView(ctx, &passView{allowStale: true}), tg, "ns/set/a")
	}

	// No snapshot yet: the first caller waits for the first read.
	got := make(chan *MemberSnapshot, 1)
	go func() { s, _ := get(); got <- s }()
	waitFor(t, "first read started", func() bool { return obs.started.Load() == 1 })
	obs.release <- struct{}{}
	if s := <-got; s == nil || s.Sessions["read"] != 1 {
		t.Fatalf("first read: %+v", s)
	}

	// Older than TTL, younger than MaxStale: returned at once, one background read starts, and
	// further callers neither wait nor start a second read.
	clk.add(6 * time.Second)
	for i := range 5 {
		done := make(chan struct{})
		go func() {
			if s, _ := get(); s == nil || s.Sessions["read"] != 1 {
				t.Errorf("call %d: want the last snapshot (read 1), got %+v", i, s)
			}
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatalf("call %d waited for the background read: a pass must not wait for a stale-but-usable member", i)
		}
	}
	waitFor(t, "background read started", func() bool { return obs.started.Load() == 2 })
	// A caller that is not a group pass (a background job, another controller) waits for a check
	// younger than the TTL.
	other := make(chan *MemberSnapshot, 1)
	go func() { s, _ := c.SnapshotMember(ctx, tg, "ns/set/a"); other <- s }()
	select {
	case s := <-other:
		t.Fatalf("a caller outside a pass got %+v older than the TTL without waiting", s)
	case <-time.After(100 * time.Millisecond):
	}
	time.Sleep(50 * time.Millisecond)
	if n := obs.started.Load(); n != 2 {
		t.Fatalf("%d reads started, want 2 (one at a time per member)", n)
	}
	obs.release <- struct{}{}
	if s := <-other; s == nil || s.Sessions["read"] != 2 {
		t.Fatalf("the caller outside a pass: want read 2, got %+v", s)
	}
	waitFor(t, "background read stored", func() bool { s, _ := get(); return s != nil && s.Sessions["read"] == 2 })

	// Invalidate (a statement was sent): the caller waits for a read started after it.
	c.Invalidate(tg.Host)
	go func() { s, _ := get(); got <- s }()
	waitFor(t, "read after Invalidate started", func() bool { return obs.started.Load() == 3 })
	select {
	case s := <-got:
		t.Fatalf("returned %+v before the read after Invalidate answered", s)
	case <-time.After(100 * time.Millisecond):
	}
	obs.release <- struct{}{}
	if s := <-got; s == nil || s.Sessions["read"] != 3 {
		t.Fatalf("after Invalidate: want read 3, got %+v", s)
	}

	// Invalidate while a read runs: that read does not count; the caller waits for the next one.
	clk.add(6 * time.Second)
	_, _ = get() // starts read 4 in the background
	waitFor(t, "read 4 started", func() bool { return obs.started.Load() == 4 })
	c.Invalidate(tg.Host)
	go func() { s, _ := get(); got <- s }()
	obs.release <- struct{}{} // read 4 answers, but it began before the invalidation
	waitFor(t, "read 5 started", func() bool { return obs.started.Load() == 5 })
	obs.release <- struct{}{}
	if s := <-got; s == nil || s.Sessions["read"] != 5 {
		t.Fatalf("invalidated during a read: want read 5, got %+v", s)
	}

	// Older than MaxStale: waited for.
	clk.add(31 * time.Second)
	go func() { s, _ := get(); got <- s }()
	waitFor(t, "read 6 started", func() bool { return obs.started.Load() == 6 })
	select {
	case s := <-got:
		t.Fatalf("returned %+v older than MaxStale without waiting", s)
	case <-time.After(100 * time.Millisecond):
	}
	obs.release <- struct{}{}
	if s := <-got; s == nil || s.Sessions["read"] != 6 {
		t.Fatalf("past MaxStale: want read 6, got %+v", s)
	}
	if c.Reads() != 6 {
		t.Fatalf("reads %d, want 6", c.Reads())
	}
}

// The synchronous mode (flag off) is unchanged: a caller past TTL waits for the read.
func TestSQLOP33BackgroundOffWaits(t *testing.T) {
	clk := &testClock{t: time.Date(2026, 12, 18, 0, 0, 0, 0, time.UTC)}
	obs := &gateObserver{release: make(chan struct{})}
	c := &SnapshotCache{Observer: obs, TTL: 5 * time.Second, MaxConcurrent: 3, Now: clk.now, Log: func(string, ...any) {}}
	tg := instanceset.Target{Host: "10.0.0.1"}
	go func() { obs.release <- struct{}{} }()
	if _, err := c.SnapshotMember(context.Background(), tg, "a"); err != nil {
		t.Fatal(err)
	}
	clk.add(6 * time.Second)
	got := make(chan struct{})
	go func() { _, _ = c.SnapshotMember(context.Background(), tg, "a"); close(got) }()
	select {
	case <-got:
		t.Fatal("flag off: a caller past TTL must wait for the read")
	case <-time.After(100 * time.Millisecond):
	}
	obs.release <- struct{}{}
	<-got
}

// SQLOP-33 review of #84: a pass may report from a member check older than the TTL, never decide
// from one. The cache holds a check of the primary that shows REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT
// = 0 (10 s old: past the TTL, within MaxStale); the primary now has 1. A pass that decided on the
// stale check would send ALTER ... SET (REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT = 1); the pass
// is abandoned at that decision, runs again on fresh checks, and sends nothing.
func TestEnvSQLOP33StaleViewNeverDecides(t *testing.T) {
	h := newHarness(t, "")
	ag := h.healthyThree()
	clk := &testClock{t: time.Now()}
	h.cache.TTL, h.cache.MaxStale, h.cache.Background, h.cache.Now = 5*time.Second, 30*time.Second, true, clk.now
	setRequired := func(n int32) {
		h.fake.mu.Lock()
		h.fake.byHost[ipB].ags[ag].required = n
		h.fake.mu.Unlock()
	}
	setRequired(0)
	for _, ip := range []string{ipA, ipB, ipC} { // the checks the next pass will find in the cache
		if _, err := h.cache.Snapshot(context.Background(), instanceset.Target{Host: ip}); err != nil {
			t.Fatal(err)
		}
	}
	setRequired(1)
	clk.add(10 * time.Second)

	before, reruns, gen := len(h.fake.all()), testutil.ToFloat64(staleReruns), h.group("g").Status.Generation
	h.reconcile("g")
	for _, s := range h.fake.all()[before:] { // the fake logs "<host>: <statement kind>"
		if strings.HasSuffix(s, ": REQUIRED") {
			t.Fatalf("the pass sent %q on a check older than the TTL; the fresh check shows REQUIRED = 1 already", s)
		}
	}
	if g := h.group("g"); g.Status.Generation != gen {
		t.Fatalf("the pass wrote a transition (generation %d -> %d, %+v) on a stale check", gen, g.Status.Generation, g.Status.Transition)
	}
	if got := testutil.ToFloat64(staleReruns) - reruns; got != 1 {
		t.Fatalf("stale-view reruns %v, want 1: the stale pass was expected to reach the REQUIRED decision", got)
	}
	if g := h.group("g"); g.Status.RequiredSynchronizedSecondaries != 1 {
		t.Fatalf("status REQUIRED %d, want 1 (the fresh read)", g.Status.RequiredSynchronizedSecondaries)
	}
}

// A pass that only reports from checks older than the TTL writes lastObserved as the time of the
// oldest of them, not the time of the pass: the cutover's group step, the rebalance planner and the
// restart coordinator read lastObserved as the age of what the status says.
func TestEnvSQLOP33StaleViewLastObservedIsTheReadTime(t *testing.T) {
	h := newHarness(t, "")
	h.healthyThree()
	read := time.Now().Add(-time.Hour).Truncate(time.Second)
	clk := &testClock{t: read}
	h.cache.TTL, h.cache.MaxStale, h.cache.Background, h.cache.Now = 5*time.Second, 30*time.Second, true, clk.now
	for _, ip := range []string{ipA, ipB, ipC} {
		if _, err := h.cache.Snapshot(context.Background(), instanceset.Target{Host: ip}); err != nil {
			t.Fatal(err)
		}
	}
	clk.add(10 * time.Second)
	before, reruns := len(h.fake.all()), testutil.ToFloat64(staleReruns)
	h.reconcile("g")
	if n := len(h.fake.all()) - before; n != 0 {
		t.Fatalf("a Healthy group with nothing to do sent %d statements: %v", n, h.fake.all()[before:])
	}
	if got := testutil.ToFloat64(staleReruns) - reruns; got != 0 {
		t.Fatalf("a pass with nothing to decide was run again (%v): it must report from the stale checks without waiting", got)
	}
	g := h.group("g")
	if g.Status.LastObserved == nil || !g.Status.LastObserved.Time.Equal(read) {
		t.Fatalf("lastObserved %v, want the time of the oldest check the pass used (%v)", g.Status.LastObserved, read)
	}
}
