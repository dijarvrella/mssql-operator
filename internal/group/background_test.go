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
	"sync"
	"sync/atomic"
	"testing"
	"time"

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
	get := func() (*MemberSnapshot, error) { return c.SnapshotMember(ctx, tg, "ns/set/a") }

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
	time.Sleep(50 * time.Millisecond)
	if n := obs.started.Load(); n != 2 {
		t.Fatalf("%d reads started, want 2 (one at a time per member)", n)
	}
	obs.release <- struct{}{}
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
