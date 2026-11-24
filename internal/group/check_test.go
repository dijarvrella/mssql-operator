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
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

// checkClock is a settable clock shared by the cache and the scripted observer.
type checkClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *checkClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *checkClock) add(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

// scriptedObserver answers every check with err (nil = a snapshot) after taking took.
type scriptedObserver struct {
	clock *checkClock
	err   error
	took  time.Duration
	calls int
}

func (o *scriptedObserver) Snapshot(_ context.Context, _ instanceset.Target) (*MemberSnapshot, error) {
	o.calls++
	o.clock.add(o.took)
	if o.err != nil {
		return nil, o.err
	}
	return &MemberSnapshot{}, nil
}

type logLine struct {
	msg string
	kv  map[string]any
}

type logCapture struct {
	mu    sync.Mutex
	lines []logLine
}

func (l *logCapture) log(msg string, kv ...any) {
	m := map[string]any{}
	for i := 0; i+1 < len(kv); i += 2 {
		m[fmt.Sprint(kv[i])] = kv[i+1]
	}
	l.mu.Lock()
	l.lines = append(l.lines, logLine{msg, m})
	l.mu.Unlock()
}

func (l *logCapture) count(msg string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := 0
	for _, x := range l.lines {
		if x.msg == msg {
			n++
		}
	}
	return n
}

func (l *logCapture) last() logLine {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.lines[len(l.lines)-1]
}

func newCheckCache(grace time.Duration) (*SnapshotCache, *scriptedObserver, *checkClock, *logCapture) {
	clock := &checkClock{now: time.Date(2026, 11, 24, 14, 53, 0, 0, time.UTC)}
	obs := &scriptedObserver{clock: clock, took: 300 * time.Millisecond}
	logs := &logCapture{}
	c := &SnapshotCache{Observer: obs, TTL: time.Nanosecond, Now: clock.Now, Grace: grace, Log: logs.log}
	return c, obs, clock, logs
}

var timeoutErr = &CheckError{Reason: CheckTimeout, Phase: "query", Elapsed: 10 * time.Second, Limit: snapshotTimeout, Err: errors.New("connection failed")}

// SQLOP-21: a member that answered before is held while its checks have failed for less than the
// grace; it counts as not observed once they have failed for the whole grace, or at once when it
// never answered. One success ends the run.
func TestMemberCheckGrace(t *testing.T) {
	c, obs, clock, _ := newCheckCache(60 * time.Second)
	tg := instanceset.Target{Host: "10.2.1.5"}
	ctx := context.Background()
	// The scripted clock moves only inside a check: drop the cached result so every call is a
	// real check.
	check := func(c *SnapshotCache) error {
		c.Invalidate(tg.Host)
		_, err := c.SnapshotMember(ctx, tg, "sqlop/dev/a")
		return err
	}

	obs.err = timeoutErr
	if err := check(c); err == nil || c.Held("sqlop/dev/a", tg.Host) {
		t.Fatal("a member that never answered is not held: it is reported at once")
	}
	obs.err = nil
	if err := check(c); err != nil {
		t.Fatal(err)
	}
	// Checks fail at about 0 s, 25 s and 50 s of the run: held.
	obs.err = timeoutErr
	for i := range 3 {
		if i > 0 {
			clock.add(25 * time.Second)
		}
		if err := check(c); err == nil {
			t.Fatal("the check must fail")
		}
		if !c.Held("sqlop/dev/a", tg.Host) {
			t.Fatalf("failing for less than the grace (check %d): must be held", i+1)
		}
	}
	// About 61 s after the first failure: no longer held.
	clock.add(10 * time.Second)
	if err := check(c); err == nil || c.Held("sqlop/dev/a", tg.Host) {
		t.Fatal("failing for longer than the grace: no longer held")
	}
	obs.err = nil
	if err := check(c); err != nil || c.Held("sqlop/dev/a", tg.Host) {
		t.Fatal("a success ends the run")
	}
	obs.err = timeoutErr
	if err := check(c); err == nil || !c.Held("sqlop/dev/a", tg.Host) {
		t.Fatal("a new run starts a new grace")
	}

	// Grace 0: no hold, the earlier behaviour.
	c0, obs0, _, _ := newCheckCache(0)
	_ = check(c0)
	obs0.err = timeoutErr
	if err := check(c0); err == nil || c0.Held("sqlop/dev/a", tg.Host) {
		t.Fatal("grace 0 holds nothing")
	}
}

// Review of #51 (b): the history belongs to a member AT an address. Another member's pod on an
// address that answered before, or the same member at a new address, starts without a success:
// its first failures are reported, not held.
func TestMemberCheckHistoryIsPerMemberAndAddress(t *testing.T) {
	c, obs, _, _ := newCheckCache(60 * time.Second)
	ctx := context.Background()
	check := func(member, host string) error {
		c.Invalidate(host)
		_, err := c.SnapshotMember(ctx, instanceset.Target{Host: host}, member)
		return err
	}
	if err := check("sqlop/dev/a", "10.2.1.9"); err != nil {
		t.Fatal(err)
	}
	obs.err = timeoutErr
	if err := check("sqlop/dev/d", "10.2.1.9"); err == nil || c.Held("sqlop/dev/d", "10.2.1.9") {
		t.Fatal("a new member on an address a answered from must not inherit a's success")
	}
	if err := check("sqlop/dev/a", "10.2.1.10"); err == nil || c.Held("sqlop/dev/a", "10.2.1.10") {
		t.Fatal("a at a new address must not be held")
	}
	if err := check("sqlop/dev/a", "10.2.1.9"); err == nil || !c.Held("sqlop/dev/a", "10.2.1.9") {
		t.Fatal("a at its own address is held within the grace")
	}
}

// SQLOP-21: every failed check is logged once (member, reason, error, elapsed, limit) and counted
// by reason; a cached result is neither logged nor counted again.
func TestMemberCheckFailureIsLoggedAndCounted(t *testing.T) {
	c, obs, _, logs := newCheckCache(60 * time.Second)
	c.TTL = time.Hour // the second call is served from the cache
	member := "sqlop/dev/log-test"
	tg := instanceset.Target{Host: "10.2.1.6"}
	obs.err, obs.took = timeoutErr, 9772*time.Millisecond
	before := testutil.ToFloat64(checkFailures.WithLabelValues(member, CheckTimeout))
	for range 2 {
		if _, err := c.SnapshotMember(context.Background(), tg, member); err == nil {
			t.Fatal("the check must fail")
		}
	}
	if obs.calls != 1 || logs.count("Member check failed") != 1 {
		t.Fatalf("one real check, one line: %d checks, %d lines", obs.calls, logs.count("Member check failed"))
	}
	if got := testutil.ToFloat64(checkFailures.WithLabelValues(member, CheckTimeout)) - before; got != 1 {
		t.Fatalf("sqlop_member_check_failures_total{reason=timeout} +%v, want +1", got)
	}
	l := logs.last()
	want := map[string]any{"member": member, "reason": CheckTimeout, "elapsedMs": int64(9772), "limitMs": int64(10000),
		"consecutiveFailures": 1, "heldInGrace": false}
	for k, v := range want {
		if l.kv[k] != v {
			t.Errorf("log key %s = %v (%T), want %v", k, l.kv[k], l.kv[k], v)
		}
	}
	if e, _ := l.kv["error"].(string); !strings.Contains(e, "timeout in the query phase") || !strings.Contains(e, "limit 10s") {
		t.Errorf("log error %q", e)
	}
}

// SQLOP-21: a check that answered after more than the slow threshold is reported slow, not failed;
// below the threshold nothing is logged.
func TestMemberCheckSlowIsNotAFailure(t *testing.T) {
	c, obs, _, logs := newCheckCache(60 * time.Second)
	member := "sqlop/dev/slow-test"
	tg := instanceset.Target{Host: "10.2.1.7"}
	slowBefore := testutil.ToFloat64(checkSlow.WithLabelValues(member))
	obs.took = 4701 * time.Millisecond // the slowest successful check measured on dev
	if _, err := c.SnapshotMember(context.Background(), tg, member); err != nil {
		t.Fatal(err)
	}
	obs.took = 1500 * time.Millisecond
	c.Invalidate(tg.Host) // a second real check, not the cached first one
	if _, err := c.SnapshotMember(context.Background(), tg, member); err != nil {
		t.Fatal(err)
	}
	if got := testutil.ToFloat64(checkSlow.WithLabelValues(member)) - slowBefore; got != 1 {
		t.Fatalf("sqlop_member_check_slow_total +%v, want +1", got)
	}
	if obs.calls != 2 || logs.count("Member check slow") != 1 || logs.count("Member check failed") != 0 || c.Held(member, tg.Host) {
		t.Fatalf("slow is reported apart from failures: %+v", logs.lines)
	}
	for _, r := range []string{CheckUnreachable, CheckLoginTimeout, CheckTimeout, CheckOther} {
		if testutil.ToFloat64(checkFailures.WithLabelValues(member, r)) != 0 {
			t.Fatalf("a slow check counted as failure %s", r)
		}
	}
}

// SQLOP-21: nothing listens: the check says unreachable (no TCP connection), in the connect phase,
// with the dial's own error; not "connection failed".
func TestPoolCheckUnreachable(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close() // the port now refuses
	_, err = (&Pool{}).Snapshot(context.Background(), instanceset.Target{Host: "127.0.0.1", Port: port, User: "sa", Password: "secret-pw"})
	var ce *CheckError
	if !errors.As(err, &ce) || ce.Reason != CheckUnreachable || ce.Phase != "connect" {
		t.Fatalf("want unreachable in the connect phase, got %v", err)
	}
	if !strings.Contains(err.Error(), "refused") || strings.Contains(err.Error(), "secret-pw") {
		t.Fatalf("error text %q", err.Error())
	}
}

// SQLOP-21: the member accepts the connection and never finishes the login (frozen, or starved of
// CPU): reached but slow, reported as login_timeout, within the check's read cap.
func TestPoolCheckSlowLogin(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	go func() {
		var held []net.Conn
		defer func() {
			for _, c := range held {
				_ = c.Close()
			}
		}()
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			held = append(held, c) // accept and stay silent
		}
	}()
	start := time.Now()
	_, err = (&Pool{}).Snapshot(context.Background(), instanceset.Target{Host: "127.0.0.1", Port: ln.Addr().(*net.TCPAddr).Port, User: "sa", Password: "p"})
	var ce *CheckError
	if !errors.As(err, &ce) || ce.Reason != CheckLoginTimeout || ce.Phase != "login" {
		t.Fatalf("want login_timeout in the login phase, got %v", err)
	}
	if took := time.Since(start); took > snapshotTimeout+readCapMargin+5*time.Second {
		t.Fatalf("the check ended after %s", took)
	}
}

// The reason of an error that is not a *CheckError (test fakes) is "error".
func TestCheckReasonOfPlainError(t *testing.T) {
	if r, l := checkReason(errors.New("connection refused")); r != CheckOther || l != 0 {
		t.Fatalf("%s %s", r, l)
	}
	if r, l := checkReason(fmt.Errorf("wrapped: %w", timeoutErr)); r != CheckTimeout || l != snapshotTimeout {
		t.Fatalf("%s %s", r, l)
	}
}
