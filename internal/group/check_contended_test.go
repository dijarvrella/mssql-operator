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
	"slices"
	"strings"
	"testing"
	"time"

	mssql "github.com/microsoft/go-mssqldb"
	"github.com/prometheus/client_golang/prometheus/testutil"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

const lockTimeoutMsg = "Lock request time out period exceeded."

// #49: a check that lost a lock (1205 deadlock victim, 1222 lock timeout) is "contended", also
// when the lock wait ran into the bound; other SQL errors stay sql_error.
func TestQueryErrorContended(t *testing.T) {
	ctx := context.Background()
	expired, cancel := context.WithDeadline(ctx, time.Now().Add(-time.Second))
	defer cancel()
	for _, tc := range []struct {
		ctx  context.Context
		err  error
		want string
	}{
		{ctx, mssql.Error{Number: 1205, Message: "chosen as the deadlock victim"}, CheckContended},
		{ctx, mssql.Error{Number: 1222, Message: lockTimeoutMsg}, CheckContended},
		{expired, mssql.Error{Number: 1222, Message: lockTimeoutMsg}, CheckContended},
		{ctx, fmt.Errorf("read: %w", mssql.Error{Number: 1205}), CheckContended},
		{ctx, mssql.Error{Number: 208, Message: "Invalid object name"}, CheckSQLError},
		{expired, errors.New("i/o"), CheckTimeout},
	} {
		ce := queryError(tc.ctx, tc.err, 2*time.Second)
		if ce.Reason != tc.want {
			t.Errorf("%v: reason %s, want %s", tc.err, ce.Reason, tc.want)
		}
		if IsContended(ce) != (tc.want == CheckContended) {
			t.Errorf("%v: IsContended %v", tc.err, IsContended(ce))
		}
	}
	if IsContended(errors.New("sql error 1205")) || IsContended(nil) {
		t.Fatal("only a *CheckError with reason contended is contended")
	}
}

var contendedErr = &CheckError{Reason: CheckContended, Phase: "query", Elapsed: 2 * time.Second, Limit: snapshotTimeout,
	Err: errors.New("sql error 1205: chosen as the deadlock victim")}

// #49 and review of #57: contended checks are logged and counted apart and never count as
// failures, but they are bounded by the grace: a member that only loses locks is held for the
// grace and then reported; a failure after contention keeps the run (it does not start a new one).
func TestContendedCheckIsNotAFailure(t *testing.T) {
	c, obs, clock, logs := newCheckCache(60 * time.Second)
	member := "sqlop/dev/contended-test"
	tg := instanceset.Target{Host: "10.2.1.8"}
	ctx := context.Background()
	check := func() error {
		c.Invalidate(tg.Host)
		_, err := c.SnapshotMember(ctx, tg, member)
		return err
	}
	if err := check(); err != nil {
		t.Fatal(err)
	}
	failedBefore := testutil.ToFloat64(checkFailures.WithLabelValues(member, CheckSQLError))
	contBefore := testutil.ToFloat64(checkContended.WithLabelValues(member, "check"))
	obs.err = contendedErr
	for i := range 3 { // 0 s, 25 s, 50 s: within the 60 s grace
		if err := check(); !IsContended(err) {
			t.Fatalf("contended check: %v", err)
		}
		if !c.Held(member, tg.Host) {
			t.Fatalf("contended check %d within the grace is held", i+1)
		}
		clock.add(25 * time.Second)
	}
	// A real failure at 75 s: the run started with the first contended check, so it is past the
	// grace and counts only the real failure.
	obs.err = timeoutErr
	if err := check(); err == nil || c.Held(member, tg.Host) {
		t.Fatal("a failure after 75 s of contention is past the grace")
	}
	if l := logs.last(); l.kv["consecutiveFailures"] != 1 || l.kv["consecutiveContended"] != 3 {
		t.Fatalf("the failure run counts only the real failure, the contended run is kept: %+v", l.kv)
	}
	obs.err = contendedErr
	if err := check(); !IsContended(err) || c.Held(member, tg.Host) {
		t.Fatal("contended again: still past the grace")
	}
	if logs.count("Member check failed") != 1 || logs.count("Member check contended") != 4 {
		t.Fatalf("contention logged apart: %+v", logs.lines)
	}
	if got := testutil.ToFloat64(checkContended.WithLabelValues(member, "check")) - contBefore; got != 4 {
		t.Fatalf("sqlop_member_check_contended_total{phase=check} +%v, want +4", got)
	}
	if got := testutil.ToFloat64(checkFailures.WithLabelValues(member, CheckSQLError)) - failedBefore; got != 0 {
		t.Fatalf("contention counted as failure: +%v", got)
	}
	// One answer ends both runs; the next contended check is held again.
	obs.err = nil
	if err := check(); err != nil {
		t.Fatal(err)
	}
	if l := logs.last(); l.msg != "Member check answers again" || l.kv["contendedChecks"] != 4 || l.kv["failedChecks"] != 1 {
		t.Fatalf("answers again: %+v", l)
	}
	obs.err = contendedErr
	if err := check(); !IsContended(err) || !c.Held(member, tg.Host) {
		t.Fatal("a new contended run after an answer is held")
	}
}

// Review of #57: a member alternating a 10 s timeout and a lost lock never resets its run: it runs
// out of grace counted from the first of them.
func TestAlternatingTimeoutAndContentionRunsOutOfGrace(t *testing.T) {
	c, obs, clock, _ := newCheckCache(60 * time.Second)
	member := "sqlop/dev/alternating"
	tg := instanceset.Target{Host: "10.2.1.9"}
	ctx := context.Background()
	check := func() error {
		c.Invalidate(tg.Host)
		_, err := c.SnapshotMember(ctx, tg, member)
		return err
	}
	if err := check(); err != nil {
		t.Fatal(err)
	}
	held := make([]bool, 0, 6)
	for i := range 6 { // 0, 15, 30, 45, 60, 75 s
		obs.err = timeoutErr
		if i%2 == 1 {
			obs.err = contendedErr
		}
		if err := check(); err == nil {
			t.Fatal("check answered")
		}
		held = append(held, c.Held(member, tg.Host))
		clock.add(15 * time.Second)
	}
	if want := []bool{true, true, true, true, false, false}; !slices.Equal(held, want) {
		t.Fatalf("held %v, want %v", held, want)
	}
}

// Review of #57: a contended answer proves the server is up. After an operator restart (an empty
// history, no success yet) a busy member's first contended check starts the grace, and it is
// reported once the grace has passed; a member whose first check failed is still reported at once.
func TestFirstContendedCheckStartsTheGrace(t *testing.T) {
	c, obs, clock, _ := newCheckCache(60 * time.Second)
	ctx := context.Background()
	check := func(member string, tg instanceset.Target) error {
		c.Invalidate(tg.Host)
		_, err := c.SnapshotMember(ctx, tg, member)
		return err
	}
	busy, tb := "sqlop/dev/restart-busy", instanceset.Target{Host: "10.2.1.10"}
	obs.err = contendedErr
	if err := check(busy, tb); !IsContended(err) || !c.Held(busy, tb.Host) {
		t.Fatal("a first contended check after a restart is held")
	}
	clock.add(30 * time.Second)
	obs.err = timeoutErr
	if err := check(busy, tb); err == nil || !c.Held(busy, tb.Host) {
		t.Fatal("a timeout 30 s into the run is still within the grace")
	}
	clock.add(31 * time.Second)
	obs.err = contendedErr
	if err := check(busy, tb); !IsContended(err) || c.Held(busy, tb.Host) {
		t.Fatal("61 s after the first contended check: past the grace")
	}
	down, td := "sqlop/dev/restart-down", instanceset.Target{Host: "10.2.1.11"}
	obs.err = timeoutErr
	if err := check(down, td); err == nil || c.Held(down, td.Host) {
		t.Fatal("a member whose first check failed never answered: reported at once")
	}
}

// #49: the member check reads no login rows and resolves no principal (the statement that was
// chosen as deadlock victim on dev); both batches never win a deadlock and wait at most 2 s.
func TestCheckBatchesAvoidLoginLocks(t *testing.T) {
	for _, bad := range []string{"sys.sql_logins", "password_hash", "LOGINPROPERTY", "SUSER_SNAME", "sys.server_principals"} {
		if strings.Contains(SnapshotSQL, bad) {
			t.Errorf("the member check reads %s", bad)
		}
	}
	for name, b := range map[string]string{"SnapshotSQL": SnapshotSQL, "LoginsSQL": LoginsSQL} {
		if !strings.HasPrefix(b, "SET NOCOUNT ON; SET XACT_ABORT ON; SET DEADLOCK_PRIORITY LOW; SET LOCK_TIMEOUT 2000;") {
			t.Errorf("%s does not start with the low-priority, short lock-timeout settings", name)
		}
	}
	for _, want := range []string{"sys.sql_logins", "password_hash", "SUSER_SNAME(d.owner_sid)"} {
		if !strings.Contains(LoginsSQL, want) {
			t.Errorf("LoginsSQL lacks %s", want)
		}
	}
	if !strings.Contains(SnapshotSQL, "sys.dm_exec_sessions") {
		t.Error("sessions per login stay in the check (a DMV)")
	}
}

// #49 and review of #57: a contended primary is held within the grace (no condition change, no
// statement); past it the group reports it as not observed and MemberCheckContended; an answer
// clears both.
func TestContendedPrimaryHeldOnlyWithinTheGrace(t *testing.T) {
	h, _ := graceHarness(t)
	g := h.group("g")
	protected := cond(g, CondProtected).DeepCopy()
	n := len(h.fake.all())
	h.fake.mu.Lock()
	h.fake.byHost[ipB].contended = true
	h.fake.mu.Unlock()
	for i := range 3 { // 0, 20, 40 s: within the 60 s grace
		if res := h.reconcile("g"); res.RequeueAfter != heldRecheck {
			t.Fatalf("contended pass %d: requeue %s, want %s", i+1, res.RequeueAfter, heldRecheck)
		}
		g = h.group("g")
		if c := cond(g, CondPrimaryUnobserved); c.Status != metav1.ConditionFalse {
			t.Fatalf("contended (pass %d): PrimaryUnobserved %+v", i+1, c)
		}
		if c := cond(g, CondProtected); c.Status != protected.Status || c.Reason != protected.Reason {
			t.Fatalf("contended (pass %d): Protected changed to %+v", i+1, c)
		}
		if c := cond(g, CondMemberCheckContended); c != nil {
			t.Fatalf("contended (pass %d) within the grace: %+v", i+1, c)
		}
		h.now = h.now.Add(20 * time.Second)
	}
	if len(h.fake.all()) != n {
		t.Fatalf("statements sent while held: %v", h.fake.all()[n:])
	}
	// 60 s and more: not held any more.
	if res := h.reconcile("g"); res.RequeueAfter == heldRecheck {
		t.Fatal("still held past the grace")
	}
	g = h.group("g")
	if c := cond(g, CondPrimaryUnobserved); c == nil || c.Status != metav1.ConditionTrue {
		t.Fatalf("past the grace: PrimaryUnobserved %+v", c)
	}
	if c := cond(g, CondMemberCheckContended); c == nil || c.Status != metav1.ConditionTrue ||
		c.Reason != "ContendedPastGrace" || !strings.HasPrefix(c.Message, "the member checks of b failed or lost a lock") {
		t.Fatalf("past the grace: MemberCheckContended %+v", c)
	}
	h.fake.mu.Lock()
	h.fake.byHost[ipB].contended = false
	h.fake.mu.Unlock()
	h.reconcile("g")
	g = h.group("g")
	if c := cond(g, CondPrimaryUnobserved); c.Status != metav1.ConditionFalse {
		t.Fatalf("answers again: %+v", c)
	}
	if c := cond(g, CondMemberCheckContended); c == nil || c.Status != metav1.ConditionFalse {
		t.Fatalf("answers again: MemberCheckContended %+v", c)
	}
}

// Review of #57: after an operator restart (a new cache, no success recorded) the busy primary's
// first contended check holds the group; nothing is reported until the grace has passed.
func TestContendedPrimaryAfterRestartIsHeld(t *testing.T) {
	h, _ := graceHarness(t)
	h.cache = &SnapshotCache{Observer: h.fake, TTL: time.Nanosecond, Now: func() time.Time { return h.now }, Grace: 60 * time.Second}
	h.r.Snapshots = h.cache
	h.fake.mu.Lock()
	h.fake.byHost[ipB].contended = true
	h.fake.mu.Unlock()
	if res := h.reconcile("g"); res.RequeueAfter != heldRecheck {
		t.Fatalf("first pass after the restart: requeue %s, want %s (held)", res.RequeueAfter, heldRecheck)
	}
	g := h.group("g")
	if c := cond(g, CondPrimaryUnobserved); c.Status != metav1.ConditionFalse {
		t.Fatalf("after the restart: PrimaryUnobserved %+v", c)
	}
	if c := cond(g, CondMemberCheckContended); c != nil {
		t.Fatalf("after the restart: MemberCheckContended %+v", c)
	}
	h.now = h.now.Add(61 * time.Second)
	h.reconcile("g")
	if c := cond(h.group("g"), CondMemberCheckContended); c == nil || c.Status != metav1.ConditionTrue {
		t.Fatalf("past the grace: MemberCheckContended %+v", c)
	}
}

// #49 and review of #57: a member whose logins read lost a lock: within the grace logins are not
// judged (no CREATE LOGIN from a missing row, LoginsReady unchanged); past it the member counts as
// not readable (LoginsReady=False LoginsReadContended), nothing is sent to it; the next read
// decides.
func TestLoginsContendedAreNotJudged(t *testing.T) {
	h := newHarness(t, "")
	h.loginGroup(nil)
	h.reconcileN("g", 10)
	h.cache.Grace = 60 * time.Second
	h.cache.Now = func() time.Time { return h.now }
	for _, ip := range []string{ipA, ipB, ipC} {
		h.cache.Invalidate(ip) // the cached reads are on the wall clock (as in graceHarness)
	}
	h.tick = 10 * time.Second
	h.reconcile("g")
	before := cond(h.group("g"), CondLogins).DeepCopy()
	if before == nil || before.Status != metav1.ConditionTrue {
		t.Fatalf("setup: LoginsReady %+v", before)
	}
	h.fake.mu.Lock()
	h.fake.byHost[ipC].loginsContended = true
	h.fake.mu.Unlock()
	n, reads := len(h.fake.all()), h.cache.Reads()
	h.reconcileN("g", 3) // 0, 10, 20 s
	if h.cache.Reads() == reads {
		t.Fatal("setup: the members were not read again")
	}
	if c := cond(h.group("g"), CondLogins); c.Status != before.Status || c.Reason != before.Reason || c.Message != before.Message {
		t.Fatalf("LoginsReady changed while the logins read was contended within the grace: %+v", c)
	}
	h.now = h.now.Add(40 * time.Second) // 70 s
	h.reconcile("g")
	if c := cond(h.group("g"), CondLogins); c.Status != metav1.ConditionFalse || c.Reason != "LoginsReadContended" || !strings.HasPrefix(c.Message, "the logins read on c ") {
		t.Fatalf("past the grace: LoginsReady %+v", c)
	}
	for _, s := range h.fake.all()[n:] {
		if strings.HasPrefix(s, ipC+":") && strings.Contains(s, "LOGIN") {
			t.Fatalf("login statement sent to the contended member: %.80s", s)
		}
	}
	h.fake.mu.Lock()
	h.fake.byHost[ipC].loginsContended = false
	h.fake.mu.Unlock()
	h.reconcileN("g", 2)
	if c := cond(h.group("g"), CondLogins); c.Status != metav1.ConditionTrue {
		t.Fatalf("after the contention: %+v", c)
	}
}
