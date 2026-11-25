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

// #49: contended checks are logged and counted apart and never count toward the failure run: a
// member that only loses locks for minutes is never past its grace, and a real failure after
// contention starts its own run.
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
	for range 6 { // 2.5 minutes of contention, far past the 60 s grace
		if err := check(); !IsContended(err) {
			t.Fatalf("contended check: %v", err)
		}
		clock.add(25 * time.Second)
	}
	if logs.count("Member check failed") != 0 || logs.count("Member check contended") != 6 {
		t.Fatalf("contention logged apart: %+v", logs.lines)
	}
	if got := testutil.ToFloat64(checkContended.WithLabelValues(member, "check")) - contBefore; got != 6 {
		t.Fatalf("sqlop_member_check_contended_total{phase=check} +%v, want +6", got)
	}
	if got := testutil.ToFloat64(checkFailures.WithLabelValues(member, CheckSQLError)) - failedBefore; got != 0 {
		t.Fatalf("contention counted as failure: +%v", got)
	}
	// A real failure now: a fresh run, held (the member answered, as contended, a moment ago).
	obs.err = timeoutErr
	if err := check(); err == nil || !c.Held(member, tg.Host) {
		t.Fatal("a failure after contention starts a new run within the grace")
	}
	if l := logs.last(); l.kv["consecutiveFailures"] != 1 {
		t.Fatalf("the run counts only the real failure: %+v", l.kv)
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
		if !strings.HasPrefix(b, "SET NOCOUNT ON; SET DEADLOCK_PRIORITY LOW; SET LOCK_TIMEOUT 2000;") {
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

// #49: a contended primary is held for as long as it stays contended (it answered: no grace runs
// out), the pass decides nothing, and an answer clears it.
func TestContendedPrimaryHoldsTheGroupPastTheGrace(t *testing.T) {
	h, _ := graceHarness(t)
	g := h.group("g")
	protected := cond(g, CondProtected).DeepCopy()
	n := len(h.fake.all())
	h.fake.mu.Lock()
	h.fake.byHost[ipB].contended = true
	h.fake.mu.Unlock()
	for i := range 5 { // 100 s, past the 60 s grace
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
		h.now = h.now.Add(20 * time.Second)
	}
	if len(h.fake.all()) != n {
		t.Fatalf("statements sent while contended: %v", h.fake.all()[n:])
	}
	h.fake.mu.Lock()
	h.fake.byHost[ipB].contended = false
	h.fake.mu.Unlock()
	h.reconcile("g")
	if c := cond(h.group("g"), CondPrimaryUnobserved); c.Status != metav1.ConditionFalse {
		t.Fatalf("answers again: %+v", c)
	}
}

// #49: a member whose logins read lost a lock: logins are not judged that pass (no CREATE LOGIN
// from a missing row, LoginsReady unchanged); the next read decides.
func TestLoginsContendedAreNotJudged(t *testing.T) {
	h := newHarness(t, "")
	h.loginGroup(nil)
	h.reconcileN("g", 10)
	before := cond(h.group("g"), CondLogins).DeepCopy()
	if before == nil || before.Status != metav1.ConditionTrue {
		t.Fatalf("setup: LoginsReady %+v", before)
	}
	h.fake.mu.Lock()
	h.fake.byHost[ipC].loginsContended = true
	h.fake.mu.Unlock()
	n := len(h.fake.all())
	h.reconcileN("g", 3)
	if c := cond(h.group("g"), CondLogins); c.Status != before.Status || c.Reason != before.Reason || c.Message != before.Message {
		t.Fatalf("LoginsReady changed while the logins read was contended: %+v", c)
	}
	for _, s := range h.fake.all()[n:] {
		if strings.Contains(s, "LOGIN") {
			t.Fatalf("login statement sent while contended: %.80s", s)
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
