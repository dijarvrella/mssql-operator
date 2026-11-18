//go:build sqlserver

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

// FN (OBSERVATION, the fencing question of design 3.4): with three replicas and REQUIRED = 1, can
// an old primary that is cut off acknowledge a write the promoted copy does not have, and does
// waiting longer than the session timeout before promoting close that window? For each way of
// cutting the old primary off (endpoint stopped, network disconnected, container paused) and each
// promotion delay (0, 2 s, 15 s after the cut), a writer commits one row per transaction on the old
// primary throughout; the cut is undone 10 s after the promotion and the writer goes on for 15 s
// more. Every write the old primary acknowledged after the cut is listed with its time relative to
// the cut and to the promotion, and looked up on the new primary.

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/dijarvrella/mssql-operator/internal/sqltest"
)

func TestSQLServerIsolatedPrimaryFence(t *testing.T) {
	e := sqltest.Load(t)
	if !e.Enterprise() {
		t.Skip("three replicas need Enterprise")
	}
	ins := e.Need(t, 3)
	configureEndpoints(t, e.Instances)
	type cut struct {
		name        string
		apply, undo func(k *sqltest.Case, old *sqltest.Instance)
	}
	cuts := []cut{
		{"endpoint stopped",
			func(k *sqltest.Case, old *sqltest.Instance) {
				_ = k.Run(old, "cut: ALTER ENDPOINT STOPPED on the old primary", "ALTER ENDPOINT [sqlop_hadr] STATE = STOPPED;")
			},
			func(k *sqltest.Case, old *sqltest.Instance) {
				_ = k.Run(old, "undo: ALTER ENDPOINT STARTED on the old primary", "ALTER ENDPOINT [sqlop_hadr] STATE = STARTED;")
			}},
		{"network disconnected",
			func(_ *sqltest.Case, old *sqltest.Instance) { _ = old.Disconnect() },
			func(_ *sqltest.Case, old *sqltest.Instance) { _ = old.Connect() }},
		{"container paused",
			func(_ *sqltest.Case, old *sqltest.Instance) { _ = old.Pause() },
			func(_ *sqltest.Case, old *sqltest.Instance) { _ = old.Unpause() }},
	}
	n := 0
	for _, c := range cuts {
		for _, delay := range []time.Duration{0, 2 * time.Second, 15 * time.Second} {
			n++
			id := fmt.Sprintf("FN%d old primary cut off (%s), FORCE_FAILOVER %s after the cut, 3 replicas, REQUIRED 1", n, c.name, delay)
			t.Run(fmt.Sprintf("fn-%02d", n), func(t *testing.T) {
				fenceCase(t, e, ins, id, n, delay, c.apply, c.undo)
			})
		}
	}
}

func fenceCase(t *testing.T, e *sqltest.Env, ins []*sqltest.Instance, id string, n int, delay time.Duration,
	apply, undo func(k *sqltest.Case, old *sqltest.Instance)) {
	old, target, third := ins[0], ins[1], ins[2]
	database := fmt.Sprintf("OMS_ItestFN%02d", n)
	ag := DefaultAGName(database)
	k := e.NewCase(t, id, ag, database, true)
	for _, in := range ins {
		in.Heal(t)
	}
	t.Cleanup(func() {
		for _, in := range ins {
			in.Heal(t)
		}
	})
	setupGroup(k, ins, 0, 1)
	var timeouts string
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	_ = sqltest.QueryRow(ctx, old.Conn(), "master", fmt.Sprintf(
		"SELECT STRING_AGG(CONCAT(replica_server_name, N'=', session_timeout), N', ') FROM sys.availability_replicas ar JOIN sys.availability_groups ag ON ag.group_id = ar.group_id WHERE ag.name = N'%s'", ag), &timeouts)
	cancel()
	k.Number("session_timeout (s) per replica", "%s", timeouts)

	w := sqltest.NewWriter(database, 0, func() (sqltest.Conn, bool) { return old.Conn(), true })
	w.Timeout = 2 * time.Second
	w.Start()
	defer w.Stop()
	time.Sleep(3 * time.Second)
	k.Step("before the cut", ins...)

	cutAt := time.Now()
	apply(k, old)
	time.Sleep(time.Until(cutAt.Add(delay)))
	k.Step(fmt.Sprintf("%s after the cut, before the promotion", delay), target, third)
	promoteAt := time.Now()
	errF := k.Run(target, "FORCE_FAILOVER_ALLOW_DATA_LOSS on the target", ForceFailoverSQL(ag))
	k.Number("FORCE_FAILOVER", "%s", sqltest.Describe(errF))
	// The remaining secondary follows the new primary (ladder), so the new primary can be read.
	_ = k.Run(third, "SET (ROLE = SECONDARY) on the third replica", SetRoleSecondarySQL(ag))
	time.Sleep(5 * time.Second)
	_ = k.Run(third, "RESUME on the third replica", UnguardedResumeSQL(database))
	time.Sleep(time.Until(promoteAt.Add(10 * time.Second)))
	k.Step("10 s after the promotion, old primary still cut off", ins...)
	undoAt := time.Now()
	undo(k, old)
	time.Sleep(15 * time.Second)
	k.Step("15 s after the cut was undone (old primary not yet demoted)", ins...)
	w.Stop()

	var after []sqltest.Ack
	var lastBefore, lastAck time.Time
	for _, a := range w.Acks() {
		if a.At.After(cutAt) {
			after = append(after, a)
			lastAck = a.At
		} else {
			lastBefore = a.At
		}
	}
	errs := map[string]int{}
	for _, f := range w.Failures() {
		if f.At.After(cutAt) {
			errs[f.Err]++
		}
	}
	rel := func(at time.Time) string {
		return fmt.Sprintf("cut%+.2fs/promotion%+.2fs", at.Sub(cutAt).Seconds(), at.Sub(promoteAt).Seconds())
	}
	k.Number("last write acknowledged before the cut", "%s", rel(lastBefore))
	k.Number("writes acknowledged by the OLD primary after the cut", "%d", len(after))
	if len(after) > 0 {
		k.Number("last write acknowledged by the old primary after the cut", "%s", rel(lastAck))
		phases := map[string]int{}
		for _, a := range after {
			switch {
			case a.At.Before(promoteAt):
				phases["after the cut, before the promotion"]++
			case a.At.Before(undoAt):
				phases["after the promotion, while cut off"]++
			default:
				phases["after the cut was undone"]++
			}
		}
		k.Number("old primary's acknowledged writes by phase", "%v", phases)
		parts := []string{}
		for i, a := range after {
			if i >= 12 {
				parts = append(parts, "...")
				break
			}
			parts = append(parts, fmt.Sprintf("id %d at %s", a.ID, rel(a.At)))
		}
		k.Note("acknowledged by the old primary after the cut: %s", strings.Join(parts, "; "))
	}
	k.Number("writer errors after the cut", "%v", errs)
	lost := -1
	if len(after) > 0 {
		missing, _, err := sqltest.Missing(target.Conn(), database, after)
		k.Number("of those, MISSING on the new primary (acknowledged and lost)", "%d of %d (%s) %v", len(missing), len(after), sqltest.Describe(err), missing[:min(len(missing), 12)])
		if err == nil {
			lost = len(missing)
		}
	}
	before := []sqltest.Ack{}
	for _, a := range w.Acks() {
		if !a.At.After(cutAt) {
			before = append(before, a)
		}
	}
	missingBefore, _, errB := sqltest.Missing(target.Conn(), database, before)
	k.Number("writes acknowledged before the cut missing on the new primary", "%d of %d (%s)", len(missingBefore), len(before), sqltest.Describe(errB))
	// Leave the group healthy: the stale old primary (if still PRIMARY) is taken OFFLINE and
	// demoted after a wait, then resynchronized.
	if roleOf(e, old, ag) == rolePRIMARY {
		_ = k.Run(old, "recovery: OFFLINE on the stale old primary", OfflineSQL(ag))
		time.Sleep(16 * time.Second)
	}
	_ = k.Run(old, "recovery: SET (ROLE = SECONDARY)", SetRoleSecondarySQL(ag))
	time.Sleep(5 * time.Second)
	_ = k.Run(old, "recovery: RESUME", UnguardedResumeSQL(database))
	k.Step("end", ins...)
	k.Observed(fmt.Sprintf("old primary acknowledged %d writes after the cut; lost on the new primary: %d", len(after), lost))
}
