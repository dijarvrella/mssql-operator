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

// PR (repetitions of PP2 and PP4b on fresh groups, cut -> fence -> promotion delays varied) and
// FD (fence durability: the fence on c, then c's SQL Server restarted before any promotion).
// Same setting as PP: three replicas a (primary), b, c, REQUIRED 1, a <-> b cut, a writer
// committing one row per transaction on a.

import (
	"fmt"
	"testing"
	"time"

	"github.com/dijarvrella/mssql-operator/internal/sqltest"
)

func fenceSQL(fence, ag, database string) (string, string) {
	if fence == "suspend" {
		return "fence: ALTER DATABASE SET HADR SUSPEND on c", fmt.Sprintf("ALTER DATABASE %s SET HADR SUSPEND;", quoteName(database))
	}
	return "fence: OFFLINE on c (a secondary)", OfflineSQL(ag)
}

func TestSQLServerPartitionFenceRepeat(t *testing.T) {
	e := sqltest.Load(t)
	if !e.Enterprise() {
		t.Skip("three replicas need Enterprise")
	}
	ins := e.Need(t, 3)
	configureEndpoints(t, e.Instances)
	delays := [][2]time.Duration{
		{500 * time.Millisecond, 500 * time.Millisecond},
		{2 * time.Second, 2 * time.Second},
		{5 * time.Second, 5 * time.Second},
		{12 * time.Second, time.Second},
		{20 * time.Second, 10 * time.Second},
	}
	n := 0
	for _, fence := range []string{"suspend", "offline"} {
		for _, d := range delays {
			n++
			id := fmt.Sprintf("PR%d fence %s on c, cut->fence %s, fence->promotion %s", n, fence, d[0], d[1])
			t.Run(fmt.Sprintf("pr-%02d", n), func(t *testing.T) { partitionRepeat(t, e, ins, id, n, fence, d[0], d[1]) })
		}
	}
}

func partitionRepeat(t *testing.T, e *sqltest.Env, ins []*sqltest.Instance, id string, n int, fence string, cutToFence, fenceToPromote time.Duration) {
	a, b, c := ins[0], ins[1], ins[2]
	database := fmt.Sprintf("OMS_ItestPR%02d", n)
	ag := DefaultAGName(database)
	k := e.NewCase(t, id, ag, database, true)
	for _, in := range ins {
		in.Heal(t)
	}
	setupGroup(k, ins, 0, 1)
	w := sqltest.NewWriter(database, 0, func() (sqltest.Conn, bool) { return a.Conn(), true })
	w.Timeout = 2 * time.Second
	w.Start()
	defer w.Stop()
	time.Sleep(3 * time.Second)
	cutAt := time.Now()
	restore, err := sqltest.Block(a, b)
	if err != nil {
		k.Stop("cannot cut a <-> b: " + err.Error())
	}
	t.Cleanup(restore)
	time.Sleep(cutToFence)
	what, stmt := fenceSQL(fence, ag, database)
	_ = k.Run(c, what, stmt)
	fenceDone := time.Now()
	time.Sleep(fenceToPromote)
	lb := e.Observe(b, ag, database).Local().LastHardened
	lc := e.Observe(c, ag, database).Local().LastHardened
	target, other := b, c
	if lb != "NULL" && lc != "NULL" && lb != "" && lc != "" && CompareLSN(lc, lb) > 0 {
		target, other = c, b
	}
	k.Number("more advanced copy at the promotion", "%s (b=%s c=%s)", target.Member, lb, lc)
	promoteAt := time.Now()
	_ = k.Run(target, "FORCE_FAILOVER_ALLOW_DATA_LOSS on "+target.Member, ForceFailoverSQL(ag))
	_ = k.Run(other, "SET (ROLE = SECONDARY) on the other secondary", SetRoleSecondarySQL(ag))
	time.Sleep(5 * time.Second)
	_ = k.Run(other, "RESUME on the other secondary", UnguardedResumeSQL(database))
	time.Sleep(10 * time.Second)
	cutHeld := e.Observe(a, ag, database).Row("b").Connected != connCONNECTED
	restore()
	w.Stop()
	if !cutHeld {
		k.Stop("the a <-> b cut was not in effect at the end (a sees b CONNECTED)")
	}
	afterFence, afterPromo := 0, 0
	var lastFence time.Duration
	var after []sqltest.Ack
	for _, x := range w.Acks() {
		if x.At.After(cutAt) {
			after = append(after, x)
		}
		if x.At.After(fenceDone) {
			afterFence++
			lastFence = x.At.Sub(fenceDone)
		}
		if x.At.After(promoteAt) {
			afterPromo++
		}
	}
	k.Number("acknowledgements on a after the fence statement returned", "%d (latest at +%d ms)", afterFence, lastFence.Milliseconds())
	k.Number("acknowledgements on a after the promotion", "%d", afterPromo)
	if roleOf(e, a, ag) == rolePRIMARY {
		_ = k.Run(a, "recovery: OFFLINE on a", OfflineSQL(ag))
		time.Sleep(16 * time.Second)
		_ = k.Run(a, "recovery: SET (ROLE = SECONDARY) on a", SetRoleSecondarySQL(ag))
		time.Sleep(5 * time.Second)
		_ = k.Run(a, "recovery: RESUME on a", UnguardedResumeSQL(database))
	}
	resumeAll(k, target, []*sqltest.Instance{a, other})
	var missing []int64
	var errM error
	sqltest.Poll(60*time.Second, func() (bool, string) {
		missing, _, errM = sqltest.Missing(target.Conn(), database, after)
		return errM == nil, sqltest.Describe(errM)
	})
	lost := "not measured: " + sqltest.Describe(errM)
	if errM == nil {
		lost = fmt.Sprintf("%d of %d", len(missing), len(after))
	}
	k.Number("acknowledged rows after the cut missing on the promoted copy", "%s", lost)
	k.Step("end", ins...)
	k.Observed(fmt.Sprintf("fence %s: after fence %d acks (latest +%d ms), after promotion %d, promoted %s, lost %s", fence, afterFence, lastFence.Milliseconds(), afterPromo, target.Member, lost))
}

// TestSQLServerFenceDurability: does the fence on c survive a restart of c's SQL Server?
func TestSQLServerFenceDurability(t *testing.T) {
	e := sqltest.Load(t)
	if !e.Enterprise() {
		t.Skip("three replicas need Enterprise")
	}
	ins := e.Need(t, 3)
	configureEndpoints(t, e.Instances)
	for n, fence := range []string{"suspend", "offline"} {
		t.Run("fd-"+fence, func(t *testing.T) {
			a, b, c := ins[0], ins[1], ins[2]
			database := fmt.Sprintf("OMS_ItestFD%d", n)
			ag := DefaultAGName(database)
			k := e.NewCase(t, fmt.Sprintf("FD%d fence %s on c, then c restarted before any promotion (a <-> b cut)", n+1, fence), ag, database, true)
			for _, in := range ins {
				in.Heal(t)
			}
			t.Cleanup(func() { c.Heal(t) })
			setupGroup(k, ins, 0, 1)
			w := sqltest.NewWriter(database, 0, func() (sqltest.Conn, bool) { return a.Conn(), true })
			w.Timeout = 2 * time.Second
			w.Start()
			defer w.Stop()
			time.Sleep(3 * time.Second)
			restore, err := sqltest.Block(a, b)
			if err != nil {
				k.Stop("cannot cut a <-> b: " + err.Error())
			}
			t.Cleanup(restore)
			time.Sleep(12 * time.Second)
			if e.Observe(a, ag, database).Row("b").Connected == connCONNECTED {
				k.Stop("the a <-> b cut did not take effect")
			}
			what, stmt := fenceSQL(fence, ag, database)
			_ = k.Run(c, what, stmt)
			time.Sleep(5 * time.Second)
			k.Step("5 s after the fence", ins...)
			restartAt := time.Now()
			if err := c.Stop(); err != nil {
				k.Note("stop c: %v", err)
			}
			if err := c.Start(); err != nil {
				k.Note("start c: %v", err)
			}
			_ = c.WaitReady(3 * time.Minute)
			readyAt := time.Now()
			k.Number("c ready after the restart", "%s", readyAt.Sub(restartAt).Round(time.Second))
			for _, at := range []time.Duration{10 * time.Second, 30 * time.Second, 60 * time.Second} {
				time.Sleep(time.Until(readyAt.Add(at)))
				own := e.Observe(c, ag, database)
				ar := e.Observe(a, ag, database).Row("c")
				acks := 0
				for _, x := range w.Acks() {
					if x.At.After(restartAt) {
						acks++
					}
				}
				k.Number(fmt.Sprintf("+%s after c is ready", at), "c own: role %s %s/%s suspended=%v %s; a sees c: %s/%s suspended=%v %s; acks on a since the restart: %d",
					own.LocalRole, own.Local().Connected, own.Local().SyncState, own.Local().Suspended, own.Local().SuspendReason,
					ar.Connected, ar.SyncState, ar.Suspended, ar.SuspendReason, acks)
				k.Step(fmt.Sprintf("+%s after c is ready", at), ins...)
			}
			acks := 0
			for _, x := range w.Acks() {
				if x.At.After(restartAt) {
					acks++
				}
			}
			restore()
			k.Observed(fmt.Sprintf("fence %s, c restarted: a acknowledged %d writes after the restart (fence %s)", fence, acks, map[bool]string{true: "did NOT survive", false: "held"}[acks > 0]))
		})
	}
}
