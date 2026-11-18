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

// RL (OBSERVATION): the remedy of RR (SET ROLE, wait W, RESUME) on a database that is not trivial,
// with work in flight at OFFLINE: 1 GB of data, a writer committing 200-row transactions on the
// primary during the move. W in {1, 2, 5} s; one group per W (fresh), three moves per group
// (rotating the primary); the old primary's database state is recorded when the RESUME is sent.

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dijarvrella/mssql-operator/internal/sqltest"
)

func TestSQLServerRemedyRateLoaded(t *testing.T) {
	e := sqltest.Load(t)
	if !e.Enterprise() {
		t.Skip("three replicas need Enterprise")
	}
	ins := e.Need(t, 3)
	configureEndpoints(t, e.Instances)
	for _, wait := range []time.Duration{time.Second, 2 * time.Second, 5 * time.Second} {
		t.Run(fmt.Sprintf("wait-%ds", int(wait/time.Second)), func(t *testing.T) {
			database := fmt.Sprintf("OMS_ItestRL%d", int(wait/time.Second))
			ag := DefaultAGName(database)
			k := e.NewCase(t, fmt.Sprintf("RL wait %s, 1 GB, writer in flight at OFFLINE, 3 moves", wait), ag, database, true)
			start := time.Now()
			setupGroup(k, ins, 1000, 1)
			k.Number("1 GB group ready", "%s", time.Since(start).Round(time.Second))
			var primary atomic.Pointer[sqltest.Instance]
			primary.Store(ins[0])
			stop := make(chan struct{})
			done := make(chan struct{})
			go func() { // 200-row transactions, as fast as they go, on whichever member is primary
				defer close(done)
				for i := 0; ; i++ {
					select {
					case <-stop:
						return
					default:
					}
					ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
					_ = sqltest.Exec(ctx, primary.Load().Conn(), database, fmt.Sprintf(
						"INSERT dbo.filler (pad) SELECT TOP (200) 'y' FROM sys.all_columns; -- %d", i))
					cancel()
				}
			}()
			defer func() { close(stop); <-done }()
			ok, total := 0, 0
			times, states := []string{}, []string{}
			from := 0
			for move := range 3 {
				a, b := ins[from], ins[(from+1)%3]
				c := ins[(from+2)%3]
				time.Sleep(3 * time.Second)
				_ = k.Run(a, "OFFLINE", OfflineSQL(ag))
				sqltest.Poll(10*time.Second, func() (bool, string) { r := roleOf(e, a, ag); return r != rolePRIMARY, r })
				_ = k.Run(b, "FORCE_FAILOVER_ALLOW_DATA_LOSS", ForceFailoverSQL(ag))
				primary.Store(b)
				setAt := time.Now()
				for _, in := range []*sqltest.Instance{a, c} {
					_ = k.Run(in, "SET (ROLE = SECONDARY)", SetRoleSecondarySQL(ag))
				}
				time.Sleep(wait)
				st := e.Observe(a, ag, database)
				states = append(states, fmt.Sprintf("move %d: old primary database %s", move+1, st.DBState))
				for _, in := range []*sqltest.Instance{a, c} {
					_ = k.Run(in, "RESUME (unguarded)", UnguardedResumeSQL(database))
				}
				total++
				d, synced2, last := sqltest.Poll(30*time.Second, func() (bool, string) {
					return primaryRowOK(e, b, ag, database, a.Member) && primaryRowOK(e, b, ag, database, c.Member), ""
				})
				if synced2 {
					ok++
					times = append(times, time.Since(setAt).Round(100*time.Millisecond).String())
				} else {
					v := e.Observe(b, ag, database)
					k.Note("move %d not synchronized after %s: a %+v, c %+v (%s)", move+1, d.Round(time.Second), v.Row(a.Member), v.Row(c.Member), last)
					resumeAll(k, b, []*sqltest.Instance{a, c})
				}
				k.Step(fmt.Sprintf("after move %d", move+1), ins...)
				from = (from + 1) % 3
			}
			k.Number("remedy success", "%d of %d moves (wait %s)", ok, total, wait)
			k.Number("time from SET ROLE to every replica SYNCHRONIZED", "%s", strings.Join(times, ", "))
			k.Number("old primary's database state when the RESUME was sent", "%s", strings.Join(states, "; "))
			k.Observed(fmt.Sprintf("wait %s on 1 GB with writes in flight: %d of %d", wait, ok, total))
			cleanupGroup(e.Instances, ag, database)
		})
	}
}
