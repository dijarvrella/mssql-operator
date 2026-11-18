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

// Repetition observations behind two recommendations of 14.3 (review of PR #17):
//
// RR: the post-promotion step "SET (ROLE = SECONDARY), wait W, RESUME" for every replica the new
// primary shows not synchronized, on a FRESH group per repetition, five repetitions per W in
// {0, 1, 2, 3, 5, 10} s, after a move made with the operator's own statements in move.go's order
// (OFFLINE, FORCE_FAILOVER, SET ROLE on the old primary, the guarded ResumeSQL on the old primary
// and the third replica). It also counts how often the operator's own statements left the old
// primary or the third replica unsynchronized.
//
// SW: a returned isolated old primary (still PRIMARY): OFFLINE, then SET (ROLE = SECONDARY) after a
// fixed wait of 2, 4, 8, 12 or 16 s, and after waiting until the new primary shows it CONNECTED.

import (
	"fmt"
	"os"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/dijarvrella/mssql-operator/internal/sqltest"
)

func primaryRowOK(e *sqltest.Env, prim *sqltest.Instance, ag, database, member string) bool {
	r := e.Observe(prim, ag, database).Row(member)
	return r.Connected == connCONNECTED && r.SyncState == stateSYNCED && !r.Suspended
}

func TestSQLServerRemedyRate(t *testing.T) {
	e := sqltest.Load(t)
	if !e.Enterprise() {
		t.Skip("three replicas need Enterprise")
	}
	ins := e.Need(t, 3)
	configureEndpoints(t, e.Instances)
	const reps = 5
	for _, wait := range []time.Duration{0, time.Second, 2 * time.Second, 3 * time.Second, 5 * time.Second, 10 * time.Second} {
		t.Run(fmt.Sprintf("wait-%ds", int(wait/time.Second)), func(t *testing.T) {
			id := fmt.Sprintf("RR wait %s: SET ROLE, wait, RESUME after a move in move.go's order, %d fresh groups", wait, reps)
			k := e.NewCase(t, id, "", "", true)
			success, attempted := 0, 0
			oldStuck, thirdStuck := 0, 0
			var times []time.Duration
			for rep := range reps {
				database := fmt.Sprintf("OMS_ItestRR%d_%d", int(wait/time.Second), rep)
				ag := DefaultAGName(database)
				g := e.NewCase(t, fmt.Sprintf("%s, repetition %d (setup)", id, rep+1), ag, database, true)
				setupGroup(g, ins, 0, 1)
				g.Observed("group ready")
				k.AG, k.Database = ag, database
				a, b, c := ins[0], ins[1], ins[2]
				_ = k.Run(a, "OFFLINE (old primary)", OfflineSQL(ag))
				sqltest.Poll(10*time.Second, func() (bool, string) { r := roleOf(e, a, ag); return r != rolePRIMARY, r })
				_ = k.Run(b, "FORCE_FAILOVER_ALLOW_DATA_LOSS", ForceFailoverSQL(ag))
				_ = k.Run(a, "operator: SET (ROLE = SECONDARY) on the old primary", SetRoleSecondarySQL(ag))
				_ = k.Run(a, "operator: guarded RESUME on the old primary", ResumeSQL(database))
				_ = k.Run(c, "operator: guarded RESUME on the third replica", ResumeSQL(database))
				time.Sleep(10 * time.Second)
				stuck := []*sqltest.Instance{}
				for _, in := range []*sqltest.Instance{a, c} {
					if !primaryRowOK(e, b, ag, database, in.Member) {
						stuck = append(stuck, in)
						if in == a {
							oldStuck++
						} else {
							thirdStuck++
						}
					}
				}
				k.Note("repetition %d: after the operator's statements and 10 s, not synchronized on b: %v", rep+1, members(stuck))
				if len(stuck) == 0 {
					continue
				}
				attempted++
				start := time.Now()
				for _, in := range stuck {
					_ = k.Run(in, "remedy: SET (ROLE = SECONDARY)", SetRoleSecondarySQL(ag))
				}
				time.Sleep(wait)
				for _, in := range stuck {
					_ = k.Run(in, "remedy: RESUME (unguarded)", UnguardedResumeSQL(database))
				}
				d, ok, _ := sqltest.Poll(20*time.Second, func() (bool, string) {
					for _, in := range stuck {
						if !primaryRowOK(e, b, ag, database, in.Member) {
							return false, ""
						}
					}
					return true, ""
				})
				if ok {
					success++
					times = append(times, time.Since(start))
				}
				k.Note("repetition %d: remedy on %v: synchronized %v after %s", rep+1, members(stuck), ok, d.Round(time.Millisecond))
				cleanupGroup(e.Instances, ag, database)
			}
			sort.Slice(times, func(i, j int) bool { return times[i] < times[j] })
			ts := []string{}
			for _, d := range times {
				ts = append(ts, d.Round(100*time.Millisecond).String())
			}
			k.Number("operator's own statements left the old primary unsynchronized", "%d of %d moves", oldStuck, reps)
			k.Number("operator's own statements left the third replica unsynchronized", "%d of %d moves", thirdStuck, reps)
			k.Number("remedy success", "%d of %d attempts (wait %s)", success, attempted, wait)
			k.Number("remedy time to SYNCHRONIZED (sorted)", "%s", strings.Join(ts, ", "))
			k.Observed(fmt.Sprintf("wait %s: remedy %d/%d; operator left old primary stuck %d/%d, third %d/%d", wait, success, attempted, oldStuck, reps, thirdStuck, reps))
		})
	}
}

func members(ins []*sqltest.Instance) []string {
	out := []string{}
	for _, in := range ins {
		out = append(out, in.Member)
	}
	return out
}

func TestSQLServerStalePrimaryWait(t *testing.T) {
	e := sqltest.Load(t)
	if !e.Enterprise() {
		t.Skip("three replicas need Enterprise")
	}
	ins := e.Need(t, 3)
	configureEndpoints(t, e.Instances)
	waits := []time.Duration{2 * time.Second, 4 * time.Second, 8 * time.Second, 12 * time.Second, 16 * time.Second, -1}
	for n, wait := range waits {
		name := fmt.Sprintf("wait-%ds", int(wait/time.Second))
		if wait < 0 {
			name = "until-connected"
		}
		t.Run(name, func(t *testing.T) {
			database := fmt.Sprintf("OMS_ItestSW%d", n)
			ag := DefaultAGName(database)
			id := fmt.Sprintf("SW returned isolated old primary: OFFLINE, then SET ROLE after %s", name)
			k := e.NewCase(t, id, ag, database, true)
			a, b, c := ins[0], ins[1], ins[2]
			for _, in := range ins {
				in.Heal(t)
			}
			t.Cleanup(func() { a.Heal(t) })
			setupGroup(k, ins, 0, 1)
			if err := a.Disconnect(); err != nil {
				k.Stop("disconnect: " + err.Error())
			}
			time.Sleep(12 * time.Second)
			_ = k.Run(b, "FORCE_FAILOVER_ALLOW_DATA_LOSS", ForceFailoverSQL(ag))
			_ = k.Run(c, "SET (ROLE = SECONDARY) on c", SetRoleSecondarySQL(ag))
			time.Sleep(5 * time.Second)
			_ = k.Run(c, "RESUME on c", UnguardedResumeSQL(database))
			if err := a.Connect(); err != nil {
				k.Stop("reconnect: " + err.Error())
			}
			time.Sleep(5 * time.Second)
			k.Number("returned old primary's role 5 s after reconnecting", "%s", roleOf(e, a, ag))
			_ = k.Run(a, "OFFLINE on the returned old primary", OfflineSQL(ag))
			offAt := time.Now()
			if wait >= 0 {
				time.Sleep(wait)
			} else {
				d, ok, st := sqltest.Poll(60*time.Second, func() (bool, string) {
					r := e.Observe(b, ag, database).Row("a")
					return r.Connected == connCONNECTED, r.Connected
				})
				k.Number("new primary shows the old primary CONNECTED", "%v after %s (%s)", ok, d.Round(time.Millisecond), st)
			}
			r := e.Observe(b, ag, database).Row("a")
			k.Number("new primary's row for a at SET ROLE", "%s/%s", r.Connected, r.SyncState)
			err := k.Run(a, "SET (ROLE = SECONDARY)", SetRoleSecondarySQL(ag))
			k.Number("SET ROLE after OFFLINE", "%s (%s after OFFLINE)", sqltest.Describe(err), time.Since(offAt).Round(time.Millisecond))
			if err == nil {
				time.Sleep(5 * time.Second)
				_ = k.Run(a, "RESUME", UnguardedResumeSQL(database))
			}
			_, ok, st := sqltest.Poll(30*time.Second, func() (bool, string) {
				return primaryRowOK(e, b, ag, database, "a"), ""
			})
			k.Number("old primary SYNCHRONIZED on b", "%v %s", ok, st)
			k.Step("end", ins...)
			k.Observed(fmt.Sprintf("%s: SET ROLE %s; synchronized %v", name, sqltest.Describe(err), ok))
		})
	}
}

// LR (OBSERVATION): the copy-preserving rejoin of 14.4 on a larger database (500 MB of data: a
// 1 GB attempt filled the runner's disk in run 44244193150), to see whether its time follows the log
// rather than the database size. Also times automatic seeding of the same database for comparison.
func TestSQLServerLargeRejoin(t *testing.T) {
	e := sqltest.Load(t)
	if !e.Enterprise() {
		t.Skip("three replicas need Enterprise")
	}
	shared := os.Getenv("SQLOP_ITEST_SHARED_PATH")
	if shared == "" {
		t.Skip("no shared volume")
	}
	ins := e.Need(t, 3)
	configureEndpoints(t, e.Instances)
	const database = "OMS_ItestLR"
	ag := DefaultAGName(database)
	k := e.NewCase(t, "LR copy-preserving rejoin of a 500 MB database after a planned move", ag, database, true)
	start := time.Now()
	setupGroup(k, ins, 500, 1)
	k.Number("create 500 MB + bootstrap + two automatic-seeding joins", "%s", time.Since(start).Round(time.Second))
	var sizeMB int
	_ = sqltest.QueryRow(t.Context(), ins[0].Conn(), database, "SELECT CAST(SUM(size) * 8 / 1024 AS int) FROM sys.database_files WHERE type = 0", &sizeMB)
	k.Number("data file size (MB)", "%d", sizeMB)
	a, b, c := ins[0], ins[1], ins[2]
	w := sqltest.NewWriter(database, 0, func() (sqltest.Conn, bool) { return b.Conn(), true })
	_ = k.Run(a, "OFFLINE", OfflineSQL(ag))
	sqltest.Poll(10*time.Second, func() (bool, string) { r := roleOf(e, a, ag); return r != rolePRIMARY, r })
	_ = k.Run(b, "FORCE_FAILOVER_ALLOW_DATA_LOSS", ForceFailoverSQL(ag))
	_ = k.Run(a, "SET (ROLE = SECONDARY) on the old primary", SetRoleSecondarySQL(ag))
	time.Sleep(5 * time.Second)
	_ = k.Run(a, "RESUME on the old primary", UnguardedResumeSQL(database))
	w.Start()
	defer w.Stop()
	time.Sleep(10 * time.Second)
	k.Step("after the move; the third replica is expected to be stuck", ins...)
	rejoinAt := time.Now()
	file := fmt.Sprintf("%s/%s_lr_%d.trn", shared, database, time.Now().UnixNano())
	_ = k.Run(b, "REMOVE REPLICA (c)", externalCluster+fmt.Sprintf("ALTER AVAILABILITY GROUP %s REMOVE REPLICA ON %s;", quoteName(ag), quoteString(c.Container)))
	_ = k.Run(c, "DROP AVAILABILITY GROUP on c (keeps the copy)", fmt.Sprintf("IF EXISTS (SELECT 1 FROM sys.availability_groups WHERE name = N'%[1]s') DROP AVAILABILITY GROUP [%[1]s];", ag))
	_ = k.Run(b, "BACKUP LOG (COPY_ONLY tail) to the shared volume", fmt.Sprintf("BACKUP LOG [%s] TO DISK = N'%s' WITH COPY_ONLY, INIT, FORMAT;", database, file))
	errR := k.Run(c, "RESTORE LOG WITH NORECOVERY on c", fmt.Sprintf("RESTORE LOG [%s] FROM DISK = N'%s' WITH NORECOVERY;", database, file))
	def := replicaDefs(e, []*sqltest.Instance{c})[0]
	_ = k.Run(b, "ADD REPLICA (c, manual seeding)", externalCluster+fmt.Sprintf(
		"ALTER AVAILABILITY GROUP %s ADD REPLICA ON %s WITH (ENDPOINT_URL = %s, AVAILABILITY_MODE = SYNCHRONOUS_COMMIT, FAILOVER_MODE = EXTERNAL, SEEDING_MODE = MANUAL, SECONDARY_ROLE (ALLOW_CONNECTIONS = NO));",
		quoteName(ag), quoteString(def.ServerName), quoteString(def.EndpointURL)))
	_ = k.Run(c, "JOIN (c)", JoinSQL(ag))
	if roleOf(e, c, ag) == roleRESOLVING {
		_ = k.Run(c, "SET (ROLE = SECONDARY) after JOIN", SetRoleSecondarySQL(ag))
	}
	_ = k.Run(c, "SET HADR AVAILABILITY GROUP on c", JoinRestoredDatabaseSQL(ag, database))
	d, ok, st := sqltest.Poll(5*time.Minute, func() (bool, string) { return primaryRowOK(e, b, ag, database, "c"), "" })
	k.Number("copy-preserving rejoin of the 500 MB database", "restore %s; SYNCHRONIZED %v after %s (%s)", sqltest.Describe(errR), ok, time.Since(rejoinAt).Round(time.Second), st)
	_ = d
	k.Step("end", ins...)
	k.Observed(fmt.Sprintf("500 MB (%d MB data): copy-preserving rejoin SYNCHRONIZED %v after %s", sizeMB, ok, time.Since(rejoinAt).Round(time.Second)))
}
