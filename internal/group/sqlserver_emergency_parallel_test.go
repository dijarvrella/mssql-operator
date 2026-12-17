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

import (
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dijarvrella/mssql-operator/internal/instanceset"
	"github.com/dijarvrella/mssql-operator/internal/sqltest"
)

// TestSQLServerEmergencyCardParallel is an observation (SQLOP-6, design 14 C26): the working
// emergency-card sequences for several groups on one survivor at once. Production's survivor leads
// 38-42 groups, and one group takes about a minute. Each variant builds n groups with the same
// layout (REQUIRED 1, A asynchronous), a writer per group, kills P for good, and runs the sequence
// on S for every group: all at once, or in waves.
//
//   - step5-*: S leads every group, P is its synchronous secondary: P to ASYNCHRONOUS_COMMIT, REQUIRED = 0
//   - step6-*: P leads every group: FORCE, P to ASYNCHRONOUS_COMMIT, REQUIRED = 0, then SET ROLE and
//     RESUME on A
//   - step5-written-then-async: one group; step 5 as the card was written (REQUIRED = 0 alone), 30 s
//     later P to ASYNCHRONOUS_COMMIT: are the stuck commits released?
func TestSQLServerEmergencyCardParallel(t *testing.T) {
	e := sqltest.Load(t)
	if !e.Enterprise() {
		t.Skip("REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT needs Enterprise")
	}
	ins := e.Need(t, 3)[:3]
	configureEndpoints(t, e.Instances)
	set := itestSet(e, ins)
	server := func(in *sqltest.Instance) string { return instanceset.PodName(set, in.Member) }
	P, S, A := ins[0], ins[1], ins[2]
	const bound = 5 * time.Minute
	pAsync := func(ag string) string {
		return externalCluster + fmt.Sprintf("ALTER AVAILABILITY GROUP %s MODIFY REPLICA ON %s WITH (AVAILABILITY_MODE = ASYNCHRONOUS_COMMIT);", quoteName(ag), quoteString(server(P)))
	}

	variants := []struct {
		name       string
		primaryIsS bool
		groups     int
		wave       int // groups per wave; 0 = all at once
		written    bool
	}{
		{"step5-parallel6", true, 6, 0, false},
		{"step5-waves3", true, 6, 3, false},
		{"step6-parallel6", false, 6, 0, false},
		{"step6-waves3", false, 6, 3, false},
		{"step5-written-then-async", true, 1, 0, true},
	}
	for vi, v := range variants {
		t.Run(v.name, func(t *testing.T) {
			for _, in := range ins {
				_ = in.Stop()
				if err := in.Start(); err != nil {
					t.Fatalf("start %s: %v", in.Member, err)
				}
			}
			for _, in := range ins {
				if err := in.WaitReady(3 * time.Minute); err != nil {
					t.Fatalf("%s not ready: %v", in.Member, err)
				}
			}
			order := []*sqltest.Instance{P, S, A}
			if v.primaryIsS {
				order = []*sqltest.Instance{S, P, A}
			}
			lead := order[0]
			type grp struct {
				k        *sqltest.Case
				ag, db   string
				w        *sqltest.Writer
				started  time.Time
				finished time.Time
				problems []string
			}
			gs := make([]*grp, v.groups)
			var target atomic.Pointer[sqltest.Instance]
			target.Store(lead)
			for i := range gs {
				db := fmt.Sprintf("OMS_ItestPar%d%d", vi+1, i+1)
				ag := DefaultAGName(db)
				k := e.NewCase(t, fmt.Sprintf("SQLOP-6 emergency card in parallel, %s, group %d", v.name, i+1), ag, db, true)
				setupGroup(k, order, 5, 1)
				k.Must(lead, "A made asynchronous", externalCluster+fmt.Sprintf(
					"ALTER AVAILABILITY GROUP %s MODIFY REPLICA ON %s WITH (AVAILABILITY_MODE = ASYNCHRONOUS_COMMIT);", quoteName(ag), quoteString(server(A))))
				g := &grp{k: k, ag: ag, db: db}
				g.w = sqltest.NewWriter(db, int64(vi*10+i+1)*10_000_000, func() (sqltest.Conn, bool) { return target.Load().Conn(), true })
				gs[i] = g
			}
			for _, g := range gs {
				g.w.Start()
			}
			time.Sleep(5 * time.Second)

			t0 := time.Now()
			if err := P.Kill(); err != nil {
				t.Fatalf("kill: %v", err)
			}
			t.Cleanup(func() {
				_ = P.Start()
				_ = P.WaitReady(3 * time.Minute)
			})
			target.Store(S)
			k0 := gs[0].k
			k0.WaitFor("S reports P DISCONNECTED in every group", 2*time.Minute, func() (bool, string) {
				for _, g := range gs {
					vw := e.Observe(S, g.ag, g.db)
					c := vw.Local().Connected
					if v.primaryIsS {
						c = vw.Row(P.Member).Connected
					}
					if c != "DISCONNECTED" {
						return false, g.db + " " + c
					}
				}
				return true, ""
			})
			detected := time.Since(t0)

			run := func(g *grp, what, sql string, in *sqltest.Instance) {
				st := time.Now()
				err := g.k.RunWithin(in, what, sql, bound)
				res := "ok"
				if err != nil {
					res = sqltest.Describe(err)
					g.problems = append(g.problems, what+": "+res)
				}
				g.k.Number(fmt.Sprintf("%s: %s", v.name, what), "%s after %s (started %s after the kill)", res, time.Since(st).Round(10*time.Millisecond), st.Sub(t0).Round(100*time.Millisecond))
			}
			sequence := func(g *grp) {
				g.started = time.Now()
				if v.written {
					run(g, "REQUIRED = 0 alone (the card as written)", SetRequiredSQL(g.ag, 0), S)
					time.Sleep(30 * time.Second)
					g.k.Note("%s: S 30 s after REQUIRED = 0 alone: %s", v.name, cardWaits(S, g.db))
					g.started = time.Now()
					run(g, "P to ASYNCHRONOUS_COMMIT afterwards", pAsync(g.ag), S)
					time.Sleep(10 * time.Second)
					g.k.Note("%s: S 10 s after P made asynchronous: %s", v.name, cardWaits(S, g.db))
					g.finished = time.Now()
					return
				}
				if !v.primaryIsS {
					run(g, "FORCE_FAILOVER_ALLOW_DATA_LOSS", ForceFailoverSQL(g.ag), S)
				}
				run(g, "P to ASYNCHRONOUS_COMMIT", pAsync(g.ag), S)
				run(g, "REQUIRED = 0", SetRequiredSQL(g.ag, 0), S)
				if !v.primaryIsS {
					run(g, "SET ROLE = SECONDARY on A", SetRoleSecondarySQL(g.ag), A)
					time.Sleep(3 * time.Second)
					run(g, "RESUME on A", ResumeSQL(g.db), A)
				}
				g.finished = time.Now()
			}
			wave := v.wave
			if wave == 0 {
				wave = len(gs)
			}
			tAct := time.Now()
			for from := 0; from < len(gs); from += wave {
				var wg sync.WaitGroup
				for _, g := range gs[from:min(from+wave, len(gs))] {
					wg.Add(1)
					go func() { defer wg.Done(); sequence(g) }()
				}
				wg.Wait()
			}
			allDone := time.Since(tAct)

			deadline := time.Now().Add(3 * time.Minute)
			var lines []string
			for i, g := range gs {
				var ack time.Time
				for ack.IsZero() && time.Now().Before(deadline) {
					for _, a := range g.w.Acks() {
						if a.At.After(g.started) && a.Host == S.Conn().Host {
							ack = a.At
							break
						}
					}
					if ack.IsZero() {
						time.Sleep(200 * time.Millisecond)
					}
				}
				r := e.Observe(S, g.ag, g.db).Row(A.Member)
				aState := fmt.Sprintf("%s/%s suspended=%v", r.Connected, r.SyncState, r.Suspended)
				g.w.Stop()
				missing, unacked, err := sqltest.Missing(S.Conn(), g.db, g.w.Acks())
				lost := "unreadable: " + errText(err)
				if err == nil {
					lost = fmt.Sprintf("%d of %d (unacknowledged rows present %d)", len(missing), len(g.w.Acks()), unacked)
				}
				first := "NONE"
				if !ack.IsZero() {
					o := g.w.OutageIn(t0.Add(-time.Second), ack)
					first = fmt.Sprintf("%s after its own first statement, %s after the kill (longest gap %s)", ack.Sub(g.started).Round(100*time.Millisecond), ack.Sub(t0).Round(100*time.Millisecond), o.MaxGap.Round(100*time.Millisecond))
				}
				g.k.Number(v.name+": first acknowledged write on S", "%s", first)
				g.k.Number(v.name+": acknowledged writes missing on S", "%s", lost)
				g.k.Number(v.name+": its sequence took", "%s (started %s after the first group's)", g.finished.Sub(g.started).Round(100*time.Millisecond), g.started.Sub(tAct).Round(100*time.Millisecond))
				g.k.Number(v.name+": A as S shows it", "%s", aState)
				if err == nil && len(missing) > 0 {
					g.k.Failf("%s group %d: %d acknowledged writes missing", v.name, i+1, len(missing))
				}
				lines = append(lines, fmt.Sprintf("group %d: first write %s; lost %s; problems [%s]", i+1, first, lost, strings.Join(g.problems, "; ")))
				g.k.Observed(v.name)
			}
			e.Report.Note(t, gs[0].k.ID, "%s: kill to DISCONNECTED in every group %s; all sequences done %s after the first started\n%s", v.name, detected.Round(100*time.Millisecond), allDone.Round(100*time.Millisecond), strings.Join(lines, "\n"))
		})
	}
}
