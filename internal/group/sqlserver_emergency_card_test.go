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
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dijarvrella/mssql-operator/internal/instanceset"
	"github.com/dijarvrella/mssql-operator/internal/sqltest"
)

// TestSQLServerEmergencyCard is an observation (SQLOP-6, design 14 C25) of the manual emergency
// card for production's layout: three replicas, REQUIRED 1, one copy asynchronous, and a member
// lost for good. No operator runs. Each variant builds a fresh group, starts a writer, kills one
// member (it is not started again until the variant ends), and runs one sequence of statements on
// the survivor S by hand. Recorded per variant: each statement's result and time, the outage from
// the kill to the first acknowledged write on S, acknowledged writes missing on S, S's error log,
// and whether the asynchronous copy A follows S (and what it needed).
//
//   - card-6: P (primary) lost; on S: FORCE_FAILOVER_ALLOW_DATA_LOSS, then REQUIRED = 0 (the card's step 6)
//   - force-remove: FORCE, then REMOVE REPLICA of P (design 14 C12's way for two replicas)
//   - force-remove-required0: FORCE, REMOVE REPLICA of P, then REQUIRED = 0
//   - required0-then-force: REQUIRED = 0 while S is still SECONDARY, then FORCE
//   - card-5: S is already PRIMARY and its synchronous secondary P is lost; on S: REQUIRED = 0 (step 5)
//   - card-5-remove: as card-5, but REMOVE REPLICA of P instead
//   - card-5-remove-required0, card-5-async-required0: step 5 with P removed, or made
//     asynchronous, before REQUIRED = 0
//   - force-async-required0: FORCE, P made asynchronous (kept in the group), REQUIRED = 0
func TestSQLServerEmergencyCard(t *testing.T) {
	e := sqltest.Load(t)
	if !e.Enterprise() {
		t.Skip("REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT needs Enterprise")
	}
	ins := e.Need(t, 3)[:3]
	configureEndpoints(t, e.Instances)
	set := itestSet(e, ins)
	server := func(in *sqltest.Instance) string { return instanceset.PodName(set, in.Member) }
	P, S, A := ins[0], ins[1], ins[2]
	// statementBound: long enough to see how long a statement on S really takes (run 50168319435
	// stopped REQUIRED = 0 and REMOVE REPLICA at 60 s).
	const statementBound = 5 * time.Minute
	okText := func(err error) string {
		if err == nil {
			return "ok"
		}
		return sqltest.Describe(err)
	}

	type step struct {
		what string
		sql  func(ag, database string) string
	}
	force := step{"FORCE_FAILOVER_ALLOW_DATA_LOSS on S", func(ag, _ string) string { return ForceFailoverSQL(ag) }}
	req0 := step{"REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT = 0 on S", func(ag, _ string) string { return SetRequiredSQL(ag, 0) }}
	remove := step{"REMOVE REPLICA of the lost P on S", func(ag, _ string) string { return RemoveReplicaSQL(ag, server(P)) }}
	pAsync := step{"MODIFY REPLICA of the lost P to ASYNCHRONOUS_COMMIT on S", func(ag, _ string) string {
		return externalCluster + fmt.Sprintf("ALTER AVAILABILITY GROUP %s MODIFY REPLICA ON %s WITH (AVAILABILITY_MODE = ASYNCHRONOUS_COMMIT);", quoteName(ag), quoteString(server(P)))
	}}

	variants := []struct {
		name string
		// primaryIsS: S leads the group and P is its synchronous secondary (step 5); else P leads.
		primaryIsS bool
		steps      []step
	}{
		{"card-6", false, []step{force, req0}},
		{"force-remove", false, []step{force, remove}},
		{"force-remove-required0", false, []step{force, remove, req0}},
		{"required0-then-force", false, []step{req0, force}},
		{"card-5", true, []step{req0}},
		{"card-5-remove", true, []step{remove}},
		// after run 50180440504: commits on S wait HADR_SYNC_COMMIT for the lost P with REQUIRED 0
		{"card-5-remove-required0", true, []step{remove, req0}},
		{"card-5-async-required0", true, []step{pAsync, req0}},
		{"force-async-required0", false, []step{force, pAsync, req0}},
	}
	for i, v := range variants {
		t.Run(v.name, func(t *testing.T) {
			// A clean start: a statement a previous variant left hanging can keep a member's HADR
			// worker busy (run 50168319435: CREATE AVAILABILITY GROUP then hung on b).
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
			database := fmt.Sprintf("OMS_ItestCard%d", i+1)
			ag := DefaultAGName(database)
			k := e.NewCase(t, "SQLOP-6 emergency card, "+v.name, ag, database, true)
			order := []*sqltest.Instance{P, S, A}
			if v.primaryIsS {
				order = []*sqltest.Instance{S, P, A}
			}
			setupGroup(k, order, 20, 1)
			lead := order[0]
			k.Must(lead, "A made asynchronous", externalCluster+fmt.Sprintf(
				"ALTER AVAILABILITY GROUP %s MODIFY REPLICA ON %s WITH (AVAILABILITY_MODE = ASYNCHRONOUS_COMMIT);", quoteName(ag), quoteString(server(A))))
			k.WaitFor("A SYNCHRONIZING as asynchronous", time.Minute, func() (bool, string) {
				r := e.Observe(lead, ag, database).Row(A.Member)
				return r.Connected == "CONNECTED" && !r.Suspended, r.Connected + "/" + r.SyncState
			})

			var target atomic.Pointer[sqltest.Instance]
			target.Store(lead)
			w := sqltest.NewWriter(database, int64(i+1)*10_000_000, func() (sqltest.Conn, bool) { return target.Load().Conn(), true })
			w.Start()
			time.Sleep(5 * time.Second)
			k.Step("before the loss", ins...)

			t0 := time.Now()
			if err := P.Kill(); err != nil {
				k.Stop("kill: " + err.Error())
			}
			t.Cleanup(func() {
				_ = P.Start()
				_ = P.WaitReady(3 * time.Minute)
			})
			target.Store(S)
			k.WaitFor("S reports itself DISCONNECTED from P (session timeout)", time.Minute, func() (bool, string) {
				vw := e.Observe(S, ag, database)
				if v.primaryIsS {
					r := vw.Row(P.Member)
					return r.Connected == "DISCONNECTED", r.Connected
				}
				return vw.Local().Connected == "DISCONNECTED", vw.Local().Connected
			})
			k.Number(v.name+": kill to S reporting DISCONNECTED", "%s", time.Since(t0).Round(100*time.Millisecond))
			k.Step("after the loss, before any statement", S, A)

			tAct := time.Now()
			for _, s := range v.steps {
				st := time.Now()
				err := k.RunWithin(S, s.what, s.sql(ag, database), statementBound)
				res := "ok"
				if err != nil {
					res = sqltest.Describe(err)
				}
				k.Number(fmt.Sprintf("%s: %s", v.name, s.what), "%s after %s", res, time.Since(st).Round(10*time.Millisecond))
				k.Step("after "+s.what, S, A)
				k.Note("%s: S after %s: %s", v.name, s.what, cardWaits(S, database))
			}

			var ack time.Time
			for ack.IsZero() && time.Since(tAct) < 2*time.Minute {
				time.Sleep(200 * time.Millisecond)
				for _, a := range w.Acks() {
					if a.At.After(tAct) && a.Host == S.Conn().Host {
						ack = a.At
						break
					}
				}
			}
			if ack.IsZero() {
				o := w.OutageIn(tAct, time.Now())
				k.Number(v.name+": writes on S", "NONE within 2 min of the first statement (%d failed attempts, errors %v)", o.Failed, o.ErrorCounts)
			} else {
				k.Number(v.name+": first statement to first acknowledged write on S", "%s", ack.Sub(tAct).Round(100*time.Millisecond))
				o := w.OutageIn(t0.Add(-time.Second), ack)
				k.Number(v.name+": write outage (longest gap between acknowledged writes from the kill on)", "%s (%s .. %s, %d failed attempts)",
					o.MaxGap.Round(100*time.Millisecond), o.GapFrom.Sub(t0).Round(100*time.Millisecond), o.GapTo.Sub(t0).Round(100*time.Millisecond), o.Failed)
			}

			// Does A follow S?
			follow := func() (bool, string) {
				r := e.Observe(S, ag, database).Row(A.Member)
				return r.Connected == "CONNECTED" && !r.Suspended && (r.SyncState == "SYNCHRONIZING" || r.SyncState == "SYNCHRONIZED"),
					fmt.Sprintf("%s/%s suspended=%v(%s) role %s", r.Connected, r.SyncState, r.Suspended, r.SuspendReason, r.Role)
			}
			time.Sleep(10 * time.Second)
			ok, how := follow()
			k.Number(v.name+": A as S shows it 10 s after the last statement", "%s", how)
			if !ok {
				k.Number(v.name+": SET ROLE = SECONDARY on A", "%s", okText(k.RunWithin(A, "SET ROLE = SECONDARY on A", SetRoleSecondarySQL(ag), 60*time.Second)))
				time.Sleep(3 * time.Second)
				k.Number(v.name+": RESUME on A", "%s", okText(k.RunWithin(A, "RESUME on A", ResumeSQL(database), 60*time.Second)))
				st := time.Now()
				for ok = false; !ok && time.Since(st) < time.Minute; {
					time.Sleep(time.Second)
					ok, how = follow()
				}
				k.Number(v.name+": A after SET ROLE and RESUME", "%s (%s)", how, time.Since(st).Round(time.Second))
			}
			k.Step("end", S, A)
			k.Note("%s: S at the end: %s", v.name, cardWaits(S, database))

			w.Stop()
			missing, unacked, err := sqltest.Missing(S.Conn(), database, w.Acks())
			if err != nil {
				k.Number(v.name+": ledger check on S", "%s", sqltest.Describe(err))
			} else {
				k.Number(v.name+": acknowledged writes", "%d", len(w.Acks()))
				k.Number(v.name+": acknowledged writes missing on S", "%d", len(missing))
				k.Number(v.name+": rows on S never acknowledged", "%d", unacked)
				if len(missing) > 0 {
					k.Failf("%s: %d acknowledged writes missing on S, first %v", v.name, len(missing), missing[:min(5, len(missing))])
				}
			}
			lines, lerr := e.ErrorLog(S, t0, "quorum", "Recovery completed", "PRIMARY_", "RESOLVING", "changing roles", "lacks", "required", "REQUIRED", "Error: 41", "Error: 35", "Error: 98")
			k.Note("%s: S error log since the kill%s:\n%s", v.name, lerr, strings.Join(lines, "\n"))
			k.Observed(v.name)
		})
	}
}

// cardWaits is what S is doing, read from master only with a short bound: the state of the
// database, its own replica row, and every request with its wait and blocker.
func cardWaits(in *sqltest.Instance, database string) string {
	db, err := sqltest.OpenCap(in.Conn(), "master", 10*time.Second)
	if err != nil {
		return "open: " + sqltest.Describe(err)
	}
	defer func() { _ = db.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	q := `SET LOCK_TIMEOUT 3000;
SELECT CONCAT(N'db ', d.state_desc COLLATE DATABASE_DEFAULT, N' ', d.user_access_desc COLLATE DATABASE_DEFAULT, N' hadr ', drs.synchronization_state_desc COLLATE DATABASE_DEFAULT, N' ', drs.database_state_desc COLLATE DATABASE_DEFAULT)
FROM sys.databases d LEFT JOIN sys.dm_hadr_database_replica_states drs ON drs.database_id = d.database_id AND drs.is_local = 1 WHERE d.name = @p1
UNION ALL
SELECT CONCAT(N'req ', r.session_id, N' ', r.status COLLATE DATABASE_DEFAULT, N' ', r.command COLLATE DATABASE_DEFAULT, N' wait ', r.wait_type COLLATE DATABASE_DEFAULT, N' ', r.wait_time, N'ms blocked by ', r.blocking_session_id, N' db ', DB_NAME(r.database_id) COLLATE DATABASE_DEFAULT)
FROM sys.dm_exec_requests r WHERE r.session_id <> @@SPID AND (r.session_id > 50 OR r.blocking_session_id <> 0 OR r.wait_type LIKE N'HADR%')`
	rows, err := db.QueryContext(ctx, q, database)
	if err != nil {
		return "query: " + sqltest.Describe(err)
	}
	defer func() { _ = rows.Close() }()
	var out []string
	for rows.Next() {
		var s string
		if rows.Scan(&s) == nil {
			out = append(out, s)
		}
	}
	return strings.Join(out, "; ")
}
