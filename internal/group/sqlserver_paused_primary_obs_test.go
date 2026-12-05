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

// SQLOP-6 case F investigation (observation, no operator): after a forced failover away from a
// PAUSED primary (docker pause = SIGSTOP: its kernel keeps the TCP sessions and ACKs), the third
// replica stayed SUSPEND_FROM_PARTNER on the new primary through SET ROLE and RESUME until the old
// primary came back (run 47430760297), while after a KILLED primary it resumed in about 20 s. This
// test repeats the operator's follow-up without the operator, then tries the candidate remedies one
// after another and records how long each takes and what both survivors report meanwhile.

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/dijarvrella/mssql-operator/internal/sqltest"
)

// obsReplicaSQL: each replica as the member sees it, with the connection error columns.
const obsReplicaSQL = `SET NOCOUNT ON;
SELECT ar.replica_server_name, CAST(ISNULL(rs.is_local, 0) AS int), ISNULL(rs.role_desc, N'NULL'),
       ISNULL(rs.connected_state_desc, N'NULL'), ISNULL(CAST(rs.last_connect_error_number AS nvarchar(20)), N'NULL'),
       ISNULL(rs.last_connect_error_description, N'NULL'), ISNULL(CONVERT(nvarchar(30), rs.last_connect_error_timestamp, 126), N'NULL'),
       ISNULL(drs.synchronization_state_desc, N'NULL'), CAST(ISNULL(drs.is_suspended, 0) AS int),
       ISNULL(drs.suspend_reason_desc, N'NULL'), ISNULL(CAST(drs.last_hardened_lsn AS nvarchar(40)), N'NULL'),
       ISNULL(drs.database_state_desc, N'NULL')
FROM sys.availability_groups ag
JOIN sys.availability_replicas ar ON ar.group_id = ag.group_id
LEFT JOIN sys.dm_hadr_availability_replica_states rs ON rs.replica_id = ar.replica_id
LEFT JOIN sys.dm_hadr_database_replica_states drs ON drs.replica_id = ar.replica_id
WHERE ag.name = @p1
ORDER BY ar.replica_server_name;`

// obsWaitsSQL: the HADR waits of the member's tasks right now.
const obsWaitsSQL = `SET NOCOUNT ON;
SELECT wait_type, COUNT(*), MAX(wait_duration_ms) FROM sys.dm_os_waiting_tasks
WHERE wait_type LIKE N'HADR%' OR wait_type LIKE N'DBMIRROR%'
GROUP BY wait_type ORDER BY COUNT(*) DESC;`

// bounceEndpointSQL stops and starts the database mirroring endpoint: every HADR session of the
// member is torn down and rebuilt.
const bounceEndpointSQL = `DECLARE @n sysname = (SELECT TOP (1) name FROM sys.database_mirroring_endpoints);
DECLARE @s nvarchar(max) = N'ALTER ENDPOINT ' + QUOTENAME(@n) + N' STATE = STOPPED;';
EXEC (@s);
WAITFOR DELAY '00:00:01';
SET @s = N'ALTER ENDPOINT ' + QUOTENAME(@n) + N' STATE = STARTED;';
EXEC (@s);`

// obsDump records what a member reports about the group (replica and database states with the
// last connection error, and its HADR waits) as one note.
func obsDump(k *sqltest.Case, in *sqltest.Instance, label string) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	db, err := sqltest.OpenCap(in.Conn(), "master", 5*time.Second)
	if err != nil {
		k.Note("%s %s: %s", label, in.Member, sqltest.Describe(err))
		return
	}
	defer func() { _ = db.Close() }()
	var parts []string
	rows, err := db.QueryContext(ctx, obsReplicaSQL, k.AG)
	if err != nil {
		k.Note("%s %s: %s", label, in.Member, sqltest.Describe(err))
		return
	}
	for rows.Next() {
		var srv, role, conn, errNo, errText, errAt, sync, reason, lsn, dbState string
		var local, susp int
		if err := rows.Scan(&srv, &local, &role, &conn, &errNo, &errText, &errAt, &sync, &susp, &reason, &lsn, &dbState); err != nil {
			parts = append(parts, "scan: "+err.Error())
			break
		}
		me := ""
		if local == 1 {
			me = "*"
		}
		parts = append(parts, fmt.Sprintf("%s%s %s/%s/%s susp=%d %s lsn=%s db=%s lastConnErr=%s %q at %s",
			k.Env.ByServer(srv), me, role, conn, sync, susp, reason, lsn, dbState, errNo, oneLineObs(errText), errAt))
	}
	_ = rows.Close()
	if wr, err := db.QueryContext(ctx, obsWaitsSQL); err == nil {
		var waits []string
		for wr.Next() {
			var w string
			var n int
			var ms int64
			if wr.Scan(&w, &n, &ms) == nil {
				waits = append(waits, fmt.Sprintf("%s x%d max %d ms", w, n, ms))
			}
		}
		_ = wr.Close()
		parts = append(parts, "waits: "+strings.Join(waits, ", "))
	}
	k.Note("%s %s: %s", label, in.Member, strings.Join(parts, " | "))
}

func oneLineObs(s string) string {
	s = strings.Join(strings.Fields(s), " ")
	if len(s) > 160 {
		return s[:160]
	}
	return s
}

// obsPhase polls until the new primary shows the secondary CONNECTED, SYNCHRONIZED and not
// suspended, dumping both survivors every 10 s. It returns how long that took and whether it held.
func obsPhase(k *sqltest.Case, name string, prim, sec *sqltest.Instance, within time.Duration) (time.Duration, bool) {
	start := time.Now()
	next := start
	for {
		if !time.Now().Before(next) {
			obsDump(k, prim, name+" +"+time.Since(start).Round(time.Second).String())
			obsDump(k, sec, name+" +"+time.Since(start).Round(time.Second).String())
			next = next.Add(10 * time.Second)
		}
		ok, state := synced(k.Env, prim, k.AG, sec)()
		if ok {
			k.Number(name, "SYNCHRONIZED after %s (%s)", time.Since(start).Round(100*time.Millisecond), state)
			return time.Since(start), true
		}
		if time.Since(start) > within {
			k.Number(name, "NOT synchronized after %s (%s)", within, state)
			return time.Since(start), false
		}
		time.Sleep(time.Second)
	}
}

func TestSQLServerObservePausedPrimaryFollowUp(t *testing.T) {
	e := sqltest.Load(t)
	ins := e.Need(t, 3)
	if !e.Enterprise() {
		t.Skip("REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT needs Enterprise")
	}
	configureEndpoints(t, e.Instances)
	for _, mode := range []string{"paused", "killed"} {
		t.Run(mode, func(t *testing.T) {
			db := "OMS_ItestObsF" + strings.ToUpper(mode[:1])
			k := e.NewCase(t, "OBS-F remaining secondary after a forced failover away from a "+mode+" primary", DefaultAGName(db), db, true)
			old, target, third := ins[0], ins[1], ins[2]
			setupGroup(k, ins, 0, 1)
			t.Cleanup(func() { old.Heal(t) }) // registered after setupGroup's: runs before the group is dropped
			probe := sqltest.ProbeWrite(old.Conn(), k.Database, 10_000_000, 5*time.Second)
			k.Number("write before the failure", "%s", probe.String())
			since := time.Now()
			var err error
			if mode == "paused" {
				err = old.Pause()
			} else {
				err = old.Kill()
			}
			if err != nil {
				k.Stop(mode + ": " + err.Error())
			}
			disc := func() (bool, string) {
				a, c := e.Observe(target, k.AG, k.Database).Local(), e.Observe(third, k.AG, k.Database).Local()
				return a.Connected == "DISCONNECTED" && c.Connected == "DISCONNECTED", fmt.Sprintf("%s %s, %s %s", target.Member, a.Connected, third.Member, c.Connected)
			}
			d, ok, last := sqltest.Poll(60*time.Second, disc)
			k.Number("both survivors DISCONNECTED", "%v after %s (%s)", ok, d.Round(100*time.Millisecond), last)
			obsDump(k, target, "before FORCE")
			obsDump(k, third, "before FORCE")
			if err := k.Run(target, "FORCE_FAILOVER_ALLOW_DATA_LOSS on the target", ForceFailoverSQL(k.AG)); err != nil {
				k.Stop("FORCE: " + sqltest.Describe(err))
			}
			obsDump(k, target, "after FORCE")
			obsDump(k, third, "after FORCE")

			// 1. The operator's follow-up: SET ROLE on the third replica, RESUME once the new
			// primary shows it suspended (retried as the ladder does).
			_ = k.Run(third, "1: SET (ROLE = SECONDARY) on the third replica", SetRoleSecondarySQL(k.AG))
			time.Sleep(5 * time.Second)
			_ = k.Run(third, "1: RESUME", ResumeSQL(k.Database))
			results := []string{}
			took, done := obsPhase(k, "1 SET ROLE + RESUME (operator follow-up)", target, third, 45*time.Second)
			results = append(results, fmt.Sprintf("1 SET ROLE+RESUME: %v %s", done, took.Round(time.Second)))
			if !done {
				// 2. SET ROLE again after the promotion has settled, then RESUME.
				_ = k.Run(third, "2: SET (ROLE = SECONDARY) again", SetRoleSecondarySQL(k.AG))
				time.Sleep(5 * time.Second)
				_ = k.Run(third, "2: RESUME", ResumeSQL(k.Database))
				took, done = obsPhase(k, "2 SET ROLE again + RESUME", target, third, 30*time.Second)
				results = append(results, fmt.Sprintf("2 SET ROLE again: %v %s", done, took.Round(time.Second)))
			}
			if !done {
				// 3. Restart the third replica's endpoint (its sessions to the paused member go).
				_ = k.Run(third, "3: endpoint STOPPED/STARTED on the third replica", bounceEndpointSQL)
				time.Sleep(3 * time.Second)
				_ = k.Run(third, "3: RESUME", ResumeSQL(k.Database))
				took, done = obsPhase(k, "3 endpoint bounce on the third replica + RESUME", target, third, 30*time.Second)
				results = append(results, fmt.Sprintf("3 endpoint bounce third: %v %s", done, took.Round(time.Second)))
			}
			if !done {
				// 4. Restart the new primary's endpoint as well.
				_ = k.Run(target, "4: endpoint STOPPED/STARTED on the new primary", bounceEndpointSQL)
				time.Sleep(3 * time.Second)
				_ = k.Run(third, "4: RESUME", ResumeSQL(k.Database))
				took, done = obsPhase(k, "4 endpoint bounce on the new primary + RESUME", target, third, 30*time.Second)
				results = append(results, fmt.Sprintf("4 endpoint bounce primary: %v %s", done, took.Round(time.Second)))
			}
			if !done {
				// 5. Both endpoints again, then SET ROLE + RESUME.
				_ = k.Run(third, "5: endpoint bounce third", bounceEndpointSQL)
				_ = k.Run(target, "5: endpoint bounce primary", bounceEndpointSQL)
				time.Sleep(3 * time.Second)
				_ = k.Run(third, "5: SET (ROLE = SECONDARY)", SetRoleSecondarySQL(k.AG))
				time.Sleep(5 * time.Second)
				_ = k.Run(third, "5: RESUME", ResumeSQL(k.Database))
				took, done = obsPhase(k, "5 both endpoints + SET ROLE + RESUME", target, third, 45*time.Second)
				results = append(results, fmt.Sprintf("5 both endpoints + SET ROLE: %v %s", done, took.Round(time.Second)))
			}
			w := sqltest.ProbeWrite(target.Conn(), k.Database, 20_000_000, 10*time.Second)
			k.Number("write on the new primary at the end", "%s", w.String())
			if lines, errText := e.ErrorLog(third, since); errText == "" {
				k.Note("error log of %s since the failure (%d lines):\n%s", third.Member, len(lines), strings.Join(lines, "\n"))
			} else {
				k.Note("error log of %s: %s", third.Member, errText)
			}
			if lines, errText := e.ErrorLog(target, since); errText == "" {
				k.Note("error log of %s since the failure (%d lines):\n%s", target.Member, len(lines), strings.Join(lines, "\n"))
			}
			k.Step("end, old primary still "+mode, ins[1:]...)
			k.Observed(mode + ": " + strings.Join(results, "; "))
		})
	}
}
