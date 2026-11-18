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

// RS (OBSERVATION): after a planned move on a three-replica group, the replica that took no part
// in the move (SECONDARY throughout) is left SUSPEND_FROM_PARTNER on the new primary (T01, run
// 44225792820). Each iteration makes one move with the operator's statement builders, in the
// order of move.go, then applies ONE candidate remedy to that third replica and records whether
// and how fast it is SYNCHRONIZED again, what the writer (connected to whichever member is
// primary) sees, and both views of the replica (the primary's row and its own row), so the exit
// condition of a move can be read off the evidence.

import (
	"context"
	"fmt"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dijarvrella/mssql-operator/internal/sqltest"
)

type remedy struct {
	name  string
	apply func(k *sqltest.Case, prim, third *sqltest.Instance)
}

func TestSQLServerResyncAfterMove(t *testing.T) {
	e := sqltest.Load(t)
	if !e.Enterprise() {
		t.Skip("three replicas need Enterprise")
	}
	ins := e.Need(t, 3)
	const database = "OMS_ItestRS"
	ag := DefaultAGName(database)
	configureEndpoints(t, e.Instances)
	setup := e.NewCase(t, "RS setup: three-replica group, REQUIRED = 1", ag, database, true)
	setupGroup(setup, ins, 5, 1)
	setup.Observed("healthy three-replica group")

	var primary atomic.Pointer[sqltest.Instance]
	primary.Store(ins[0])
	w := sqltest.NewWriter(database, 0, func() (sqltest.Conn, bool) { return primary.Load().Conn(), true })
	w.Start()
	defer w.Stop()

	rejoinThird := func(k *sqltest.Case, prim, third *sqltest.Instance) {
		_ = k.Run(prim, "REMOVE REPLICA (third) on the primary", externalCluster+
			fmt.Sprintf("ALTER AVAILABILITY GROUP %s REMOVE REPLICA ON %s;", quoteName(ag), quoteString(third.Container)))
		_ = k.Run(third, "drop the left-behind group and copy on the third replica", fmt.Sprintf(
			"IF EXISTS (SELECT 1 FROM sys.availability_groups WHERE name = N'%[2]s') DROP AVAILABILITY GROUP [%[2]s];\n"+
				"IF DB_ID(N'%[1]s') IS NOT NULL DROP DATABASE [%[1]s];", database, ag))
		def := replicaDefs(e, []*sqltest.Instance{third})[0]
		_ = k.Run(prim, "ADD REPLICA (third) on the primary", externalCluster+fmt.Sprintf(
			"ALTER AVAILABILITY GROUP %s ADD REPLICA ON %s WITH (ENDPOINT_URL = %s, AVAILABILITY_MODE = SYNCHRONOUS_COMMIT, "+
				"FAILOVER_MODE = EXTERNAL, SEEDING_MODE = AUTOMATIC, SECONDARY_ROLE (ALLOW_CONNECTIONS = NO));",
			quoteName(ag), quoteString(def.ServerName), quoteString(def.EndpointURL)))
		_ = k.Run(third, "JOIN (third)", JoinSQL(ag))
		if roleOf(e, third, ag) == roleRESOLVING {
			_ = k.Run(third, "SET (ROLE = SECONDARY) after JOIN", SetRoleSecondarySQL(ag))
		}
	}
	remedies := []remedy{
		{"wait 20 s, no statement", func(*sqltest.Case, *sqltest.Instance, *sqltest.Instance) { time.Sleep(20 * time.Second) }},
		{"RESUME issued on the NEW PRIMARY", func(k *sqltest.Case, prim, _ *sqltest.Instance) {
			_ = k.Run(prim, "ALTER DATABASE SET HADR RESUME on the new primary", UnguardedResumeSQL(database))
		}},
		{"unguarded RESUME on the third replica", func(k *sqltest.Case, _, third *sqltest.Instance) {
			_ = k.Run(third, "ALTER DATABASE SET HADR RESUME on the third replica", UnguardedResumeSQL(database))
		}},
		{"SET (ROLE = SECONDARY) then RESUME on the third replica", func(k *sqltest.Case, _, third *sqltest.Instance) {
			_ = k.Run(third, "SET (ROLE = SECONDARY) on the third replica (already SECONDARY)", SetRoleSecondarySQL(ag))
			_ = k.Run(third, "ALTER DATABASE SET HADR RESUME on the third replica", UnguardedResumeSQL(database))
		}},
		{"endpoint restart on the third replica (it holds no primary)", func(k *sqltest.Case, _, third *sqltest.Instance) {
			_ = k.Run(third, "ALTER ENDPOINT STOPPED then STARTED on the third replica",
				"ALTER ENDPOINT [sqlop_hadr] STATE = STOPPED; WAITFOR DELAY '00:00:02'; ALTER ENDPOINT [sqlop_hadr] STATE = STARTED;")
		}},
		{"SET (ROLE = SECONDARY), wait 5 s, RESUME on the third replica, up to three times", func(k *sqltest.Case, prim, third *sqltest.Instance) {
			for i := range 3 {
				_ = k.Run(third, fmt.Sprintf("SET (ROLE = SECONDARY) on the third replica (round %d)", i+1), SetRoleSecondarySQL(ag))
				time.Sleep(5 * time.Second)
				_ = k.Run(third, fmt.Sprintf("RESUME on the third replica (round %d)", i+1), UnguardedResumeSQL(database))
				r := e.Observe(prim, ag, database).Row(third.Member)
				if !r.Suspended && r.SyncState == stateSYNCED {
					return
				}
				time.Sleep(5 * time.Second)
			}
		}},
		{"rejoin reusing the copy: REMOVE REPLICA, RESTORE LOG WITH NORECOVERY from the shared volume, ADD REPLICA (manual seeding), JOIN, SET HADR AVAILABILITY GROUP", func(k *sqltest.Case, prim, third *sqltest.Instance) {
			shared := os.Getenv("SQLOP_ITEST_SHARED_PATH")
			if shared == "" {
				k.Note("no shared volume; skipped")
				return
			}
			file := fmt.Sprintf("%s/%s_rs_%d.trn", shared, database, time.Now().UnixNano())
			_ = k.Run(prim, "REMOVE REPLICA (third) on the primary", externalCluster+
				fmt.Sprintf("ALTER AVAILABILITY GROUP %s REMOVE REPLICA ON %s;", quoteName(ag), quoteString(third.Container)))
			_ = k.Run(third, "DROP AVAILABILITY GROUP on the third replica (keeps the database)", fmt.Sprintf(
				"IF EXISTS (SELECT 1 FROM sys.availability_groups WHERE name = N'%[1]s') DROP AVAILABILITY GROUP [%[1]s];", ag))
			v := e.Observe(third, ag, database)
			k.Note("third replica's copy after leaving the group: %s", v.DBState)
			_ = k.Run(prim, "BACKUP LOG to the shared volume", fmt.Sprintf("BACKUP LOG [%s] TO DISK = N'%s' WITH INIT, FORMAT;", database, file))
			errR := k.Run(third, "RESTORE LOG WITH NORECOVERY on the third replica", fmt.Sprintf("RESTORE LOG [%s] FROM DISK = N'%s' WITH NORECOVERY;", database, file))
			k.Number("RESTORE LOG onto the left-behind copy", "%s", sqltest.Describe(errR))
			def := replicaDefs(e, []*sqltest.Instance{third})[0]
			_ = k.Run(prim, "ADD REPLICA (third, manual seeding) on the primary", externalCluster+fmt.Sprintf(
				"ALTER AVAILABILITY GROUP %s ADD REPLICA ON %s WITH (ENDPOINT_URL = %s, AVAILABILITY_MODE = SYNCHRONOUS_COMMIT, "+
					"FAILOVER_MODE = EXTERNAL, SEEDING_MODE = MANUAL, SECONDARY_ROLE (ALLOW_CONNECTIONS = NO));",
				quoteName(ag), quoteString(def.ServerName), quoteString(def.EndpointURL)))
			_ = k.Run(third, "JOIN (third)", JoinSQL(ag))
			if roleOf(e, third, ag) == roleRESOLVING {
				_ = k.Run(third, "SET (ROLE = SECONDARY) after JOIN", SetRoleSecondarySQL(ag))
			}
			_ = k.Run(third, "ALTER DATABASE SET HADR AVAILABILITY GROUP (join the restored copy)", JoinRestoredDatabaseSQL(ag, database))
		}},
		{"rejoin reusing the copy with only a COPY_ONLY tail: no regular log backup since before the move (the backup job is held off)", func(k *sqltest.Case, prim, third *sqltest.Instance) {
			copyOnlyRejoin(k, e, prim, third, ag, database, "none")
		}},
		{"rejoin reusing the copy with a COPY_ONLY log backup (chain check with regular log backups before and after)", func(k *sqltest.Case, prim, third *sqltest.Instance) {
			copyOnlyRejoin(k, e, prim, third, ag, database, "regular")
		}},
		{"rejoin reusing the copy when a REGULAR log backup was taken while the replica was detached, then COPY_ONLY", func(k *sqltest.Case, prim, third *sqltest.Instance) {
			copyOnlyRejoin(k, e, prim, third, ag, database, "gap")
		}},
		{"rejoin: REMOVE REPLICA, drop the copy, ADD REPLICA, JOIN (automatic seeding)", rejoinThird},
	}
	thirdOK := func(prim, third *sqltest.Instance) func() (bool, string) {
		return func() (bool, string) {
			r := e.Observe(prim, ag, database).Row(third.Member)
			return r.Connected == connCONNECTED && r.SyncState == stateSYNCED && !r.Suspended,
				fmt.Sprintf("primary's row for %s: %s/%s suspended=%v %s", third.Member, r.Connected, r.SyncState, r.Suspended, r.SuspendReason)
		}
	}

	from, to, third := ins[0], ins[1], ins[2]
	for i, rm := range remedies {
		k := e.NewCase(t, fmt.Sprintf("RS%d third replica after a planned move: %s", i+1, rm.name), ag, database, true)
		// The planned move in move.go's order, with the old primary resumed unguarded (so only the
		// third replica's behaviour is under test).
		k.Step(fmt.Sprintf("before the move %s -> %s", from.Member, to.Member), ins...)
		offAt := time.Now()
		_ = k.Run(from, "OFFLINE (old primary)", OfflineSQL(ag))
		sqltest.Poll(10*time.Second, func() (bool, string) { r := roleOf(e, from, ag); return r != rolePRIMARY, r })
		_ = k.Run(to, "FORCE_FAILOVER_ALLOW_DATA_LOSS (target)", ForceFailoverSQL(ag))
		primary.Store(to)
		forceAt := time.Now()
		_ = k.Run(from, "SET (ROLE = SECONDARY) (old primary)", SetRoleSecondarySQL(ag))
		_ = k.Run(from, "RESUME unguarded (old primary)", UnguardedResumeSQL(database))
		_, writable, _ := sqltest.Poll(30*time.Second, func() (bool, string) {
			for _, a := range w.Acks() {
				if a.At.After(forceAt) {
					return true, ""
				}
			}
			return false, ""
		})
		var firstAck time.Time
		for _, a := range w.Acks() {
			if a.At.After(forceAt) {
				firstAck = a.At
				break
			}
		}
		if writable {
			k.Number("OFFLINE to the first acknowledged write on the new primary", "%s", firstAck.Sub(offAt).Round(time.Millisecond))
		} else {
			k.Number("OFFLINE to the first acknowledged write on the new primary", "none within 30 s")
		}
		_, oldOK, oldLast := sqltest.Poll(30*time.Second, thirdOK(to, from))
		k.Number("old primary SYNCHRONIZED after SET ROLE + RESUME", "%v (%s)", oldOK, oldLast)
		stuck, _ := thirdOK(to, third)()
		k.Step(fmt.Sprintf("after the move: third replica %s (stuck: %v)", third.Member, !stuck), ins...)
		if i == 0 {
			// Why it is stuck: the error logs of the third replica and the new primary since OFFLINE.
			for _, in := range []*sqltest.Instance{third, to} {
				lines, errText := e.ErrorLog(in, offAt, database, ag, "fork", "35", "976", "19406", "suspend", "Suspend")
				if len(lines) > 40 {
					lines = lines[:40]
				}
				k.Note("error log of %s since OFFLINE (%d lines, %s):", in.Member, len(lines), errText)
				for _, l := range lines {
					k.Note("    %s: %s", in.Member, l)
				}
			}
		}

		start := time.Now()
		failsBefore := len(w.Failures())
		rm.apply(k, to, third)
		d, ok, last := sqltest.Poll(45*time.Second, thirdOK(to, third))
		k.Number("third replica SYNCHRONIZED after the remedy", "%v after %s (%s)", ok, (time.Since(start)).Round(time.Millisecond), last)
		_ = d
		k.Number("writer failures during the remedy", "%d", len(w.Failures())-failsBefore)
		k.Step("after the remedy", ins...)
		if !ok {
			// Restore with the strongest remedy so the next iteration starts healthy.
			rejoinThird(k, to, third)
			_, ok2, last2 := sqltest.Poll(90*time.Second, thirdOK(to, third))
			k.Note("restored by rejoin for the next iteration: %v (%s)", ok2, last2)
		}
		k.Observed(fmt.Sprintf("%s: third replica SYNCHRONIZED %v", rm.name, ok))
		from, to = to, from
	}
	// RS-F: the planned move by a plain (non-forced) FAILOVER on the synchronized target, the old
	// primary untouched (TR4 showed it demoted on a healthy EXTERNAL group). Three moves around the
	// members; after each: the first acknowledged write, every role, and whether all three
	// replicas are SYNCHRONIZED without any further statement.
	cur := from
	for i := range 3 {
		idx := 0
		for j, in := range ins {
			if in == cur {
				idx = j
			}
		}
		next := ins[(idx+1)%len(ins)]
		k := e.NewCase(t, fmt.Sprintf("RS-F%d planned move %s -> %s by plain FAILOVER on the target", i+1, cur.Member, next.Member), ag, database, true)
		rest := []*sqltest.Instance{}
		for _, in := range ins {
			if in != next {
				rest = append(rest, in)
			}
		}
		if ok, st := synced(e, cur, ag, rest...)(); !ok {
			k.Note("not all SYNCHRONIZED before the move (%s); skipped", st)
			k.Observed("skipped: group not healthy")
			break
		}
		k.Step("before", ins...)
		at := time.Now()
		err := k.Run(next, "FAILOVER (non-forced) on the synchronized target", externalCluster+fmt.Sprintf("ALTER AVAILABILITY GROUP %s FAILOVER;", quoteName(ag)))
		primary.Store(next)
		_, wrote, _ := sqltest.Poll(30*time.Second, func() (bool, string) {
			for _, a := range w.Acks() {
				if a.At.After(at) && a.Host == next.Conn().Host {
					return true, ""
				}
			}
			return false, ""
		})
		var first time.Duration
		for _, a := range w.Acks() {
			if a.At.After(at) && a.Host == next.Conn().Host {
				first = a.At.Sub(at)
				break
			}
		}
		k.Number("first acknowledged write on the new primary after FAILOVER", "%v %s", wrote, first.Round(time.Millisecond))
		po := sqltest.ProbeWrite(cur.Conn(), database, 70_000_000+int64(i)*10_000, 4*time.Second)
		k.Number("write on the OLD primary after FAILOVER", "%s", po.String())
		d, ok, last := sqltest.Poll(30*time.Second, synced(e, next, ag, rest...))
		k.Number("all replicas SYNCHRONIZED with no further statement", "%v after %s (%s)", ok, d.Round(time.Millisecond), last)
		v := k.Step("after FAILOVER", ins...)
		roles := ""
		for _, x := range v {
			roles += fmt.Sprintf("%s=%s seq %s; ", x.Member, x.LocalRole, x.Sequence)
		}
		k.Number("roles after FAILOVER", "%s", roles)
		k.Observed(fmt.Sprintf("FAILOVER: %s; first write %v %s; all SYNCHRONIZED %v", sqltest.Describe(err), wrote, first.Round(time.Millisecond), ok))
		cur = next
	}
	primary.Store(cur)
	time.Sleep(2 * time.Second)

	w.Stop()
	missing, _, err := sqltest.Missing(primary.Load().Conn(), database, w.Acks())
	e.Report.Note(t, "RS setup: three-replica group, REQUIRED = 1", "after all iterations: %d acknowledged writes, %d missing on the primary (%s)", len(w.Acks()), len(missing), sqltest.Describe(err))
}

// logBackups lists the log backups of a database recorded in msdb on an instance (newest last).
func logBackups(e *sqltest.Env, in *sqltest.Instance, database string) string {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var out string
	_ = sqltest.QueryRow(ctx, in.Conn(), "msdb", fmt.Sprintf(`SELECT ISNULL(STRING_AGG(CONCAT(CASE is_copy_only WHEN 1 THEN N'COPY_ONLY ' ELSE N'regular ' END,
		CAST(first_lsn AS nvarchar(30)), N'-', CAST(last_lsn AS nvarchar(30))), N'; ') WITHIN GROUP (ORDER BY backup_finish_date), N'none')
		FROM dbo.backupset WHERE database_name = N'%s' AND type = 'L'`, database), &out)
	return out
}

// copyOnlyRejoin reattaches the left-behind copy of a detached replica with a COPY_ONLY log
// backup (the operator's own backups must not join the tenant's chain). gap: a REGULAR log backup
// is taken while the replica is detached, before the copy-only one.
func copyOnlyRejoin(k *sqltest.Case, e *sqltest.Env, prim, third *sqltest.Instance, ag, database, mode string) {
	gap := mode == "gap"
	shared := os.Getenv("SQLOP_ITEST_SHARED_PATH")
	if shared == "" {
		k.Note("no shared volume; skipped")
		return
	}
	stamp := time.Now().UnixNano()
	regular1 := fmt.Sprintf("%s/%s_reg1_%d.trn", shared, database, stamp)
	regularGap := fmt.Sprintf("%s/%s_regGap_%d.trn", shared, database, stamp)
	copyOnly := fmt.Sprintf("%s/%s_copy_%d.trn", shared, database, stamp)
	regular2 := fmt.Sprintf("%s/%s_reg2_%d.trn", shared, database, stamp)
	if mode != "none" {
		_ = k.Run(prim, "regular log backup (the tenant's chain) before detaching", fmt.Sprintf("BACKUP LOG [%s] TO DISK = N'%s' WITH INIT, FORMAT;", database, regular1))
	}
	_ = k.Run(prim, "REMOVE REPLICA (third) on the primary", externalCluster+
		fmt.Sprintf("ALTER AVAILABILITY GROUP %s REMOVE REPLICA ON %s;", quoteName(ag), quoteString(third.Container)))
	_ = k.Run(third, "DROP AVAILABILITY GROUP on the third replica (keeps the database)", fmt.Sprintf(
		"IF EXISTS (SELECT 1 FROM sys.availability_groups WHERE name = N'%[1]s') DROP AVAILABILITY GROUP [%[1]s];", ag))
	if gap {
		time.Sleep(2 * time.Second)
		_ = k.Run(prim, "REGULAR log backup while the replica is detached (truncates the log)", fmt.Sprintf("BACKUP LOG [%s] TO DISK = N'%s' WITH INIT, FORMAT;", database, regularGap))
	}
	_ = k.Run(prim, "COPY_ONLY log backup for the rejoin", fmt.Sprintf("BACKUP LOG [%s] TO DISK = N'%s' WITH COPY_ONLY, INIT, FORMAT;", database, copyOnly))
	errC := k.Run(third, "RESTORE LOG (copy-only) WITH NORECOVERY on the third replica", fmt.Sprintf("RESTORE LOG [%s] FROM DISK = N'%s' WITH NORECOVERY;", database, copyOnly))
	k.Number("RESTORE of the copy-only log backup alone", "%s", sqltest.Describe(errC))
	if errC != nil {
		// Run 44238752070: msg 4305, the copy-only backup starts where the last REGULAR log backup
		// ended, after the replica's own position. The minimal set is every regular log backup
		// from the one that contains the replica's LSN, then the copy-only one.
		set := []string{}
		if mode != "none" {
			set = append(set, regular1)
		}
		if gap {
			set = append(set, regularGap)
		}
		set = append(set, copyOnly)
		outcomes := []string{}
		for i, f := range set {
			err := k.Run(third, fmt.Sprintf("RESTORE LOG %d of %d WITH NORECOVERY (regular chain, then copy-only)", i+1, len(set)), fmt.Sprintf("RESTORE LOG [%s] FROM DISK = N'%s' WITH NORECOVERY;", database, f))
			outcomes = append(outcomes, sqltest.Describe(err))
		}
		k.Number("RESTORE of the regular log backup(s) covering the replica's LSN, then the copy-only one", "%s", strings.Join(outcomes, "; "))
	}
	def := replicaDefs(e, []*sqltest.Instance{third})[0]
	_ = k.Run(prim, "ADD REPLICA (third, manual seeding) on the primary", externalCluster+fmt.Sprintf(
		"ALTER AVAILABILITY GROUP %s ADD REPLICA ON %s WITH (ENDPOINT_URL = %s, AVAILABILITY_MODE = SYNCHRONOUS_COMMIT, "+
			"FAILOVER_MODE = EXTERNAL, SEEDING_MODE = MANUAL, SECONDARY_ROLE (ALLOW_CONNECTIONS = NO));",
		quoteName(ag), quoteString(def.ServerName), quoteString(def.EndpointURL)))
	_ = k.Run(third, "JOIN (third)", JoinSQL(ag))
	if roleOf(e, third, ag) == roleRESOLVING {
		_ = k.Run(third, "SET (ROLE = SECONDARY) after JOIN", SetRoleSecondarySQL(ag))
	}
	_ = k.Run(third, "ALTER DATABASE SET HADR AVAILABILITY GROUP (join the restored copy)", JoinRestoredDatabaseSQL(ag, database))
	_, ok, st := sqltest.Poll(30*time.Second, func() (bool, string) {
		r := e.Observe(prim, ag, database).Row(third.Member)
		return r.SyncState == stateSYNCED && !r.Suspended, r.SyncState
	})
	k.Number("replica SYNCHRONIZED after the copy-only rejoin", "%v (%s)", ok, st)
	_ = k.Run(prim, "regular log backup after the rejoin (chain continuity)", fmt.Sprintf("BACKUP LOG [%s] TO DISK = N'%s' WITH INIT, FORMAT;", database, regular2))
	k.Number("msdb log backups of the database (oldest first)", "%s", logBackups(e, prim, database))
}
