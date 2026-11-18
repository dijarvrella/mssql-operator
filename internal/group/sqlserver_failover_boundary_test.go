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

// FB (OBSERVATION): where does a plain, non-forced ALTER AVAILABILITY GROUP ... FAILOVER on the
// target stop demoting the old primary? TR4 showed it demoting on a healthy three-replica EXTERNAL
// group; the incident of 2026-10-01 (two replicas, REQUIRED 0, ~30 databases in one group, the old
// primary's pod restarting at the same moment) left two PRIMARY replicas with the promoted one an
// epoch ahead and SET (ROLE = SECONDARY) refused with 41104. Each case builds its own group, runs a
// writer against the old primary, records both DMV views before and after, probes writes on both
// sides, and when the result is not one healthy primary, walks a recovery ladder and records every
// statement's outcome.

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/dijarvrella/mssql-operator/internal/sqltest"
)

type fbCase struct {
	id       string
	replicas int
	required int32
	dbs      int
	noCtx    bool
	// before runs just before FAILOVER and returns the function that undoes it (nil: nothing).
	before func(k *sqltest.Case, old, target, third *sqltest.Instance) func()
	// during runs concurrently with FAILOVER (the incident's restart of the old primary).
	during func(k *sqltest.Case, old *sqltest.Instance)
	// history runs on the healthy group before the writer starts (the group's past).
	history func(k *sqltest.Case, ins []*sqltest.Instance)
}

func TestSQLServerFailoverBoundary(t *testing.T) {
	e := sqltest.Load(t)
	if !e.Enterprise() {
		t.Skip("the boundary cases run on the Enterprise containers")
	}
	ins := e.Need(t, 3)
	configureEndpoints(t, e.Instances)
	suspendThird := func(k *sqltest.Case, _, _, third *sqltest.Instance) func() {
		_ = k.Run(third, "SUSPEND data movement on the third replica", fmt.Sprintf("ALTER DATABASE %s SET HADR SUSPEND;", quoteName(k.Database)))
		return func() { _ = k.Run(third, "RESUME the third replica", UnguardedResumeSQL(k.Database)) }
	}
	cutThird := func(k *sqltest.Case, _, _, third *sqltest.Instance) func() {
		_ = third.Disconnect()
		time.Sleep(12 * time.Second)
		return func() { _ = third.Connect() }
	}
	pauseOld := func(k *sqltest.Case, old, _, _ *sqltest.Instance) func() {
		_ = old.Pause()
		return func() { time.Sleep(10 * time.Second); _ = old.Unpause() }
	}
	stopEndpointOld := func(k *sqltest.Case, old, _, _ *sqltest.Instance) func() {
		_ = k.Run(old, "ALTER ENDPOINT STOPPED on the old primary", "ALTER ENDPOINT [sqlop_hadr] STATE = STOPPED;")
		return func() {
			_ = k.Run(old, "ALTER ENDPOINT STARTED on the old primary", "ALTER ENDPOINT [sqlop_hadr] STATE = STARTED;")
		}
	}
	cutOld := func(k *sqltest.Case, old, _, _ *sqltest.Instance) func() {
		_ = old.Disconnect()
		return func() { _ = old.Connect() }
	}
	restartOld := func(k *sqltest.Case, old *sqltest.Instance) {
		// A rolling update: SIGTERM with a grace period, then the container starts again.
		if err := old.Stop(); err != nil {
			k.Note("stop: %v", err)
		}
		if err := old.Start(); err != nil {
			k.Note("start: %v", err)
		}
	}
	// A forced promotion round trip in move.go's order, ending healthy with the original primary:
	// OFFLINE, FORCE on b, SET ROLE + RESUME on a, SET ROLE / 5 s / RESUME on c; then back.
	forcedHistory := func(k *sqltest.Case, ins []*sqltest.Instance) {
		forced := func(from, to *sqltest.Instance) {
			_ = k.Run(from, "history: OFFLINE", OfflineSQL(k.AG))
			sqltest.Poll(10*time.Second, func() (bool, string) { r := roleOf(k.Env, from, k.AG); return r != rolePRIMARY, r })
			_ = k.Run(to, "history: FORCE_FAILOVER_ALLOW_DATA_LOSS", ForceFailoverSQL(k.AG))
			for _, in := range ins {
				if in == to {
					continue
				}
				_ = k.Run(in, "history: SET (ROLE = SECONDARY)", SetRoleSecondarySQL(k.AG))
			}
			time.Sleep(5 * time.Second)
			for _, in := range ins {
				if in != to {
					_ = k.Run(in, "history: RESUME", UnguardedResumeSQL(k.Database))
				}
			}
			rest := []*sqltest.Instance{}
			for _, in := range ins {
				if in != to {
					rest = append(rest, in)
				}
			}
			_, ok, st := sqltest.Poll(60*time.Second, synced(k.Env, to, k.AG, rest...))
			k.Note("history: forced move %s -> %s healthy again: %v (%s)", from.Member, to.Member, ok, st)
		}
		forced(ins[0], ins[1])
		forced(ins[1], ins[0])
	}
	// The third replica removed and added back (ADD REPLICA + JOIN + automatic seeding).
	readdHistory := func(k *sqltest.Case, ins []*sqltest.Instance) {
		third := ins[2]
		_ = k.Run(ins[0], "history: REMOVE REPLICA (third)", externalCluster+fmt.Sprintf("ALTER AVAILABILITY GROUP %s REMOVE REPLICA ON %s;", quoteName(k.AG), quoteString(third.Container)))
		_ = k.Run(third, "history: drop the third replica's group and copy", fmt.Sprintf(
			"IF EXISTS (SELECT 1 FROM sys.availability_groups WHERE name = N'%[2]s') DROP AVAILABILITY GROUP [%[2]s];\nIF DB_ID(N'%[1]s') IS NOT NULL DROP DATABASE [%[1]s];", k.Database, k.AG))
		def := replicaDefs(k.Env, []*sqltest.Instance{third})[0]
		_ = k.Run(ins[0], "history: ADD REPLICA (third)", externalCluster+fmt.Sprintf(
			"ALTER AVAILABILITY GROUP %s ADD REPLICA ON %s WITH (ENDPOINT_URL = %s, AVAILABILITY_MODE = SYNCHRONOUS_COMMIT, FAILOVER_MODE = EXTERNAL, SEEDING_MODE = AUTOMATIC, SECONDARY_ROLE (ALLOW_CONNECTIONS = NO));",
			quoteName(k.AG), quoteString(def.ServerName), quoteString(def.EndpointURL)))
		_ = k.Run(third, "history: JOIN (third)", JoinSQL(k.AG))
		if roleOf(k.Env, third, k.AG) == roleRESOLVING {
			_ = k.Run(third, "history: SET (ROLE = SECONDARY)", SetRoleSecondarySQL(k.AG))
		}
		_, ok, st := sqltest.Poll(60*time.Second, synced(k.Env, ins[0], k.AG, ins[1:]...))
		k.Note("history: third replica re-added and SYNCHRONIZED: %v (%s)", ok, st)
	}
	cases := []fbCase{
		{id: "FBa three replicas, REQUIRED 1, healthy", replicas: 3, required: 1, dbs: 1},
		{id: "FBb two replicas, REQUIRED 1, healthy", replicas: 2, required: 1, dbs: 1},
		{id: "FBc two replicas, REQUIRED 0, healthy", replicas: 2, required: 0, dbs: 1},
		{id: "FBd three replicas, REQUIRED 0, healthy", replicas: 3, required: 0, dbs: 1},
		{id: "FBe1 three replicas, REQUIRED 1, third replica suspended", replicas: 3, required: 1, dbs: 1, before: suspendThird},
		{id: "FBe2 three replicas, REQUIRED 1, third replica disconnected", replicas: 3, required: 1, dbs: 1, before: cutThird},
		{id: "FBf three replicas, REQUIRED 1, old primary paused (docker pause) at FAILOVER", replicas: 3, required: 1, dbs: 1, before: pauseOld},
		{id: "FBg1 three replicas, REQUIRED 1, old primary's endpoint stopped before FAILOVER", replicas: 3, required: 1, dbs: 1, before: stopEndpointOld},
		{id: "FBg2 three replicas, REQUIRED 1, old primary cut from its peers before FAILOVER", replicas: 3, required: 1, dbs: 1, before: cutOld},
		{id: "FBh two replicas, REQUIRED 0, old primary restarted concurrently with FAILOVER (the incident)", replicas: 2, required: 0, dbs: 1, during: restartOld},
		{id: "FBh3 three replicas, REQUIRED 1, old primary restarted concurrently with FAILOVER", replicas: 3, required: 1, dbs: 1, during: restartOld},
		{id: "FBi two replicas, REQUIRED 0, ten databases in one group", replicas: 2, required: 0, dbs: 10},
		{id: "FBi-h two replicas, REQUIRED 0, ten databases, old primary restarted concurrently", replicas: 2, required: 0, dbs: 10, during: restartOld},
		{id: "FBj three replicas, REQUIRED 1, FAILOVER without the external_cluster session context", replicas: 3, required: 1, dbs: 1, noCtx: true},
		{id: "FBk three replicas, REQUIRED 1, healthy after two forced promotions (move.go order)", replicas: 3, required: 1, dbs: 1, history: forcedHistory},
		{id: "FBl three replicas, REQUIRED 1, healthy after the third replica was removed and re-added", replicas: 3, required: 1, dbs: 1, history: readdHistory},
	}
	for n, c := range cases {
		t.Run(fmt.Sprintf("case-%02d", n), func(t *testing.T) {
			runFailoverBoundary(t, e, ins[:c.replicas], c, n)
		})
	}
}

func runFailoverBoundary(t *testing.T, e *sqltest.Env, ins []*sqltest.Instance, c fbCase, n int) {
	old, target := ins[0], ins[1]
	var third *sqltest.Instance
	if len(ins) > 2 {
		third = ins[2]
	}
	base := fmt.Sprintf("OMS_ItestFB%02d", n)
	dbs := []string{base}
	for i := 1; i < c.dbs; i++ {
		dbs = append(dbs, fmt.Sprintf("%s_%02d", base, i))
	}
	ag := DefaultAGName(base)
	k := e.NewCase(t, c.id, ag, base, true)
	for _, in := range ins {
		in.Heal(t)
	}
	cleanupGroup(e.Instances, ag, base)
	for _, d := range dbs[1:] {
		cleanupGroup(e.Instances, ag, d)
	}
	t.Cleanup(func() {
		for _, in := range ins {
			in.Heal(t)
		}
		cleanupGroup(e.Instances, ag, base)
		for _, d := range dbs[1:] {
			cleanupGroup(e.Instances, ag, d)
		}
	})
	for _, d := range dbs {
		createDatabase(t, old, d, 0)
	}
	create := CreateGroupSQL(ag, base, false, "Automatic", false, replicaDefs(e, ins))
	if len(dbs) > 1 {
		list := make([]string, 0, len(dbs))
		for _, d := range dbs {
			list = append(list, quoteName(d))
		}
		create = strings.Replace(create, "FOR DATABASE "+quoteName(base), "FOR DATABASE "+strings.Join(list, ", "), 1)
	}
	k.Must(old, "CREATE AVAILABILITY GROUP", create)
	for _, in := range ins[1:] {
		k.Must(in, "JOIN", JoinSQL(ag))
		if roleOf(e, in, ag) == roleRESOLVING {
			k.Must(in, "SET (ROLE = SECONDARY) after JOIN", SetRoleSecondarySQL(ag))
		}
	}
	k.WaitFor("all secondaries SYNCHRONIZED", 4*time.Minute, synced(e, old, ag, ins[1:]...))
	if c.required > 0 {
		k.Must(old, fmt.Sprintf("REQUIRED=%d", c.required), SetRequiredSQL(ag, c.required))
	}
	if c.history != nil {
		c.history(k, ins)
		k.Step("after the history, before the writer", ins...)
	}
	w := sqltest.NewWriter(base, 0, func() (sqltest.Conn, bool) { return old.Conn(), true })
	w.Start()
	defer w.Stop()
	time.Sleep(2 * time.Second)

	var undo func()
	if c.before != nil {
		undo = c.before(k, old, target, third)
	}
	k.Step("before FAILOVER", ins...)
	stmt := externalCluster + fmt.Sprintf("ALTER AVAILABILITY GROUP %s FAILOVER;", quoteName(ag))
	if c.noCtx {
		stmt = fmt.Sprintf("ALTER AVAILABILITY GROUP %s FAILOVER;", quoteName(ag))
	}
	done := make(chan struct{})
	if c.during != nil {
		go func() { defer close(done); c.during(k, old) }()
	} else {
		close(done)
	}
	failAt := time.Now()
	err := k.RunWithin(target, "FAILOVER (non-forced) on the target", stmt, 60*time.Second)
	k.Number("FAILOVER", "%s", sqltest.Describe(err))
	<-done
	if undo != nil {
		undo()
	}
	if c.during != nil {
		_ = old.WaitReady(3 * time.Minute)
	}
	time.Sleep(5 * time.Second)
	v := k.Step("5 s after FAILOVER (and after undoing the fault)", ins...)
	roles := []string{}
	prims := 0
	for _, x := range v {
		roles = append(roles, fmt.Sprintf("%s=%s seq %s", x.Member, orUnreadable(x), x.Sequence))
		if x.LocalRole == rolePRIMARY {
			prims++
		}
	}
	k.Number("roles and sequence numbers after FAILOVER", "%s", strings.Join(roles, ", "))
	wo := sqltest.ProbeWrite(old.Conn(), base, 50_000_000, 4*time.Second)
	wt := sqltest.ProbeWrite(target.Conn(), base, 60_000_000, 4*time.Second)
	k.Number("write on the old primary after FAILOVER", "%s", wo.String())
	k.Number("write on the target after FAILOVER", "%s", wt.String())
	var firstOnTarget time.Duration
	for _, a := range w.Acks() {
		if a.At.After(failAt) {
			firstOnTarget = a.At.Sub(failAt)
			break
		}
	}
	_ = firstOnTarget
	demoted := roleOf(e, old, ag) != rolePRIMARY && roleOf(e, target, ag) == rolePRIMARY
	k.Number("old primary demoted and target PRIMARY", "%v (PRIMARY count %d)", demoted, prims)
	rest := []*sqltest.Instance{}
	for _, in := range ins {
		if in != target {
			rest = append(rest, in)
		}
	}
	ok, st := synced(e, target, ag, rest...)()
	if !ok && demoted {
		_, ok, st = sqltest.Poll(20*time.Second, synced(e, target, ag, rest...))
	}
	k.Number("all replicas SYNCHRONIZED under the target without further statements", "%v (%s)", ok, st)
	if !demoted || !ok {
		fbRecover(k, ins, target, dbs)
	}
	k.Step("end", ins...)
	w.Stop()
	if roleOf(e, target, ag) == rolePRIMARY {
		before := []sqltest.Ack{}
		for _, a := range w.Acks() {
			if a.At.Before(failAt) {
				before = append(before, a)
			}
		}
		missing, _, merr := sqltest.Missing(target.Conn(), base, before)
		k.Number("acknowledged writes (before FAILOVER) missing on the target", "%d of %d (%s)", len(missing), len(before), sqltest.Describe(merr))
	}
	k.Observed(fmt.Sprintf("FAILOVER %s; demoted %v; all SYNCHRONIZED %v; %s", sqltest.Describe(err), demoted, ok, strings.Join(roles, ", ")))
}

func orUnreadable(v sqltest.MemberView) string {
	if v.Err != "" {
		return "unreadable"
	}
	if !v.GroupPresent {
		return "no group"
	}
	return v.LocalRole
}

// fbRecover walks a recovery ladder and records every step: SET ROLE on every non-target member
// that is not SECONDARY; OFFLINE, wait 16 s, SET ROLE on a member still PRIMARY; RESUME (with SET
// ROLE when still suspended) everywhere; finally an instance restart of a member that is still not
// a synchronizing secondary.
func fbRecover(k *sqltest.Case, ins []*sqltest.Instance, target *sqltest.Instance, dbs []string) {
	e, ag := k.Env, k.AG
	if roleOf(e, target, ag) != rolePRIMARY {
		k.Note("recovery: the target %s is not PRIMARY (%q); FORCE_FAILOVER on it", target.Member, roleOf(e, target, ag))
		_ = k.Run(target, "recovery: FORCE_FAILOVER_ALLOW_DATA_LOSS on the target", ForceFailoverSQL(ag))
		time.Sleep(3 * time.Second)
	}
	resumeDBs := func(in *sqltest.Instance, what string) {
		for _, d := range dbs {
			_ = k.Run(in, what+" "+d, UnguardedResumeSQL(d))
		}
	}
	for _, in := range ins {
		if in == target {
			continue
		}
		r := roleOf(e, in, ag)
		if r == rolePRIMARY {
			err := k.Run(in, "recovery: SET (ROLE = SECONDARY) on a member still PRIMARY", SetRoleSecondarySQL(ag))
			k.Number("recovery: SET ROLE on the member still PRIMARY", "%s", sqltest.Describe(err))
			if roleOf(e, in, ag) == rolePRIMARY {
				_ = k.Run(in, "recovery: OFFLINE on it", OfflineSQL(ag))
				time.Sleep(16 * time.Second)
				err = k.Run(in, "recovery: SET (ROLE = SECONDARY) 16 s after OFFLINE", SetRoleSecondarySQL(ag))
				k.Number("recovery: SET ROLE 16 s after OFFLINE", "%s", sqltest.Describe(err))
			}
		} else if r == roleRESOLVING {
			err := k.Run(in, "recovery: SET (ROLE = SECONDARY) on a RESOLVING member", SetRoleSecondarySQL(ag))
			k.Number("recovery: SET ROLE on RESOLVING "+in.Member, "%s", sqltest.Describe(err))
		}
		resumeDBs(in, "recovery: RESUME")
	}
	rest := []*sqltest.Instance{}
	for _, in := range ins {
		if in != target {
			rest = append(rest, in)
		}
	}
	ok := resumeAll(k, target, rest)
	d, synced1, st := sqltest.Poll(20*time.Second, synced(e, target, ag, rest...))
	k.Number("recovery by statements: all SYNCHRONIZED", "%v after %s (%s; resume %v)", synced1, d.Round(time.Second), st, ok)
	if synced1 {
		return
	}
	for _, in := range rest {
		if row := e.Observe(target, ag, k.Database).Row(in.Member); row.SyncState == stateSYNCED && !row.Suspended {
			continue
		}
		k.Note("recovery: restarting %s", in.Member)
		_ = in.Stop()
		_ = in.Start()
		_ = in.WaitReady(3 * time.Minute)
		if roleOf(e, in, ag) == roleRESOLVING {
			_ = k.Run(in, "recovery: SET (ROLE = SECONDARY) after the restart", SetRoleSecondarySQL(ag))
		}
		resumeDBs(in, "recovery: RESUME after the restart")
	}
	resumeAll(k, target, rest)
	d, synced2, st := sqltest.Poll(60*time.Second, synced(e, target, ag, rest...))
	k.Number("recovery after instance restart: all SYNCHRONIZED", "%v after %s (%s)", synced2, d.Round(time.Second), st)
}
