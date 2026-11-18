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

// Trap observations (design 3.7 and the incident history): statements the operator must never
// send or that SQL Server refuses, recorded with their error numbers and the state they leave.
// Each case builds its own small group so they do not depend on each other. None of them fails the
// job: they document SQL Server.

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/dijarvrella/mssql-operator/internal/sqltest"
)

func trapMembers(t *testing.T, e *sqltest.Env) []*sqltest.Instance {
	if !e.Enterprise() {
		t.Skip("the trap observations run on the Enterprise containers")
	}
	if len(e.Instances) >= 3 {
		return e.Instances[:3]
	}
	return e.Need(t, 2)
}

func trapCase(t *testing.T, e *sqltest.Env, id, database string, ins []*sqltest.Instance) *sqltest.Case {
	ag := DefaultAGName(database)
	k := e.NewCase(t, id, ag, database, true)
	setupGroup(k, ins, 0, 1)
	return k
}

func TestSQLServerTraps(t *testing.T) {
	e := sqltest.Load(t)
	ins := trapMembers(t, e)
	configureEndpoints(t, e.Instances)
	p, s := ins[0], ins[1]

	t.Run("set-role-secondary-on-primary", func(t *testing.T) {
		k := trapCase(t, e, "TR1 SET (ROLE = SECONDARY) on a healthy primary", "OMS_ItestTR1", ins)
		err := k.Run(p, "SET (ROLE = SECONDARY) on the PRIMARY", SetRoleSecondarySQL(k.AG))
		k.Number("SET ROLE = SECONDARY on a primary", "%s", sqltest.Describe(err))
		time.Sleep(2 * time.Second)
		k.Step("after SET ROLE on the primary", ins...)
		// Is an unguarded RESUME harmless on a secondary that is not suspended?
		err2 := k.Run(s, "RESUME (unguarded) on a SYNCHRONIZED, not suspended secondary", UnguardedResumeSQL(k.Database))
		k.Number("unguarded RESUME on a not-suspended secondary", "%s", sqltest.Describe(err2))
		_ = k.Run(p, "RESUME (unguarded) on the primary", UnguardedResumeSQL(k.Database))
		k.Observed("SET (ROLE = SECONDARY) on a primary: " + sqltest.Describe(err))
	})

	t.Run("required-without-session-context", func(t *testing.T) {
		k := trapCase(t, e, "TR2 REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT without the external_cluster session context", "OMS_ItestTR2", ins)
		err := k.Run(p, "REQUIRED=0 without session context", strings.TrimPrefix(SetRequiredSQL(k.AG, 0), externalCluster))
		k.Number("REQUIRED change without external_cluster", "%s", sqltest.Describe(err))
		err2 := k.Run(p, "REQUIRED=1 with session context", SetRequiredSQL(k.AG, 1))
		k.Number("REQUIRED change with external_cluster", "%s", sqltest.Describe(err2))
		err3 := k.Run(p, "OFFLINE without session context", strings.TrimPrefix(OfflineSQL(k.AG), externalCluster))
		k.Number("OFFLINE without external_cluster", "%s", sqltest.Describe(err3))
		k.Step("after the statements", ins...)
		k.Observed(fmt.Sprintf("without session context: REQUIRED %s; OFFLINE %s", sqltest.Describe(err), sqltest.Describe(err3)))
	})

	t.Run("offline-and-back", func(t *testing.T) {
		k := trapCase(t, e, "TR3 OFFLINE on the only primary, and what brings it back", "OMS_ItestTR3", ins)
		_ = k.Run(p, "OFFLINE", OfflineSQL(k.AG))
		time.Sleep(2 * time.Second)
		k.Step("after OFFLINE on the primary", ins...)
		probe := sqltest.ProbeWrite(p.Conn(), k.Database, 1_000_000, 3*time.Second)
		k.Number("write on the OFFLINE (RESOLVING) old primary", "%s", probe.String())
		err := k.Run(p, "SET (ROLE = SECONDARY) on the RESOLVING old primary (nobody PRIMARY)", SetRoleSecondarySQL(k.AG))
		k.Number("SET ROLE = SECONDARY while nobody is PRIMARY", "%s", sqltest.Describe(err))
		k.Step("after SET ROLE while nobody is PRIMARY", ins...)
		err = k.Run(p, "FORCE_FAILOVER_ALLOW_DATA_LOSS on the same replica", ForceFailoverSQL(k.AG))
		k.Number("FORCE_FAILOVER on the replica that went OFFLINE", "%s", sqltest.Describe(err))
		time.Sleep(2 * time.Second)
		k.Step("after FORCE_FAILOVER on the same replica", ins...)
		for _, o := range ins[1:] {
			followUp(k, o)
		}
		resumeAll(k, p, ins[1:])
		probe = sqltest.ProbeWrite(p.Conn(), k.Database, 2_000_000, 20*time.Second)
		k.Number("write after FORCE on the same replica + follow-up", "%s", probe.String())
		d, ok, last := sqltest.Poll(90*time.Second, synced(e, p, k.AG, ins[1:]...))
		k.Number("SYNCHRONIZED again", "%v after %s (%s)", ok, d.Round(time.Second), last)
		k.Step("end", ins...)
		k.Observed("OFFLINE leaves the replica RESOLVING; FORCE_FAILOVER on it: " + sqltest.Describe(err))
	})

	t.Run("non-forced-failover-epoch-trap", func(t *testing.T) {
		k := trapCase(t, e, "TR4 plain FAILOVER on the target without demoting the old primary (incident 2026-10-01)", "OMS_ItestTR4", ins)
		err := k.Run(s, "FAILOVER (non-forced) on the target", externalCluster+fmt.Sprintf("ALTER AVAILABILITY GROUP %s FAILOVER;", quoteName(k.AG)))
		k.Number("non-forced FAILOVER on the target", "%s", sqltest.Describe(err))
		time.Sleep(3 * time.Second)
		views := k.Step("after FAILOVER on the target", ins...)
		roles := []string{}
		for _, v := range views {
			roles = append(roles, fmt.Sprintf("%s=%s seq %s", v.Member, v.LocalRole, v.Sequence))
		}
		rolesText := strings.Join(roles, ", ")
		k.Number("roles and sequence numbers after non-forced FAILOVER", "%s", rolesText)
		wp := sqltest.ProbeWrite(p.Conn(), k.Database, 3_000_000, 5*time.Second)
		ws := sqltest.ProbeWrite(s.Conn(), k.Database, 4_000_000, 5*time.Second)
		k.Number("write on the old primary after it", "%s", wp.String())
		k.Number("write on the target after it", "%s", ws.String())
		// The incident sequence: who refuses SET (ROLE = SECONDARY)?
		if roleOf(e, s, k.AG) == rolePRIMARY && roleOf(e, p, k.AG) == rolePRIMARY {
			err = k.Run(s, "SET (ROLE = SECONDARY) on the promoted target (higher sequence)", SetRoleSecondarySQL(k.AG))
			k.Number("SET ROLE = SECONDARY on the higher-sequence primary", "%s", sqltest.Describe(err))
			k.Step("after SET ROLE on the promoted target", ins...)
		}
		if roleOf(e, p, k.AG) == rolePRIMARY {
			err = k.Run(p, "SET (ROLE = SECONDARY) on the old primary", SetRoleSecondarySQL(k.AG))
			k.Number("SET ROLE = SECONDARY on the old primary (still PRIMARY)", "%s", sqltest.Describe(err))
			k.Step("after SET ROLE on the old primary", ins...)
			if roleOf(e, p, k.AG) == rolePRIMARY {
				_ = k.Run(p, "OFFLINE on the old primary (design 3.7)", OfflineSQL(k.AG))
				time.Sleep(2 * time.Second)
				err = k.Run(p, "SET (ROLE = SECONDARY) after OFFLINE", SetRoleSecondarySQL(k.AG))
				k.Number("SET ROLE = SECONDARY on the old primary after OFFLINE", "%s", sqltest.Describe(err))
			}
		}
		prim := primaryAmong(e, k.AG, ins)
		for _, in := range ins {
			if in != prim {
				followUp(k, in)
			}
		}
		if prim != nil {
			rest := []*sqltest.Instance{}
			for _, in := range ins {
				if in != prim {
					rest = append(rest, in)
				}
			}
			resumeAll(k, prim, rest)
			d, ok, last := sqltest.Poll(90*time.Second, synced(e, prim, k.AG, rest...))
			k.Number("SYNCHRONIZED again under "+prim.Member, "%v after %s (%s)", ok, d.Round(time.Second), last)
		}
		k.Step("end", ins...)
		k.Observed("non-forced FAILOVER on an EXTERNAL group: " + rolesText)
	})

	t.Run("paused-primary", func(t *testing.T) {
		k := trapCase(t, e, "TR5 primary frozen 20 s (docker pause), no promotion, then thawed", "OMS_ItestTR5", ins)
		t.Cleanup(func() { p.Heal(t) })
		if err := p.Pause(); err != nil {
			k.Stop("pause: " + err.Error())
		}
		time.Sleep(12 * time.Second)
		k.Step("+12 s frozen (secondaries' view)", ins...)
		time.Sleep(8 * time.Second)
		if err := p.Unpause(); err != nil {
			k.Stop("unpause: " + err.Error())
		}
		probe := sqltest.ProbeWrite(p.Conn(), k.Database, 5_000_000, 30*time.Second)
		k.Number("write on the thawed primary", "%s", probe.String())
		d, ok, last := sqltest.Poll(2*time.Minute, synced(e, p, k.AG, ins[1:]...))
		k.Number("SYNCHRONIZED again after thaw", "%v after %s (%s)", ok, d.Round(time.Second), last)
		k.Step("after thaw", ins...)
		k.Observed("frozen primary without promotion: " + probe.String())
	})
}

// primaryAmong returns the only member reporting PRIMARY, or nil.
func primaryAmong(e *sqltest.Env, ag string, ins []*sqltest.Instance) *sqltest.Instance {
	var out *sqltest.Instance
	for _, in := range ins {
		if roleOf(e, in, ag) == rolePRIMARY {
			if out != nil {
				return nil
			}
			out = in
		}
	}
	return out
}
