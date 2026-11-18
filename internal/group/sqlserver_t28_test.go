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

// T28 (OBSERVATION): a basic availability group (CLUSTER_TYPE = EXTERNAL, BASIC) with two
// replicas on the Standard edition: every statement the operator would send in Standard mode,
// recorded with its outcome. Runs only when the containers run a Standard edition
// (MSSQL_PID=StandardDeveloper in the workflow's standard job).

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/dijarvrella/mssql-operator/internal/instanceset"
	"github.com/dijarvrella/mssql-operator/internal/sqltest"
)

func TestSQLServerT28BasicGroupStandard(t *testing.T) {
	e := sqltest.Load(t)
	if e.Enterprise() {
		t.Skip("T28 runs on the Standard edition containers")
	}
	ins := e.Need(t, 2)[:2]
	a, b := ins[0], ins[1]
	const database = "OMS_ItestT28"
	ag := DefaultAGName(database)
	k := e.NewCase(t, "T28 basic group on EXTERNAL with "+e.Edition, ag, database, true)
	info, err := instanceset.TDSClient{}.Probe(t.Context(), tgt(a))
	k.Note("edition reported by SQL Server: %q %s (%s)", info.Edition, info.ProductVersion, sqltest.Describe(err))
	k.Number("edition", "%s", info.Edition)
	cleanupGroup(e.Instances, ag, database)
	t.Cleanup(func() { cleanupGroup(e.Instances, ag, database) })
	configureEndpoints(t, e.Instances)
	createDatabase(t, a, database, 5)

	outcomes := []string{}
	step := func(in *sqltest.Instance, what, batch string) error {
		err := k.Run(in, what, batch)
		outcomes = append(outcomes, fmt.Sprintf("%s: %s", what, sqltest.Describe(err)))
		k.Number(what, "%s", sqltest.Describe(err))
		return err
	}
	if err := step(a, "CREATE (BASIC)", CreateGroupSQL(ag, database, true, "Automatic", false, replicaDefs(e, ins))); err != nil {
		k.Observed("CREATE AVAILABILITY GROUP ... BASIC with CLUSTER_TYPE = EXTERNAL refused: " + sqltest.Describe(err))
		return
	}
	_ = step(b, "JOIN", JoinSQL(ag))
	if e.Role(b, ag) == roleRESOLVING {
		_ = step(b, "SET ROLE after JOIN", SetRoleSecondarySQL(ag))
	}
	d, ok, last := sqltest.Poll(3*time.Minute, synced(e, a, ag, b))
	k.Number("b SYNCHRONIZED by automatic seeding", "%v after %s (%s)", ok, d.Round(time.Second), last)
	k.Step("basic group after join", ins...)
	_ = step(a, "REQUIRED=1", SetRequiredSQL(ag, 1))
	_ = step(a, "REQUIRED=0", SetRequiredSQL(ag, 0))
	_ = step(a, "REQUIRED=1 again", SetRequiredSQL(ag, 1))
	w := sqltest.ProbeWrite(a.Conn(), database, 1_000, 10*time.Second)
	k.Number("write with REQUIRED=1", "%s", w.String())
	// Planned move as move.go sequences it.
	_ = step(a, "OFFLINE", OfflineSQL(ag))
	_, _, r := sqltest.Poll(30*time.Second, func() (bool, string) { r := e.Role(a, ag); return r != rolePRIMARY, r })
	k.Note("a after OFFLINE: %s", r)
	_ = step(b, "FORCE_FAILOVER_ALLOW_DATA_LOSS", ForceFailoverSQL(ag))
	_ = step(a, "SET (ROLE = SECONDARY)", SetRoleSecondarySQL(ag))
	_ = step(a, "RESUME", ResumeSQL(database))
	d, ok, last = sqltest.Poll(2*time.Minute, synced(e, b, ag, a))
	k.Number("a SYNCHRONIZED under b", "%v after %s (%s)", ok, d.Round(time.Second), last)
	w = sqltest.ProbeWrite(b.Conn(), database, 2_000, 10*time.Second)
	k.Number("write on b after the move", "%s", w.String())
	k.Step("after the planned move a -> b", ins...)
	k.Observed(strings.Join(outcomes, "; "))
}
