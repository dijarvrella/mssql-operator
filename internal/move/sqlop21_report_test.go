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

package move

import (
	"context"
	"strings"
	"testing"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
)

// reportSQL answers the old group's state and each history host's copy (by host).
type reportSQL struct {
	*fakeSQL
	group *GroupInfo
	dbs   map[string]*SourceDB
}

func (s reportSQL) GroupInfo(context.Context, Target, string) (*GroupInfo, error) {
	return s.group, nil
}

func (s reportSQL) SourceDatabase(_ context.Context, t Target, _ string) (*SourceDB, error) {
	return s.dbs[t.Host], nil
}

// SQLOP-21 (f), dev rollback of move 3: the old group's report listed oms-ag-1, the old group's
// PRIMARY, as an "old secondary" whose copy would fail automatic seeding. Each history host is
// described by its current role in the old group.
func TestOldGroupReportTakesRolesFromTheGroup(t *testing.T) {
	s := reportSQL{
		group: &GroupInfo{Required: 1, Replicas: []ReplicaInfo{{Server: "oms-ag-1", Role: rolePRIMARY, SeedingMode: "AUTOMATIC"}, {Server: "oms-ag-0", Role: "SECONDARY", SeedingMode: "AUTOMATIC"}}},
		dbs: map[string]*SourceDB{
			"10.9.0.1": {Exists: true, State: stateONLINE, Group: "OMS_AG", GroupRole: rolePRIMARY, Server: "oms-ag-1"},
			"10.9.0.2": {Exists: true, State: stateRESTORING, Server: "OMS-AG-0"},
		},
	}
	r := &Reconciler{SQL: s}
	st := &state{
		mv:       &sqlv1alpha1.SQLDatabaseMove{Spec: sqlv1alpha1.SQLDatabaseMoveSpec{DatabaseName: "OMS_DevSmall2"}},
		others:   []Target{{Host: "10.9.0.1"}, {Host: "10.9.0.2"}},
		endpoint: SourceEndpoint{HistoryHosts: []string{"oms-ag-1.sql-ag:1433", "oms-ag-0.sql-ag:1433"}},
	}
	rep, err := r.oldGroupReport(context.Background(), st, "OMS_AG")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(rep, "old secondary oms-ag-1") || !strings.Contains(rep, "old group primary oms-ag-1.sql-ag:1433 (oms-ag-1)") ||
		!strings.Contains(rep, "it is the primary, the ADD DATABASE runs there") {
		t.Fatalf("the primary must be named as the primary: %s", rep)
	}
	if !strings.Contains(rep, "old secondary oms-ag-0.sql-ag:1433 (OMS-AG-0) holds a copy of OMS_DevSmall2, RESTORING") || !strings.Contains(rep, "automatic seeding to it will fail") {
		t.Fatalf("the secondary's copy must be reported (server names compared without case): %s", rep)
	}
}
