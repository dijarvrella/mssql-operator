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
	"reflect"

	"github.com/dijarvrella/mssql-operator/internal/sqltest"
)

// preSQLOP33SnapshotSQL is the member check as it was before the availability group views were
// read into table variables (6b1c81d): the views joined to each other directly.
const preSQLOP33SnapshotSQL = checkSessionSQL + `SELECT d.name, d.state_desc, d.recovery_model_desc,
       CAST(CASE WHEN d.group_database_id IS NULL THEN 0 ELSE 1 END AS bit),
       ISNULL(CAST(DATABASEPROPERTYEX(d.name, 'Updateability') AS nvarchar(20)), N''),
       CAST(CASE WHEN rs.last_log_backup_lsn IS NULL THEN 0 ELSE 1 END AS bit),
       d.is_trustworthy_on, d.is_db_chaining_on,
       ISNULL((SELECT SUM(CAST(mf.size AS bigint)) * 8 / 1024 FROM sys.master_files mf WHERE mf.database_id = d.database_id), 0)
FROM sys.databases d
LEFT JOIN sys.database_recovery_status rs ON rs.database_id = d.database_id
WHERE d.database_id > 4;
SELECT ag.name, CAST(ag.sequence_number AS nvarchar(30)),
       CAST(ISNULL(ag.required_synchronized_secondaries_to_commit, 0) AS int),
       ISNULL(rs.role_desc, N''), CONVERT(nvarchar(40), ag.group_id)
FROM sys.availability_groups ag
LEFT JOIN sys.dm_hadr_availability_replica_states rs ON rs.group_id = ag.group_id AND rs.is_local = 1;
SELECT ag.name, ar.replica_server_name, CAST(ISNULL(ars.is_local, 0) AS bit),
       ISNULL(ars.role_desc, N''), ISNULL(ars.connected_state_desc, N''),
       ISNULL(drs.synchronization_state_desc, N''), CAST(ISNULL(drs.is_suspended, 0) AS bit),
       ISNULL(CAST(drs.last_hardened_lsn AS nvarchar(40)), N''),
       ISNULL(CAST(drs.end_of_log_lsn AS nvarchar(40)), N''),
       ISNULL(drs.suspend_reason_desc, N''), ISNULL(drs.database_state_desc, N''),
       CAST(ISNULL(ar.session_timeout, 0) AS int), ISNULL(ar.availability_mode_desc, N'')
FROM sys.availability_groups ag
JOIN sys.availability_replicas ar ON ar.group_id = ag.group_id
LEFT JOIN sys.dm_hadr_availability_replica_states ars ON ars.replica_id = ar.replica_id
LEFT JOIN sys.dm_hadr_database_replica_states drs ON drs.replica_id = ar.replica_id;
SELECT ag.name, ar.replica_server_name, ISNULL(s.current_state, N''),
       CONVERT(nvarchar(30), DATEADD(minute, -DATEPART(TZOFFSET, SYSDATETIMEOFFSET()), s.start_time), 126)
FROM sys.dm_hadr_automatic_seeding s
JOIN sys.availability_groups ag ON ag.group_id = s.ag_id
JOIN sys.availability_replicas ar ON ar.replica_id = s.ag_remote_replica_id
WHERE s.is_source = 1 AND s.completion_time IS NULL AND s.start_time > DATEADD(minute, -120, SYSDATETIME());
SELECT login_name, COUNT(*) FROM sys.dm_exec_sessions WHERE is_user_process = 1 GROUP BY login_name;
SELECT CONVERT(int, c.is_enabled),
       ISNULL(OBJECT_SCHEMA_NAME(d.classifier_function_id) + N'.' + OBJECT_NAME(d.classifier_function_id), N''),
       ISNULL(OBJECT_DEFINITION(d.classifier_function_id), N''),
       CONVERT(int, d.is_reconfiguration_pending)
FROM sys.resource_governor_configuration AS c CROSS JOIN sys.dm_resource_governor_configuration AS d;
SELECT g.name, p.name FROM sys.dm_resource_governor_workload_groups AS g
JOIN sys.dm_resource_governor_resource_pools AS p ON p.pool_id = g.pool_id WHERE g.group_id > 2;
SELECT CONVERT(nvarchar(30), SYSUTCDATETIME(), 126);`

// compareCheckBatches runs the member check and the pre-SQLOP-33 batch on in and requires the same
// snapshot (databases, groups with their replicas and seeding, Resource Governor), so the table
// variable form reads exactly what the direct joins read (SQLOP-33).
func compareCheckBatches(k *sqltest.Case, in *sqltest.Instance, what string) {
	ctx := context.Background()
	db, err := open(tgt(in), "master")
	if err != nil {
		k.Stop("open: " + err.Error())
	}
	defer func() { _ = db.Close() }()
	conn, err := db.Conn(ctx)
	if err != nil {
		k.Stop("conn: " + err.Error())
	}
	defer func() { _ = conn.Close() }()
	read := func(batch string) *MemberSnapshot {
		s, err := readBatch(ctx, conn, batch)
		if err != nil {
			k.Stop(what + ": " + err.Error())
		}
		return s
	}
	// times, session counts and, under the T03 writer, the log positions move between the two reads:
	// a log position is compared as present or not
	now, before := lsnShape(read(SnapshotSQL)), lsnShape(read(preSQLOP33SnapshotSQL))
	if !reflect.DeepEqual(now.Groups, before.Groups) || !reflect.DeepEqual(now.Databases, before.Databases) ||
		!reflect.DeepEqual(now.RG, before.RG) {
		k.Failf("%s: the member check reads %s, the direct joins %s", what, describeGroups(now), describeGroups(before))
		return
	}
	k.Number("member check = direct joins "+what, "%d groups, %d databases", len(now.Groups), len(now.Databases))
}

// lsnShape replaces each replica's log positions with whether it has one.
func lsnShape(s *MemberSnapshot) *MemberSnapshot {
	for _, g := range s.Groups {
		for n, r := range g.Replicas {
			r.LastHardened, r.EndOfLog = present(r.LastHardened), present(r.EndOfLog)
			g.Replicas[n] = r
		}
	}
	return s
}

func present(v string) string {
	if v == "" {
		return ""
	}
	return "set"
}

func describeGroups(s *MemberSnapshot) string {
	out := ""
	for n, g := range s.Groups {
		out += fmt.Sprintf("[%s %+v]", n, *g)
	}
	return out
}
