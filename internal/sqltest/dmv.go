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

package sqltest

import (
	"context"
	"strings"
	"sync"
	"time"
)

// ReplicaRow is one replica of the group as one member sees it (sys.availability_replicas joined
// with the replica and database replica state DMVs). NULL is kept as "NULL".
type ReplicaRow struct {
	Server        string `json:"server"`
	Replica       string `json:"replica"` // member name
	IsLocal       bool   `json:"isLocal"`
	Role          string `json:"role"`
	OpState       string `json:"operationalState"`
	Connected     string `json:"connectedState"`
	Health        string `json:"synchronizationHealth"`
	SyncState     string `json:"synchronizationState"`
	Suspended     bool   `json:"suspended"`
	SuspendReason string `json:"suspendReason"`
	LastHardened  string `json:"lastHardenedLsn"`
	EndOfLog      string `json:"endOfLogLsn"`
	LastCommit    string `json:"lastCommitLsn"`
	LastReceived  string `json:"lastReceivedLsn"`
	DBState       string `json:"databaseState"`
}

// MemberView is everything one member reports about one group at one moment.
type MemberView struct {
	Member        string       `json:"member"`
	At            time.Time    `json:"at"`
	Err           string       `json:"error,omitempty"`
	GroupPresent  bool         `json:"groupPresent"`
	Sequence      string       `json:"sequenceNumber"`
	Required      string       `json:"required"`
	LocalRole     string       `json:"localRole"`
	DBState       string       `json:"databaseState"`
	Updateability string       `json:"updateability"`
	Rows          []ReplicaRow `json:"rows"`
}

// ObserveSQL reads one group and its database on one member. Parameters: @p1 group, @p2 database.
const ObserveSQL = `SET NOCOUNT ON;
SELECT (SELECT COUNT(*) FROM sys.availability_groups WHERE name = @p1),
       ISNULL((SELECT CAST(sequence_number AS nvarchar(30)) FROM sys.availability_groups WHERE name = @p1), N'NULL'),
       ISNULL((SELECT CAST(required_synchronized_secondaries_to_commit AS nvarchar(10)) FROM sys.availability_groups WHERE name = @p1), N'NULL'),
       ISNULL((SELECT rs.role_desc FROM sys.availability_groups ag
               JOIN sys.dm_hadr_availability_replica_states rs ON rs.group_id = ag.group_id AND rs.is_local = 1
               WHERE ag.name = @p1), N'NULL'),
       ISNULL((SELECT state_desc FROM sys.databases WHERE name = @p2), N'absent'),
       ISNULL(CAST(DATABASEPROPERTYEX(@p2, 'Updateability') AS nvarchar(20)), N'NULL');
SELECT ar.replica_server_name, CAST(ISNULL(ars.is_local, 0) AS bit),
       ISNULL(ars.role_desc, N'NULL'), ISNULL(ars.operational_state_desc, N'NULL'),
       ISNULL(ars.connected_state_desc, N'NULL'), ISNULL(ars.synchronization_health_desc, N'NULL'),
       ISNULL(drs.synchronization_state_desc, N'NULL'), CAST(ISNULL(drs.is_suspended, 0) AS bit),
       ISNULL(drs.suspend_reason_desc, N'NULL'),
       ISNULL(CAST(drs.last_hardened_lsn AS nvarchar(40)), N'NULL'),
       ISNULL(CAST(drs.end_of_log_lsn AS nvarchar(40)), N'NULL'),
       ISNULL(CAST(drs.last_commit_lsn AS nvarchar(40)), N'NULL'),
       ISNULL(CAST(drs.last_received_lsn AS nvarchar(40)), N'NULL'),
       ISNULL(drs.database_state_desc, N'NULL')
FROM sys.availability_groups ag
JOIN sys.availability_replicas ar ON ar.group_id = ag.group_id
LEFT JOIN sys.dm_hadr_availability_replica_states ars ON ars.replica_id = ar.replica_id
LEFT JOIN sys.dm_hadr_database_replica_states drs ON drs.replica_id = ar.replica_id
WHERE ag.name = @p1
ORDER BY ar.replica_server_name;`

// Observe reads one member's view of a group.
func (e *Env) Observe(in *Instance, ag, database string) MemberView {
	v := MemberView{Member: in.Member, At: time.Now().UTC()}
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	db, err := OpenCap(in.Conn(), "master", 8*time.Second)
	if err != nil {
		v.Err = Describe(err)
		return v
	}
	defer func() { _ = db.Close() }()
	rows, err := db.QueryContext(ctx, ObserveSQL, ag, database)
	if err != nil {
		v.Err = Describe(err)
		return v
	}
	defer func() { _ = rows.Close() }()
	var n int
	for rows.Next() { // one row; the loop drains the result set before the next one is read
		if err := rows.Scan(&n, &v.Sequence, &v.Required, &v.LocalRole, &v.DBState, &v.Updateability); err != nil {
			v.Err = Describe(err)
			return v
		}
	}
	v.GroupPresent = n > 0
	if !rows.NextResultSet() {
		v.Err = "the replica result set is missing: " + Describe(rows.Err())
		return v
	}
	{
		for rows.Next() {
			var r ReplicaRow
			if err := rows.Scan(&r.Server, &r.IsLocal, &r.Role, &r.OpState, &r.Connected, &r.Health, &r.SyncState,
				&r.Suspended, &r.SuspendReason, &r.LastHardened, &r.EndOfLog, &r.LastCommit, &r.LastReceived, &r.DBState); err != nil {
				v.Err = Describe(err)
				return v
			}
			r.Replica = e.ByServer(r.Server)
			v.Rows = append(v.Rows, r)
		}
	}
	if err := rows.Err(); err != nil && v.Err == "" {
		v.Err = Describe(err)
	}
	return v
}

// ObserveAll reads every given member's view in parallel.
func (e *Env) ObserveAll(ag, database string, ins ...*Instance) []MemberView {
	if len(ins) == 0 {
		ins = e.Instances
	}
	out := make([]MemberView, len(ins))
	var wg sync.WaitGroup
	for i, in := range ins {
		wg.Go(func() { out[i] = e.Observe(in, ag, database) })
	}
	wg.Wait()
	return out
}

// Local returns the member's own row of a view.
func (v MemberView) Local() ReplicaRow {
	for _, r := range v.Rows {
		if r.IsLocal {
			return r
		}
	}
	return ReplicaRow{}
}

// Row returns the view's row for a member.
func (v MemberView) Row(member string) ReplicaRow {
	for _, r := range v.Rows {
		if r.Replica == member {
			return r
		}
	}
	return ReplicaRow{}
}

// Role returns the member's own role ("" when unreadable or not joined).
func (e *Env) Role(in *Instance, ag string) string {
	v := e.Observe(in, ag, "")
	if v.Err != "" || !v.GroupPresent {
		return ""
	}
	return v.LocalRole
}

// SeedingRow is one row of sys.dm_hadr_automatic_seeding or sys.dm_hadr_physical_seeding_stats.
type SeedingRow map[string]string

// SeedingSQL reads both seeding DMVs with every column the operator or a person would look at.
const SeedingSQL = `SET NOCOUNT ON;
SELECT CONVERT(nvarchar(30), s.start_time, 126), ISNULL(CONVERT(nvarchar(30), s.completion_time, 126), N'NULL'),
       ag.name, ISNULL(ar.replica_server_name, N'NULL'), CAST(s.is_source AS nvarchar(5)),
       ISNULL(s.current_state, N'NULL'), ISNULL(CAST(s.performed_seeding AS nvarchar(5)), N'NULL'),
       ISNULL(s.failure_state_desc, N'NULL'), ISNULL(CAST(s.error_code AS nvarchar(10)), N'NULL'),
       ISNULL(CAST(s.number_of_attempts AS nvarchar(10)), N'NULL')
FROM sys.dm_hadr_automatic_seeding s
JOIN sys.availability_groups ag ON ag.group_id = s.ag_id
LEFT JOIN sys.availability_replicas ar ON ar.replica_id = s.ag_remote_replica_id
WHERE ag.name = @p1
ORDER BY s.start_time;
SELECT ISNULL(local_database_name, N'NULL'), ISNULL(remote_machine_name, N'NULL'), ISNULL(role_desc, N'NULL'),
       ISNULL(internal_state_desc, N'NULL'), ISNULL(CAST(transfer_rate_bytes_per_second AS nvarchar(30)), N'NULL'),
       ISNULL(CAST(transferred_size_bytes AS nvarchar(30)), N'NULL'), ISNULL(CAST(database_size_bytes AS nvarchar(30)), N'NULL'),
       ISNULL(CONVERT(nvarchar(30), start_time_utc, 126), N'NULL'), ISNULL(CONVERT(nvarchar(30), end_time_utc, 126), N'NULL'),
       ISNULL(CONVERT(nvarchar(30), estimate_time_complete_utc, 126), N'NULL'),
       ISNULL(CAST(total_disk_io_wait_time_ms AS nvarchar(30)), N'NULL'), ISNULL(CAST(total_network_wait_time_ms AS nvarchar(30)), N'NULL'),
       ISNULL(failure_message, N'NULL')
FROM sys.dm_hadr_physical_seeding_stats;`

var (
	autoSeedCols = []string{"start_time", "completion_time", "ag", "remote_replica", "is_source", "current_state",
		"performed_seeding", "failure_state_desc", "error_code", "number_of_attempts"}
	physSeedCols = []string{"local_database_name", "remote_machine_name", "role_desc", "internal_state_desc",
		"transfer_rate_bytes_per_second", "transferred_size_bytes", "database_size_bytes", "start_time_utc", "end_time_utc",
		"estimate_time_complete_utc", "total_disk_io_wait_time_ms", "total_network_wait_time_ms", "failure_message"}
)

// Seeding reads both seeding DMVs on a member; err is the SQL error text (for example an invalid
// column name), so a wrong column is visible in the evidence.
func (e *Env) Seeding(in *Instance, ag string) (auto, phys []SeedingRow, errText string) {
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	db, err := OpenCap(in.Conn(), "master", 8*time.Second)
	if err != nil {
		return nil, nil, Describe(err)
	}
	defer func() { _ = db.Close() }()
	rows, err := db.QueryContext(ctx, SeedingSQL, ag)
	if err != nil {
		return nil, nil, Describe(err)
	}
	defer func() { _ = rows.Close() }()
	scan := func(cols []string) ([]SeedingRow, error) {
		var out []SeedingRow
		for rows.Next() {
			vals := make([]string, len(cols))
			ptrs := make([]any, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				return out, err
			}
			r := SeedingRow{}
			for i, c := range cols {
				r[c] = vals[i]
			}
			if r["remote_replica"] != "" {
				r["remote_replica"] = e.ByServer(r["remote_replica"])
			}
			out = append(out, r)
		}
		return out, nil
	}
	if auto, err = scan(autoSeedCols); err != nil {
		return auto, nil, Describe(err)
	}
	if rows.NextResultSet() {
		if phys, err = scan(physSeedCols); err != nil {
			return auto, phys, Describe(err)
		}
	}
	if err := rows.Err(); err != nil {
		return auto, phys, Describe(err)
	}
	return auto, phys, ""
}

// SeedingModesSQL reads each replica's seeding mode of one group as this instance knows it.
const SeedingModesSQL = `SET NOCOUNT ON;
SELECT ar.replica_server_name, ISNULL(ar.seeding_mode_desc, N'NULL')
FROM sys.availability_replicas ar
JOIN sys.availability_groups ag ON ag.group_id = ar.group_id
WHERE ag.name = @p1;`

// SeedingModes returns replica member -> seeding_mode_desc as instance in sees the group; errText
// is the SQL error text.
func (e *Env) SeedingModes(in *Instance, ag string) (map[string]string, string) {
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	db, err := OpenCap(in.Conn(), "master", 8*time.Second)
	if err != nil {
		return nil, Describe(err)
	}
	defer func() { _ = db.Close() }()
	rows, err := db.QueryContext(ctx, SeedingModesSQL, ag)
	if err != nil {
		return nil, Describe(err)
	}
	defer func() { _ = rows.Close() }()
	out := map[string]string{}
	for rows.Next() {
		var server, mode string
		if err := rows.Scan(&server, &mode); err != nil {
			return out, Describe(err)
		}
		out[e.ByServer(server)] = mode
	}
	if err := rows.Err(); err != nil {
		return out, Describe(err)
	}
	return out, ""
}

// ErrorLog returns the SQL Server error log lines of an instance written since a moment (the
// current log file), optionally only those containing one of the given substrings.
func (e *Env) ErrorLog(in *Instance, since time.Time, contains ...string) ([]string, string) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	db, err := OpenCap(in.Conn(), "master", 15*time.Second)
	if err != nil {
		return nil, Describe(err)
	}
	defer func() { _ = db.Close() }()
	// The error log's time base is the instance's local time; the containers run in UTC.
	rows, err := db.QueryContext(ctx, "EXEC xp_readerrorlog 0, 1, NULL, NULL, @p1, NULL, N'asc';", since.UTC().Add(-time.Second).Format("2006-01-02 15:04:05"))
	if err != nil {
		return nil, Describe(err)
	}
	defer func() { _ = rows.Close() }()
	var out []string
	for rows.Next() {
		var at time.Time
		var proc, text string
		if err := rows.Scan(&at, &proc, &text); err != nil {
			return out, Describe(err)
		}
		keep := len(contains) == 0
		for _, c := range contains {
			if strings.Contains(text, c) {
				keep = true
			}
		}
		if keep {
			out = append(out, at.Format("15:04:05.00")+" "+proc+" "+oneLine(text))
		}
	}
	return out, ""
}
