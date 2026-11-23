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

// Package group implements the SQLDatabaseGroup controller (one availability group per database,
// docs/design/01-resources.md 1.3, 02-addressing.md, 03-correctness.md) and the instance set's
// restart coordinator that knows primaries from the groups' recorded state.
package group

import (
	"fmt"
	"strings"
)

// externalCluster must precede cluster-manager statements on CLUSTER_TYPE = EXTERNAL groups, in
// the same batch (incident 2026-10-01; upstream lesson L14).
const externalCluster = "EXEC sp_set_session_context @key = N'external_cluster', @value = N'yes';\n"

func quoteName(s string) string   { return "[" + strings.ReplaceAll(s, "]", "]]") + "]" }
func quoteString(s string) string { return "N'" + strings.ReplaceAll(s, "'", "''") + "'" }

// ReplicaDef is one replica in CREATE AVAILABILITY GROUP.
type ReplicaDef struct {
	ServerName  string // @@SERVERNAME = pod name
	EndpointURL string
	// SessionTimeout is the replica's SESSION_TIMEOUT in seconds (the set's
	// spec.failover.sessionTimeoutSeconds); 0 leaves the option out (SQL Server's default, 10).
	SessionTimeout int32
}

// sessionTimeoutOpt is the SESSION_TIMEOUT replica option of CREATE and ADD REPLICA ("" for 0).
func sessionTimeoutOpt(seconds int32) string {
	if seconds <= 0 {
		return ""
	}
	return fmt.Sprintf("SESSION_TIMEOUT = %d, ", seconds)
}

// CreateGroupSQL creates the group around an existing database on the primary. REQUIRED starts at
// 0 (the group is a single copy until a secondary is SYNCHRONIZED; the controller raises it).
func CreateGroupSQL(agName, database string, basic bool, seeding string, readable bool, replicas []ReplicaDef) string {
	opts := "CLUSTER_TYPE = EXTERNAL, DB_FAILOVER = OFF, DTC_SUPPORT = NONE, AUTOMATED_BACKUP_PREFERENCE = PRIMARY"
	if basic {
		opts = "CLUSTER_TYPE = EXTERNAL, BASIC, DB_FAILOVER = OFF, DTC_SUPPORT = NONE, AUTOMATED_BACKUP_PREFERENCE = PRIMARY"
	}
	allow := "NO"
	if readable {
		allow = "ALL"
	}
	seed := "AUTOMATIC"
	if seeding == "Manual" {
		seed = "MANUAL"
	}
	defs := make([]string, 0, len(replicas))
	for _, r := range replicas {
		defs = append(defs, fmt.Sprintf("    %s WITH (ENDPOINT_URL = %s, AVAILABILITY_MODE = SYNCHRONOUS_COMMIT, FAILOVER_MODE = EXTERNAL, "+
			"SEEDING_MODE = %s, %sSECONDARY_ROLE (ALLOW_CONNECTIONS = %s))",
			quoteString(r.ServerName), quoteString(r.EndpointURL), seed, sessionTimeoutOpt(r.SessionTimeout), allow))
	}
	return externalCluster + fmt.Sprintf("CREATE AVAILABILITY GROUP %s\n  WITH (%s)\n  FOR DATABASE %s\n  REPLICA ON\n%s;",
		quoteName(agName), opts, quoteName(database), strings.Join(defs, ",\n"))
}

// JoinSQL joins a secondary instance to the group and lets automatic seeding create the database.
func JoinSQL(agName string) string {
	return externalCluster + fmt.Sprintf("ALTER AVAILABILITY GROUP %[1]s JOIN WITH (CLUSTER_TYPE = EXTERNAL);\n"+
		"ALTER AVAILABILITY GROUP %[1]s GRANT CREATE ANY DATABASE;", quoteName(agName))
}

// JoinRestoredDatabaseSQL joins a copy restored WITH NORECOVERY (manual seeding, migration path).
func JoinRestoredDatabaseSQL(agName, database string) string {
	return fmt.Sprintf("ALTER DATABASE %s SET HADR AVAILABILITY GROUP = %s;", quoteName(database), quoteName(agName))
}

// SetRoleSecondarySQL moves a RESOLVING replica to SECONDARY.
func SetRoleSecondarySQL(agName string) string {
	return externalCluster + fmt.Sprintf("ALTER AVAILABILITY GROUP %s SET (ROLE = SECONDARY);", quoteName(agName))
}

// SetRequiredSQL sets REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT on the primary.
func SetRequiredSQL(agName string, n int32) string {
	return externalCluster + fmt.Sprintf("ALTER AVAILABILITY GROUP %s SET (REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT = %d);", quoteName(agName), n)
}

// OfflineSQL takes the group offline on the old primary (planned move step 1; PRIMARY -> RESOLVING).
func OfflineSQL(agName string) string {
	return externalCluster + fmt.Sprintf("ALTER AVAILABILITY GROUP %s OFFLINE;", quoteName(agName))
}

// ForceFailoverSQL promotes the target (planned move step 2). With REQUIRED >= 1 and the old
// primary OFFLINE, every committed transaction is already on the target (design 3.5).
func ForceFailoverSQL(agName string) string {
	return externalCluster + fmt.Sprintf("ALTER AVAILABILITY GROUP %s FORCE_FAILOVER_ALLOW_DATA_LOSS;", quoteName(agName))
}

// ResumeSQL resumes data movement for the database on a secondary. Unguarded: after a forced
// failover the new primary shows the other replicas SUSPEND_FROM_PARTNER while each replica's own
// row says is_suspended = 0, so a guard on the local flag skips exactly the replicas that need it
// (SQLOP-8 findings 14.1 item 2). RESUME on a database that is not suspended is accepted and changes
// nothing; RESUME alone does not resume a replica the primary shows suspended: SetRoleSecondarySQL
// first (Resynchronize).
func ResumeSQL(database string) string {
	return fmt.Sprintf("ALTER DATABASE %s SET HADR RESUME;", quoteName(database))
}

// RemoveReplicaSQL removes a replica from the group (on the primary): the first statement of the
// re-seed rung.
func RemoveReplicaSQL(agName, server string) string {
	return externalCluster + fmt.Sprintf("ALTER AVAILABILITY GROUP %s REMOVE REPLICA ON %s;", quoteName(agName), quoteString(server))
}

// detachGuard is the in-batch guard of every statement that detaches, drops or restores on a
// replica (review F3): it refuses, in the same batch and on the server's own state at that moment,
// when the local replica of the group is PRIMARY or when the database there is ONLINE and writable.
// The controller's own checks before it (an observed SECONDARY / RESOLVING / removed member, a
// writable new primary re-read) are not enough on their own: the state can change in between.
func detachGuard(agName, database string) string {
	return fmt.Sprintf("IF EXISTS (SELECT 1 FROM sys.dm_hadr_availability_replica_states AS rs "+
		"JOIN sys.availability_groups AS ag ON ag.group_id = rs.group_id "+
		"WHERE ag.name = %[1]s AND rs.is_local = 1 AND rs.role_desc = N'PRIMARY')\n"+
		"    THROW 50001, %[3]s, 1;\n"+
		"IF EXISTS (SELECT 1 FROM sys.databases WHERE name = %[2]s AND state_desc = N'ONLINE' "+
		"AND CONVERT(nvarchar(20), DATABASEPROPERTYEX(name, 'Updateability')) = N'READ_WRITE')\n"+
		"    THROW 50002, %[4]s, 1;\n",
		quoteString(agName), quoteString(database),
		quoteString("sqlop guard: the local replica of "+agName+" is PRIMARY; nothing is detached, dropped or restored"),
		quoteString("sqlop guard: database "+database+" is ONLINE and writable here; nothing is detached, dropped or restored"))
}

// DropGroupSQL detaches a removed replica from the group and KEEPS its database (RESTORING): the
// copy-preserving rejoin (run 44235077160).
func DropGroupSQL(agName, database string) string {
	return detachGuard(agName, database) +
		fmt.Sprintf("IF EXISTS (SELECT 1 FROM sys.availability_groups WHERE name = %s) DROP AVAILABILITY GROUP %s;", quoteString(agName), quoteName(agName))
}

// DropCopySQL removes the group and the database copy on a removed replica: only the explicit
// opt-in spec.resync.reseedWithoutBackup. Guarded in the batch; the copy is dropped only when it is
// not ONLINE (a removed secondary's copy is RESTORING).
func DropCopySQL(agName, database string) string {
	return DropGroupSQL(agName, database) + "\n" +
		fmt.Sprintf("IF EXISTS (SELECT 1 FROM sys.databases WHERE name = %s AND state_desc <> N'ONLINE') DROP DATABASE %s;", quoteString(database), quoteName(database))
}

// BackupLogSQL is the operator's own log backup for a copy-preserving rejoin, on the primary.
// COPY_ONLY: it "preserves the existing log archive point and, therefore, doesn't affect the
// sequencing of regular log backups", and the log is not truncated by it (Microsoft, Copy-Only
// Backups). target is URL = N'...' or DISK = N'...'.
func BackupLogSQL(database, target string) string {
	return fmt.Sprintf("BACKUP LOG %s TO %s WITH COPY_ONLY;", quoteName(database), target)
}

// RestoreLogSQL applies that log backup to the kept copy on the removed replica. Guarded in the
// batch: never on a PRIMARY or a writable database, and only on a database that is RESTORING.
func RestoreLogSQL(agName, database, source string) string {
	return detachGuard(agName, database) +
		fmt.Sprintf("IF NOT EXISTS (SELECT 1 FROM sys.databases WHERE name = %s AND state_desc = N'RESTORING')\n"+
			"    THROW 50003, %s, 1;\n"+
			"RESTORE LOG %s FROM %s WITH NORECOVERY;",
			quoteString(database), quoteString("sqlop guard: database "+database+" is not RESTORING here; nothing is restored"), quoteName(database), source)
}

// RejoinDatabaseSQL attaches the restored copy to the group on the rejoined replica (guarded).
func RejoinDatabaseSQL(agName, database string) string {
	return detachGuard(agName, database) + JoinRestoredDatabaseSQL(agName, database)
}

// SeedingModeSQL sets a replica's seeding mode back (on the primary) after a manual rejoin.
func SeedingModeSQL(agName, server, mode string) string {
	return externalCluster + fmt.Sprintf("ALTER AVAILABILITY GROUP %s MODIFY REPLICA ON %s WITH (SEEDING_MODE = %s);", quoteName(agName), quoteString(server), mode)
}

// AddReplicaSQL adds a replica back to the group (on the primary), with the same options as CREATE.
func AddReplicaSQL(agName string, seeding string, readable bool, r ReplicaDef) string {
	allow := "NO"
	if readable {
		allow = "ALL"
	}
	seed := "AUTOMATIC"
	if seeding == "Manual" {
		seed = "MANUAL"
	}
	return externalCluster + fmt.Sprintf("ALTER AVAILABILITY GROUP %s ADD REPLICA ON %s WITH (ENDPOINT_URL = %s, AVAILABILITY_MODE = SYNCHRONOUS_COMMIT, "+
		"FAILOVER_MODE = EXTERNAL, SEEDING_MODE = %s, %sSECONDARY_ROLE (ALLOW_CONNECTIONS = %s));",
		quoteName(agName), quoteString(r.ServerName), quoteString(r.EndpointURL), seed, sessionTimeoutOpt(r.SessionTimeout), allow)
}

// SessionTimeoutSQL sets one replica's SESSION_TIMEOUT (on the primary only: "Supported only on
// the primary replica"; the value is group metadata, read back from
// sys.availability_replicas.session_timeout on any member). SQL Server's minimum is 5 s, its
// default 10 s (ALTER AVAILABILITY GROUP, SESSION_TIMEOUT).
func SessionTimeoutSQL(agName, server string, seconds int32) string {
	return externalCluster + fmt.Sprintf("ALTER AVAILABILITY GROUP %s MODIFY REPLICA ON %s WITH (SESSION_TIMEOUT = %d);", quoteName(agName), quoteString(server), seconds)
}

// DefaultAGName is AG_ plus the database name with every character outside [A-Za-z0-9_] replaced.
func DefaultAGName(database string) string {
	var b strings.Builder
	b.WriteString("AG_")
	for _, r := range database {
		if r == '_' || r >= '0' && r <= '9' || r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' {
			b.WriteRune(r)
		} else {
			b.WriteRune('_')
		}
	}
	return b.String()
}
