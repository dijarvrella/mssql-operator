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
			"SEEDING_MODE = %s, SECONDARY_ROLE (ALLOW_CONNECTIONS = %s))",
			quoteString(r.ServerName), quoteString(r.EndpointURL), seed, allow))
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

// ResumeSQL resumes data movement for the database on a secondary (after a forced failover).
func ResumeSQL(database string) string {
	return fmt.Sprintf("IF EXISTS (SELECT 1 FROM sys.dm_hadr_database_replica_states drs JOIN sys.databases d ON d.database_id = drs.database_id "+
		"WHERE drs.is_local = 1 AND drs.is_suspended = 1 AND d.name = %s)\n    ALTER DATABASE %s SET HADR RESUME;", quoteString(database), quoteName(database))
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
