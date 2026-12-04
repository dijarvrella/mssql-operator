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
	"errors"
	"time"
)

// Target is one SQL Server (a member, the source primary or another source instance). For a
// source it carries its own certificate pin, resolved once from the allowlist snapshot: nothing
// looks a pin up at connect time, and a production target without a pin cannot connect.
type Target struct {
	Host     string
	Port     int
	User     string
	Password string
	// Pin is the hex SHA-256 of the DER certificate the server must present ("" = none).
	Pin string
	// Production: the allowlist entry is a production one; connecting without a pin is refused.
	Production bool
}

// SourceDB is the source database as its primary reports it.
type SourceDB struct {
	Exists        bool
	State         string // ONLINE, RESTORING, ...
	RecoveryModel string
	Updateability string
	Group         string // availability group the database is in ("" = none)
	GroupID       string // its group_id
	// GroupDatabaseID is the database's id within the group (sys.databases.group_database_id): with
	// GroupID it identifies one availability database, whatever name a copy carries.
	GroupDatabaseID string
	GroupRole       string // the instance's role in that group (PRIMARY, SECONDARY)
	FamilyGUID      string
	// Sessions counts other user sessions whose current database is this one, or that hold a
	// lock in it (excluding the move's own session).
	Sessions int
	Server   string // @@SERVERNAME
	// BrokerGUID is msdb's service_broker_guid: unique per installation, it tells two instances
	// with the same name apart.
	BrokerGUID string
	// BackupRunning: a BACKUP request on the database is running now (sys.dm_exec_requests): its
	// session is in the database, or its batch names it (the move's tail runs from master).
	BackupRunning bool
}

// TargetDB is the database on a member (or on the source in a rollback).
type TargetDB struct {
	Exists     bool
	State      string
	InGroup    bool
	CreatedUTC time.Time
	// DatabaseID and DatabaseGUID (sys.database_recovery_status, "" when NULL) identify the copy.
	DatabaseID   int32
	DatabaseGUID string
	NowUTC       time.Time // the instance's clock
	// Applied is the restore with the highest last LSN of the family since the given time (from
	// msdb restorehistory), nil when none.
	Applied *Applied
}

// Space is the free space for a full restore on a member.
type Space struct {
	DataDir, LogDir   string
	DataFree, LogFree int64
	SameVolume        bool
}

// TableCheck is the metadata row count of one table (-1: the table does not exist).
type TableCheck struct {
	Table string // schema.table
	Rows  int64
}

// MemberState is what a member's instance reports of its copy, for the proof the way back needs:
// the state, the group membership and role, and every position the instance can tell.
type MemberState struct {
	Exists      bool
	State       string // sys.databases.state_desc
	Group       string // availability group ("" = none)
	Role        string // the local replica's role in it (PRIMARY, SECONDARY, RESOLVING)
	RestoredLSN string // highest last LSN restored onto the copy (msdb.restorehistory)
	BackedUpLSN string // highest last LSN of a backup of the copy taken on this instance
	RedoLSN     string // redo start LSN of a RESTORING copy (sys.master_files), "" when unknown
	// HardenedLSN is last_hardened_lsn of the instance's own replica of the copy
	// (sys.dm_hadr_database_replica_states, is_local = 1) while it is in a group, "" otherwise.
	// It is not part of Position: it is recorded by the way back before its own REMOVE.
	HardenedLSN string
	// OtherCopies are other databases on the instance of the source's backup family (by
	// sys.database_recovery_status.family_guid, or restored from the family per msdb): a renamed
	// copy. Detached files are invisible to both.
	OtherCopies []string
}

// Position is the highest position the instance reported ("" = none known).
func (m *MemberState) Position() string { return maxLSN(m.RestoredLSN, m.BackedUpLSN, m.RedoLSN) }

// RestoreAudit is what a member's own msdb and catalog show of a copy since a time (read only).
type RestoreAudit struct {
	// Restores are the msdb restore history rows of the database since the time, in order.
	Restores []AuditRestore
	// BackupsTaken counts backups of the database taken on the instance since the time (a
	// BACKUP LOG ... WITH NORECOVERY makes a recovered copy RESTORING again).
	BackupsTaken int
	// AGExists: an availability group of the given name exists on the instance.
	AGExists bool
	// Identity of the database now (DatabaseID 0 = no database of the name).
	DatabaseID   int32
	CreatedUTC   time.Time
	DatabaseGUID string
}

// ReplicaView is a replica of the database as the group's primary shows it.
type ReplicaView struct {
	SyncState string
	Suspended bool
}

// AuditRestore is one restore history row.
type AuditRestore struct {
	Type, FirstLSN, LastLSN, Family string
	// Recovery: the restore ran WITH RECOVERY; NoBackupSet: the row reads no backup set.
	Recovery, NoBackupSet bool
}

// GroupInfo is an availability group as its primary reports it.
type GroupInfo struct {
	Required int
	Replicas []ReplicaInfo
}

// ReplicaInfo is one replica of a group.
type ReplicaInfo struct {
	Server, SeedingMode, Role string
}

// FullTextCatalog is a catalog with one indexed column to probe ("" when it indexes nothing).
type FullTextCatalog struct {
	Catalog, Schema, Table, Column string
}

// SQL is everything the move reads from or sends to SQL Server. Writes go through Exec with the
// statement text from sql.go, so tests see the exact statements per host.
type SQL interface {
	// History reads the backup history of db from msdb on t: the newest full and its
	// differentials, and log backups with last LSN above fromLSN ("" = above the full's last LSN),
	// finished in the last days days, at most limit logs.
	History(ctx context.Context, t Target, db, fromLSN string, days int32, limit int) (*History, error)
	SourceDatabase(ctx context.Context, t Target, db string) (*SourceDB, error)
	// TargetDatabase reports the database and the newest restore of family since the given time.
	TargetDatabase(ctx context.Context, t Target, db, family string, since time.Time) (*TargetDB, error)
	// RestoreAudit reads the restore history of db since the time, the backups of it taken there
	// since then, and whether an availability group named ag exists.
	RestoreAudit(ctx context.Context, t Target, db, ag string, since time.Time) (*RestoreAudit, error)
	// PrimaryView reads, on the group's primary, every replica of db (by replica server name).
	PrimaryView(ctx context.Context, t Target, ag, db string) (map[string]ReplicaView, error)
	FileList(ctx context.Context, t Target, devices []string, disk bool) ([]FileInfo, error)
	Space(ctx context.Context, t Target) (*Space, error)
	// CopyFiles lists the files of the existing database db on t (path, type D or L, size in
	// bytes): what a full restore WITH REPLACE at the same paths overwrites (SQLOP-32).
	CopyFiles(ctx context.Context, t Target, db string) ([]FileInfo, error)
	// TableChecks reads metadata row counts (sys.dm_db_partition_stats, no scan) of the given
	// tables (schema.table), or of the sample largest user tables when tables is empty.
	TableChecks(ctx context.Context, t Target, db string, tables []string, sample int32) ([]TableCheck, error)
	FullTextCatalogs(ctx context.Context, t Target, db string) ([]FullTextCatalog, error)
	// ExecCapture runs a long batch whose first result set is metadata row counts, on the source
	// (the tail-log backup with the counts read in the same batch).
	ExecCapture(ctx context.Context, t Target, stmt string, timeout time.Duration) ([]TableCheck, error)
	// GroupInfo reads an availability group on its primary: REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT
	// and every replica's seeding mode and role.
	GroupInfo(ctx context.Context, t Target, ag string) (*GroupInfo, error)
	// MemberState reads a member's copy of db (family family) for the way back's proof.
	MemberState(ctx context.Context, t Target, db, family string) (*MemberState, error)
	// Exec runs one statement in database db ("" = master) with the given timeout.
	Exec(ctx context.Context, t Target, db, stmt string, timeout time.Duration) error
	// LoginTest connects as t's login to db and reports db_owner membership.
	LoginTest(ctx context.Context, t Target, db string) (string, error)
	// BackupHeader verifies a backup file (RESTORE VERIFYONLY) and reads its header (RESTORE
	// HEADERONLY): the backup msdb may not know (a tail-log backup that wrote its file and then
	// failed, SQLOP-21). ErrBackupAbsent when no file exists at the device.
	BackupHeader(ctx context.Context, t Target, device string, disk bool) (*BackupHeader, error)
}

// BackupHeader is a verified backup file's header.
type BackupHeader struct {
	BackupSet
	DatabaseName string
}

// ErrBackupAbsent: no backup file exists at the device (msg 3201, operating system error 2).
var ErrBackupAbsent = errors.New("no backup file at the device")
