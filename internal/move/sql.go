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

// Package move implements the SQLDatabaseMove controller (docs/design/08-migration.md): pre-seed a
// database from the old tier's backups on the members of an instance set, cut over on a person's
// instruction, create the SQLDatabaseGroup around the recovered copy, and go back if needed.
//
// Statement builders live here; every identifier is bracket-quoted and every string literal is an
// N” literal with quotes doubled. Nothing here carries a secret.
package move

import (
	"fmt"
	"path"
	"strings"
)

func quoteName(s string) string   { return "[" + strings.ReplaceAll(s, "]", "]]") + "]" }
func quoteString(s string) string { return "N'" + strings.ReplaceAll(s, "'", "''") + "'" }

// IsDisk reports whether a backup location is a directory (FROM/TO DISK) rather than a URL.
func IsDisk(prefix string) bool { return strings.HasPrefix(prefix, "/") }

func devicesClause(devices []string, disk bool) string {
	kw := "URL"
	if disk {
		kw = "DISK"
	}
	parts := make([]string, 0, len(devices))
	for _, d := range devices {
		parts = append(parts, kw+" = "+quoteString(d))
	}
	return strings.Join(parts, ", ")
}

// FileInfo is one row of RESTORE FILELISTONLY.
type FileInfo struct {
	LogicalName  string
	PhysicalName string
	Type         string // D data, L log, F full-text catalog, S FILESTREAM/memory-optimized
	FileID       int64
	Size         int64 // bytes
}

// FileMove is a MOVE clause.
type FileMove struct {
	Logical string
	To      string
}

func safeFilePart(s string) string {
	var b strings.Builder
	for _, r := range s {
		if r == '_' || r == '-' || r >= '0' && r <= '9' || r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' {
			b.WriteRune(r)
		} else {
			b.WriteRune('_')
		}
	}
	return b.String()
}

// MoveClauses places every file of the backup in the member's default data and log directories as
// <db>_<logical name><ext>. FILESTREAM / memory-optimized containers are refused (not used by any
// tenant database, design facts).
func MoveClauses(db string, files []FileInfo, dataDir, logDir string) ([]FileMove, error) {
	seen := map[string]bool{}
	out := make([]FileMove, 0, len(files))
	base := safeFilePart(db)
	for _, f := range files {
		var dir, ext string
		switch strings.ToUpper(f.Type) {
		case "D":
			dir, ext = dataDir, ".ndf"
			if f.FileID == 1 {
				ext = ".mdf"
			}
		case "L":
			dir, ext = logDir, ".ldf"
		case "F":
			dir, ext = dataDir, ".ftcat"
		default:
			return nil, fmt.Errorf("file %s of type %s (FILESTREAM or memory-optimized) is not supported by the move", f.LogicalName, f.Type)
		}
		to := path.Join(dir, base+"_"+safeFilePart(f.LogicalName)+ext)
		if seen[strings.ToLower(to)] {
			to = path.Join(dir, fmt.Sprintf("%s_%s_%d%s", base, safeFilePart(f.LogicalName), f.FileID, ext))
		}
		seen[strings.ToLower(to)] = true
		out = append(out, FileMove{Logical: f.LogicalName, To: to})
	}
	return out, nil
}

// RestoreFullSQL restores the full backup WITH NORECOVERY. replace is used only on a copy the move
// itself created (proven by its creation time; see the controller), never on a pre-existing one.
func RestoreFullSQL(db string, devices []string, disk bool, moves []FileMove, replace bool) string {
	opts := []string{"NORECOVERY", "CHECKSUM", "STATS = 10"}
	if replace {
		opts = append(opts, "REPLACE")
	}
	for _, m := range moves {
		opts = append(opts, "MOVE "+quoteString(m.Logical)+" TO "+quoteString(m.To))
	}
	return fmt.Sprintf("RESTORE DATABASE %s FROM %s WITH %s;", quoteName(db), devicesClause(devices, disk), strings.Join(opts, ", "))
}

// RestoreDiffSQL restores a differential WITH NORECOVERY.
func RestoreDiffSQL(db string, devices []string, disk bool) string {
	return fmt.Sprintf("RESTORE DATABASE %s FROM %s WITH NORECOVERY, CHECKSUM, STATS = 10;", quoteName(db), devicesClause(devices, disk))
}

// RestoreLogSQL applies a log backup WITH NORECOVERY (the copy stays RESTORING).
func RestoreLogSQL(db string, devices []string, disk bool) string {
	return fmt.Sprintf("RESTORE LOG %s FROM %s WITH NORECOVERY, CHECKSUM;", quoteName(db), devicesClause(devices, disk))
}

// RecoverSQL brings a RESTORING copy online. Used on exactly one member at cutover (the preferred
// primary) and on the source in a rollback.
func RecoverSQL(db string) string {
	return fmt.Sprintf("RESTORE DATABASE %s WITH RECOVERY;", quoteName(db))
}

// FileListSQL lists the files of a backup.
func FileListSQL(devices []string, disk bool) string {
	return fmt.Sprintf("RESTORE FILELISTONLY FROM %s;", devicesClause(devices, disk))
}

// DeadlockPriority leads the three statements that switch the state of the source copy: REMOVE
// DATABASE, the tail-log backup batch and the source's recovery (SQLOP-21). On dev 2026-11-24 the
// tail's Restore:TransitionFromOnline was chosen as the deadlock victim on a key lock in
// master.sys.sysbrickfiles against a monitoring query on sys.dm_os_volume_stats, which runs on the
// production primaries too. It also leads every RESTORE of a member's copy (full, differential
// and log, in the pre-seed and in the cutover's catch-up and tail; SQLOP-32): on production
// 2026-12-04 a differential was the victim of the move's own space query (key lock on
// master.sys.sysbrickfiles against DATABASE: 8:17), and a differential cut off midway breaks the
// copy's chain. A RESTORE runs in a batch of its own (not inside a transaction), so the SET is
// allowed before it. The cutover's RESTORE ... WITH RECOVERY on the preferred primary and the
// rollback's new-tier tail-log backup run HIGH too: the tenant is stopped while they run, and at
// normal priority they would lose every deadlock to other moves' member restores. Joins keep the
// normal priority; the space query and the capacity and volume reads run LOW.
const DeadlockPriority = "SET DEADLOCK_PRIORITY HIGH;\n"

// RemoveFromGroupSQL removes the database from an availability group on that group's primary.
// On the source: the old secondary's copy stops synchronizing and stays RESTORING there; the
// primary's copy stays ONLINE and writable (the tail-log backup follows).
func RemoveFromGroupSQL(ag, db string) string {
	return fmt.Sprintf("ALTER AVAILABILITY GROUP %s REMOVE DATABASE %s;", quoteName(ag), quoteName(db))
}

// TailLogBackupSQL takes the tail of the log WITH NORECOVERY: the copy becomes RESTORING and can no
// longer be written. It needs exclusive access, so it also fails while any session uses the
// database.
func TailLogBackupSQL(db, device string, disk bool) string {
	opts := "NORECOVERY, CHECKSUM, COMPRESSION"
	if disk {
		opts += ", INIT"
	}
	return fmt.Sprintf("BACKUP LOG %s TO %s WITH %s;", quoteName(db), devicesClause([]string{device}, disk), opts)
}

// RebuildFullTextSQL rebuilds one full-text catalog (run in the tenant database).
func RebuildFullTextSQL(catalog string) string {
	return fmt.Sprintf("ALTER FULLTEXT CATALOG %s REBUILD;", quoteName(catalog))
}

// FullTextProbeSQL runs a CONTAINS query against one indexed column (run in the tenant database).
func FullTextProbeSQL(schema, table, column string) string {
	return fmt.Sprintf("SELECT TOP (1) 1 FROM %s.%s WHERE CONTAINS(%s, N'\"sqlopprobe*\"');", quoteName(schema), quoteName(table), quoteName(column))
}

// TailDevice is the device name of a tail-log backup attempt under the prefix.
func TailDevice(prefix, db, kind, stamp string, attempt int32) string {
	sep := ""
	if !strings.HasSuffix(prefix, "/") {
		sep = "/"
	}
	return fmt.Sprintf("%s%s%s_%s_%s_%d.trn", prefix, sep, safeFilePart(db), kind, stamp, attempt)
}

// Identity is what a source statement re-checks in its own batch.
type Identity struct {
	Server, BrokerGUID, FamilyGUID string
	GroupID                        string // availability group the database must be in as PRIMARY ("" = none)
}

// GuardEnd ends the guard part of a batch (the fake SQL side in the tests splits on it).
const GuardEnd = "-- sqlop:guard-end\n"

// Guard states.
const (
	GuardOnlineInGroup = "online-in-group" // ONLINE, in GroupID, the local replica PRIMARY
	GuardOnlineNoGroup = "online-no-group" // ONLINE and in no availability group
	GuardTail          = "tail"            // RESTORING after this move's own tail-log backup (device)
)

// GuardSQL prefixes a source statement: the batch stops with an error (THROW, before the
// statement) unless the instance is the pinned one (server name and msdb's service broker GUID),
// the database has the pinned family, and it is in the expected state. For GuardTail the source's
// msdb must show this move's tail device for the database and family.
func GuardSQL(id Identity, db, state, tailDevice string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "IF @@SERVERNAME <> %s OR NOT EXISTS (SELECT 1 FROM sys.databases WHERE name = N'msdb' AND service_broker_guid = TRY_CONVERT(uniqueidentifier, %s))\n"+
		"    THROW 51001, N'sqlop: the source instance is not the pinned one; nothing was sent', 1;\n", quoteString(id.Server), quoteString(id.BrokerGUID))
	switch state {
	case GuardOnlineInGroup, GuardOnlineNoGroup:
		fmt.Fprintf(&b, "IF NOT EXISTS (SELECT 1 FROM sys.databases d JOIN sys.database_recovery_status rs ON rs.database_id = d.database_id "+
			"WHERE d.name = %s AND d.state_desc = N'ONLINE' AND rs.family_guid = TRY_CONVERT(uniqueidentifier, %s))\n"+
			"    THROW 51002, N'sqlop: the source database is not the pinned one or not ONLINE; nothing was sent', 1;\n", quoteString(db), quoteString(id.FamilyGUID))
		if state == GuardOnlineInGroup {
			fmt.Fprintf(&b, "IF NOT EXISTS (SELECT 1 FROM sys.databases d JOIN sys.availability_databases_cluster adc ON adc.group_database_id = d.group_database_id "+
				"JOIN sys.dm_hadr_availability_replica_states ars ON ars.group_id = adc.group_id AND ars.is_local = 1 "+
				"WHERE d.name = %s AND adc.group_id = TRY_CONVERT(uniqueidentifier, %s) AND ars.role_desc = N'PRIMARY')\n"+
				"    THROW 51003, N'sqlop: the source database is not in the pinned availability group on its primary; nothing was sent', 1;\n", quoteString(db), quoteString(id.GroupID))
		} else {
			fmt.Fprintf(&b, "IF EXISTS (SELECT 1 FROM sys.databases WHERE name = %s AND group_database_id IS NOT NULL)\n"+
				"    THROW 51004, N'sqlop: the source database is in an availability group; nothing was sent', 1;\n", quoteString(db))
		}
	case GuardTail:
		// The RESTORING copy must be the one the tail left: created before the tail started, and
		// no database restore onto it since (log restores of the way back are allowed).
		fmt.Fprintf(&b, "IF NOT EXISTS (SELECT 1 FROM sys.databases d JOIN msdb.dbo.backupset bs ON bs.database_name = d.name "+
			"JOIN msdb.dbo.backupmediafamily mf ON mf.media_set_id = bs.media_set_id "+
			"WHERE d.name = %s AND d.state_desc = N'RESTORING' AND bs.type = 'L' AND bs.family_guid = TRY_CONVERT(uniqueidentifier, %s) "+
			"AND mf.physical_device_name = %s AND d.create_date <= bs.backup_start_date "+
			"AND NOT EXISTS (SELECT 1 FROM msdb.dbo.restorehistory rh WHERE rh.destination_database_name = d.name AND rh.restore_type = 'D' AND rh.restore_date >= bs.backup_start_date))\n"+
			"    THROW 51005, N'sqlop: the source copy is not RESTORING after this move''s own tail-log backup; nothing was sent', 1;\n",
			quoteString(db), quoteString(id.FamilyGUID), quoteString(tailDevice))
	}
	b.WriteString(GuardEnd)
	return b.String()
}

// CaptureEnd ends the count read of a tail batch (the fake SQL side in the tests splits on it).
const CaptureEnd = "-- sqlop:capture-end\n"

// TailCaptureSQL reads the database's metadata row counts from master (three-part names), in the
// same batch as, and immediately before, the tail-log backup: the reference the new copy is
// compared with. The read holds no lock once it has finished, so BACKUP LOG still gets exclusive
// access.
func TailCaptureSQL(db string) string {
	q := quoteName(db)
	return fmt.Sprintf("SELECT s.name, t.name, SUM(ps.row_count) FROM %[1]s.sys.tables t JOIN %[1]s.sys.schemas s ON s.schema_id = t.schema_id "+
		"JOIN %[1]s.sys.dm_db_partition_stats ps ON ps.object_id = t.object_id AND ps.index_id IN (0, 1) WHERE t.is_ms_shipped = 0 "+
		"GROUP BY s.name, t.name ORDER BY SUM(ps.row_count) DESC, s.name, t.name;\n", q) + CaptureEnd
}
