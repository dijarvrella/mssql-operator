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
// N'' literal with quotes doubled. Nothing here carries a secret.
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

// RemoveFromGroupSQL removes the database from an availability group on that group's primary.
// On the source: the old secondary's copy stops synchronizing and stays RESTORING there; the
// primary's copy stays ONLINE and writable (the tail-log backup follows).
func RemoveFromGroupSQL(ag, db string) string {
	return fmt.Sprintf("ALTER AVAILABILITY GROUP %s REMOVE DATABASE %s;", quoteName(ag), quoteName(db))
}

// AddToGroupSQL adds the database back to the source group on the source primary (rollback).
func AddToGroupSQL(ag, db string) string {
	return fmt.Sprintf("ALTER AVAILABILITY GROUP %s ADD DATABASE %s;", quoteName(ag), quoteName(db))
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
