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
	"sort"
	"strconv"
	"strings"
	"time"
)

// The restore set of a copy-preserving rejoin (run 44238752070): a COPY_ONLY log backup alone is
// refused with msg 4305 ("too recent to apply") when a regular log backup ran after the replica's
// position, because every log backup, copy-only or not, starts where the last REGULAR log backup
// ended. The set that works: every regular log backup from the one that contains the replica's own
// last_hardened_lsn onward, then the COPY_ONLY tail. The history comes from msdb on every member
// that answers (a backup taken on another member before a move is in that member's msdb), merged;
// a set that is not gapless is never restored (the rejoin stops with a condition naming the gap).

// LogBackupsSQL lists the log backups of a database (@p1) ending after an LSN (@p2), with every
// media family (striped backups) of each.
const LogBackupsSQL = `SET NOCOUNT ON;
SELECT CONVERT(nvarchar(30), b.first_lsn), CONVERT(nvarchar(30), b.last_lsn),
       CONVERT(nvarchar(1), b.is_copy_only), CONVERT(nvarchar(10), mf.device_type),
       mf.physical_device_name, CONVERT(nvarchar(30), CONVERT(bigint, ISNULL(b.compressed_backup_size, b.backup_size))),
       CONVERT(nvarchar(30), b.media_set_id)
FROM msdb.dbo.backupset AS b
JOIN msdb.dbo.backupmediafamily AS mf ON mf.media_set_id = b.media_set_id
WHERE b.database_name = @p1 AND b.type = 'L' AND b.last_lsn > CONVERT(numeric(25, 0), @p2)
ORDER BY b.first_lsn, b.media_set_id, mf.family_sequence_number;`

// LogBackup is one log backup (all its media families) from msdb.
type LogBackup struct {
	FirstLSN, LastLSN string
	CopyOnly          bool
	Devices           []string // FROM clauses: URL = N'...' / DISK = N'...'
	Bytes             int64
}

// From is the FROM list of a RESTORE.
func (b LogBackup) From() string { return strings.Join(b.Devices, ", ") }

func deviceClause(deviceType, name string) string {
	// msdb device_type: 2 = disk, 9 = URL (Azure or S3-compatible), 7 = virtual device
	if deviceType == "9" || strings.Contains(name, "://") {
		return "URL = " + quoteString(name)
	}
	return "DISK = " + quoteString(name)
}

// parseLogBackups folds the rows (one per media family) into backups, de-duplicated across
// members by (first_lsn, last_lsn, copy_only).
func parseLogBackups(rows [][]string, into map[string]*LogBackup) {
	for _, row := range rows {
		if len(row) < 7 {
			continue
		}
		key := row[0] + "/" + row[1] + "/" + row[2] + "/" + row[6]
		b := into[key]
		if b == nil {
			n, _ := strconv.ParseInt(row[5], 10, 64)
			b = &LogBackup{FirstLSN: row[0], LastLSN: row[1], CopyOnly: row[2] == "1", Bytes: n}
			into[key] = b
		}
		b.Devices = append(b.Devices, deviceClause(row[3], row[4]))
	}
}

// logBackupsSince reads msdb on every observed member and merges the log backups ending after lsn.
func (r *Reconciler) logBackupsSince(ctx context.Context, st *state, lsn string) ([]LogBackup, error) {
	if r.Query == nil {
		return nil, fmt.Errorf("no query client")
	}
	merged := map[string]*LogBackup{}
	read := 0
	for _, m := range st.members {
		t, ok := st.targets[m]
		if !ok || st.snaps[m] == nil {
			continue
		}
		rows, err := r.Query.Query(ctx, t, LogBackupsSQL, st.g.Spec.DatabaseName, lsn)
		if err != nil {
			continue // a member that does not answer adds nothing; the chain check decides
		}
		read++
		parseLogBackups(rows, merged)
	}
	if read == 0 {
		return nil, fmt.Errorf("msdb could not be read on any member")
	}
	out := make([]LogBackup, 0, len(merged))
	for _, b := range merged {
		out = append(out, *b)
	}
	sort.Slice(out, func(i, j int) bool {
		if c := CompareLSN(out[i].FirstLSN, out[j].FirstLSN); c != 0 {
			return c < 0
		}
		return !out[i].CopyOnly && out[j].CopyOnly
	})
	return out, nil
}

// restoreSet builds the gapless restore set from the replica's position: regular log backups from
// the one that contains from (first_lsn <= from < last_lsn) onward, each starting where the
// previous one ended, then the COPY_ONLY tail (tailDevice) that starts where the last regular one
// ended. gap explains why no set can be built (nothing is restored then).
func restoreSet(from string, backups []LogBackup, tailDevice string) (set []LogBackup, gap string) {
	var regular []LogBackup
	var tail *LogBackup
	for i := range backups {
		b := backups[i]
		switch {
		case b.CopyOnly && strings.Contains(b.From(), tailDevice) && tailDevice != "":
			tail = &b
		case !b.CopyOnly:
			regular = append(regular, b)
		}
	}
	if tail == nil {
		return nil, "the operator's COPY_ONLY tail backup is not in msdb"
	}
	pos := from
	for _, b := range regular {
		if CompareLSN(b.LastLSN, pos) <= 0 {
			continue // ends before the replica's position: not needed
		}
		if CompareLSN(b.FirstLSN, pos) > 0 {
			return nil, fmt.Sprintf("log chain gap: the next log backup starts at LSN %s but the copy stands at LSN %s (a log backup in between is missing from msdb on every member that answered)", b.FirstLSN, pos)
		}
		set = append(set, b)
		pos = b.LastLSN
	}
	if CompareLSN(tail.FirstLSN, pos) > 0 {
		return nil, fmt.Sprintf("log chain gap: the COPY_ONLY tail starts at LSN %s but the regular chain ends at LSN %s", tail.FirstLSN, pos)
	}
	return append(set, *tail), ""
}

// RestoredFilesSQL lists the log backup files restored into a database (@p1) on this member, from
// its own msdb restore history.
const RestoredFilesSQL = `SET NOCOUNT ON;
SELECT mf.physical_device_name
FROM msdb.dbo.restorehistory AS rh
JOIN msdb.dbo.backupset AS bs ON bs.backup_set_id = rh.backup_set_id
JOIN msdb.dbo.backupmediafamily AS mf ON mf.media_set_id = bs.media_set_id
WHERE rh.destination_database_name = @p1 AND rh.restore_type = 'L';`

// restoredOn reports whether the FROM clause's file is in member m's restore history (ok=false when
// the history cannot be read).
func (r *Reconciler) restoredOn(ctx context.Context, st *state, m, from string) (applied, ok bool) {
	t, has := st.targets[m]
	if r.Query == nil || !has {
		return false, false
	}
	rows, err := r.Query.Query(ctx, t, RestoredFilesSQL, st.g.Spec.DatabaseName)
	if err != nil {
		return false, false
	}
	for _, row := range rows {
		if len(row) > 0 && strings.Contains(from, quoteString(row[0])) {
			return true, true
		}
	}
	return false, true
}

// backedUp reports whether the FROM clause's file is a log backup in msdb on some member.
func (r *Reconciler) backedUp(ctx context.Context, st *state, from, sinceLSN string) bool {
	backups, err := r.logBackupsSince(ctx, st, sinceLSN)
	if err != nil {
		return false
	}
	for _, b := range backups {
		if strings.Contains(b.From(), from) || strings.Contains(from, b.From()) {
			return true
		}
	}
	return false
}

// restoreBound is the bound of one RESTORE LOG (or the tail BACKUP LOG): a minute plus the size at
// a conservative 20 MB/s; never Exec's 60 s alone.
func restoreBound(bytes int64) time.Duration {
	return time.Minute + time.Duration(bytes/(20<<20))*time.Second
}
