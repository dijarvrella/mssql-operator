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
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/dijarvrella/mssql-operator/internal/group"
)

// Backup types as msdb.dbo.backupset.type stores them.
const (
	TypeFull = "D"
	TypeDiff = "I"
	TypeLog  = "L"
)

// BackupSet is one row of the source's backup history (msdb.dbo.backupset with its media family).
// LSNs are numeric(25,0) rendered as decimal strings and compared with group.CompareLSN.
type BackupSet struct {
	UUID          string // backup_set_uuid
	Type          string // D, I, L
	FirstLSN      string
	LastLSN       string
	CheckpointLSN string
	DiffBaseGUID  string // differential_base_guid (differentials: the full's backup_set_uuid)
	FamilyGUID    string
	Finished      time.Time // UTC
	Bytes         int64
	Devices       []string // physical_device_name in family order (striped backups have several)
	Host          string   // instance whose msdb recorded it
}

// History is what the bounded history read returns.
type History struct {
	Full  *BackupSet // newest non-copy-only full
	Diffs []BackupSet
	Logs  []BackupSet // non-copy-only log backups with LastLSN > the read's lower bound, by FirstLSN
	// Truncated: the read hit its row limit; more logs exist after the last one returned.
	Truncated bool
}

// Merge combines the histories of several instances of the source group (deduplicated by UUID).
func Merge(hs ...*History) *History {
	out := &History{}
	seen := map[string]bool{}
	for _, h := range hs {
		if h == nil {
			continue
		}
		if h.Full != nil && (out.Full == nil || h.Full.Finished.After(out.Full.Finished)) {
			f := *h.Full
			out.Full = &f
		}
		for _, d := range h.Diffs {
			if !seen[d.UUID] {
				seen[d.UUID] = true
				out.Diffs = append(out.Diffs, d)
			}
		}
		for _, l := range h.Logs {
			if !seen[l.UUID] {
				seen[l.UUID] = true
				out.Logs = append(out.Logs, l)
			}
		}
		out.Truncated = out.Truncated || h.Truncated
	}
	slices.SortStableFunc(out.Logs, func(a, b BackupSet) int {
		if c := group.CompareLSN(a.FirstLSN, b.FirstLSN); c != 0 {
			return c
		}
		return group.CompareLSN(a.LastLSN, b.LastLSN)
	})
	slices.SortStableFunc(out.Diffs, func(a, b BackupSet) int { return a.Finished.Compare(b.Finished) })
	return out
}

// Diff returns the newest differential based on the full (nil when none).
func (h *History) Diff() *BackupSet {
	if h.Full == nil {
		return nil
	}
	var best *BackupSet
	for i := range h.Diffs {
		d := &h.Diffs[i]
		if strings.EqualFold(d.DiffBaseGUID, h.Full.UUID) && (best == nil || d.Finished.After(best.Finished)) {
			best = d
		}
	}
	return best
}

// LastLog is the newest log backup in the history (nil when none).
func (h *History) LastLog() *BackupSet {
	if len(h.Logs) == 0 {
		return nil
	}
	l := h.Logs[len(h.Logs)-1]
	return &l
}

// Applied is the newest backup restored on a member (from its msdb restore history).
type Applied struct {
	UUID     string
	Type     string
	FirstLSN string
	LastLSN  string
	Devices  []string
}

// ChainBreakError is a missing or out-of-order backup: pre-seed stops, nothing is skipped.
type ChainBreakError struct{ Msg string }

func (e *ChainBreakError) Error() string { return e.Msg }

// NextBackup decides what to restore next on a member, or nil when it has applied everything the
// history shows. The rules (RESTORE HEADERONLY semantics, restated on msdb columns):
//   - nothing applied: the newest full;
//   - right after the full: the newest differential based on that full, if any;
//   - otherwise the log backup that contains the member's point: FirstLSN <= point < LastLSN. A log
//     whose FirstLSN is beyond the point means a log backup is missing: chain break. Logs that end
//     at or before the point are already contained and are passed over.
//
// Every backup must belong to the source's family and lie under the backup prefix.
func NextBackup(h *History, applied *Applied, family string, prefixes []string) (*BackupSet, error) {
	check := func(b *BackupSet) error {
		if family != "" && !strings.EqualFold(b.FamilyGUID, family) {
			return &ChainBreakError{Msg: fmt.Sprintf("backup %s (%s) belongs to database family %s, not %s: the source database was re-created or restored",
				strings.Join(b.Devices, ","), b.Type, b.FamilyGUID, family)}
		}
		for _, d := range b.Devices {
			if !underAny(d, prefixes) {
				return &ChainBreakError{Msg: fmt.Sprintf("backup %s (%s, LSN %s-%s) is not under the backup prefix %s; the chain cannot be restored from there",
					d, b.Type, b.FirstLSN, b.LastLSN, strings.Join(prefixes, " or "))}
			}
		}
		return nil
	}
	if applied == nil {
		if h.Full == nil {
			return nil, &ChainBreakError{Msg: "no full backup of the database in the source's history (within backup.historyDays)"}
		}
		return h.Full, check(h.Full)
	}
	if applied.Type == TypeFull && h.Full != nil && strings.EqualFold(applied.UUID, h.Full.UUID) {
		if d := h.Diff(); d != nil && group.CompareLSN(d.LastLSN, applied.LastLSN) > 0 {
			return d, check(d)
		}
	}
	point := applied.LastLSN
	for i := range h.Logs {
		l := &h.Logs[i]
		if group.CompareLSN(l.LastLSN, point) <= 0 {
			continue
		}
		if group.CompareLSN(l.FirstLSN, point) > 0 {
			return nil, &ChainBreakError{Msg: fmt.Sprintf("log chain break: the member is at LSN %s but the next log backup in the source's history starts at %s (%s); a log backup is missing",
				point, l.FirstLSN, strings.Join(l.Devices, ","))}
		}
		return l, check(l)
	}
	return nil, nil
}

// Pending lists what the member still has to apply (bounded by the history read), stopping at a
// chain break.
func Pending(h *History, applied *Applied, family string, prefixes []string) ([]BackupSet, error) {
	var out []BackupSet
	cur := applied
	for range 5000 {
		b, err := NextBackup(h, cur, family, prefixes)
		if err != nil || b == nil {
			return out, err
		}
		out = append(out, *b)
		cur = &Applied{UUID: b.UUID, Type: b.Type, FirstLSN: b.FirstLSN, LastLSN: b.LastLSN, Devices: b.Devices}
	}
	return out, nil
}

// FindByLastLSN returns the history entry that ends at lsn (to date a member's position).
func (h *History) FindByLastLSN(lsn string) *BackupSet {
	all := make([]BackupSet, 0, len(h.Logs)+len(h.Diffs)+1)
	if h.Full != nil {
		all = append(all, *h.Full)
	}
	all = append(all, h.Diffs...)
	all = append(all, h.Logs...)
	for i := range all {
		if group.CompareLSN(all[i].LastLSN, lsn) == 0 {
			return &all[i]
		}
	}
	return nil
}

// MinLSN returns the smallest LSN ("" counts as unknown and is ignored).
func MinLSN(lsns ...string) string {
	out := ""
	for _, l := range lsns {
		if l == "" {
			continue
		}
		if out == "" || group.CompareLSN(l, out) < 0 {
			out = l
		}
	}
	return out
}

func underAny(device string, prefixes []string) bool {
	for _, p := range prefixes {
		if p != "" && strings.HasPrefix(device, p) {
			return true
		}
	}
	return false
}

// maxLSN returns the largest LSN ("" counts as unknown and is ignored).
func maxLSN(lsns ...string) string {
	out := ""
	for _, l := range lsns {
		if l == "" {
			continue
		}
		if out == "" || group.CompareLSN(l, out) > 0 {
			out = l
		}
	}
	return out
}
