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
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// fakeSQL simulates the source and the members closely enough for the controller: databases with
// state, group membership, a log position, row counts; msdb backup and restore history per host;
// RESTORE / BACKUP LOG / REMOVE / ADD / RECOVERY statements with SQL Server's LSN rules.
type fakeSQL struct {
	mu    sync.Mutex
	now   func() time.Time
	hosts map[string]*fakeHost
	store map[string]*fakeBackup // device -> backup (the backup store)
	calls []fakeCall
	// fail: statement substring -> error returned (until removed).
	fail map[string]error
	// failRead: host -> error for every read.
	failRead map[string]error
	seq      int
}

type fakeCall struct {
	Host, DB, Stmt string
}

type fakeBackup struct {
	BackupSet
	rows int64
}

type fakeDB struct {
	state    string
	created  time.Time
	group    string
	role     string
	family   string
	lsn      int64 // log end (source / recovered copies)
	logStart int64 // where the next log backup starts
	rows     int64
	sessions int
	applied  []fakeBackup
	recovery string // last applied LSN at recovery
}

type fakeHost struct {
	name     string
	dbs      map[string]*fakeDB
	history  []BackupSet // msdb.backupset of backups taken here
	restores []fakeRestore
	free     int64
	files    []FileInfo
}

type fakeRestore struct {
	at time.Time
	db string
	b  BackupSet
}

func newFakeSQL(now func() time.Time) *fakeSQL {
	return &fakeSQL{now: now, hosts: map[string]*fakeHost{}, store: map[string]*fakeBackup{}, fail: map[string]error{}, failRead: map[string]error{}}
}

func (f *fakeSQL) host(h string) *fakeHost {
	x, ok := f.hosts[h]
	if !ok {
		x = &fakeHost{name: h, dbs: map[string]*fakeDB{}, free: 100 << 30,
			files: []FileInfo{{LogicalName: "data", Type: "D", FileID: 1, Size: 1 << 30}, {LogicalName: "log", Type: "L", FileID: 2, Size: 1 << 29}}}
		f.hosts[h] = x
	}
	return x
}

func lsn(n int64) string { return strconv.FormatInt(n, 10) }
func lsnInt(s string) int64 {
	n, _ := strconv.ParseInt(s, 10, 64)
	return n
}

// takeBackup records a backup of db taken on host h (the source, or a member after the cutover).
func (f *fakeSQL) takeBackup(h, db, typ, device string, finished time.Time) BackupSet {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.takeBackupLocked(h, db, typ, device, finished)
}

func (f *fakeSQL) takeBackupLocked(h, db, typ, device string, finished time.Time) BackupSet {
	x := f.host(h)
	d := x.dbs[db]
	f.seq++
	b := BackupSet{UUID: fmt.Sprintf("uuid-%d", f.seq), Type: typ, FamilyGUID: d.family, Finished: finished, Bytes: 1 << 20, Devices: []string{device}, Host: h}
	var base *BackupSet
	for i := len(x.history) - 1; i >= 0; i-- {
		if x.history[i].Type == TypeFull {
			base = &x.history[i]
			break
		}
	}
	d.lsn += 10
	switch typ {
	case TypeFull:
		b.FirstLSN, b.LastLSN, b.CheckpointLSN = lsn(d.lsn-5), lsn(d.lsn), lsn(d.lsn-5)
		if d.logStart == 0 {
			d.logStart = d.lsn - 5
		}
	case TypeDiff:
		b.FirstLSN, b.LastLSN = lsn(d.lsn-5), lsn(d.lsn)
		if base != nil {
			b.DiffBaseGUID = base.UUID
		}
	case TypeLog:
		b.FirstLSN, b.LastLSN = lsn(d.logStart), lsn(d.lsn)
		d.logStart = d.lsn
	}
	x.history = append(x.history, b)
	f.store[device] = &fakeBackup{BackupSet: b, rows: d.rows}
	return b
}

func (f *fakeSQL) record(t Target, db, stmt string) error {
	f.calls = append(f.calls, fakeCall{Host: t.Host, DB: db, Stmt: stmt})
	for k, err := range f.fail {
		if strings.Contains(stmt, k) {
			return err
		}
	}
	return nil
}

// execs returns the statements sent to host.
func (f *fakeSQL) execs(host string) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []string
	for _, c := range f.calls {
		if c.Host == host {
			out = append(out, c.Stmt)
		}
	}
	return out
}

func (f *fakeSQL) setFail(substr string, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err == nil {
		delete(f.fail, substr)
	} else {
		f.fail[substr] = err
	}
}

func (f *fakeSQL) db(h, db string) *fakeDB {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.host(h).dbs[db]
}

func (f *fakeSQL) readErr(t Target) error {
	if err := f.failRead[t.Host]; err != nil {
		return err
	}
	return nil
}

func (f *fakeSQL) History(_ context.Context, t Target, db, fromLSN string, _ int32, limit int) (*History, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.readErr(t); err != nil {
		return nil, err
	}
	x := f.host(t.Host)
	h := &History{}
	for i := len(x.history) - 1; i >= 0; i-- {
		if x.history[i].Type == TypeFull {
			b := x.history[i]
			h.Full = &b
			break
		}
	}
	from := lsnInt(fromLSN)
	if from == 0 && h.Full != nil {
		from = lsnInt(h.Full.LastLSN)
	}
	for _, b := range x.history {
		switch {
		case b.Type == TypeDiff && h.Full != nil && b.DiffBaseGUID == h.Full.UUID:
			h.Diffs = append(h.Diffs, b)
		case b.Type == TypeLog && lsnInt(b.LastLSN) > from:
			if len(h.Logs) >= limit {
				h.Truncated = true
				continue
			}
			h.Logs = append(h.Logs, b)
		}
	}
	return h, nil
}

func (f *fakeSQL) SourceDatabase(_ context.Context, t Target, db string) (*SourceDB, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.readErr(t); err != nil {
		return nil, err
	}
	d := f.host(t.Host).dbs[db]
	if d == nil {
		return &SourceDB{Server: t.Host}, nil
	}
	return &SourceDB{Exists: true, State: d.state, RecoveryModel: "FULL", Updateability: "READ_WRITE", Group: d.group, GroupRole: d.role,
		FamilyGUID: d.family, Sessions: d.sessions, Server: t.Host}, nil
}

func (f *fakeSQL) TargetDatabase(_ context.Context, t Target, db, family string, since time.Time) (*TargetDB, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.readErr(t); err != nil {
		return nil, err
	}
	x := f.host(t.Host)
	out := &TargetDB{NowUTC: f.now()}
	d := x.dbs[db]
	if d == nil {
		return out, nil
	}
	out.Exists, out.State, out.InGroup, out.CreatedUTC = true, d.state, d.group != "", d.created
	var best *BackupSet
	for i := range x.restores {
		rr := &x.restores[i]
		if rr.db != db || rr.at.Before(since) || (family != "" && rr.b.FamilyGUID != family) {
			continue
		}
		if best == nil || lsnInt(rr.b.LastLSN) >= lsnInt(best.LastLSN) {
			best = &rr.b
		}
	}
	if best != nil {
		out.Applied = &Applied{UUID: best.UUID, Type: best.Type, FirstLSN: best.FirstLSN, LastLSN: best.LastLSN, Devices: best.Devices}
	}
	return out, nil
}

func (f *fakeSQL) FileList(_ context.Context, t Target, devices []string, _ bool) ([]FileInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.store[devices[0]]; !ok {
		return nil, &SQLError{Number: 3201, Message: "cannot open backup device"}
	}
	return slices.Clone(f.host(t.Host).files), nil
}

func (f *fakeSQL) Space(_ context.Context, t Target) (*Space, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	x := f.host(t.Host)
	return &Space{DataDir: "/var/opt/mssql/data/", LogDir: "/var/opt/mssql/data/", DataFree: x.free, LogFree: x.free, SameVolume: true}, nil
}

func (f *fakeSQL) TableChecks(_ context.Context, t Target, db string, _ []string, _ int32, _ int64) ([]TableCheck, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	d := f.host(t.Host).dbs[db]
	if d == nil {
		return nil, errors.New("no database")
	}
	cs := d.rows * 7
	return []TableCheck{{Table: "dbo.Orders", Rows: d.rows, Checksum: &cs}}, nil
}

func (f *fakeSQL) FullTextCatalogs(_ context.Context, _ Target, _ string) ([]FullTextCatalog, error) {
	return []FullTextCatalog{{Catalog: "ftc", Schema: "dbo", Table: "Items", Column: "Name"}}, nil
}

func (f *fakeSQL) LoginTest(_ context.Context, t Target, db string) (string, error) {
	return "connected as " + t.User + " to " + db + ", db_owner", nil
}

var (
	reRestoreDB  = regexp.MustCompile(`^RESTORE DATABASE \[([^\]]+)\] FROM (?:URL|DISK) = N'([^']+)'`)
	reRestoreLog = regexp.MustCompile(`^RESTORE LOG \[([^\]]+)\] FROM (?:URL|DISK) = N'([^']+)'`)
	reRecover    = regexp.MustCompile(`^RESTORE DATABASE \[([^\]]+)\] WITH RECOVERY;$`)
	reTail       = regexp.MustCompile(`^BACKUP LOG \[([^\]]+)\] TO (?:URL|DISK) = N'([^']+)' WITH NORECOVERY`)
	reRemove     = regexp.MustCompile(`^ALTER AVAILABILITY GROUP \[([^\]]+)\] REMOVE DATABASE \[([^\]]+)\];$`)
	reAdd        = regexp.MustCompile(`^ALTER AVAILABILITY GROUP \[([^\]]+)\] ADD DATABASE \[([^\]]+)\];$`)
)

func (f *fakeSQL) Exec(_ context.Context, t Target, dbName, stmt string, _ time.Duration) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.record(t, dbName, stmt); err != nil {
		return err
	}
	x := f.host(t.Host)
	now := f.now()
	switch {
	case reRecover.MatchString(stmt):
		db := reRecover.FindStringSubmatch(stmt)[1]
		d := x.dbs[db]
		if d == nil || d.state != stateRESTORING {
			return &SQLError{Number: 3148, Message: "not restoring"}
		}
		last := d.applied[len(d.applied)-1]
		d.state, d.recovery, d.lsn, d.logStart = stateONLINE, last.LastLSN, lsnInt(last.LastLSN), lsnInt(last.LastLSN)
	case reRestoreDB.MatchString(stmt):
		m := reRestoreDB.FindStringSubmatch(stmt)
		db, dev := m[1], m[2]
		b, ok := f.store[dev]
		if !ok {
			return &SQLError{Number: 3201, Message: "cannot open " + dev}
		}
		d := x.dbs[db]
		if b.Type == TypeFull {
			if d != nil && !strings.Contains(stmt, "REPLACE") {
				return &SQLError{Number: 1834, Numbers: []int32{1834, 3013}, Message: "database exists"}
			}
			nd := &fakeDB{state: stateRESTORING, created: now, family: b.FamilyGUID, rows: b.rows}
			if d != nil {
				nd.created = d.created
			}
			x.dbs[db] = nd
			d = nd
		} else {
			if d == nil || d.state != stateRESTORING {
				return &SQLError{Number: 3117, Message: "cannot restore differential"}
			}
			d.rows = b.rows
		}
		d.applied = append(d.applied, *b)
		x.restores = append(x.restores, fakeRestore{at: now, db: db, b: b.BackupSet})
	case reRestoreLog.MatchString(stmt):
		m := reRestoreLog.FindStringSubmatch(stmt)
		db, dev := m[1], m[2]
		b, ok := f.store[dev]
		if !ok {
			return &SQLError{Number: 3201, Message: "cannot open " + dev}
		}
		d := x.dbs[db]
		if d == nil || d.state != stateRESTORING {
			return &SQLError{Number: 3117, Message: "not restoring"}
		}
		pos := lsnInt(d.applied[len(d.applied)-1].LastLSN)
		if lsnInt(b.LastLSN) <= pos {
			return &SQLError{Number: 4326, Numbers: []int32{4326, 3013}, Message: "too early"}
		}
		if lsnInt(b.FirstLSN) > pos {
			return &SQLError{Number: 4305, Numbers: []int32{4305, 3013}, Message: "too recent"}
		}
		d.rows = b.rows
		d.applied = append(d.applied, *b)
		x.restores = append(x.restores, fakeRestore{at: now, db: db, b: b.BackupSet})
	case reTail.MatchString(stmt):
		m := reTail.FindStringSubmatch(stmt)
		db, dev := m[1], m[2]
		d := x.dbs[db]
		if d == nil || d.state != stateONLINE || d.group != "" || d.sessions > 0 {
			return &SQLError{Number: 3101, Message: "exclusive access could not be obtained"}
		}
		b := f.takeBackupLocked(t.Host, db, TypeLog, dev, now)
		d.state = stateRESTORING
		d.applied = append(d.applied, fakeBackup{BackupSet: b, rows: d.rows})
	case reRemove.MatchString(stmt):
		m := reRemove.FindStringSubmatch(stmt)
		if d := x.dbs[m[2]]; d != nil && d.group == m[1] {
			d.group, d.role = "", ""
		} else {
			return &SQLError{Number: 15151, Message: "not in group"}
		}
	case reAdd.MatchString(stmt):
		m := reAdd.FindStringSubmatch(stmt)
		d := x.dbs[m[2]]
		if d == nil || d.state != stateONLINE {
			return &SQLError{Number: 1408, Message: "not online"}
		}
		d.group, d.role = m[1], rolePRIMARY
	}
	return nil
}
