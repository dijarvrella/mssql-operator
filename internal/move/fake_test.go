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

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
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
	// failOnce: substring of "<host> <statement>" -> errors returned by the next matching
	// statements, one each.
	// A RESTORE of a differential or log that fails this way leaves the copy broken (breakOnFail):
	// later differential or log restores fail with 3136 until a full replaces the copy.
	failOnce map[string][]error
	// noBreak: a failOnce restore does not break the copy (a statement refused before it began).
	noBreak bool
	// copyFilesErr makes CopyFiles fail.
	copyFilesErr error
	// fileListFails: host -> the next FileList calls there that fail (the store unreachable).
	fileListFails map[string]int
	// failRead: host -> error for every read.
	failRead map[string]error
	// identity overrides what a host reports (server name, broker GUID) and what its guard sees.
	identity map[string][2]string
	// guardIdentity, when set for a host, is what SQL Server itself sees in a statement's batch
	// (models a change between the read and the write).
	guardIdentity map[string][2]string
	// failChecks makes TableChecks fail.
	failChecks bool
	// rowsDelta is added to the counts a member reports (a verification mismatch).
	rowsDelta int64
	// blockTail, when set, holds the tail statement until it is closed.
	blockTail chan struct{}
	// lostTail: this many tail batches run on the source and then report an error (the response
	// was lost): the backup exists although the caller saw a failure.
	lostTail int
	// orphanTail: this many tail batches write their whole file (the log is backed up and
	// truncated) but leave no msdb row, keep the database ONLINE and fail with msg 3013 (dev
	// 2026-11-24 15:53Z: Restore:TransitionFromOnline chosen as a deadlock victim).
	orphanTail int
	// failTail: this many tail batches fail with msg 3013 before anything runs (no file, no row).
	failTail int
	// backupRunning: the source reports a BACKUP request on the database running now.
	backupRunning bool
	// storeUnreadable: the backup location cannot be read from the members (an unmounted volume):
	// every file reads as missing, as SQL Server reports it on disk.
	storeUnreadable bool
	// orphanRestoring: an orphaned tail (orphanTail) also leaves the source RESTORING, as a tail
	// whose transition succeeded but whose msdb row and response were lost.
	orphanRestoring bool
	// foreignTail: after an orphaned tail, someone else takes a NORECOVERY log backup to this device
	// (msdb row kept), leaving the source RESTORING beyond the orphaned file.
	foreignTail string
	// reads counts every read per host.
	reads map[string]int
	// after is called (locked) after a statement was applied.
	after func(host, stmt string)
	seq   int
	// setName names the instance set whose pods are the replicas (replica server names).
	setName string
	// view overrides how the primary shows a member's replica (host -> view).
	view map[string]ReplicaView
}

type fakeCall struct {
	Host, DB, Stmt string
	Guarded        bool
	// Guard is everything before the statement: session settings and the guard.
	Guard string
	// High: the statement itself (after any guard) began with DeadlockPriority (stripped from Stmt).
	High bool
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
	id       int32  // database_id
	guid     string // database_guid
	// broken: a differential or log restore failed midway; the next ones fail with 3136.
	broken bool
}

type fakeHost struct {
	name     string
	dbs      map[string]*fakeDB
	history  []BackupSet // msdb.backupset of backups taken here
	restores []fakeRestore
	free     int64
	files    []FileInfo
	ags      map[string]bool // availability groups made by hand on the host
}

type fakeRestore struct {
	at time.Time
	db string
	b  BackupSet
	// recovery: a RESTORE DATABASE ... WITH RECOVERY without a backup set. Whether msdb records
	// one is unverified (T-MIG); the fake records it as a row without a backup set.
	recovery bool
}

func newFakeSQL(now func() time.Time) *fakeSQL {
	return &fakeSQL{now: now, hosts: map[string]*fakeHost{}, store: map[string]*fakeBackup{}, fail: map[string]error{}, failOnce: map[string][]error{}, failRead: map[string]error{},
		identity: map[string][2]string{}, guardIdentity: map[string][2]string{}, reads: map[string]int{}}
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
func (f *fakeSQL) takeBackup(h, typ, device string, finished time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.takeBackupLocked(h, tdb, typ, device, finished)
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

// failNext queues errors for the next statements containing substr (one each).
func (f *fakeSQL) failNext(substr string, errs ...error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failOnce[substr] = append(f.failOnce[substr], errs...)
}

func (f *fakeSQL) db(h string) *fakeDB {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.host(h).dbs[tdb]
}

// ident is what host reports: server name and msdb broker GUID.
func (f *fakeSQL) ident(host string) (string, string) {
	if id, ok := f.identity[host]; ok {
		return id[0], id[1]
	}
	return host, "broker-" + host
}

func (f *fakeSQL) readErr(t Target) error {
	f.reads[t.Host]++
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
		server, broker := f.ident(t.Host)
		return &SourceDB{Server: server, BrokerGUID: broker}, nil
	}
	server, broker := f.ident(t.Host)
	gid, gdb := "", ""
	if d.group != "" {
		gid, gdb = "gid-"+d.group, "gdb-"+d.family
	}
	return &SourceDB{BackupRunning: f.backupRunning, Exists: true, State: d.state, RecoveryModel: "FULL", Updateability: "READ_WRITE", Group: d.group, GroupID: gid, GroupDatabaseID: gdb, GroupRole: d.role,
		FamilyGUID: d.family, Sessions: d.sessions, Server: server, BrokerGUID: broker}, nil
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
	out.DatabaseID, out.DatabaseGUID = d.id, d.guid
	var best *BackupSet
	for i := range x.restores {
		rr := &x.restores[i]
		if rr.db != db || rr.recovery || rr.at.Before(since) || (family != "" && rr.b.FamilyGUID != family) {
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

func (f *fakeSQL) RestoreAudit(_ context.Context, t Target, db, ag string, since time.Time) (*RestoreAudit, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.readErr(t); err != nil {
		return nil, err
	}
	x := f.host(t.Host)
	out := &RestoreAudit{AGExists: x.ags[ag]}
	if d := x.dbs[db]; d != nil {
		out.DatabaseID, out.CreatedUTC, out.DatabaseGUID = d.id, d.created, d.guid
	}
	for _, d := range x.dbs {
		if d.group == ag {
			out.AGExists = true
		}
	}
	for _, rr := range x.restores {
		if rr.db != db || rr.at.Before(since) {
			continue
		}
		if rr.recovery {
			out.Restores = append(out.Restores, AuditRestore{Recovery: true, NoBackupSet: true})
			continue
		}
		out.Restores = append(out.Restores, AuditRestore{Type: rr.b.Type, FirstLSN: rr.b.FirstLSN, LastLSN: rr.b.LastLSN, Family: rr.b.FamilyGUID})
	}
	for _, b := range x.history {
		if !b.Finished.Before(since) {
			out.BackupsTaken++
		}
	}
	return out, nil
}

// PrimaryView implements SQL: the replicas of db in group ag, keyed by pod name (SYNCHRONIZED and
// not suspended unless overridden in f.view).
func (f *fakeSQL) PrimaryView(_ context.Context, t Target, ag, db string) (map[string]ReplicaView, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.readErr(t); err != nil {
		return nil, err
	}
	setName := f.setName
	if setName == "" {
		setName = "tier1"
	}
	set := &sqlv1alpha1.SQLInstanceSet{ObjectMeta: metav1.ObjectMeta{Name: setName}}
	out := map[string]ReplicaView{}
	for host, m := range map[string]string{ipA: "a", ipB: "b", ipC: "c"} {
		d := f.host(host).dbs[db]
		if d == nil || d.group != ag {
			continue
		}
		v := ReplicaView{SyncState: synchronized}
		if o, ok := f.view[host]; ok {
			v = o
		}
		out[instanceset.PodName(set, m)] = v
	}
	return out, nil
}

func (f *fakeSQL) FileList(_ context.Context, t Target, devices []string, _ bool) ([]FileInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.fileListFails[t.Host] > 0 {
		f.fileListFails[t.Host]--
		return nil, &SQLError{Number: 3201, Numbers: []int32{3201, 3013}, Message: "Cannot open backup device. Operating system error 5(Access is denied.)."}
	}
	if _, ok := f.store[devices[0]]; !ok {
		return nil, &SQLError{Number: 3201, Message: "cannot open backup device"}
	}
	return slices.Clone(f.host(t.Host).files), nil
}

// CopyFiles lists the files of the host's copy of db at the paths the move's MOVE clauses give
// them, sized like the backup's files (copyFilesErr: unreadable).
func (f *fakeSQL) CopyFiles(_ context.Context, t Target, db string) ([]FileInfo, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.copyFilesErr != nil {
		return nil, f.copyFilesErr
	}
	x := f.host(t.Host)
	if x.dbs[db] == nil {
		return nil, nil
	}
	moves, err := MoveClauses(db, x.files, "/var/opt/mssql/data/", "/var/opt/mssql/data/")
	if err != nil {
		return nil, err
	}
	out := make([]FileInfo, 0, len(moves))
	for i, m := range moves {
		out = append(out, FileInfo{PhysicalName: m.To, Type: x.files[i].Type, Size: x.files[i].Size})
	}
	return out, nil
}

func (f *fakeSQL) Space(_ context.Context, t Target) (*Space, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	x := f.host(t.Host)
	return &Space{DataDir: "/var/opt/mssql/data/", LogDir: "/var/opt/mssql/data/", DataFree: x.free, LogFree: x.free, SameVolume: true}, nil
}

func (f *fakeSQL) TableChecks(_ context.Context, t Target, db string, _ []string, _ int32) ([]TableCheck, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	d := f.host(t.Host).dbs[db]
	if d == nil || f.failChecks {
		return nil, errors.New("no database")
	}
	rows := d.rows
	if t.Host != srcHost {
		rows += f.rowsDelta
	}
	return []TableCheck{{Table: "dbo.Orders", Rows: rows}}, nil
}

func (f *fakeSQL) ExecCapture(ctx context.Context, t Target, stmt string, timeout time.Duration) ([]TableCheck, error) {
	guard, rest, _ := strings.Cut(stmt, GuardEnd)
	capture, body, ok := strings.Cut(rest, CaptureEnd)
	if !ok || !strings.Contains(capture, "dm_db_partition_stats") {
		return nil, errors.New("fake: the tail batch has no count read")
	}
	f.mu.Lock()
	block := f.blockTail
	f.mu.Unlock()
	if block != nil {
		<-block
	}
	f.mu.Lock()
	failNow := f.failTail > 0
	if failNow {
		f.failTail--
	}
	f.mu.Unlock()
	if failNow {
		return nil, &SQLError{Number: 3013, Numbers: []int32{1205, 3013}, Message: "BACKUP LOG is terminating abnormally."}
	}
	f.mu.Lock()
	var rows int64
	if d := f.host(t.Host).dbs[tdb]; d != nil {
		rows = d.rows
	}
	f.mu.Unlock()
	if err := f.Exec(ctx, t, "", guard+GuardEnd+body, timeout); err != nil {
		return nil, err
	}
	f.mu.Lock()
	lost := f.lostTail > 0
	if lost {
		f.lostTail--
	}
	f.mu.Unlock()
	if lost {
		return nil, errors.New("fake: connection reset after the batch ran")
	}
	return []TableCheck{{Table: "dbo.Orders", Rows: rows}}, nil
}

func (f *fakeSQL) MemberState(_ context.Context, t Target, db, family string) (*MemberState, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.readErr(t); err != nil {
		return nil, err
	}
	x := f.host(t.Host)
	d := x.dbs[db]
	if d == nil {
		ms := &MemberState{}
		for name, o := range x.dbs {
			if family != "" && o.family == family {
				ms.OtherCopies = append(ms.OtherCopies, name)
			}
		}
		slices.Sort(ms.OtherCopies)
		return ms, nil
	}
	ms := &MemberState{Exists: true, State: d.state, Group: d.group, Role: d.role}
	for _, a := range d.applied {
		if family == "" || a.FamilyGUID == family {
			ms.RestoredLSN = maxLSN(ms.RestoredLSN, a.LastLSN)
		}
	}
	for _, b := range x.history {
		if family == "" || b.FamilyGUID == family {
			ms.BackedUpLSN = maxLSN(ms.BackedUpLSN, b.LastLSN)
		}
	}
	if d.state == stateRESTORING {
		ms.RedoLSN = ms.RestoredLSN
	}
	if d.group != "" {
		// A secondary hardens what its primary sent: the primary's log end (synchronous commit).
		ms.HardenedLSN = lsn(d.lsn)
		for _, other := range f.hosts {
			if o := other.dbs[db]; o != nil && o.group == d.group && o.role == rolePRIMARY && o.state == stateONLINE {
				ms.HardenedLSN = lsn(o.lsn)
			}
		}
	}
	for name, o := range x.dbs {
		if name != db && family != "" && o.family == family {
			ms.OtherCopies = append(ms.OtherCopies, name)
		}
	}
	slices.Sort(ms.OtherCopies)
	return ms, nil
}

func (f *fakeSQL) GroupInfo(_ context.Context, t Target, ag string) (*GroupInfo, error) {
	return &GroupInfo{Required: 1, Replicas: []ReplicaInfo{{Server: t.Host, Role: rolePRIMARY, SeedingMode: "AUTOMATIC"}, {Server: "old-secondary", Role: "SECONDARY", SeedingMode: "AUTOMATIC"}}}, nil
}

func (f *fakeSQL) FullTextCatalogs(_ context.Context, _ Target, _ string) ([]FullTextCatalog, error) {
	return []FullTextCatalog{{Catalog: "ftc", Schema: "dbo", Table: "Items", Column: "Name"}}, nil
}

func (f *fakeSQL) BackupHeader(_ context.Context, t Target, device string, _ bool) (*BackupHeader, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.readErr(t); err != nil {
		return nil, err
	}
	b := f.store[device]
	if b == nil || f.storeUnreadable {
		return nil, ErrBackupAbsent
	}
	return &BackupHeader{BackupSet: b.BackupSet, DatabaseName: tdb}, nil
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
)

var (
	reGuardServer = regexp.MustCompile(`@@SERVERNAME <> N'([^']*)'`)
	reGuardBroker = regexp.MustCompile(`service_broker_guid = TRY_CONVERT\(uniqueidentifier, N'([^']*)'\)`)
	reGuardFamily = regexp.MustCompile(`family_guid = TRY_CONVERT\(uniqueidentifier, N'([^']*)'\)`)
	reGuardGroup  = regexp.MustCompile(`adc.group_id = TRY_CONVERT\(uniqueidentifier, N'([^']*)'\)`)
	reGuardDevice = regexp.MustCompile(`physical_device_name = N'([^']*)'`)
)

// guard evaluates a GuardSQL prefix against the host's state the way SQL Server would.
func (f *fakeSQL) guard(host, db, g string) error {
	server, broker := f.ident(host)
	if id, ok := f.guardIdentity[host]; ok {
		server, broker = id[0], id[1]
	}
	if m := reGuardServer.FindStringSubmatch(g); m == nil || m[1] != server {
		return &SQLError{Number: 51001, Message: "server"}
	}
	if m := reGuardBroker.FindStringSubmatch(g); m == nil || m[1] != broker {
		return &SQLError{Number: 51001, Message: "broker"}
	}
	d := f.host(host).dbs[db]
	fam := ""
	if m := reGuardFamily.FindStringSubmatch(g); m != nil {
		fam = m[1]
	}
	switch {
	case strings.Contains(g, "51002"):
		if d == nil || d.state != stateONLINE || d.family != fam {
			return &SQLError{Number: 51002, Message: "database"}
		}
		if strings.Contains(g, "51003") {
			m := reGuardGroup.FindStringSubmatch(g)
			if d.group == "" || m == nil || "gid-"+d.group != m[1] || d.role != rolePRIMARY {
				return &SQLError{Number: 51003, Message: "group"}
			}
		}
		if strings.Contains(g, "51004") && d.group != "" {
			return &SQLError{Number: 51004, Message: "in a group"}
		}
	case strings.Contains(g, "51005"):
		dev := ""
		if m := reGuardDevice.FindStringSubmatch(g); m != nil {
			dev = m[1]
		}
		found := false
		for _, b := range f.host(host).history {
			if b.Type == TypeLog && b.Devices[0] == dev && b.FamilyGUID == fam {
				found = true
			}
		}
		if d == nil || d.state != stateRESTORING || !found {
			return &SQLError{Number: 51005, Message: "tail"}
		}
	}
	return nil
}

// checkGuard evaluates a statement's guard (none: nil) and marks a refused call.
func (f *fakeSQL) checkGuard(host, guard, stmt string) error {
	if guard == "" {
		return nil
	}
	db := tdb
	for _, re := range []*regexp.Regexp{reRemove} {
		if m := re.FindStringSubmatch(stmt); m != nil {
			db = m[2]
		}
	}
	if err := f.guard(host, db, guard); err != nil {
		f.calls[len(f.calls)-1].Stmt = "REFUSED BY GUARD: " + stmt
		return err
	}
	return nil
}

func (f *fakeSQL) Exec(_ context.Context, t Target, dbName, stmt string, _ time.Duration) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	guard := ""
	if g, rest, ok := strings.Cut(stmt, GuardEnd); ok {
		guard, stmt = g, rest
	}
	if strings.Contains(stmt, "ADD DATABASE") {
		// G (round 3): the operator never adds a database to an availability group of the old
		// tier. Every envtest test runs through this fake, so any code path that sends it fails.
		panic("ADD DATABASE reached the SQL side: " + stmt)
	}
	high := strings.HasPrefix(stmt, DeadlockPriority)
	stmt = strings.TrimPrefix(stmt, DeadlockPriority)
	f.calls = append(f.calls, fakeCall{Host: t.Host, DB: dbName, Stmt: stmt, Guarded: guard != "", Guard: guard, High: high})
	if err := f.takeFailOnce(t.Host, stmt); err != nil {
		return err
	}
	for k, err := range f.fail {
		if strings.Contains(stmt, k) {
			return err
		}
	}
	if err := f.checkGuard(t.Host, guard, stmt); err != nil {
		return err
	}
	defer func() {
		if f.after != nil {
			f.after(t.Host, stmt)
		}
	}()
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
		x.restores = append(x.restores, fakeRestore{at: now, db: db, recovery: true})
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
			f.seq++
			nd := &fakeDB{state: stateRESTORING, created: now, family: b.FamilyGUID, rows: b.rows, id: int32(100 + f.seq), guid: fmt.Sprintf("guid-%d", f.seq)}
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
		if f.orphanTail > 0 {
			f.orphanTail--
			x.history = x.history[:len(x.history)-1] // no backupset row
			switch {
			case f.orphanRestoring:
				d.state = stateRESTORING
				d.applied = append(d.applied, fakeBackup{BackupSet: b, rows: d.rows})
			case f.foreignTail != "":
				fb := f.takeBackupLocked(t.Host, db, TypeLog, f.foreignTail, now)
				d.state = stateRESTORING
				d.applied = append(d.applied, fakeBackup{BackupSet: fb, rows: d.rows})
			}
			return &SQLError{Number: 3013, Numbers: []int32{1205, 3013}, Message: "BACKUP LOG is terminating abnormally."}
		}
		d.state = stateRESTORING
		d.applied = append(d.applied, fakeBackup{BackupSet: b, rows: d.rows})
	case reRemove.MatchString(stmt):
		return f.remove(t.Host, reRemove.FindStringSubmatch(stmt))
	}
	return nil
}

// remove applies ALTER AVAILABILITY GROUP ... REMOVE DATABASE on host (locked by the caller).
// Removing the database on a group's primary leaves every secondary copy RESTORING outside the group.
// takeFailOnce returns the next queued error of a failOnce key the statement matches (marking a
// failed differential or log restore's copy broken), or the error a broken copy gives the next
// differential (3136) or log (3117) restore.
func (f *fakeSQL) takeFailOnce(host, stmt string) error {
	for k, errs := range f.failOnce {
		if !strings.Contains(host+" "+stmt, k) || len(errs) == 0 {
			continue
		}
		f.failOnce[k] = errs[1:]
		f.breakOnFail(host, stmt)
		return errs[0]
	}
	var db, dev string
	if m := reRestoreDB.FindStringSubmatch(stmt); m != nil {
		db, dev = m[1], m[2]
	} else if m := reRestoreLog.FindStringSubmatch(stmt); m != nil {
		db, dev = m[1], m[2]
	}
	d, b := f.host(host).dbs[db], f.store[dev]
	if d == nil || !d.broken || b == nil || b.Type == TypeFull || d.state != stateRESTORING {
		return nil
	}
	if b.Type == TypeDiff {
		return &SQLError{Number: 3136, Numbers: []int32{3136, 3013}, Message: "This differential backup cannot be restored because the database has not been restored to the correct earlier state."}
	}
	return &SQLError{Number: 3117, Numbers: []int32{3117, 3013}, Message: "The log or differential backup cannot be restored because no files are ready to rollforward."}
}

// breakOnFail marks the copy broken when a differential or log restore of it fails (failOnce).
func (f *fakeSQL) breakOnFail(host, stmt string) {
	if f.noBreak {
		return
	}
	var db, dev string
	if m := reRestoreDB.FindStringSubmatch(stmt); m != nil {
		db, dev = m[1], m[2]
	} else if m := reRestoreLog.FindStringSubmatch(stmt); m != nil {
		db, dev = m[1], m[2]
	} else {
		return
	}
	b, ok := f.store[dev]
	d := f.host(host).dbs[db]
	if ok && b.Type != TypeFull && d != nil {
		d.broken = true
	}
}

func (f *fakeSQL) remove(host string, m []string) error {
	d := f.host(host).dbs[m[2]]
	if d == nil || d.group != m[1] {
		return &SQLError{Number: 15151, Message: "not in group"}
	}
	if d.role == rolePRIMARY {
		for h, other := range f.hosts {
			if o := other.dbs[m[2]]; h != host && o != nil && o.group == m[1] {
				o.group, o.role, o.state = "", "", stateRESTORING
			}
		}
	}
	d.group, d.role = "", ""
	return nil
}
