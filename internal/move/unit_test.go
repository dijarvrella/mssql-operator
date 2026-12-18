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
	"strings"
	"testing"
	"time"

	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/group"
)

const pfx = "s3://s3.example/bucket/_sqlbackup/OMS_X/"

func bs(uuid, typ, first, last string, minute int) BackupSet {
	return BackupSet{UUID: uuid, Type: typ, FirstLSN: first, LastLSN: last, CheckpointLSN: first, FamilyGUID: "fam",
		Finished: time.Date(2026, 11, 17, 0, minute, 0, 0, time.UTC), Bytes: 100, Devices: []string{pfx + uuid}}
}

func chain() *History {
	full := bs("F", TypeFull, "100", "120", 0)
	diff := bs("I", TypeDiff, "300", "320", 30)
	diff.DiffBaseGUID = "F"
	return &History{
		Full:  &full,
		Diffs: []BackupSet{diff},
		Logs: []BackupSet{
			bs("L1", TypeLog, "100", "200", 15),
			bs("L2", TypeLog, "200", "350", 45),
			bs("L3", TypeLog, "350", "400", 60),
		},
	}
}

func applied(b *BackupSet) *Applied {
	return &Applied{UUID: b.UUID, Type: b.Type, FirstLSN: b.FirstLSN, LastLSN: b.LastLSN}
}

func TestNextBackupWalksFullDiffLogs(t *testing.T) {
	h := chain()
	var got []string
	var cur *Applied
	for range 10 {
		b, err := NextBackup(h, cur, "fam", []string{pfx})
		if err != nil {
			t.Fatal(err)
		}
		if b == nil {
			break
		}
		got = append(got, b.UUID)
		cur = applied(b)
	}
	// After the differential (ends 320) L1 (ends 200) is contained and passed over; L2 holds 320.
	if strings.Join(got, ",") != "F,I,L2,L3" {
		t.Fatalf("restore order %v", got)
	}
}

func TestNextBackupWithoutDiffUsesEveryLog(t *testing.T) {
	h := chain()
	h.Diffs = nil
	p, err := Pending(h, nil, "fam", []string{pfx})
	if err != nil {
		t.Fatal(err)
	}
	ids := make([]string, 0, len(p))
	for _, b := range p {
		ids = append(ids, b.UUID)
	}
	if strings.Join(ids, ",") != "F,L1,L2,L3" {
		t.Fatalf("pending %v", ids)
	}
}

func TestMissingLogIsAChainBreakNeverSkipped(t *testing.T) {
	h := chain()
	h.Diffs = nil
	h.Logs = append(h.Logs[:1], h.Logs[2:]...) // L2 missing
	p, err := Pending(h, nil, "fam", []string{pfx})
	var cb *ChainBreakError
	if !errors.As(err, &cb) {
		t.Fatalf("want chain break, got %v", err)
	}
	if len(p) != 2 || p[1].UUID != "L1" {
		t.Fatalf("restorable part must stop before the gap: %v", p)
	}
	if !strings.Contains(cb.Msg, "200") || !strings.Contains(cb.Msg, "350") {
		t.Fatalf("message must name the gap: %s", cb.Msg)
	}
}

func TestOutOfOrderLogsAreSortedByLSN(t *testing.T) {
	h := chain()
	h.Diffs = nil
	a := &History{Full: h.Full, Logs: []BackupSet{h.Logs[2], h.Logs[0]}}
	b := &History{Logs: []BackupSet{h.Logs[1], h.Logs[0]}} // the other instance's msdb after a failover
	m := Merge(a, b)
	if len(m.Logs) != 3 || m.Logs[0].UUID != "L1" || m.Logs[1].UUID != "L2" || m.Logs[2].UUID != "L3" {
		t.Fatalf("merge: %+v", m.Logs)
	}
}

func TestBackupOutsidePrefixOrOtherFamilyBreaks(t *testing.T) {
	h := chain()
	h.Logs[1].Devices = []string{"/var/opt/mssql/backup/manual.trn"}
	_, err := Pending(h, nil, "fam", []string{pfx})
	if err == nil || !strings.Contains(err.Error(), "not under the backup prefix") {
		t.Fatalf("want prefix break, got %v", err)
	}
	h = chain()
	h.Logs[2].FamilyGUID = "other"
	_, err = Pending(h, nil, "fam", []string{pfx})
	if err == nil || !strings.Contains(err.Error(), "family") {
		t.Fatalf("want family break, got %v", err)
	}
}

func TestNoFullIsABreak(t *testing.T) {
	if _, err := NextBackup(&History{}, nil, "fam", []string{pfx}); err == nil {
		t.Fatal("no full must be reported")
	}
}

func TestStatements(t *testing.T) {
	moves, err := MoveClauses("OMS_Shell-HQ", []FileInfo{
		{LogicalName: "OMS", Type: "D", FileID: 1}, {LogicalName: "OMS_log", Type: "L", FileID: 2}, {LogicalName: "ft]x", Type: "F", FileID: 65537},
	}, "/var/opt/mssql/data/", "/var/opt/mssql/log")
	if err != nil {
		t.Fatal(err)
	}
	full := RestoreFullSQL("OMS_Shell-HQ", []string{pfx + "a.bak", pfx + "b'.bak"}, false, moves, false)
	for _, want := range []string{
		"RESTORE DATABASE [OMS_Shell-HQ] FROM URL = N'" + pfx + "a.bak', URL = N'" + pfx + "b''.bak'",
		"NORECOVERY", "CHECKSUM",
		"MOVE N'OMS' TO N'/var/opt/mssql/data/OMS_Shell-HQ_OMS.mdf'",
		"MOVE N'OMS_log' TO N'/var/opt/mssql/log/OMS_Shell-HQ_OMS_log.ldf'",
		"MOVE N'ft]x' TO N'/var/opt/mssql/data/OMS_Shell-HQ_ft_x.ftcat'",
	} {
		if !strings.Contains(full, want) {
			t.Errorf("full restore %q lacks %q", full, want)
		}
	}
	if strings.Contains(full, "REPLACE") || strings.Contains(strings.ReplaceAll(full, "NORECOVERY", ""), "RECOVERY") {
		t.Errorf("no REPLACE, no RECOVERY: %s", full)
	}
	if _, err := MoveClauses("x", []FileInfo{{LogicalName: "fs", Type: "S"}}, "/d", "/l"); err == nil {
		t.Error("FILESTREAM must be refused")
	}
	if got := TailLogBackupSQL("a]b", "/backup/t.trn", true); got != "BACKUP LOG [a]]b] TO DISK = N'/backup/t.trn' WITH NORECOVERY, CHECKSUM, COMPRESSION, INIT;" {
		t.Errorf("tail: %s", got)
	}
	if got := RemoveFromGroupSQL("OMS_AG", "OMS_X"); got != "ALTER AVAILABILITY GROUP [OMS_AG] REMOVE DATABASE [OMS_X];" {
		t.Errorf("remove: %s", got)
	}
	if got := RecoverSQL("OMS_X"); got != "RESTORE DATABASE [OMS_X] WITH RECOVERY;" {
		t.Errorf("recover: %s", got)
	}
	if got := TailDevice(pfx, "OMS_X", "tail", "20261117T000000Z", 2); got != pfx+"OMS_X_tail_20261117T000000Z_2.trn" {
		t.Errorf("tail device: %s", got)
	}
}

func TestBudget(t *testing.T) {
	files := []FileInfo{{Type: "D", Size: 10 << 30}, {Type: "L", Size: 2 << 30}}
	if _, why := budget(&Space{DataFree: 20 << 30, LogFree: 20 << 30, SameVolume: true}, files, nil, nil, 0, 5); why != "" {
		t.Errorf("12 GiB + 5 in 20 fits: %s", why)
	}
	if _, why := budget(&Space{DataFree: 20 << 30, LogFree: 20 << 30, SameVolume: true}, files, nil, nil, 4<<30, 5); why == "" {
		t.Error("another restore's reservation must count")
	}
	if _, why := budget(&Space{DataFree: 30 << 30, LogFree: 3 << 30}, files, nil, nil, 0, 5); why == "" || !strings.Contains(why, "log volume") {
		t.Errorf("separate log volume too small: %q", why)
	}
}

func TestRunnerOneJobPerKey(t *testing.T) {
	r := &Runner{}
	release := make(chan struct{})
	if !r.Start("ns/m@s/a", "x", 0, time.Now(), func(_ context.Context) error { <-release; return nil }) {
		t.Fatal("first start")
	}
	if r.Start("ns/m@s/a", "y", 0, time.Now(), func(_ context.Context) error { return nil }) {
		t.Fatal("second job under the same key must be refused")
	}
	if r.Count("@s/a") != 1 || !r.Busy("ns/m@") {
		t.Fatal("count/busy")
	}
	close(release)
	for range 100 {
		if _, ok := r.Take("ns/m@s/a"); ok {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("job never finished")
}

// SQL Server on Linux reports volume_mount_point as NULL (seen on 2025 RTM-CU11 in CI, run
// 45251683867, and on the dev cluster's 17.0.5005.3): the free space comes from the files that lie
// in the default directories.
func TestPickSpace(t *testing.T) {
	linux := []volumeFile{
		{Path: "/var/opt/mssql/data/master.mdf", Free: 50 << 30},
		{Path: "/var/opt/mssql/data/mastlog.ldf", Free: 50 << 30},
		{Path: "/var/opt/mssql/data/OMS_X.mdf", Free: 49 << 30},
	}
	sp, err := pickSpace("/var/opt/mssql/data/", "/var/opt/mssql/data/", linux)
	if err != nil || sp.DataFree != 49<<30 || sp.LogFree != 49<<30 || !sp.SameVolume {
		t.Fatalf("linux, NULL mount points: %+v %v", sp, err)
	}
	// No file in the log directory and no mount point: not determined.
	if _, err := pickSpace("/var/opt/mssql/data/", "/var/opt/mssql/log/", linux); err == nil {
		t.Error("a directory without files and without a mount point must not be guessed")
	}
	// Windows: mount points reported, separate log volume, no file in the data directory.
	win := []volumeFile{
		{Path: `C:\Program Files\MSSQL\DATA\master.mdf`, Mount: `C:\`, Free: 10 << 30},
		{Path: `L:\Logs\OMS_X_log.ldf`, Mount: `L:\`, Free: 3 << 30},
		{Path: `D:\Data\OMS_X.mdf`, Mount: `D:\`, Free: 80 << 30},
	}
	sp, err = pickSpace(`D:\Data\`, `L:\Logs\`, win)
	if err != nil || sp.DataFree != 80<<30 || sp.LogFree != 3<<30 || sp.SameVolume {
		t.Fatalf("windows, files in the directories: %+v %v", sp, err)
	}
	sp, err = pickSpace(`D:\Data2\`, `L:\Other\`, win)
	if err != nil || sp.DataFree != 80<<30 || sp.LogFree != 3<<30 || sp.SameVolume {
		t.Fatalf("windows, mount point fallback: %+v %v", sp, err)
	}
	// Different directories whose volumes cannot be told apart: one combined budget.
	sp, err = pickSpace("/data/", "/log/", []volumeFile{{Path: "/data/a.mdf", Free: 5 << 30}, {Path: "/log/a.ldf", Free: 6 << 30}})
	if err != nil || !sp.SameVolume {
		t.Fatalf("unknown volumes: %+v %v", sp, err)
	}
}

// SQLOP-33 review of #84: the cutover never goes on on a group status built from member checks
// read before the step began (the group controller may report from checks up to 30 s old;
// lastObserved is the time of the oldest).
func TestSQLOP33GroupReadyWantsAnObservationAfterTheStep(t *testing.T) {
	step := metav1.NewTime(time.Date(2026, 12, 18, 2, 0, 0, 0, time.UTC))
	g := &sqlv1alpha1.SQLDatabaseGroup{}
	g.Status.Phase, g.Status.Primary, g.Status.EndpointTarget = group.PhaseHealthy, "b", "10.0.0.2"
	g.Status.Replicas = []sqlv1alpha1.GroupReplicaStatus{
		{Member: "a", Joined: true, SynchronizationState: synchronized},
		{Member: "b", Joined: true, Role: rolePRIMARY},
	}
	for _, c := range []string{group.CondReady, group.CondProtected} {
		apimeta.SetStatusCondition(&g.Status.Conditions, metav1.Condition{Type: c, Status: metav1.ConditionTrue, Reason: "Test"})
	}
	members := []string{"a", "b"}
	for _, c := range []struct {
		name     string
		observed *metav1.Time
		ready    bool
	}{
		{"never observed", nil, false},
		{"observed before the step", &metav1.Time{Time: step.Add(-time.Second)}, false},
		{"observed at the step", &step, true},
		{"observed after the step", &metav1.Time{Time: step.Add(time.Second)}, true},
	} {
		g.Status.LastObserved = c.observed
		why := groupReady(g, members, &step)
		if (why == "") != c.ready {
			t.Errorf("%s: groupReady %q, want ready=%v", c.name, why, c.ready)
		}
	}
	g.Status.LastObserved = nil
	if why := groupReady(g, members, nil); why != "" {
		t.Errorf("no bound: %q", why)
	}
}
