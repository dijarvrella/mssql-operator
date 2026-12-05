//go:build sqlserver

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

// Real SQL Server test of the whole move (build tag sqlserver), for the harness of
// .github/workflows/sql-integration.yml (SQLOP-8). It needs, and skips cleanly without:
//
//   - SQLOP_ITEST_INSTANCES (members a,b,c = containers sqlop-<set>-<m>-0), SQLOP_ITEST_PASSWORD_FILE,
//     SQLOP_ITEST_CONTROL_NETWORK, SQLOP_ITEST_SET, SQLOP_ITEST_NAMESPACE, SQLOP_ITEST_EDITION
//     (Enterprise only), KUBEBUILDER_ASSETS;
//   - the old tier: SQLOP_ITEST_OLD_TIER_CONTAINER and SQLOP_TEST_SQL_PORT_OLD (workflow input
//     old_tier); without it member c plays the old tier and a, b are the targets;
//   - SQLOP_ITEST_SHARED_PATH: a directory mounted at that same path in every SQL container
//     (one Docker volume, writable by the mssql user, uid 10001); the backups go TO DISK there
//     (part move-disk); or
//   - SQLOP_ITEST_S3_URL (s3://host:port/bucket) and SQLOP_ITEST_S3_KEY_FILE ("access:secret"):
//     an S3 store every SQL container reaches and trusts (part move-s3, a MinIO container in the
//     job, no external bucket). The test creates the S3 credential on every instance with the
//     instance-set controller's own statement and the backups go TO URL under <url>/move/.
//
// Two databases, each with full, differential and log backups taken while a writer inserts rows:
//
//   - OMS_MoveT1 lives in a single-replica availability group on the old tier (CLUSTER_TYPE
//     EXTERNAL): the cutover REMOVEs it from that group on the real server; the response of the
//     RECOVER statement is lost once (the statement runs, the move sees an error) and the move must
//     observe the recovered copy instead of recovering another; every acknowledged row is checked on
//     the new primary; then the way back after recovery before the tenant started (new copy taken
//     back WITH NORECOVERY, its log shipped to the old tier, the old tier recovered, left outside its
//     group with the old group's report; the move never adds it back).
//   - OMS_MoveT2 is in no group: RECOVER fails (not executed) until the attempts are used up, then
//     the way back after the tail (RESTORE WITH RECOVERY on the old tier only) and every row checked.

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/capacity"
	"github.com/dijarvrella/mssql-operator/internal/group"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

type itInstance struct {
	member, container string
	t                 Target
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func containerIP(name, network string) (string, error) {
	out, err := exec.Command("docker", "inspect", "-f", "{{(index .NetworkSettings.Networks \""+network+"\").IPAddress}}", name).Output()
	if err != nil {
		return "", fmt.Errorf("docker inspect %s: %v", name, err)
	}
	return strings.TrimSpace(string(out)), nil
}

func openDB(t Target, database string) (*sql.DB, error) {
	u := &url.URL{Scheme: "sqlserver", User: url.UserPassword(t.User, t.Password), Host: net.JoinHostPort(t.Host, strconv.Itoa(t.Port))}
	q := url.Values{}
	q.Set("database", database)
	q.Set("encrypt", "true")
	q.Set("TrustServerCertificate", "true")
	q.Set("dial timeout", "5")
	q.Set("app name", "itest-move")
	u.RawQuery = q.Encode()
	return sql.Open("sqlserver", u.String())
}

func run(t *testing.T, tg Target, database, q string) {
	t.Helper()
	db, err := openDB(tg, database)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	if _, err := db.ExecContext(ctx, q); err != nil {
		t.Fatalf("%s on %s: %v", firstLine(q), tg.Host, sanitize(err))
	}
}

func firstLine(s string) string {
	if i := strings.IndexByte(s, '\n'); i > 0 {
		return s[:i]
	}
	return s
}

func ids(t *testing.T, tg Target, database string) map[int64]bool {
	t.Helper()
	db, err := openDB(tg, database)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	rows, err := db.QueryContext(ctx, "SELECT id FROM dbo.ledger")
	if err != nil {
		t.Fatalf("read ledger on %s: %v", tg.Host, sanitize(err))
	}
	defer func() { _ = rows.Close() }()
	out := map[int64]bool{}
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		out[id] = true
	}
	return out
}

// writer inserts rows on the old tier and records every id whose INSERT returned without error.
type writer struct {
	mu    sync.Mutex
	acked []int64
	stop  chan struct{}
	done  chan struct{}
}

func startWriter(t *testing.T, tg Target, database string) *writer {
	w := &writer{stop: make(chan struct{}), done: make(chan struct{})}
	db, err := openDB(tg, database)
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		defer close(w.done)
		defer func() { _ = db.Close() }()
		for id := int64(1); ; id++ {
			select {
			case <-w.stop:
				return
			default:
			}
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			_, err := db.ExecContext(ctx, "INSERT dbo.ledger (id, at) VALUES (@p1, SYSUTCDATETIME())", id)
			cancel()
			if err == nil {
				w.mu.Lock()
				w.acked = append(w.acked, id)
				w.mu.Unlock()
			}
			time.Sleep(20 * time.Millisecond)
		}
	}()
	return w
}

func (w *writer) halt() []int64 {
	close(w.stop)
	<-w.done
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]int64(nil), w.acked...)
}

func configureEndpoints(t *testing.T, set string, ins []itInstance) {
	t.Helper()
	ctx := context.Background()
	c := instanceset.TDSClient{}
	certs := map[string][]byte{}
	for pass := range 3 {
		for _, in := range ins {
			peers := map[string][]byte{}
			for n, der := range certs {
				if n != in.member {
					peers[n] = der
				}
			}
			it := instanceset.Target{Host: in.t.Host, Port: in.t.Port, User: in.t.User, Password: in.t.Password}
			info, err := c.Probe(ctx, it)
			if err != nil {
				t.Fatalf("probe %s: %v", in.member, err)
			}
			res, err := instanceset.ConfigureMember(ctx, c, it, instanceset.MemberConfig{
				Member: in.member, SetName: set, MasterKeyPassword: "Dmk-Itest-Passw0rd-1", EndpointPort: 5022,
				CertValidity: 365 * 24 * time.Hour, PeerCerts: peers, Primaries: info.Primaries, Replicas: info.Replicas,
				EndpointRepairAllowed: true,
			}, time.Now())
			if err != nil {
				t.Fatalf("configure %s (pass %d): %v", in.member, pass, err)
			}
			certs[in.member] = res.Certificate.DER
		}
	}
}

// faultSQL wraps the real client: lostOnce runs a statement and then reports an error once (a lost
// response); refuse fails a statement without running it.
type faultSQL struct {
	TDS
	mu       sync.Mutex
	lostOnce string
	refuse   string
	// failTailOnce sends the first tail-log backup to a device that cannot be created: SQL Server
	// itself fails it (msg 3201/3013) and the move retries with a new device (SQLOP-21).
	failTailOnce bool
	// orphanTailOnce reproduces dev 2026-11-24 15:53Z: the first tail-log backup writes its whole
	// file (here: the same BACKUP LOG without NORECOVERY, so the database stays ONLINE and the log
	// is truncated), msdb keeps no row for it (deleted), and the caller sees msg 3013.
	orphanTailOnce bool
}

// orphanHistorySQL deletes msdb's rows of the backups written to one device.
func orphanHistorySQL(device string) string {
	q := quoteString(device)
	return "DECLARE @ms TABLE (id int); INSERT @ms SELECT media_set_id FROM msdb.dbo.backupmediafamily WHERE physical_device_name = " + q + ";\n" +
		"DELETE FROM msdb.dbo.backupfile WHERE backup_set_id IN (SELECT backup_set_id FROM msdb.dbo.backupset WHERE media_set_id IN (SELECT id FROM @ms));\n" +
		"DELETE FROM msdb.dbo.backupfilegroup WHERE backup_set_id IN (SELECT backup_set_id FROM msdb.dbo.backupset WHERE media_set_id IN (SELECT id FROM @ms));\n" +
		"DELETE FROM msdb.dbo.backupset WHERE media_set_id IN (SELECT id FROM @ms);\n" +
		"DELETE FROM msdb.dbo.backupmediafamily WHERE media_set_id IN (SELECT id FROM @ms);\n" +
		"DELETE FROM msdb.dbo.backupmediaset WHERE media_set_id IN (SELECT id FROM @ms);"
}

// ExecCapture runs the tail batch; see failTailOnce.
func (f *faultSQL) ExecCapture(ctx context.Context, t Target, stmt string, timeout time.Duration) ([]TableCheck, error) {
	f.mu.Lock()
	fail := f.failTailOnce && strings.Contains(stmt, "WITH NORECOVERY")
	if fail {
		f.failTailOnce = false
	}
	f.mu.Unlock()
	if fail {
		if i := strings.Index(stmt, "TO DISK = N'"); i >= 0 {
			i += len("TO DISK = N'")
			j := strings.Index(stmt[i:], "'")
			// Under a file, so the directory cannot be created: SQL Server on Linux created a
			// missing directory under /var/opt/mssql and took the backup there (run 45446125478).
			stmt = stmt[:i] + "/dev/null/sqlop21/tail.trn" + stmt[i+j:]
		} else if i := strings.Index(stmt, "TO URL = N's3://"); i >= 0 {
			i += len("TO URL = N's3://")
			j := strings.Index(stmt[i:], "'")
			host, _, _ := strings.Cut(stmt[i:i+j], "/")
			// A bucket with no credential: SQL Server cannot open the device.
			stmt = stmt[:i] + host + "/sqlop21-no-such-bucket/tail.trn" + stmt[i+j:]
		}
	}
	f.mu.Lock()
	orphan := f.orphanTailOnce && strings.Contains(stmt, "WITH NORECOVERY, ")
	if orphan {
		f.orphanTailOnce = false
	}
	f.mu.Unlock()
	if orphan {
		i := strings.Index(stmt, "BACKUP LOG ")
		dev := stmt[strings.Index(stmt[i:], "N'")+i+2:]
		dev = dev[:strings.Index(dev, "'")]
		if _, err := f.TDS.ExecCapture(ctx, t, strings.Replace(stmt, "WITH NORECOVERY, ", "WITH ", 1), timeout); err != nil {
			return nil, err
		}
		if err := f.TDS.Exec(ctx, t, "", orphanHistorySQL(dev), time.Minute); err != nil {
			return nil, err
		}
		return nil, &SQLError{Number: 3013, Numbers: []int32{1205, 3013}, Message: "injected: BACKUP LOG is terminating abnormally (the file was written, msdb has no row)"}
	}
	return f.TDS.ExecCapture(ctx, t, stmt, timeout)
}

func (f *faultSQL) Exec(ctx context.Context, t Target, db, stmt string, timeout time.Duration) error {
	f.mu.Lock()
	refuse, lost := f.refuse != "" && strings.Contains(stmt, f.refuse), f.lostOnce != "" && strings.Contains(stmt, f.lostOnce)
	if lost {
		f.lostOnce = ""
	}
	f.mu.Unlock()
	if refuse {
		return errors.New("injected: statement not sent")
	}
	err := f.TDS.Exec(ctx, t, db, stmt, timeout)
	if lost && err == nil {
		return errors.New("injected: the response was lost after the statement ran")
	}
	return err
}

type itEnv struct {
	t         *testing.T
	pw        string
	ns, set   string
	members   []itInstance
	old       itInstance
	prefix    string
	s3URL     string // "" = backups TO DISK under prefix
	s3Access  string
	s3Secret  string
	preferred string
}

func TestSQLServerMove(t *testing.T) {
	spec, pwFile, dir := os.Getenv("SQLOP_ITEST_INSTANCES"), os.Getenv("SQLOP_ITEST_PASSWORD_FILE"), os.Getenv("SQLOP_ITEST_SHARED_PATH")
	s3URL, s3KeyFile := strings.TrimSuffix(os.Getenv("SQLOP_ITEST_S3_URL"), "/"), os.Getenv("SQLOP_ITEST_S3_KEY_FILE")
	switch {
	case spec == "" || pwFile == "":
		t.Skip("SQLOP_ITEST_INSTANCES / SQLOP_ITEST_PASSWORD_FILE not set (sql-integration workflow only)")
	case dir == "" && s3URL == "":
		t.Skip("neither SQLOP_ITEST_SHARED_PATH nor SQLOP_ITEST_S3_URL is set: the move test needs a backup location every SQL container reaches")
	case s3URL != "" && s3KeyFile == "":
		t.Skip("SQLOP_ITEST_S3_URL without SQLOP_ITEST_S3_KEY_FILE")
	case k8sClient == nil:
		t.Skip("KUBEBUILDER_ASSETS not set")
	case strings.HasPrefix(envOr("SQLOP_ITEST_EDITION", "EnterpriseDeveloper"), "Standard"):
		t.Skip("Standard edition: REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT is refused (41199), the group never reports Protected; the move test runs in the Enterprise job")
	}
	raw, err := os.ReadFile(pwFile)
	if err != nil {
		t.Fatal("password file")
	}
	e := &itEnv{t: t, pw: strings.TrimSpace(string(raw)), set: envOr("SQLOP_ITEST_SET", "itest"), ns: envOr("SQLOP_ITEST_NAMESPACE", "sqlop"),
		prefix: strings.TrimSuffix(dir, "/") + "/"}
	if s3URL != "" {
		key, err := os.ReadFile(s3KeyFile)
		if err != nil {
			t.Fatal("S3 key file")
		}
		ak, sk, ok := strings.Cut(strings.TrimSpace(string(key)), ":")
		if !ok {
			t.Fatal("S3 key file: want access:secret")
		}
		e.s3URL, e.s3Access, e.s3Secret, e.prefix = s3URL, ak, sk, s3URL+"/move/"
	}
	t.Logf("backup location: %s", e.prefix)
	network := envOr("SQLOP_ITEST_CONTROL_NETWORK", "bridge")
	for part := range strings.SplitSeq(spec, ",") {
		m, c, ok := strings.Cut(strings.TrimSpace(part), "=")
		if !ok {
			continue
		}
		ip, err := containerIP(c, network)
		if err != nil {
			t.Fatal(err)
		}
		e.members = append(e.members, itInstance{member: m, container: c, t: Target{Host: ip, Port: 1433, User: "sa", Password: e.pw}})
	}
	if c := os.Getenv("SQLOP_ITEST_OLD_TIER_CONTAINER"); c != "" {
		port, _ := strconv.Atoi(envOr("SQLOP_TEST_SQL_PORT_OLD", "14334"))
		e.old = itInstance{member: "old", container: c, t: Target{Host: "127.0.0.1", Port: port, User: "sa", Password: e.pw}}
	} else {
		if len(e.members) < 3 {
			t.Skip("needs three instances (or two plus the old tier)")
		}
		e.old, e.members = e.members[len(e.members)-1], e.members[:len(e.members)-1]
		t.Logf("no old-tier container: member %s plays the old tier", e.old.member)
	}
	if len(e.members) < 2 {
		t.Skip("needs two target members")
	}
	e.preferred = e.members[1].member
	configureEndpoints(t, e.set, append(append([]itInstance{}, e.members...), e.old))
	if e.s3URL != "" {
		// What the instance-set controller does for spec.backupCredential, on every instance.
		for _, in := range append(append([]itInstance{}, e.members...), e.old) {
			run(t, in.t, "master", instanceset.CredentialSQL(e.s3URL, e.s3Access, e.s3Secret))
		}
	}
	e.setup()
	t.Run("create-date-in-utc", func(t *testing.T) { e.createDateInUTC(t) })
	t.Run("backup-running-seen", func(t *testing.T) { e.backupRunningSeen(t) })
	t.Run("space-during-restores", func(t *testing.T) { e.spaceDuringRestores(t) })
	t.Run("absence-on-the-device", func(t *testing.T) { e.absenceOnTheDevice(t) })
	t.Run("in-group,lost-recover-response,rollback-after-recovery", func(t *testing.T) { e.moveInGroup(t) })
	t.Run("no-group,rollback-after-tail", func(t *testing.T) { e.moveRollbackAfterTail(t) })
}

func (e *itEnv) setup() {
	t, ctx := e.t, context.Background()
	if err := k8sClient.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: e.ns}}); err != nil && !apierrors.IsAlreadyExists(err) {
		t.Fatal(err)
	}
	for name, data := range map[string]map[string][]byte{
		"sa-move":   {"password": []byte(e.pw)},
		"legacy-sa": {"username": []byte("sa"), "password": []byte(e.pw)},
	} {
		if err := k8sClient.Create(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: e.ns}, Data: data}); err != nil && !apierrors.IsAlreadyExists(err) {
			t.Fatal(err)
		}
	}
	res := corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2"), corev1.ResourceMemory: resource.MustParse("32Gi")}
	set := &sqlv1alpha1.SQLInstanceSet{
		ObjectMeta: metav1.ObjectMeta{Name: e.set, Namespace: e.ns},
		Spec: sqlv1alpha1.SQLInstanceSetSpec{
			Edition: sqlv1alpha1.SQLEdition(envOr("SQLOP_ITEST_EDITION", "EnterpriseDeveloper")), AcceptEULA: true, Image: "mcr.microsoft.com/mssql/server@sha256:" + strings.Repeat("a", 64),
			SAPasswordSecretRef: corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: "sa-move"}, Key: "password"},
			Resources:           corev1.ResourceRequirements{Requests: res, Limits: res.DeepCopy()},
			Memory:              sqlv1alpha1.InstanceMemorySpec{MemoryLimitMB: 20000, MaxServerMemoryMB: 10000},
			Storage:             sqlv1alpha1.InstanceStorageSpec{Size: resource.MustParse("1Gi")},
		},
	}
	if e.s3URL != "" {
		set.Spec.BackupCredential = &sqlv1alpha1.BackupCredentialSpec{URL: e.s3URL, SecretRef: corev1.LocalObjectReference{Name: "s3-move"}}
	}
	for _, m := range []string{"a", "b", "c"} {
		set.Spec.Members = append(set.Spec.Members, sqlv1alpha1.InstanceSetMember{Name: m, NodeSelector: map[string]string{"m": m}})
	}
	if err := k8sClient.Create(ctx, set); err != nil && !apierrors.IsAlreadyExists(err) {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = k8sClient.Delete(context.Background(), set) })
	set.Status.Members = nil
	for _, in := range e.members {
		set.Status.Members = append(set.Status.Members, sqlv1alpha1.MemberStatus{Name: in.member, PodIP: in.t.Host, Ready: true, Reachable: true, Configured: true})
	}
	if err := k8sClient.Status().Update(ctx, set); err != nil {
		t.Fatal(err)
	}
}

func (e *itEnv) cleanup(database, oldAG string) {
	ctx := context.Background()
	for _, in := range append([]itInstance{e.old}, e.members...) {
		db, err := openDB(in.t, "master")
		if err != nil {
			continue
		}
		c, cancel := context.WithTimeout(ctx, time.Minute)
		for _, ag := range []string{group.DefaultAGName(database), oldAG} {
			if ag != "" {
				_, _ = db.ExecContext(c, fmt.Sprintf("EXEC sp_set_session_context @key = N'external_cluster', @value = N'yes'; IF EXISTS (SELECT 1 FROM sys.availability_groups WHERE name = N'%[1]s') DROP AVAILABILITY GROUP [%[1]s];", ag))
			}
		}
		_, _ = db.ExecContext(c, fmt.Sprintf("IF DB_ID(N'%[1]s') IS NOT NULL BEGIN IF DATABASEPROPERTYEX(N'%[1]s','Status') = 'ONLINE' ALTER DATABASE [%[1]s] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [%[1]s]; END", database))
		cancel()
		_ = db.Close()
	}
}

// oldTier creates the database with a ledger on the old tier (optionally in a single-replica
// EXTERNAL availability group), starts a writer and takes full, log, differential and log backups.
func (e *itEnv) oldTier(t *testing.T, database, ag string) (*writer, func(string)) {
	run(t, e.old.t, "master", fmt.Sprintf("CREATE DATABASE [%[1]s]; ALTER DATABASE [%[1]s] SET RECOVERY FULL;", database))
	run(t, e.old.t, database, "CREATE TABLE dbo.ledger (id bigint PRIMARY KEY, at datetime2 NOT NULL);")
	n := 0
	// TO DISK overwrites a file of the same name (INIT, FORMAT); TO URL names are unique per run.
	device, opts := "DISK", "INIT, FORMAT, CHECKSUM"
	if !IsDisk(e.prefix) {
		device, opts = "URL", "CHECKSUM"
	}
	backup := func(kind string) {
		n++
		switch kind {
		case "full":
			run(t, e.old.t, "master", fmt.Sprintf("BACKUP DATABASE [%s] TO %s = N'%s%s_full_%d.bak' WITH %s;", database, device, e.prefix, database, n, opts))
		case "diff":
			run(t, e.old.t, "master", fmt.Sprintf("BACKUP DATABASE [%s] TO %s = N'%s%s_diff_%d.bak' WITH DIFFERENTIAL, %s;", database, device, e.prefix, database, n, opts))
		default:
			run(t, e.old.t, "master", fmt.Sprintf("BACKUP LOG [%s] TO %s = N'%s%s_log_%d.trn' WITH %s;", database, device, e.prefix, database, n, opts))
		}
	}
	backup("full")
	if ag != "" {
		db, err := openDB(e.old.t, "master")
		if err != nil {
			t.Fatal(err)
		}
		var server string
		if err := db.QueryRow("SELECT CAST(@@SERVERNAME AS nvarchar(128))").Scan(&server); err != nil {
			t.Fatal(err)
		}
		_ = db.Close()
		run(t, e.old.t, "master", group.CreateGroupSQL(ag, database, false, "Automatic", false,
			[]group.ReplicaDef{{ServerName: server, EndpointURL: "TCP://" + e.old.container + ":5022"}}))
	}
	w := startWriter(t, e.old.t, database)
	time.Sleep(2 * time.Second)
	backup("log")
	time.Sleep(2 * time.Second)
	backup("diff")
	time.Sleep(2 * time.Second)
	backup("log")
	return w, backup
}

// mover drives the move controller and the group controller against the real instances.
type mover struct {
	t    *testing.T
	e    *itEnv
	key  types.NamespacedName
	r    *Reconciler
	gr   *group.Reconciler
	last string
}

func (e *itEnv) newMove(t *testing.T, name, database, ag string, sql SQL) *mover {
	ctx := context.Background()
	var placement []string
	for _, in := range e.members {
		placement = append(placement, in.member)
	}
	mv := &sqlv1alpha1.SQLDatabaseMove{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: e.ns},
		Spec: sqlv1alpha1.SQLDatabaseMoveSpec{
			InstanceSet: e.set, DatabaseName: database,
			Source:  sqlv1alpha1.MoveSource{Endpoint: "old-tier", AvailabilityGroup: ag},
			Backup:  sqlv1alpha1.MoveBackupSpec{URLPrefix: e.prefix},
			Group:   sqlv1alpha1.MoveGroupSpec{Name: name, Members: placement, PreferredPrimary: e.preferred},
			PreSeed: true, MinFreeGiB: 1,
		},
	}
	if err := k8sClient.Create(ctx, mv); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		for _, obj := range []client.Object{&sqlv1alpha1.SQLDatabaseMove{}, &sqlv1alpha1.SQLDatabaseGroup{}} {
			if k8sClient.Get(context.Background(), types.NamespacedName{Name: name, Namespace: e.ns}, obj) == nil {
				obj.SetFinalizers(nil)
				_ = k8sClient.Update(context.Background(), obj)
				_ = k8sClient.Delete(context.Background(), obj)
			}
		}
	})
	sources := map[string]SourceEndpoint{"old-tier": {Name: "old-tier", Host: e.old.t.Host, Port: e.old.t.Port, Production: boolp(false),
		CredentialsSecret: SecretRef{Namespace: e.ns, Name: "legacy-sa", UsernameKey: "username", PasswordKey: "password"}}}
	pool := &group.Pool{}
	return &mover{t: t, e: e, key: types.NamespacedName{Name: name, Namespace: e.ns},
		r:  &Reconciler{Client: k8sClient, APIReader: k8sClient, SQL: sql, Runner: &Runner{}, HistoryEvery: 2 * time.Second, Sources: sources},
		gr: &group.Reconciler{Client: k8sClient, Snapshots: &group.SnapshotCache{Observer: pool, TTL: 100 * time.Millisecond}, Exec: pool, Query: pool}}
}

func (m *mover) get() *sqlv1alpha1.SQLDatabaseMove {
	cur := &sqlv1alpha1.SQLDatabaseMove{}
	if err := k8sClient.Get(context.Background(), m.key, cur); err != nil {
		m.t.Fatal(err)
	}
	return cur
}

func (m *mover) update(fn func(*sqlv1alpha1.SQLDatabaseMove)) {
	for range 10 {
		cur := m.get()
		fn(cur)
		if err := k8sClient.Update(context.Background(), cur); err == nil {
			return
		} else if !apierrors.IsConflict(err) {
			m.t.Fatal(err)
		}
	}
	m.t.Fatal("update conflicts")
}

func (m *mover) drive(what string, timeout time.Duration, every func(), done func(*sqlv1alpha1.SQLDatabaseMove) bool) {
	m.t.Helper()
	ctx, start := context.Background(), time.Now()
	for {
		if _, err := m.r.Reconcile(ctx, ctrl.Request{NamespacedName: m.key}); err != nil {
			m.t.Logf("move reconcile error (retried): %v", err)
		}
		if _, err := m.gr.Reconcile(ctx, ctrl.Request{NamespacedName: m.key}); err != nil {
			m.t.Logf("group reconcile error (retried): %v", err)
		}
		cur := m.get()
		label := cur.Status.Phase
		if c := cur.Status.Cutover; c != nil {
			label += " step " + c.Step
		}
		if rb := cur.Status.Rollback; rb != nil {
			label += " rollback " + rb.Path + "/" + rb.Step
		}
		if b := cond(cur, CondBlocked); b != nil && b.Status == metav1.ConditionTrue {
			label += " blocked " + b.Reason + ": " + b.Message
		}
		if rc := cond(cur, CondReadyForCutover); rc != nil && rc.Status != metav1.ConditionTrue {
			label += " | ready: " + rc.Reason + ": " + rc.Message
		}
		if v := cond(cur, CondValid); v != nil && v.Status != metav1.ConditionTrue {
			label += " | invalid: " + v.Reason + ": " + v.Message
		}
		for _, ms := range cur.Status.Members {
			label += fmt.Sprintf(" | %s %s db=%s running=%q msg=%q", ms.Member, ms.State, ms.DatabaseState, ms.Running, ms.Message)
		}
		if label != m.last {
			m.t.Logf("%s [%s]: %s", what, time.Since(start).Round(time.Second), label)
			m.last = label
		}
		if done(cur) {
			return
		}
		if time.Since(start) > timeout {
			if b, err := json.MarshalIndent(cur.Status, "", "  "); err == nil {
				m.t.Logf("%s: status at the timeout:\n%s", what, b)
			}
			m.t.Fatalf("%s: not done after %s; %s", what, timeout, label)
		}
		if every != nil {
			every()
		}
		time.Sleep(time.Second)
	}
}

// preseedAndStop pre-seeds while the writer runs, then stops the tenant and requests the cutover.
func (m *mover) preseedAndStop(w *writer, backup func(string)) []int64 {
	last := time.Now()
	m.drive("pre-seed", 6*time.Minute, func() {
		if time.Since(last) > 5*time.Second {
			backup("log")
			last = time.Now()
		}
	}, func(mv *sqlv1alpha1.SQLDatabaseMove) bool { return mv.Status.Phase == PhaseReadyForCutover })
	acked := w.halt()
	backup("log")
	m.t.Logf("writer acknowledged %d rows on the old tier", len(acked))
	m.update(func(mv *sqlv1alpha1.SQLDatabaseMove) {
		mv.Spec.Cutover = sqlv1alpha1.MoveCutoverSpec{Requested: true, RequestedBy: "itest", TenantStopped: true,
			WindowStart: &metav1.Time{Time: time.Now().Add(-time.Minute)}, WindowEnd: &metav1.Time{Time: time.Now().Add(time.Hour)}}
		mv.Spec.AllowSourceTailLogBackup = true
	})
	return acked
}

func (e *itEnv) target(member string) Target {
	for _, in := range e.members {
		if in.member == member {
			return in.t
		}
	}
	return Target{}
}

// createDateInUTC (SQLOP-21): the create time TargetDatabase reports is the instance's own
// sys.databases.create_date converted with the instance's offset read once (TZOFFSET of
// SYSDATETIMEOFFSET), to the millisecond; and TZOFFSET has the sign the conversion assumes (local
// minus offset = UTC). The earlier two-clock offset was one minute early when its two readings fell
// on both sides of a minute.
func (e *itEnv) createDateInUTC(t *testing.T) {
	const database = "OMS_CreateDateT"
	tg := e.members[0].t
	run(t, tg, "master", "IF DB_ID(N'"+database+"') IS NOT NULL DROP DATABASE ["+database+"]; CREATE DATABASE ["+database+"];")
	t.Cleanup(func() { run(t, tg, "master", "IF DB_ID(N'"+database+"') IS NOT NULL DROP DATABASE ["+database+"];") })
	db, err := openDB(tg, "master")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	var local string
	var tz, sign int
	if err := db.QueryRowContext(ctx, `SELECT CONVERT(varchar(33), create_date, 126), DATEPART(TZOFFSET, SYSDATETIMEOFFSET()),
  DATEPART(TZOFFSET, CAST('2026-11-24T13:35:14.933+02:00' AS datetimeoffset)) FROM sys.databases WHERE name = @p1`, database).Scan(&local, &tz, &sign); err != nil {
		t.Fatal(sanitize(err))
	}
	if sign != 120 {
		t.Fatalf("TZOFFSET of +02:00 is %d, want 120 (the conversion subtracts it)", sign)
	}
	want := parseUTC(local).Add(-time.Duration(tz) * time.Minute)
	got, err := (TDS{}).TargetDatabase(ctx, tg, database, "", time.Now().Add(-time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if !got.Exists || !got.CreatedUTC.Equal(want) {
		t.Fatalf("TargetDatabase: exists %v, created %s; sys.databases create_date %s with offset %d min = %s",
			got.Exists, got.CreatedUTC.Format(time.RFC3339Nano), local, tz, want.Format(time.RFC3339Nano))
	}
	if d := got.NowUTC.Sub(got.CreatedUTC); d < 0 || d > 10*time.Minute {
		t.Fatalf("created %s is not shortly before the instance's now %s", got.CreatedUTC, got.NowUTC)
	}
	t.Logf("create_date %s (offset %d min) read as %s UTC", local, tz, got.CreatedUTC.Format(time.RFC3339Nano))
}

// absenceOnTheDevice (review 3 of #51) asks SQL Server itself: a file that does not exist in the
// backup location is absence (the move may retry its tail); a device SQL Server cannot reach is
// not (S3: a bucket without credential; disk: a path under a file).
func (e *itEnv) absenceOnTheDevice(t *testing.T) {
	tg := e.members[0].t
	disk := e.s3URL == ""
	ctx := context.Background()
	missing := e.prefix + fmt.Sprintf("sqlop21-missing-%d.trn", time.Now().UnixNano())
	if _, err := (TDS{}).BackupHeader(ctx, tg, missing, disk); !errors.Is(err, ErrBackupAbsent) {
		t.Fatalf("a missing file in the backup location must read as absent: %v", err)
	}
	if disk {
		// On disk a path that cannot exist reads exactly like a missing file (operating system
		// error 2, run 45465100472): the move therefore trusts "no file" only from a member that
		// reads the backup it applied last from the same location (locationReadable).
		_, err := (TDS{}).BackupHeader(ctx, tg, "/dev/null/sqlop21/x.trn", disk)
		t.Logf("missing file: absent; a path under /dev/null: %v (the location check decides)", err)
		return
	}
	host, _, _ := strings.Cut(strings.TrimPrefix(e.s3URL, "s3://"), "/")
	unreachable := "s3://" + host + "/sqlop21-no-such-bucket/x.trn"
	_, err := (TDS{}).BackupHeader(ctx, tg, unreachable, disk)
	if err == nil || errors.Is(err, ErrBackupAbsent) {
		t.Fatalf("a bucket without credential must not read as absent: %v", err)
	}
	t.Logf("missing object: absent; bucket without credential %s: %v", unreachable, err)
}

// backupRunningSeen (review 3 of #51): a BACKUP of a database started from a master connection,
// as the move's tail batch runs, shows as SourceDB.BackupRunning while it runs, and not after.
func (e *itEnv) backupRunningSeen(t *testing.T) {
	const database = "OMS_BackupRunT"
	tg := e.members[0].t
	run(t, tg, "master", "IF DB_ID(N'"+database+"') IS NOT NULL DROP DATABASE ["+database+"]; CREATE DATABASE ["+database+"];")
	t.Cleanup(func() {
		run(t, tg, "master", "IF DB_ID(N'"+database+"') IS NOT NULL DROP DATABASE ["+database+"];")
	})
	// About 200 MB, backed up with one small buffer: long enough to be seen running.
	run(t, tg, database, "CREATE TABLE dbo.t (c char(8000) NOT NULL); INSERT dbo.t SELECT TOP (25000) REPLICATE('x', 8000) FROM sys.all_objects a CROSS JOIN sys.all_objects b;")
	done := make(chan error, 1)
	go func() {
		db, err := openDB(tg, "master")
		if err != nil {
			done <- err
			return
		}
		defer func() { _ = db.Close() }()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
		defer cancel()
		_, err = db.ExecContext(ctx, "BACKUP DATABASE ["+database+"] TO DISK = N'/var/opt/mssql/data/sqlop21-backup-running.bak' WITH INIT, FORMAT, BUFFERCOUNT = 1, MAXTRANSFERSIZE = 65536;")
		done <- err
	}()
	seen, reads := false, 0
	for finished := false; !finished; {
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("BACKUP DATABASE: %v", sanitize(err))
			}
			finished = true
		case <-time.After(20 * time.Millisecond):
			d, err := (TDS{}).SourceDatabase(context.Background(), tg, database)
			if err != nil {
				t.Fatal(err)
			}
			reads++
			seen = seen || d.BackupRunning
		}
	}
	if !seen {
		t.Fatalf("a running BACKUP from a master connection was never seen in %d reads", reads)
	}
	if d, err := (TDS{}).SourceDatabase(context.Background(), tg, database); err != nil || d.BackupRunning {
		t.Fatalf("after the BACKUP: running %v, err %v", d != nil && d.BackupRunning, err)
	}
	t.Logf("BACKUP running seen (%d reads while it ran)", reads)
}

// spaceDuringRestores (SQLOP-32): two moves restore differentials at once on one member while the
// move's space query runs in a loop on it, as on production 2026-12-04 (sqlop-prod-b-0: the space
// query held a key lock on master.sys.sysbrickfiles and waited on DATABASE: 8:17, the copy a
// differential was restoring; the restore was the deadlock victim). The group's VolumeSQL and the
// capacity sampler's SampleSQL run in the same loop. Every restore must succeed; the queries may
// give way (1222 lock timeout or 1205 as the LOW victim) but never a restore.
func (e *itEnv) spaceDuringRestores(t *testing.T) {
	tg := e.members[0].t
	ctx := context.Background()
	const rounds = 3
	type copyDB struct {
		src, dst, full, diff string
		moves                []FileMove
	}
	var dbs []copyDB
	for i := range 2 {
		c := copyDB{src: fmt.Sprintf("OMS_SpaceT%d", i), dst: fmt.Sprintf("OMS_SpaceT%d_copy", i),
			full: fmt.Sprintf("/var/opt/mssql/data/sqlop32-space-%d.bak", i), diff: fmt.Sprintf("/var/opt/mssql/data/sqlop32-space-%d.dif", i)}
		dbs = append(dbs, c)
		drop := "IF DB_ID(N'" + c.src + "') IS NOT NULL DROP DATABASE [" + c.src + "]; IF DB_ID(N'" + c.dst + "') IS NOT NULL DROP DATABASE [" + c.dst + "];"
		run(t, tg, "master", drop+" CREATE DATABASE ["+c.src+"];")
		t.Cleanup(func() { run(t, tg, "master", drop) })
		// About 100 MB of changed pages after the full: a differential that takes a while.
		run(t, tg, c.src, "CREATE TABLE dbo.t (c char(8000) NOT NULL);")
		run(t, tg, "master", "BACKUP DATABASE ["+c.src+"] TO DISK = N'"+c.full+"' WITH INIT, FORMAT, CHECKSUM;")
		run(t, tg, c.src, "INSERT dbo.t SELECT TOP (12500) REPLICATE('x', 8000) FROM sys.all_objects a CROSS JOIN sys.all_objects b;")
		run(t, tg, "master", "BACKUP DATABASE ["+c.src+"] TO DISK = N'"+c.diff+"' WITH DIFFERENTIAL, INIT, FORMAT, CHECKSUM;")
		files, err := (TDS{}).FileList(ctx, tg, []string{c.full}, true)
		if err != nil {
			t.Fatal(err)
		}
		var moves []FileMove
		for _, f := range files {
			ext := ".mdf"
			if f.Type == "L" {
				ext = ".ldf"
			}
			moves = append(moves, FileMove{Logical: f.LogicalName, To: "/var/opt/mssql/data/" + c.dst + "_" + f.LogicalName + ext})
		}
		dbs[i].moves = moves
	}
	stop := make(chan struct{})
	var spaceOK, spaceGaveWay int
	var spaceErr error
	var wg sync.WaitGroup
	wg.Add(1)
	mon, err := openDB(tg, "master")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = mon.Close() }()
	// The space query, the group's volume read and the capacity sample, in turn.
	queries := []func() error{
		func() error { _, err := (TDS{}).Space(ctx, tg); return err },
		func() error {
			var total, avail string
			return sanitize(mon.QueryRowContext(ctx, group.VolumeSQL).Scan(&total, &avail))
		},
		func() error {
			v := make([]any, 9)
			for i := range v {
				v[i] = new(any)
			}
			return sanitize(mon.QueryRowContext(ctx, capacity.SampleSQL).Scan(v...))
		},
	}
	go func() {
		defer wg.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			err := queries[i%len(queries)]()
			switch {
			case err == nil:
				spaceOK++
			case HasErrorNumber(err, 1222) || HasErrorNumber(err, 1205):
				spaceGaveWay++
			default:
				spaceErr = err
				return
			}
		}
	}()
	for r := range rounds {
		// Each round starts the copies from their full again (a differential applies once).
		for _, c := range dbs {
			if err := (TDS{}).Exec(ctx, tg, "", DeadlockPriority+RestoreFullSQL(c.dst, []string{c.full}, true, c.moves, r > 0), 10*time.Minute); err != nil {
				close(stop)
				wg.Wait()
				t.Fatalf("round %d: full restore of %s: %v", r, c.dst, err)
			}
		}
		errs := make(chan error, len(dbs))
		for _, c := range dbs {
			go func() {
				errs <- (TDS{}).Exec(ctx, tg, "", DeadlockPriority+RestoreDiffSQL(c.dst, []string{c.diff}, true), 10*time.Minute)
			}()
		}
		for range dbs {
			if err := <-errs; err != nil {
				close(stop)
				wg.Wait()
				t.Fatalf("round %d: a differential restore failed while the space query ran: %v", r, err)
			}
		}
	}
	close(stop)
	wg.Wait()
	if spaceErr != nil {
		t.Fatalf("space query: %v", spaceErr)
	}
	if spaceOK == 0 {
		t.Fatalf("the space, volume and sample queries never succeeded (%d gave way)", spaceGaveWay)
	}
	sp, err := (TDS{}).Space(ctx, tg)
	if err != nil || sp.DataDir == "" || sp.DataFree <= 0 {
		t.Fatalf("space with two RESTORING copies on the member: %+v, %v", sp, err)
	}
	for i, q := range queries {
		if err := q(); err != nil {
			t.Fatalf("query %d (space, volume, sample) with two RESTORING copies on the member: %v", i, err)
		}
	}
	t.Logf("%d rounds of two differentials at once: all restored; space/volume/sample queries %d ok, %d gave way", rounds, spaceOK, spaceGaveWay)
}

func checkRows(t *testing.T, where string, tg Target, database string, acked []int64) {
	got := ids(t, tg, database)
	for _, id := range acked {
		if !got[id] {
			t.Fatalf("acknowledged row %d is missing on %s", id, where)
		}
	}
	t.Logf("all %d acknowledged rows are on %s (%d rows there)", len(acked), where, len(got))
}

func (e *itEnv) moveInGroup(t *testing.T) {
	const database, oldAG = "OMS_MoveT1", "OLDT_AG"
	e.cleanup(database, oldAG)
	t.Cleanup(func() { e.cleanup(database, oldAG) })
	w, backup := e.oldTier(t, database, oldAG)
	// The first tail-log backup fails on the server (after REMOVE: the source is outside its group,
	// as on dev 2026-11-24 15:53Z); the retry's device must be on record (no StatusMismatch).
	f := &faultSQL{lostOnce: "WITH RECOVERY;", failTailOnce: true}
	m := e.newMove(t, "itest-move-1", database, oldAG, f)
	acked := m.preseedAndStop(w, backup)
	m.drive("cutover", 10*time.Minute, nil, func(mv *sqlv1alpha1.SQLDatabaseMove) bool { return mv.Status.Phase == PhaseCutOver })
	c := m.get().Status.Cutover
	if c.RecoverSentTo != e.preferred || c.RemovedFromSourceGroupAt == nil {
		t.Fatalf("cutover record %+v", c)
	}
	// Disk and S3 (part move-s3): the first attempt's device holds no file, which the move must
	// read as absence (msg 3201 differs between DISK and URL) before it retries.
	if c.TailAttempt != 2 || !strings.HasSuffix(c.TailURL, "_2.trn") || c.Tail == nil {
		t.Fatalf("the tail after one failed attempt: attempt %d, device %s, tail %+v", c.TailAttempt, c.TailURL, c.Tail)
	}
	t.Logf("cutover: removed from %s, tail %s, recovered on %s (one lost response), outside the group %d s, SQL-side stop %d s",
		oldAG, c.TailURL, c.RecoverSentTo, c.OutsideGroupSeconds, c.WriteOutageSeconds)
	for _, in := range e.members {
		d, err := (TDS{}).SourceDatabase(context.Background(), in.t, database)
		if err != nil {
			t.Fatal(err)
		}
		if in.member != e.preferred && writable(d) {
			t.Fatalf("%s is writable too", in.member)
		}
	}
	checkRows(t, "the new primary", e.target(e.preferred), database, acked)
	// OBSERVATION T-MIG-6 (design 8.13, unverified): does msdb record the RESTORE DATABASE ... WITH
	// RECOVERY that recovered the target (no backup set read), and how does it appear?
	if ms := memberStatus(m.get(), e.preferred); ms.ChainStartedAt != nil {
		a, err := (TDS{}).RestoreAudit(context.Background(), e.target(e.preferred), database, "", ms.ChainStartedAt.Time)
		if err != nil {
			t.Logf("OBSERVATION T-MIG-6: restore history of %s not readable: %v", e.preferred, err)
		} else {
			t.Logf("OBSERVATION T-MIG-6: %s after its recovery: %d restores recorded by the move (digest %s); msdb rows since its chain started: %+v; backups taken there: %d",
				e.preferred, ms.RestoresConfirmed, ms.RestoreDigest, a.Restores, a.BackupsTaken)
		}
	}

	m.update(func(mv *sqlv1alpha1.SQLDatabaseMove) {
		mv.Spec.Rollback = sqlv1alpha1.MoveRollbackSpec{Requested: true, AllowSourceRecovery: true, Reason: "itest: way back before start"}
	})
	m.drive("rollback waits for the group", 2*time.Minute, nil, func(mv *sqlv1alpha1.SQLDatabaseMove) bool {
		return mv.Status.Rollback != nil && mv.Status.Rollback.Step == RStepWaitGroupDeleted
	})
	g := &sqlv1alpha1.SQLDatabaseGroup{}
	if err := k8sClient.Get(context.Background(), m.key, g); err != nil {
		t.Fatal(err)
	}
	g.Annotations = map[string]string{sqlv1alpha1.AnnotationConfirmDelete: g.Name}
	if err := k8sClient.Update(context.Background(), g); err != nil {
		t.Fatal(err)
	}
	if err := k8sClient.Delete(context.Background(), g); err != nil {
		t.Fatal(err)
	}
	// OBSERVATION T-MIG-5 (design 8.13, unverified): what a former secondary reports after the move's
	// REMOVE on the new primary, against the hardened position the move recorded before it and the
	// new-tier tail. Logged whether or not the way back completes.
	defer func() {
		rb := m.get().Status.Rollback
		if rb == nil {
			t.Logf("OBSERVATION T-MIG-5: no rollback status")
			return
		}
		tail := ""
		if rb.NewTierTail != nil {
			tail = rb.NewTierTail.LastLSN
		}
		t.Logf("OBSERVATION T-MIG-5: removal %+v, new-tier tail %q, recorded readings %+v", rb.NewGroupRemoval, tail, rb.HardenedReadings)
		for _, in := range e.members {
			if in.member == e.preferred {
				continue
			}
			ms, err := (TDS{}).MemberState(context.Background(), in.t, database, m.get().Status.SourceFamilyGUID)
			if err != nil {
				t.Logf("OBSERVATION T-MIG-5: %s not readable: %v", in.member, err)
				continue
			}
			t.Logf("OBSERVATION T-MIG-5: %s after REMOVE: state %s group %q restored %q backed up %q redo_start %q hardened %q other copies %v",
				in.member, ms.State, ms.Group, ms.RestoredLSN, ms.BackedUpLSN, ms.RedoLSN, ms.HardenedLSN, ms.OtherCopies)
		}
		for _, o := range m.get().Status.WayBackObservations {
			t.Logf("OBSERVATION T-MIG-5: way back saw %s: %s; proof %q", o.Member, o.Detail, o.Proof)
		}
	}()
	m.drive("rollback", 10*time.Minute, nil, func(mv *sqlv1alpha1.SQLDatabaseMove) bool { return mv.Status.Phase == PhaseRolledBack })
	checkRows(t, "the old tier after the rollback", e.old.t, database, acked)
	src, err := (TDS{}).SourceDatabase(context.Background(), e.old.t, database)
	if err != nil {
		t.Fatal(err)
	}
	// The move never adds the database back to the old group: it ends ONLINE outside it.
	if src.Group != "" || src.State != stateONLINE {
		t.Fatalf("the old tier's database is %s in %q after the rollback, want ONLINE outside any group", src.State, src.Group)
	}
	t.Logf("old group report: %s", m.get().Status.Rollback.OldGroupReport)
	nd, err := (TDS{}).SourceDatabase(context.Background(), e.target(e.preferred), database)
	if err != nil {
		t.Fatal(err)
	}
	if nd.State != stateRESTORING {
		t.Fatalf("the new copy is %s after the rollback, want RESTORING", nd.State)
	}
}

func (e *itEnv) moveRollbackAfterTail(t *testing.T) {
	const database = "OMS_MoveT2"
	e.cleanup(database, "")
	t.Cleanup(func() { e.cleanup(database, "") })
	w, backup := e.oldTier(t, database, "")
	// The first tail writes its whole file and fails without an msdb row (SQLOP-21 (4a)): the file
	// is read, recorded as part of the chain and applied before the retry's tail.
	f := &faultSQL{refuse: "WITH RECOVERY;", orphanTailOnce: true}
	m := e.newMove(t, "itest-move-2", database, "", f)
	acked := m.preseedAndStop(w, backup)
	m.drive("cutover until recovery is refused", 10*time.Minute, nil, func(mv *sqlv1alpha1.SQLDatabaseMove) bool {
		return mv.Status.Cutover != nil && mv.Status.Cutover.Step == StepRecover && mv.Status.Cutover.Attempts >= maxAttempts
	})
	if c := m.get().Status.Cutover; c.TailAttempt != 2 || c.Tail == nil || !strings.HasSuffix(c.TailURL, "_2.trn") || c.TailAppliedAt == nil {
		t.Fatalf("after an orphaned first tail: attempt %d, tail %s %+v, applied %v", c.TailAttempt, c.TailURL, c.Tail, c.TailAppliedAt)
	}
	f.mu.Lock()
	f.refuse = ""
	f.mu.Unlock()
	m.update(func(mv *sqlv1alpha1.SQLDatabaseMove) {
		mv.Spec.Rollback = sqlv1alpha1.MoveRollbackSpec{Requested: true, AllowSourceRecovery: true, Reason: "itest: way back after the tail"}
	})
	m.drive("rollback after the tail", 5*time.Minute, nil, func(mv *sqlv1alpha1.SQLDatabaseMove) bool { return mv.Status.Phase == PhaseRolledBack })
	// RECOVER was recorded (then refused): every member is read, none is writable, nothing newer
	// than the tail was backed up, so the source is recovered at the tail.
	if rb := m.get().Status.Rollback; rb.Path != PathAfterRecovery || rb.NewTierPrimary != "" {
		t.Fatalf("rollback %+v, want %s without a new-tier primary", rb, PathAfterRecovery)
	}
	checkRows(t, "the old tier after the rollback", e.old.t, database, acked)
	for _, in := range e.members {
		d, err := (TDS{}).SourceDatabase(context.Background(), in.t, database)
		if err != nil {
			t.Fatal(err)
		}
		if writable(d) {
			t.Fatalf("%s holds a writable copy after the rollback", in.member)
		}
	}
}
