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
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

func TestStatementsCarryExternalClusterContext(t *testing.T) {
	for name, s := range map[string]string{
		"create":   CreateGroupSQL("AG_X", "X", false, "Automatic", false, []ReplicaDef{{ServerName: "p-a-0", EndpointURL: "tcp://a:5022"}}),
		"join":     JoinSQL("AG_X"),
		"setrole":  SetRoleSecondarySQL("AG_X"),
		"required": SetRequiredSQL("AG_X", 1),
		"offline":  OfflineSQL("AG_X"),
		"force":    ForceFailoverSQL("AG_X"),
	} {
		if !strings.HasPrefix(s, "EXEC sp_set_session_context @key = N'external_cluster', @value = N'yes';") &&
			!strings.Contains(s, "external_cluster") {
			t.Errorf("%s: missing external_cluster session context:\n%s", name, s)
		}
	}
	if strings.Contains(ForceFailoverSQL("AG_X"), " FAILOVER;") {
		t.Errorf("only the forced failover is used on EXTERNAL groups")
	}
}

func TestCreateGroupSQLOptions(t *testing.T) {
	reps := []ReplicaDef{{ServerName: "p-a-0", EndpointURL: "tcp://a:5022"}, {ServerName: "p-b-0", EndpointURL: "tcp://b:5022"}}
	ent := CreateGroupSQL("AG_X", "X", false, "Automatic", true, reps)
	for _, want := range []string{"CLUSTER_TYPE = EXTERNAL", "FAILOVER_MODE = EXTERNAL", "SYNCHRONOUS_COMMIT", "SEEDING_MODE = AUTOMATIC", "ALLOW_CONNECTIONS = ALL", "FOR DATABASE [X]"} {
		if !strings.Contains(ent, want) {
			t.Errorf("enterprise create lacks %q", want)
		}
	}
	if strings.Contains(ent, "BASIC") || strings.Contains(ent, "REQUIRED_SYNCHRONIZED") {
		t.Errorf("enterprise create must not be BASIC nor set REQUIRED (0 at create, raised later)")
	}
	basic := CreateGroupSQL("AG_X", "X", true, "Manual", false, reps)
	for _, want := range []string{"BASIC", "SEEDING_MODE = MANUAL", "ALLOW_CONNECTIONS = NO"} {
		if !strings.Contains(basic, want) {
			t.Errorf("basic create lacks %q", want)
		}
	}
}

func TestQuotingAndDefaultName(t *testing.T) {
	if got := DefaultAGName("OMS_Skool-Kraft 2"); got != "AG_OMS_Skool_Kraft_2" {
		t.Errorf("DefaultAGName: %s", got)
	}
	if got := JoinRestoredDatabaseSQL("AG]x", "d'b"); !strings.Contains(got, "[AG]]x]") || !strings.Contains(got, "[d'b]") {
		t.Errorf("quoting: %s", got)
	}
	if got := ResumeSQL("d'b"); got != "ALTER DATABASE [d'b] SET HADR RESUME;" {
		t.Errorf("string quoting: %s", got)
	}
}

// countingObserver counts snapshot reads and concurrent readers.
type countingObserver struct {
	mu          sync.Mutex
	reads       int
	inFlight    int
	maxInFlight int
}

func (o *countingObserver) Snapshot(context.Context, instanceset.Target) (*MemberSnapshot, error) {
	o.mu.Lock()
	o.reads++
	o.inFlight++
	if o.inFlight > o.maxInFlight {
		o.maxInFlight = o.inFlight
	}
	o.mu.Unlock()
	time.Sleep(5 * time.Millisecond)
	o.mu.Lock()
	o.inFlight--
	o.mu.Unlock()
	return &MemberSnapshot{}, nil
}

// Scale (design 05): 85 groups on 3 members cost one batch per member per TTL, whatever the
// number of groups, and at most MaxConcurrent batches run at once.
func TestSnapshotCacheOneBatchPerMemberPerTTL(t *testing.T) {
	obs := &countingObserver{}
	now := time.Date(2026, 11, 18, 0, 0, 0, 0, time.UTC)
	var mu sync.Mutex
	c := &SnapshotCache{Observer: obs, TTL: 5 * time.Second, MaxConcurrent: 2, Now: func() time.Time { mu.Lock(); defer mu.Unlock(); return now }}
	hosts := []string{"10.0.0.1", "10.0.0.2", "10.0.0.3"}
	var wg sync.WaitGroup
	for g := range 85 {
		for _, h := range hosts {
			wg.Go(func() {
				if _, err := c.Snapshot(context.Background(), instanceset.Target{Host: h}); err != nil {
					t.Error(err, g)
				}
			})
		}
	}
	wg.Wait()
	if obs.reads != 3 {
		t.Fatalf("85 groups x 3 members: want 3 batches, got %d", obs.reads)
	}
	if obs.maxInFlight > 2 {
		t.Fatalf("concurrency bound 2 exceeded: %d", obs.maxInFlight)
	}
	mu.Lock()
	now = now.Add(6 * time.Second)
	mu.Unlock()
	for _, h := range hosts {
		_, _ = c.Snapshot(context.Background(), instanceset.Target{Host: h})
		_, _ = c.Snapshot(context.Background(), instanceset.Target{Host: h})
	}
	if obs.reads != 6 {
		t.Fatalf("after the TTL: want 6 batches, got %d", obs.reads)
	}
	c.Invalidate(hosts[0])
	_, _ = c.Snapshot(context.Background(), instanceset.Target{Host: hosts[0]})
	if obs.reads != 7 || c.Reads() != 7 {
		t.Fatalf("Invalidate forces a fresh read: %d/%d", obs.reads, c.Reads())
	}
}

// hangObserver answers at once with err, or, while gate is set, only once gate is closed (a hung
// member: the driver's read runs to its own timeout whatever the context says).
type hangObserver struct {
	mu    sync.Mutex
	reads int
	gate  chan struct{}
	err   error
}

func (o *hangObserver) Snapshot(context.Context, instanceset.Target) (*MemberSnapshot, error) {
	o.mu.Lock()
	o.reads++
	gate, err := o.gate, o.err
	o.mu.Unlock()
	if gate != nil {
		<-gate
	}
	if err != nil {
		return nil, err
	}
	return &MemberSnapshot{}, nil
}

func (o *hangObserver) count() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.reads
}

// Case F of real-SQL run 47500628220: a paused primary held each read to the driver's 15 s
// timeout, and every group's read and Invalidate of that host waited for the one before, so
// three groups' SET ROLE and RESUME went out 15 s apart. Once the host's last check failed, a
// caller while its next check runs gets that failure at once, and Invalidate never waits.
func TestSnapshotCacheHungFailingHostIsNotWaitedFor(t *testing.T) {
	obs := &hangObserver{err: &CheckError{Reason: CheckTimeout, Phase: "query", Err: context.DeadlineExceeded}}
	c := &SnapshotCache{Observer: obs, TTL: 5 * time.Second}
	tgt := instanceset.Target{Host: "10.0.0.2"}
	if _, err := c.Snapshot(context.Background(), tgt); err == nil {
		t.Fatal("first check: want its failure")
	}
	gate := make(chan struct{})
	obs.mu.Lock()
	obs.gate = gate
	obs.mu.Unlock()
	c.Invalidate(tgt.Host)
	hung := make(chan error, 1)
	go func() {
		_, err := c.Snapshot(context.Background(), tgt)
		hung <- err
	}()
	for obs.count() < 2 {
		time.Sleep(time.Millisecond)
	}
	start := time.Now()
	for range 30 {
		c.Invalidate(tgt.Host)
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_, err := c.Snapshot(ctx, tgt)
		cancel()
		if r, _ := checkReason(err); r != CheckTimeout {
			t.Fatalf("while the next check runs: want the last failure, got %v", err)
		}
	}
	if d := time.Since(start); d > time.Second {
		t.Fatalf("30 groups' Invalidate+read of the hung host took %s: they waited for its check", d)
	}
	if n := obs.count(); n != 2 {
		t.Fatalf("one check at a time per host: %d checks", n)
	}
	close(gate)
	if err := <-hung; err == nil {
		t.Fatal("the hung check: want its failure")
	}
}

// A healthy host's read in progress is shared by callers that arrive during it, unless a
// statement invalidated the host meanwhile: then they read again (fresh evidence after the
// statement), and a caller's context ends its wait.
func TestSnapshotCacheInflightSharedOnlyWithoutInvalidate(t *testing.T) {
	gate := make(chan struct{})
	obs := &hangObserver{gate: gate}
	c := &SnapshotCache{Observer: obs, TTL: 5 * time.Second}
	tgt := instanceset.Target{Host: "10.0.0.1"}
	first := make(chan error, 1)
	go func() {
		_, err := c.Snapshot(context.Background(), tgt)
		first <- err
	}()
	for obs.count() < 1 {
		time.Sleep(time.Millisecond)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	if _, err := c.Snapshot(ctx, tgt); err == nil {
		t.Fatal("a waiter's context ends its wait")
	}
	cancel()
	shared := make(chan error, 1)
	go func() {
		_, err := c.Snapshot(context.Background(), tgt)
		shared <- err
	}()
	time.Sleep(10 * time.Millisecond)
	close(gate)
	if err := <-first; err != nil {
		t.Fatal(err)
	}
	if err := <-shared; err != nil {
		t.Fatal(err)
	}
	if n := obs.count(); n != 1 {
		t.Fatalf("a caller during the read shares it: %d checks", n)
	}
	gate2 := make(chan struct{})
	obs.mu.Lock()
	obs.gate = gate2
	obs.mu.Unlock()
	c.Invalidate(tgt.Host)
	go func() { _, _ = c.Snapshot(context.Background(), tgt) }()
	for obs.count() < 2 {
		time.Sleep(time.Millisecond)
	}
	c.Invalidate(tgt.Host) // a statement during the read
	after := make(chan error, 1)
	go func() {
		_, err := c.Snapshot(context.Background(), tgt)
		after <- err
	}()
	time.Sleep(10 * time.Millisecond)
	obs.mu.Lock()
	obs.gate = nil
	obs.mu.Unlock()
	close(gate2)
	if err := <-after; err != nil {
		t.Fatal(err)
	}
	if n := obs.count(); n != 3 {
		t.Fatalf("a read running when Invalidate came is not reused: want 3 checks, got %d", n)
	}
}

func TestSnapshotSQLIsOneBatchWithThreeResultSets(t *testing.T) {
	if n := strings.Count(SnapshotSQL, "SELECT"); n < 3 {
		t.Fatalf("snapshot batch: %d SELECTs", n)
	}
	for _, want := range []string{"sys.databases", "sys.availability_groups", "sys.dm_hadr_availability_replica_states",
		"required_synchronized_secondaries_to_commit", "sequence_number", "is_local"} {
		if !strings.Contains(SnapshotSQL, want) {
			t.Errorf("snapshot batch lacks %s", want)
		}
	}
}

// SQLOP-33: the availability group views are each read once, alone, into a table variable; no
// result set of the member check joins a view (joined, their internal table-valued functions ran
// once per outer row: 1.58 M logical reads and ~8 s per check on a member with 86 groups).
func TestSnapshotSQLReadsEachGroupViewOnceAlone(t *testing.T) {
	views := []string{"sys.availability_groups", "sys.availability_replicas", "sys.dm_hadr_availability_replica_states", "sys.dm_hadr_database_replica_states"}
	if !strings.HasPrefix(SnapshotSQL, checkSessionSQL+snapshotHADRSQL) {
		t.Fatal("the member check does not start with the view reads")
	}
	rest := strings.TrimPrefix(SnapshotSQL, checkSessionSQL+snapshotHADRSQL)
	for _, v := range views {
		if strings.Count(snapshotHADRSQL, v) != 1 {
			t.Errorf("%s read %d times in the view reads, want 1", v, strings.Count(snapshotHADRSQL, v))
		}
		if strings.Contains(rest, v) {
			t.Errorf("a result set reads %s directly; it must join the table variable", v)
		}
	}
	for stmt := range strings.SplitSeq(snapshotHADRSQL, ";") {
		if (strings.Contains(stmt, "INSERT") && strings.Count(stmt, "FROM ") != 1) || strings.Contains(stmt, "JOIN") {
			t.Errorf("a view read is not a single-table SELECT: %s", strings.TrimSpace(stmt))
		}
	}
}

func TestPoolKeySeparatesCredentials(t *testing.T) {
	a := poolKey(instanceset.Target{Host: "h", Port: 1433, User: "sa", Password: "one"})
	b := poolKey(instanceset.Target{Host: "h", Port: 1433, User: "sa", Password: "two"})
	if a == b {
		t.Fatalf("a rotated password must not reuse the old connection pool")
	}
	if strings.Contains(a, "one") {
		t.Fatalf("the pool key must not contain the password")
	}
}

// rbacMarkerFiles are the files of this package allowed to carry RBAC markers.
var rbacMarkerFiles = map[string]bool{"controller.go": true}

func TestRBACMarkers(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	verbs := map[string]map[string]bool{}
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".go") {
			continue
		}
		src, err := os.ReadFile(e.Name())
		if err != nil {
			t.Fatal(err)
		}
		for line := range strings.SplitSeq(string(src), "\n") {
			line = strings.TrimSpace(line)
			if !strings.HasPrefix(line, "// +kubebuilder:rbac:") {
				continue
			}
			if !rbacMarkerFiles[e.Name()] {
				t.Errorf("RBAC marker in %s: %s", e.Name(), line)
			}
			var resources, vs []string
			for kv := range strings.SplitSeq(strings.TrimPrefix(line, "// +kubebuilder:rbac:"), ",") {
				k, v, _ := strings.Cut(kv, "=")
				switch k {
				case "resources":
					resources = strings.Split(v, ";")
				case "verbs":
					vs = strings.Split(v, ";")
				}
			}
			for _, r := range resources {
				if verbs[r] == nil {
					verbs[r] = map[string]bool{}
				}
				for _, v := range vs {
					verbs[r][v] = true
				}
			}
		}
	}
	for r, vs := range verbs {
		for _, bad := range []string{"delete", "deletecollection", "*"} {
			if vs[bad] && (r != "leases" || bad != "delete") {
				t.Errorf("%s must not have verb %s", r, bad)
			}
		}
	}
	for _, r := range []string{"sqldatabasegroups", "services", "endpointslices", "leases", "secrets", "sqlinstancesets"} {
		if verbs[r] == nil {
			t.Errorf("no marker for %s", r)
		}
	}
	if verbs["secrets"]["update"] || verbs["secrets"]["patch"] {
		t.Errorf("secret updates go through the namespaced Roles in config/tenant-rbac and config/sql-namespace-rbac, never the ClusterRole")
	}
	if verbs["secrets"]["list"] || verbs["secrets"]["watch"] || verbs["sqlinstancesets"]["update"] || verbs["sqlinstancesets"]["patch"] {
		t.Errorf("secrets by name only; instance sets read only: %v %v", verbs["secrets"], verbs["sqlinstancesets"])
	}
	_ = fmt.Sprint()
}
