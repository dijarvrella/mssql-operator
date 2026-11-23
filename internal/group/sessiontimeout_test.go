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
	"slices"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

// ---- statement builders (no API server) ----

func TestSessionTimeoutStatements(t *testing.T) {
	reps := []ReplicaDef{{ServerName: "p-a-0", EndpointURL: "tcp://a:5022", SessionTimeout: 12}, {ServerName: "p-b-0", EndpointURL: "tcp://b:5022", SessionTimeout: 12}}
	create := CreateGroupSQL("AG_X", "X", false, "Automatic", false, reps)
	if n := strings.Count(create, "SEEDING_MODE = AUTOMATIC, SESSION_TIMEOUT = 12, SECONDARY_ROLE"); n != 2 {
		t.Errorf("CREATE must carry SESSION_TIMEOUT = 12 on both replicas (%d):\n%s", n, create)
	}
	unset := CreateGroupSQL("AG_X", "X", false, "Automatic", false, []ReplicaDef{{ServerName: "p-a-0", EndpointURL: "tcp://a:5022"}})
	if strings.Contains(unset, "SESSION_TIMEOUT") {
		t.Errorf("unset (0): CREATE must leave SESSION_TIMEOUT out (SQL Server's default):\n%s", unset)
	}
	add := AddReplicaSQL("AG_X", "Manual", false, reps[0])
	if !strings.Contains(add, "SEEDING_MODE = MANUAL, SESSION_TIMEOUT = 12, SECONDARY_ROLE (ALLOW_CONNECTIONS = NO)") {
		t.Errorf("ADD REPLICA must carry SESSION_TIMEOUT:\n%s", add)
	}
	if strings.Contains(AddReplicaSQL("AG_X", "Manual", false, ReplicaDef{ServerName: "p", EndpointURL: "tcp://p:5022"}), "SESSION_TIMEOUT") {
		t.Errorf("unset (0): ADD REPLICA must leave SESSION_TIMEOUT out")
	}
	mod := SessionTimeoutSQL("AG]X", "p'a", 7)
	if !strings.HasPrefix(mod, externalCluster) || !strings.Contains(mod, "ALTER AVAILABILITY GROUP [AG]]X] MODIFY REPLICA ON N'p''a' WITH (SESSION_TIMEOUT = 7);") {
		t.Errorf("MODIFY REPLICA: %s", mod)
	}
	if !strings.Contains(SnapshotSQL, "ar.session_timeout") {
		t.Errorf("the snapshot must read sys.availability_replicas.session_timeout")
	}
	set := &sqlv1alpha1.SQLInstanceSet{}
	if SessionTimeout(set) != 0 || SessionTimeout(nil) != 0 {
		t.Errorf("unset must be 0 (not managed)")
	}
	set.Spec.Failover.SessionTimeoutSeconds = 15
	if SessionTimeout(set) != 15 {
		t.Errorf("SessionTimeout: %d", SessionTimeout(set))
	}
}

// TestSessionTimeoutUnsetChangesNothing: with the field unset (an object stored without the API's
// defaulting) the operator neither sends nor corrects SESSION_TIMEOUT, whatever the replicas show.
func TestSessionTimeoutUnsetChangesNothing(t *testing.T) {
	fake := newFakeCluster()
	set := &sqlv1alpha1.SQLInstanceSet{ObjectMeta: metav1.ObjectMeta{Name: "tier1", Namespace: "ns"}}
	g := &sqlv1alpha1.SQLDatabaseGroup{ObjectMeta: metav1.ObjectMeta{Name: "g", Namespace: "ns"}}
	g.Status.Primary = "b"
	ag := "AG_" + db
	pod := instanceset.PodName(set, "a")
	snap := &MemberSnapshot{Groups: map[string]*GroupInfo{ag: {Name: ag, LocalRole: rolePRIMARY, Replicas: map[string]ReplicaInfo{
		pod: {Server: pod, SessionTimeout: 30}, instanceset.PodName(set, "b"): {Server: instanceset.PodName(set, "b"), IsLocal: true, Role: rolePRIMARY, SessionTimeout: 30},
	}}}}
	st := &state{orig: g.DeepCopy(), g: g, set: set, ag: ag, members: []string{"a", "b"}, snaps: map[string]*MemberSnapshot{"b": snap},
		targets: map[string]instanceset.Target{"b": {Host: ipB}}}
	r := &Reconciler{Exec: fake, Snapshots: &SnapshotCache{Observer: fake}, Recorder: &recordingRecorder{}}
	if _, done := r.syncSessionTimeout(context.Background(), st); done {
		t.Fatalf("unset: a statement was sent")
	}
	if len(fake.all()) != 0 {
		t.Fatalf("unset: statements %v", fake.all())
	}
	if c := cond(g, CondSessionTimeout); c == nil || c.Reason != "NotManaged" {
		t.Fatalf("condition %+v", c)
	}
}

// ---- controller against the fake members and an envtest API server ----

func (h *harness) setSessionTimeout(n int32) {
	h.t.Helper()
	set := &sqlv1alpha1.SQLInstanceSet{}
	if err := k8sClient.Get(context.Background(), types.NamespacedName{Name: "tier1", Namespace: h.ns}, set); err != nil {
		h.t.Fatal(err)
	}
	set.Spec.Failover.SessionTimeoutSeconds = n
	if err := k8sClient.Update(context.Background(), set); err != nil {
		h.t.Fatal(err)
	}
	h.set = set
}

func (h *harness) timeouts(ag string) map[string]int32 {
	h.fake.mu.Lock()
	defer h.fake.mu.Unlock()
	out := map[string]int32{}
	for _, m := range []string{"a", "b", "c"} {
		pod := instanceset.PodName(h.set, m)
		out[m] = h.fake.timeout(ag, pod)
	}
	return out
}

func allTimeouts(got map[string]int32, want int32) bool {
	for _, v := range got {
		if v != want {
			return false
		}
	}
	return len(got) > 0
}

// The API defaults the field to 10 and refuses values outside 5..600.
func TestEnvSessionTimeoutDefaultAndValidation(t *testing.T) {
	h := newHarness(t, "")
	set := &sqlv1alpha1.SQLInstanceSet{}
	if err := k8sClient.Get(context.Background(), types.NamespacedName{Name: "tier1", Namespace: h.ns}, set); err != nil {
		t.Fatal(err)
	}
	if set.Spec.Failover.SessionTimeoutSeconds != 10 {
		t.Fatalf("default: %d", set.Spec.Failover.SessionTimeoutSeconds)
	}
	for _, bad := range []int32{4, 601} {
		cp := set.DeepCopy()
		cp.Spec.Failover.SessionTimeoutSeconds = bad
		if err := k8sClient.Update(context.Background(), cp); err == nil || !strings.Contains(err.Error(), "sessionTimeoutSeconds") {
			t.Errorf("%d must be refused: %v", bad, err)
		}
	}
	for _, ok := range []int32{5, 600} {
		cp := &sqlv1alpha1.SQLInstanceSet{}
		_ = k8sClient.Get(context.Background(), types.NamespacedName{Name: "tier1", Namespace: h.ns}, cp)
		cp.Spec.Failover.SessionTimeoutSeconds = ok
		if err := k8sClient.Update(context.Background(), cp); err != nil {
			t.Errorf("%d must be accepted: %v", ok, err)
		}
	}
}

// At create: CREATE carries the set's value on every replica; nothing is corrected afterwards.
func TestEnvSessionTimeoutAtCreate(t *testing.T) {
	h := newHarness(t, "")
	h.setSessionTimeout(15)
	h.fake.addDB(ipB, stateONLINE)
	var created string
	h.r.Exec = execFunc(func(ctx context.Context, tg instanceset.Target, batch string) error {
		if strings.Contains(batch, "CREATE AVAILABILITY GROUP") {
			created = batch
		}
		return h.fake.Exec(ctx, tg, batch)
	})
	h.newGroup("g", "b", nil)
	h.reconcileN("g", 10)
	g := h.group("g")
	if g.Status.Phase != PhaseHealthy {
		t.Fatalf("status %+v", g.Status)
	}
	if n := strings.Count(created, "SESSION_TIMEOUT = 15"); n != 3 {
		t.Fatalf("CREATE must carry SESSION_TIMEOUT = 15 on all three replicas (%d): %s", n, created)
	}
	if got := h.timeouts(AGName(g)); !allTimeouts(got, 15) {
		t.Fatalf("session timeouts %v", got)
	}
	if slices.Contains(h.fake.all(), ipB+": "+kTimeout) {
		t.Fatalf("no MODIFY REPLICA expected after a CREATE with the value: %v", h.fake.all())
	}
	if c := cond(g, CondSessionTimeout); c == nil || c.Status != metav1.ConditionTrue || c.Reason != "Applied" {
		t.Fatalf("condition %+v", c)
	}
}

// Drift: a replica changed behind the operator's back is set back, on the primary only, in one
// statement; a spec change re-sets every replica; steady state then sends nothing.
func TestEnvSessionTimeoutDriftAndSpecChange(t *testing.T) {
	h := newHarness(t, "")
	h.fake.addDB(ipB, stateONLINE)
	h.newGroup("g", "b", nil)
	h.reconcileN("g", 10)
	g := h.group("g")
	ag := AGName(g)
	if g.Status.Phase != PhaseHealthy || !allTimeouts(h.timeouts(ag), 10) {
		t.Fatalf("status %+v timeouts %v", g.Status, h.timeouts(ag))
	}

	h.fake.driftTimeout(ag, instanceset.PodName(h.set, "c"), 25)
	n := len(h.fake.all())
	h.reconcileN("g", 3)
	sent := h.fake.all()[n:]
	if !slices.Equal(sent, []string{ipB + ": " + kTimeout}) {
		t.Fatalf("drift: exactly one MODIFY REPLICA on the primary expected, got %v", sent)
	}
	if got := h.timeouts(ag); !allTimeouts(got, 10) {
		t.Fatalf("drift not corrected: %v", got)
	}
	if !strings.Contains(h.rec.all(), "SessionTimeoutApplied") || !strings.Contains(h.rec.all(), "sqlop-tier1-c-0 25 s") {
		t.Fatalf("event: %s", h.rec.all())
	}
	if c := cond(h.group("g"), CondSessionTimeout); c == nil || c.Status != metav1.ConditionTrue {
		t.Fatalf("condition after correction %+v", c)
	}

	h.setSessionTimeout(7)
	n = len(h.fake.all())
	h.reconcileN("g", 3)
	sent = h.fake.all()[n:]
	if !slices.Equal(sent, []string{ipB + ": " + kTimeout}) {
		t.Fatalf("spec change: one batch on the primary expected, got %v", sent)
	}
	if got := h.timeouts(ag); !allTimeouts(got, 7) {
		t.Fatalf("spec change not applied: %v", got)
	}
	n = len(h.fake.all())
	h.reconcileN("g", 3)
	if len(h.fake.all()) != n {
		t.Fatalf("statements in steady state: %v", h.fake.all()[n:])
	}
	if g := h.group("g"); g.Status.Phase != PhaseHealthy {
		t.Fatalf("phase %s", g.Status.Phase)
	}
}

// A refused MODIFY REPLICA does not block the group: the condition is False, one Warning event.
func TestEnvSessionTimeoutFailureDoesNotBlock(t *testing.T) {
	h := newHarness(t, "")
	h.fake.addDB(ipB, stateONLINE)
	h.newGroup("g", "b", nil)
	h.reconcileN("g", 10)
	ag := AGName(h.group("g"))
	h.fake.driftTimeout(ag, instanceset.PodName(h.set, "a"), 20)
	h.fake.failOn = "MODIFY REPLICA"
	h.reconcileN("g", 3)
	g := h.group("g")
	if c := cond(g, CondSessionTimeout); c == nil || c.Status != metav1.ConditionFalse || c.Reason != "ApplyFailed" {
		t.Fatalf("condition %+v", c)
	}
	if c := cond(g, CondBlocked); g.Status.Phase != PhaseHealthy || (c != nil && c.Status == metav1.ConditionTrue) {
		t.Fatalf("a failed SESSION_TIMEOUT must not block: phase %s conditions %+v", g.Status.Phase, g.Status.Conditions)
	}
	if n := strings.Count(h.rec.all(), "SessionTimeoutFailed"); n != 1 {
		t.Fatalf("one Warning event expected, got %d: %s", n, h.rec.all())
	}
	h.fake.failOn = ""
	h.reconcileN("g", 2)
	if got := h.timeouts(ag); !allTimeouts(got, 10) {
		t.Fatalf("not corrected after the failure cleared: %v", got)
	}
}
