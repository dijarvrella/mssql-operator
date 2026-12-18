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

package health

import (
	"context"
	"errors"
	"maps"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/events"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

// tier is a scripted set of three members. Every reading of a member advances its counters by one
// interval at its current rates.
type tier struct {
	mu                 sync.Mutex
	ms, wait           map[string]float64 // per log write, per commit wait
	down               map[string]bool
	asyncOn            map[string]bool // copies on these members are asynchronous
	total              map[string]*Counters
	countersN, copiesN int
}

func newTier() *tier {
	s := &tier{ms: map[string]float64{"a": 1.5, "b": 1.5, "c": 1.5}, wait: map[string]float64{"a": 5, "b": 5, "c": 5},
		down: map[string]bool{}, asyncOn: map[string]bool{}, total: map[string]*Counters{}}
	for m := range s.ms {
		s.total[m] = &Counters{Started: "2026-12-01T00:00:00", Files: map[[2]int64]File{{5, 2}: {Kind: "secondary"}, {6, 2}: {Kind: "primary"}}}
	}
	return s
}

var memberOf = map[string]string{"10.0.0.1": "a", "10.0.0.2": "b", "10.0.0.3": "c"}

func (s *tier) Counters(_ context.Context, t instanceset.Target) (*Counters, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.countersN++
	m := memberOf[t.Host]
	c := s.total[m]
	for k, f := range c.Files {
		f.Writes += 1000
		f.StallMs += int64(1000 * s.ms[m])
		f.Bytes += 4096000
		c.Files[k] = f
	}
	c.Commit.N += 100
	c.Commit.Ms += int64(100 * s.wait[m])
	c.LogWait.N += 1000
	c.LogWait.Ms += 2000
	if s.down[m] {
		return nil, errors.New("no answer within the read bound")
	}
	out := *c
	out.Files = maps.Clone(c.Files)
	return &out, nil
}

// Copies: every member hosts one group with copies on both others.
func (s *tier) Copies(_ context.Context, t instanceset.Target) ([]Copy, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.copiesN++
	var out []Copy
	for _, o := range []string{"a", "b", "c"} {
		if o == memberOf[t.Host] {
			continue
		}
		c := Copy{Group: "g" + memberOf[t.Host], Server: "sqlop-tier1-" + o + "-0", Mode: modeSync, Connected: "CONNECTED", State: "SYNCHRONIZED"}
		if s.asyncOn[o] {
			c.Mode, c.State = modeAsync, "SYNCHRONIZING"
		}
		out = append(out, c)
	}
	return out, nil
}

type harness struct {
	t   *testing.T
	r   *Runner
	c   client.Client
	sql *tier
	rec *events.FakeRecorder
	now time.Time
}

func newHarness(t *testing.T, change func(*sqlv1alpha1.SQLInstanceSet), objs ...client.Object) *harness {
	t.Helper()
	set := &sqlv1alpha1.SQLInstanceSet{
		ObjectMeta: metav1.ObjectMeta{Name: "tier1", Namespace: "sqlop"},
		Spec: sqlv1alpha1.SQLInstanceSetSpec{
			SAPasswordSecretRef: corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: "sa"}, Key: "password"},
			Members:             []sqlv1alpha1.InstanceSetMember{{Name: "a"}, {Name: "b"}, {Name: "c"}},
			SlowMember:          &sqlv1alpha1.SlowMemberSpec{Detection: sqlv1alpha1.SlowMemberDetectionReport},
		},
		Status: sqlv1alpha1.SQLInstanceSetStatus{Members: []sqlv1alpha1.MemberStatus{
			{Name: "a", PodIP: "10.0.0.1"}, {Name: "b", PodIP: "10.0.0.2"}, {Name: "c", PodIP: "10.0.0.3"},
		}},
	}
	if change != nil {
		change(set)
	}
	if got := instanceset.PodName(set, "b"); got != "sqlop-tier1-b-0" {
		t.Fatalf("pod name %q: the scripted copies use another", got)
	}
	sec := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "sa", Namespace: "sqlop"}, Data: map[string][]byte{"password": []byte("pw")}}
	scheme := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(scheme)
	_ = sqlv1alpha1.AddToScheme(scheme)
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(append(objs, set, sec)...).
		WithStatusSubresource(&sqlv1alpha1.SQLInstanceSet{}, &sqlv1alpha1.SQLDatabaseGroup{}).Build()
	h := &harness{t: t, c: c, sql: newTier(), now: t0}
	h.restart()
	return h
}

// restart replaces the runner, as a new operator process would.
func (h *harness) restart() {
	h.rec = events.NewFakeRecorder(100)
	h.r = &Runner{Reader: h.c, Client: h.c, Recorder: h.rec, SQL: h.sql, Now: func() time.Time { return h.now }, Collector: NewCollector()}
}

func (h *harness) pass(n int) {
	for range n {
		h.now = h.now.Add(DefaultInterval)
		h.r.Pass(context.Background())
	}
}

func (h *harness) windows(n int) { h.pass(n * windowIntervals) }

func (h *harness) set() *sqlv1alpha1.SQLInstanceSet {
	h.t.Helper()
	set := &sqlv1alpha1.SQLInstanceSet{}
	if err := h.c.Get(context.Background(), types.NamespacedName{Name: "tier1", Namespace: "sqlop"}, set); err != nil {
		h.t.Fatal(err)
	}
	return set
}

func (h *harness) health(m string) sqlv1alpha1.MemberHealthStatus {
	h.t.Helper()
	for _, x := range h.set().Status.MemberHealth {
		if x.Name == m {
			return x
		}
	}
	h.t.Fatalf("no memberHealth for %s", m)
	return sqlv1alpha1.MemberHealthStatus{}
}

func (h *harness) cond(kind string) metav1.Condition {
	if c := apimeta.FindStatusCondition(h.set().Status.Conditions, kind); c != nil {
		return *c
	}
	return metav1.Condition{}
}

// events returns the events so far that contain s.
func (h *harness) events(s string) []string {
	var out []string
	for {
		select {
		case e := <-h.rec.Events:
			if strings.Contains(e, s) {
				out = append(out, e)
			}
		default:
			return out
		}
	}
}

func (h *harness) slow() {
	h.sql.ms["b"], h.sql.wait["a"], h.sql.wait["c"] = 8, 900, 900
}

func TestRunnerReportsASlowMemberAndItsRecovery(t *testing.T) {
	h := newHarness(t, nil)
	h.windows(1)
	if b := h.health("b"); b.Verdict != string(Healthy) || b.Windows != "H" {
		t.Fatalf("before: %+v", b)
	}
	if c := h.cond(sqlv1alpha1.ConditionMemberSlow); c.Status != metav1.ConditionFalse || c.Reason != string(Healthy) {
		t.Errorf("before: %+v", c)
	}
	h.slow()
	h.windows(4)
	b := h.health("b")
	if b.Verdict != string(Slow) || b.Windows != "HSSSS" || b.LogWriteMs != "8.0" || b.PeerMedianMs != "1.5" || b.CommitWaitMs["a"] != 900 || b.CommitWaitMs["c"] != 900 {
		t.Errorf("slow: %+v", b)
	}
	for _, m := range []string{"a", "c"} {
		if x := h.health(m); x.Verdict != string(Healthy) {
			t.Errorf("%s: %+v", m, x)
		}
	}
	c := h.cond(sqlv1alpha1.ConditionMemberSlow)
	if c.Status != metav1.ConditionTrue || c.Reason != string(Slow) || !strings.Contains(c.Message, "member b: 8.0 ms") || strings.Contains(c.Message, "member a") {
		t.Errorf("condition: %+v", c)
	}
	if v := h.verdictMetric("b", Slow); v != 1 {
		t.Errorf("sqlop_member_health{b,Slow} = %v", v)
	}
	if e := h.events("MemberSlow"); len(e) != 1 {
		t.Errorf("MemberSlow events: %q", e)
	}
	h.sql.ms["b"], h.sql.wait["a"], h.sql.wait["c"] = 1.5, 5, 5
	h.windows(5)
	if b := h.health("b"); b.Verdict != string(Recovering) {
		t.Errorf("after five clean windows: %+v", b)
	}
	h.windows(30)
	if b := h.health("b"); b.Verdict != string(Healthy) {
		t.Errorf("after healthyFor: %+v", b)
	}
	if e := h.events("MemberSlow"); len(e) != 0 {
		t.Errorf("more MemberSlow events: %q", e)
	}
}

// verdictMetric is sqlop_member_health of a member and verdict.
func (h *harness) verdictMetric(member string, v Verdict) float64 {
	h.t.Helper()
	reg := prometheus.NewPedanticRegistry()
	reg.MustRegister(h.r.Collector)
	families, err := reg.Gather()
	if err != nil {
		h.t.Fatal(err)
	}
	for _, f := range families {
		if f.GetName() != "sqlop_member_health" {
			continue
		}
		for _, m := range f.GetMetric() {
			l := map[string]string{}
			for _, p := range m.GetLabel() {
				l[p.GetName()] = p.GetValue()
			}
			if l["member"] == member && l["verdict"] == string(v) {
				return m.GetGauge().GetValue()
			}
		}
	}
	h.t.Fatalf("no sqlop_member_health for %s %s", member, v)
	return 0
}

// Off, in the spec or by default: not one read, and what an earlier detector wrote is removed.
func TestRunnerOffReadsNothing(t *testing.T) {
	for name, spec := range map[string]*sqlv1alpha1.SlowMemberSpec{"unset": nil, "Off": {Detection: sqlv1alpha1.SlowMemberDetectionOff}} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, func(s *sqlv1alpha1.SQLInstanceSet) {
				s.Spec.SlowMember = spec
				s.Status.MemberHealth = []sqlv1alpha1.MemberHealthStatus{{Name: "b", Verdict: string(Slow), Since: metav1.NewTime(t0)}}
				s.Status.Conditions = []metav1.Condition{{Type: sqlv1alpha1.ConditionMemberSlow, Status: metav1.ConditionTrue, Reason: string(Slow), LastTransitionTime: metav1.NewTime(t0)},
					{Type: "Ready", Status: metav1.ConditionTrue, Reason: "Ready", LastTransitionTime: metav1.NewTime(t0)}}
			})
			h.windows(1)
			if h.sql.countersN+h.sql.copiesN != 0 {
				t.Errorf("%d reads", h.sql.countersN+h.sql.copiesN)
			}
			if s := h.set().Status; len(s.MemberHealth) != 0 || len(s.Conditions) != 1 || s.Conditions[0].Type != "Ready" {
				t.Errorf("status: %+v", s)
			}
		})
	}
}

// A new operator process continues the verdict and does not send its event again.
func TestRunnerContinuesAfterARestart(t *testing.T) {
	h := newHarness(t, nil)
	h.slow()
	h.windows(5)
	since := h.health("b").Since
	h.restart()
	h.windows(2)
	if b := h.health("b"); b.Verdict != string(Slow) || !b.Since.Equal(&since) {
		t.Errorf("after the restart: %+v, want Slow since %s", b, since)
	}
	if e := h.events("MemberSlow"); len(e) != 0 {
		t.Errorf("sent again: %q", e)
	}
}

func seedSlot(name string, renewed time.Time) *coordinationv1.Lease {
	d, at := int32(3600), metav1.NewMicroTime(renewed)
	return &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "sqlop",
		Labels: map[string]string{sqlv1alpha1.LabelSeedSlot: "true", sqlv1alpha1.LabelMember: "b"}},
		Spec: coordinationv1.LeaseSpec{RenewTime: &at, LeaseDurationSeconds: &d}}
}

// A member that is being seeded or restored onto is not judged.
func TestRunnerDoesNotJudgeASeededMember(t *testing.T) {
	group := &sqlv1alpha1.SQLDatabaseGroup{ObjectMeta: metav1.ObjectMeta{Name: "g1", Namespace: "sqlop"},
		Spec: sqlv1alpha1.SQLDatabaseGroupSpec{InstanceSet: "tier1"},
		Status: sqlv1alpha1.SQLDatabaseGroupStatus{Placement: &sqlv1alpha1.GroupPlacementStatus{
			Change: &sqlv1alpha1.GroupCopyChange{Kind: "AddCopy", To: "b", RequestedBy: "Planner", Step: "Seeding"}}}}
	settling := group.DeepCopy()
	settling.Status.Placement.Change.Step = sqlv1alpha1.CopyStepSettle
	for name, c := range map[string]struct {
		obj  client.Object
		want string
	}{
		"seeding slot":         {seedSlot("slot", t0), string(Unknown)},
		"copy change":          {group, string(Unknown)},
		"copy change settling": {settling, string(Unknown)},
		"an expired slot only": {seedSlot("slot", t0.Add(-2*time.Hour)), string(Slow)},
	} {
		t.Run(name, func(t *testing.T) {
			h := newHarness(t, nil, c.obj)
			h.slow()
			h.windows(5)
			if b := h.health("b"); b.Verdict != c.want {
				t.Errorf("%+v, want %s", b, c.want)
			}
		})
	}
}

// The known node freezes: b does not answer for 25 s every few minutes, commits elsewhere wait, and
// the counters afterwards hold the whole freeze. Never Slow, never a stall.
func TestRunnerFreezeIsNotSlowness(t *testing.T) {
	h := newHarness(t, nil)
	h.windows(1)
	for range 6 {
		h.sql.down["b"], h.sql.ms["b"], h.sql.wait["a"], h.sql.wait["c"] = true, 400, 900, 900
		h.pass(3)
		h.sql.down["b"] = false
		h.pass(1) // the first reading after it
		h.sql.ms["b"], h.sql.wait["a"], h.sql.wait["c"] = 1.5, 5, 5
		h.pass(14)
		if b := h.health("b"); b.Verdict == string(Slow) || b.Stalls != 0 {
			t.Fatalf("%+v", b)
		}
	}
	if e := h.events("MemberSlow"); len(e) != 0 {
		t.Errorf("events: %q", e)
	}
}

// Copies on b are asynchronous: its slow disk holds nobody up. The detector reads the modes from SQL
// Server itself: the group's status, which its controller refreshes only every 30 s when Healthy
// (#78), still says synchronous here and does not matter.
func TestRunnerAsynchronousCopies(t *testing.T) {
	stale := &sqlv1alpha1.SQLDatabaseGroup{ObjectMeta: metav1.ObjectMeta{Name: "ga", Namespace: "sqlop"},
		Spec: sqlv1alpha1.SQLDatabaseGroupSpec{InstanceSet: "tier1"},
		Status: sqlv1alpha1.SQLDatabaseGroupStatus{Phase: "Healthy", Replicas: []sqlv1alpha1.GroupReplicaStatus{
			{Member: "b", AvailabilityMode: modeSync, Promotable: true, SynchronizationState: "SYNCHRONIZED"}}}}
	h := newHarness(t, nil, stale)
	h.sql.asyncOn["b"] = true
	h.slow()
	h.windows(6)
	if b := h.health("b"); b.Verdict != string(Suspect) || b.AsyncCopies != 2 {
		t.Errorf("%+v, want Suspect with 2 asynchronous copies", b)
	}
	if c := h.cond(sqlv1alpha1.ConditionCommitPathReduced); c.Status != metav1.ConditionTrue || !strings.Contains(c.Message, "2 on b") {
		t.Errorf("%+v", c)
	}
	h.sql.asyncOn["b"] = false
	h.windows(6)
	if c := h.cond(sqlv1alpha1.ConditionCommitPathReduced); c.Status != metav1.ConditionFalse {
		t.Errorf("after the copies are synchronous again: %+v", c)
	}
}

// a cannot be read for good (its groups would fail over elsewhere): after copiesMaxAge its old copies
// no longer count. c's asynchronous copies from a's group must not be reported for ever.
func TestRunnerForgetsTheCopiesOfAMemberThatIsGone(t *testing.T) {
	h := newHarness(t, nil)
	h.sql.asyncOn["c"] = true
	h.windows(2)
	if c := h.health("c"); c.AsyncCopies != 2 {
		t.Fatalf("%+v, want 2 asynchronous copies on c", c)
	}
	h.sql.down["a"] = true
	h.windows(3)
	if c := h.health("c"); c.AsyncCopies != 2 {
		t.Fatalf("within copiesMaxAge: %+v, want the last known 2", c)
	}
	h.windows(7) // past copiesMaxAge, and a status refresh after it
	if c := h.health("c"); c.AsyncCopies != 1 {
		t.Errorf("after copiesMaxAge: %+v, want only b's group", c)
	}
	if c := h.cond(sqlv1alpha1.ConditionCommitPathReduced); !strings.Contains(c.Message, "1 on c") {
		t.Errorf("%+v", c)
	}
}

// panicky reads like tier, and panics on one member.
type panicky struct {
	*tier
	on string
}

func (p panicky) Counters(ctx context.Context, t instanceset.Target) (*Counters, error) {
	if memberOf[t.Host] == p.on {
		panic("a bug in the detector")
	}
	return p.tier.Counters(ctx, t)
}

// A panic in the detector is caught: the operator's other controllers share the process.
func TestRunnerSurvivesAPanic(t *testing.T) {
	h := newHarness(t, nil)
	h.r.SQL = panicky{tier: h.sql, on: "b"}
	h.windows(2) // panics without the recover
	if a := h.health("a"); a.Verdict != string(Healthy) {
		t.Errorf("a: %+v", a)
	}
	defer func() {
		if p := recover(); p != nil {
			t.Errorf("safely let a panic through: %v", p)
		}
	}()
	safely("test", func() { panic("x") })
}

// Two stalls of one interval, half an hour apart (2026-12-17 19:22Z and 19:56Z): no verdict, one
// event. One stall: nothing.
func TestRunnerRepeatedStalls(t *testing.T) {
	h := newHarness(t, nil)
	stall := func() {
		h.sql.ms["b"], h.sql.wait["a"], h.sql.wait["c"] = 12, 109, 155
		h.pass(1)
		h.sql.ms["b"], h.sql.wait["a"], h.sql.wait["c"] = 1.5, 5, 5
		h.pass(5)
	}
	h.windows(2)
	stall()
	h.windows(5)
	if b := h.health("b"); b.Stalls != 1 || b.Verdict != string(Healthy) {
		t.Errorf("after one: %+v", b)
	}
	if e := h.events("MemberStalls"); len(e) != 0 {
		t.Errorf("after one: %q", e)
	}
	h.windows(28)
	stall()
	h.windows(5)
	if b := h.health("b"); b.Stalls != 2 || b.Verdict != string(Healthy) {
		t.Errorf("after two: %+v", b)
	}
	if e := h.events("MemberStalls"); len(e) != 1 {
		t.Errorf("after two: %q", e)
	}
}

// The whole set slow, and each member in turn 4 x the others for one interval while commits wait
// (dev T47, 2026-12-18): no member stalls, no MemberStalls event.
func TestRunnerTierSlowIsNoStall(t *testing.T) {
	h := newHarness(t, nil)
	h.windows(2)
	for _, m := range []string{"a", "b", "c"} {
		h.sql.ms[m], h.sql.wait[m] = 8, 400
	}
	for range 2 {
		for _, m := range []string{"a", "b", "c"} {
			h.sql.ms[m] = 40
			h.pass(1)
			h.sql.ms[m] = 8
			h.pass(11)
		}
	}
	h.windows(2)
	for _, m := range []string{"a", "b", "c"} {
		if x := h.health(m); x.Stalls != 0 {
			t.Errorf("%s: %+v", m, x)
		}
	}
	if e := h.events("MemberStalls"); len(e) != 0 {
		t.Errorf("events: %q", e)
	}
}

// Every member slow: the tier, not a member.
func TestRunnerTierSlow(t *testing.T) {
	h := newHarness(t, nil)
	for _, m := range []string{"a", "b", "c"} {
		h.sql.ms[m], h.sql.wait[m] = 15, 400
	}
	h.windows(6)
	if c := h.cond(sqlv1alpha1.ConditionMemberSlow); c.Status != metav1.ConditionTrue || c.Reason != ReasonTier {
		t.Errorf("%+v", c)
	}
	for _, m := range []string{"a", "b", "c"} {
		if x := h.health(m); x.Verdict != string(Healthy) {
			t.Errorf("%s: %+v", m, x)
		}
	}
	if e := h.events("Slow"); len(e) != 1 || !strings.Contains(e[0], "TierSlow") {
		t.Errorf("events: %q", e)
	}
}

// With nothing new the set is written once in statusRefresh, not once a window.
func TestRunnerWritesTheStatusRarely(t *testing.T) {
	h := newHarness(t, nil)
	h.windows(1)
	version, writes := h.set().ResourceVersion, 0
	for range 10 {
		h.windows(1)
		if v := h.set().ResourceVersion; v != version {
			version, writes = v, writes+1
		}
	}
	if writes < 1 || writes > 2 {
		t.Errorf("%d writes in ten quiet minutes", writes)
	}
}

// A commit's wait is counted when it ends: here one interval after the slow write was.
func TestRunnerStallWithTheWaitCountedLater(t *testing.T) {
	h := newHarness(t, nil)
	h.windows(1)
	h.sql.ms["b"] = 12
	h.pass(1)
	h.sql.ms["b"], h.sql.wait["a"], h.sql.wait["c"] = 1.5, 109, 155
	h.pass(1)
	if n := h.r.sets[[2]string{"sqlop", "tier1"}].members["b"].stalls.Count(h.now); n != 1 {
		t.Errorf("%d stalls, want 1", n)
	}
}

// Readings are compared only with the one directly before: not across a pass that came late, nor with
// another pod's.
func TestReading(t *testing.T) {
	c := func(n int64) *Counters { return &Counters{Started: "x", Commit: Wait{N: n, Ms: n}} }
	for _, x := range []struct {
		name string
		host string
		gap  time.Duration
		ok   bool
	}{{"next", "h1", 10 * time.Second, true}, {"late", "h1", 20 * time.Second, false}, {"another pod", "h2", 10 * time.Second, false}} {
		s := &memberState{}
		s.reading("h1", c(1), t0, maxGap)
		if _, ok := s.reading(x.host, c(5), t0.Add(x.gap), maxGap); ok != x.ok {
			t.Errorf("%s: used = %v, want %v", x.name, ok, x.ok)
		}
	}
}

func TestBetween(t *testing.T) {
	at := func(kind string, writes, stall int64) *Counters {
		return &Counters{Started: "x", Files: map[[2]int64]File{{5, 2}: {Kind: kind, Writes: writes, StallMs: stall}}}
	}
	if s, ok := between(at("secondary", 100, 100), at("secondary", 300, 900)); !ok || s.secondary.ms() != 4 || s.work.Writes != 200 {
		t.Errorf("growth: %+v %v", s, ok)
	}
	// A failover in between: what the file did belongs to neither role.
	if s, ok := between(at("primary", 100, 100), at("secondary", 300, 900)); !ok || s.secondary.Writes != 0 || s.work.Writes != 0 {
		t.Errorf("role change: %+v %v", s, ok)
	}
	if s, ok := between(at("secondary", 300, 900), at("secondary", 100, 100)); !ok || s.secondary.Writes != 0 {
		t.Errorf("another database under the same id: %+v %v", s, ok)
	}
	after := at("secondary", 300, 900)
	after.Started = "y"
	if _, ok := between(at("secondary", 100, 100), after); ok {
		t.Error("compared across an instance restart")
	}
}
