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

package capacity

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	corev1 "k8s.io/api/core/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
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

// dJoining is the running scale event the tests use.
const (
	dJoining       = "member d is Joining"
	scaleOutMetric = "sqlop_capacity_scale_out_recommended"
)

// scriptedSampler answers every member with raw(host); fail lists hosts that do not answer.
type scriptedSampler struct {
	mu    sync.Mutex
	raw   func(host string) Raw
	fail  map[string]bool
	calls map[string]int
}

func (s *scriptedSampler) Sample(_ context.Context, t instanceset.Target) (*Raw, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.calls == nil {
		s.calls = map[string]int{}
	}
	s.calls[t.Host]++
	if s.fail[t.Host] {
		return nil, errors.New("connection failed")
	}
	r := s.raw(t.Host)
	return &r, nil
}

func capacitySet() (*sqlv1alpha1.SQLInstanceSet, *corev1.Secret) {
	res := corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1"), corev1.ResourceMemory: resource.MustParse("8Gi")}
	set := &sqlv1alpha1.SQLInstanceSet{
		ObjectMeta: metav1.ObjectMeta{Name: "tier1", Namespace: "sqlop"},
		Spec: sqlv1alpha1.SQLInstanceSetSpec{
			SAPasswordSecretRef: corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: "sa"}, Key: "password"},
			Members:             []sqlv1alpha1.InstanceSetMember{{Name: "a"}, {Name: "b"}, {Name: "c"}},
			Resources:           corev1.ResourceRequirements{Requests: res, Limits: res.DeepCopy()},
		},
		Status: sqlv1alpha1.SQLInstanceSetStatus{Members: []sqlv1alpha1.MemberStatus{
			{Name: "a", PodIP: "10.0.0.1"}, {Name: "b", PodIP: "10.0.0.2"}, {Name: "c", PodIP: "10.0.0.3"},
		}},
	}
	sec := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "sa", Namespace: "sqlop"}, Data: map[string][]byte{"password": []byte("pw")}}
	return set, sec
}

func newRunner(t *testing.T, s Sampler, objs ...client.Object) (*Runner, client.Client, *events.FakeRecorder, *time.Time) {
	t.Helper()
	scheme := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(scheme)
	_ = sqlv1alpha1.AddToScheme(scheme)
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).WithStatusSubresource(&sqlv1alpha1.SQLInstanceSet{}).Build()
	rec := events.NewFakeRecorder(10)
	now := t0
	return &Runner{Reader: c, Client: c, Recorder: rec, SQL: s, Now: func() time.Time { return now }, Collector: NewCollector()}, c, rec, &now
}

func condOf(t *testing.T, c client.Client) *metav1.Condition {
	t.Helper()
	set := &sqlv1alpha1.SQLInstanceSet{}
	if err := c.Get(context.Background(), types.NamespacedName{Name: "tier1", Namespace: "sqlop"}, set); err != nil {
		t.Fatal(err)
	}
	return apimeta.FindStatusCondition(set.Status.Conditions, sqlv1alpha1.ConditionScaleOutRecommended)
}

// The runner samples every member each pass, writes the condition (False with the headroom, True
// with the rule), emits one Warning event when it turns True and exports the numbers.
func TestRunnerWritesTheConditionAndOneEvent(t *testing.T) {
	set, sec := capacitySet()
	var mu sync.Mutex
	copies, cpu := int64(10), int64(0)
	s := &scriptedSampler{raw: func(string) Raw {
		mu.Lock()
		defer mu.Unlock()
		return Raw{ProcessCPUms: cpu, Ticks: cpu * 4, MaxWorkers: 576, Workers: 40, PLE: 4000, Copies: copies, DataVolumePercent: 30}
	}}
	r, c, rec, now := newRunner(t, s, set, sec)
	step := func() {
		*now = now.Add(time.Minute)
		mu.Lock()
		cpu += 15000 // 15 s of CPU per 60 s of ticks: 0.25 cores
		mu.Unlock()
		r.Pass(context.Background())
	}
	step()
	// The second pass has CPU numbers; an unchanged status and reason is rewritten with fresh
	// numbers only after messageRefresh (each write wakes the set's controller). 11 min measured
	// is not headroom yet: the longest rule needs 60.
	*now = now.Add(messageRefresh)
	step()
	cnd := condOf(t, c)
	if cnd == nil || cnd.Status != metav1.ConditionFalse || cnd.Reason != ReasonNotMeasured || !strings.Contains(cnd.Message, "set CPU 25% of limits") {
		t.Fatalf("not measured long enough: %+v", cnd)
	}
	if len(rec.Events) != 0 {
		t.Fatal("no event while there is headroom")
	}
	if n := s.calls["10.0.0.1"]; n != 2 {
		t.Fatalf("one sample per member per pass: %d", n)
	}
	mu.Lock()
	copies = 120 // above the default maxCopiesPerMember 100
	mu.Unlock()
	step()
	cnd = condOf(t, c)
	if cnd.Status != metav1.ConditionTrue || cnd.Reason != RuleCopiesPerMember || !strings.Contains(cnd.Message, "Recommended: append one member") {
		t.Fatalf("recommended: %+v", cnd)
	}
	select {
	case e := <-rec.Events:
		if !strings.Contains(e, "Warning") || !strings.Contains(e, sqlv1alpha1.ConditionScaleOutRecommended) {
			t.Fatalf("event %q", e)
		}
	default:
		t.Fatal("no Warning event when the condition turned True")
	}
	step()
	if len(rec.Events) != 0 {
		t.Fatal("one event per transition, not per pass")
	}
	// An operator restart or leader change: a new runner with an empty window keeps the True
	// condition instead of writing False, and sends no second event when the rule holds again.
	r2 := &Runner{Reader: c, Client: c, Recorder: rec, SQL: s, Now: r.Now, Collector: NewCollector()}
	mu.Lock()
	copies = 10
	mu.Unlock()
	*now = now.Add(time.Minute)
	r2.Pass(context.Background())
	if cnd := condOf(t, c); cnd.Status != metav1.ConditionTrue || cnd.Reason != RuleCopiesPerMember {
		t.Fatalf("a restart must not flip the recommendation: %+v", cnd)
	}
	mu.Lock()
	copies = 120
	mu.Unlock()
	*now = now.Add(time.Minute)
	r2.Pass(context.Background())
	if len(rec.Events) != 0 {
		t.Fatal("no second event after a restart")
	}
	// Metrics of the newest tick.
	reg := prometheus.NewPedanticRegistry()
	reg.MustRegister(r.Collector)
	if n, err := testutil.GatherAndCount(reg, "sqlop_capacity_copies", "sqlop_capacity_cpu_used_cores", scaleOutMetric); err != nil || n != 7 {
		t.Fatalf("3 copies + 3 cpu + 1 recommendation series: %d %v", n, err)
	}
	if err := testutil.GatherAndCompare(reg, strings.NewReader(`
# HELP sqlop_capacity_scale_out_recommended 1 while condition ScaleOutRecommended is True; reason = the rule, or why not.
# TYPE sqlop_capacity_scale_out_recommended gauge
sqlop_capacity_scale_out_recommended{namespace="sqlop",reason="CopiesPerMember",set="tier1"} 1
# HELP sqlop_capacity_set_cpu_percent CPU used by all members as a percentage of the sum of their limits.
# TYPE sqlop_capacity_set_cpu_percent gauge
sqlop_capacity_set_cpu_percent{namespace="sqlop",set="tier1"} 25
`), scaleOutMetric, "sqlop_capacity_set_cpu_percent"); err != nil {
		t.Fatal(err)
	}
}

// A member that does not answer is counted and left out; the set-wide CPU is not judged then.
func TestRunnerMemberDown(t *testing.T) {
	set, sec := capacitySet()
	s := &scriptedSampler{raw: func(string) Raw { return Raw{MaxWorkers: 576, PLE: 4000, Copies: 5} }, fail: map[string]bool{"10.0.0.2": true}}
	r, c, _, now := newRunner(t, s, set, sec)
	before := testutil.ToFloat64(sampleFailures.WithLabelValues("sqlop", "tier1", "b"))
	r.Pass(context.Background())
	*now = now.Add(time.Minute)
	r.Pass(context.Background())
	if got := testutil.ToFloat64(sampleFailures.WithLabelValues("sqlop", "tier1", "b")) - before; got != 2 {
		t.Fatalf("failures counted: %v", got)
	}
	if cnd := condOf(t, c); cnd == nil || cnd.Status != metav1.ConditionFalse || !strings.Contains(cnd.Message, "set CPU not measured yet") {
		t.Fatalf("%+v", cnd)
	}
}

// The sa Secret cannot be read: the condition says the set is not measured (a True condition is
// not left standing on a measurement that stopped).
func TestRunnerSecretUnreadable(t *testing.T) {
	set, _ := capacitySet()
	set.Status.Conditions = []metav1.Condition{{Type: sqlv1alpha1.ConditionScaleOutRecommended, Status: metav1.ConditionTrue,
		Reason: RuleSetCPU, Message: "old", LastTransitionTime: metav1.NewTime(t0)}}
	s := &scriptedSampler{raw: func(string) Raw { return Raw{} }}
	r, c, _, _ := newRunner(t, s, set)
	r.Pass(context.Background())
	if cnd := condOf(t, c); cnd.Status != metav1.ConditionFalse || cnd.Reason != ReasonNotMeasured || !strings.Contains(cnd.Message, "sa Secret sa") {
		t.Fatalf("%+v", cnd)
	}
	if len(s.calls) != 0 {
		t.Fatalf("nothing sampled without the password: %v", s.calls)
	}
}

func TestEventNoteIsShort(t *testing.T) {
	f := &Finding{Rule: RuleMemberCPU, Member: "a", Text: strings.Repeat("x", 2000), Since: t0}
	n := eventNote(Result{Recommended: true, Reason: RuleMemberCPU, Finding: f, Message: strings.Repeat("y", 3000)})
	if len(n) > maxEventNote || !strings.HasPrefix(n, "MemberCPU: member a") || strings.Contains(n, "y") {
		t.Fatalf("%d bytes: %.80s", len(n), n)
	}
	if n := eventNote(Result{Reason: RuleSetCPU, Finding: &Finding{Rule: RuleSetCPU, Text: "t", Since: t0}}); !strings.Contains(n, "see condition ScaleOutRecommended") {
		t.Fatal(n)
	}
}

// Inputs from the set: limits from spec, maxima from spec, the newest member added or removed, and
// Joining / missing members as a running scale event.
func TestInputsFromTheSet(t *testing.T) {
	set, _ := capacitySet()
	set.Spec.ScaleOut = &sqlv1alpha1.ScaleOutSpec{MaxMembers: 4}
	set.Spec.Rebalance = &sqlv1alpha1.RebalanceSpec{MaxCopiesPerMember: 50, MaxDataVolumePercent: 60}
	added := metav1.NewTime(t0.Add(-30 * time.Minute))
	set.Status.Members[2].ActiveSince = &added
	set.Status.RemovedMembers = []sqlv1alpha1.RemovedMember{{Name: "z", RemovedAt: metav1.NewTime(t0.Add(-3 * time.Hour))}}
	// Valid for this generation: the set controller accepted the spec, so EffectiveMembers is spec.
	set.Status.Conditions = []metav1.Condition{{Type: sqlv1alpha1.ConditionLayoutUneven, Status: metav1.ConditionTrue},
		{Type: instanceset.CondValid, Status: metav1.ConditionTrue, ObservedGeneration: set.Generation}}
	in := InputsFor(set, nil, nil, t0)
	if in.MaxMembers != 4 || in.MaxCopiesPerMember != 50 || in.MaxDataVolumePercent != 60 || !in.LayoutUneven ||
		!in.LastScaleEvent.Equal(added.Time) || in.ScaleInProgress != "" || in.Members != 3 || in.PlannerCanAct {
		t.Fatalf("%+v", in)
	}
	// The planner can act only with spec.rebalance.enabled and RebalanceOff not True.
	set.Spec.Rebalance.Enabled = true
	if in := InputsFor(set, nil, nil, t0); !in.PlannerCanAct {
		t.Fatalf("rebalance enabled: %+v", in)
	}
	set.Status.Conditions = append(set.Status.Conditions, metav1.Condition{Type: sqlv1alpha1.ConditionRebalanceOff, Status: metav1.ConditionTrue})
	if in := InputsFor(set, nil, nil, t0); in.PlannerCanAct {
		t.Fatalf("RebalanceOff True: %+v", in)
	}
	// A Drained member does not count against maxMembers.
	set.Status.Members[1].Phase = sqlv1alpha1.MemberDrained
	if in := InputsFor(set, nil, nil, t0); in.Members != 2 {
		t.Fatalf("b Drained: %d members", in.Members)
	}
	set.Status.Members[1].Phase = sqlv1alpha1.MemberActive
	set.Spec.Members = append(set.Spec.Members, sqlv1alpha1.InstanceSetMember{Name: "d"})
	if in := InputsFor(set, nil, nil, t0); !strings.Contains(in.ScaleInProgress, "member d") {
		t.Fatalf("a member in spec without status: %q", in.ScaleInProgress)
	}
	set.Status.Members = append(set.Status.Members, sqlv1alpha1.MemberStatus{Name: "d", Phase: sqlv1alpha1.MemberJoining})
	if in := InputsFor(set, nil, nil, t0); in.ScaleInProgress != dJoining {
		t.Fatalf("%q", in.ScaleInProgress)
	}
}

// The layout input is the groups' recorded placement (#55), counted per serving member (#52):
// Joining members and other sets' groups do not count; no recorded placement = nil.
func TestRecordedCopies(t *testing.T) {
	set, _ := capacitySet()
	set.Spec.Members = append(set.Spec.Members, sqlv1alpha1.InstanceSetMember{Name: "d"})
	set.Status.Members = append(set.Status.Members, sqlv1alpha1.MemberStatus{Name: "d", Phase: sqlv1alpha1.MemberJoining})
	set.Status.Conditions = []metav1.Condition{{Type: instanceset.CondValid, Status: metav1.ConditionTrue, ObservedGeneration: set.Generation}}
	grp := func(name, setName string, members ...string) sqlv1alpha1.SQLDatabaseGroup {
		g := sqlv1alpha1.SQLDatabaseGroup{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: sqlv1alpha1.SQLDatabaseGroupSpec{InstanceSet: setName}}
		if len(members) > 0 {
			g.Status.Placement = &sqlv1alpha1.GroupPlacementStatus{Members: members}
		}
		return g
	}
	if got := recordedCopies(set, &sqlv1alpha1.SQLDatabaseGroupList{Items: []sqlv1alpha1.SQLDatabaseGroup{grp("g0", "tier1")}}); got != nil {
		t.Fatalf("no recorded placement: %v", got)
	}
	list := &sqlv1alpha1.SQLDatabaseGroupList{Items: []sqlv1alpha1.SQLDatabaseGroup{
		grp("g1", "tier1", "a", "b"), grp("g2", "tier1", "a", "b"), grp("g3", "tier1", "a", "d"), grp("x", "other", "c"), grp("g4", "tier1"),
	}}
	got := recordedCopies(set, list)
	if len(got) != 3 || got["a"] != 3 || got["b"] != 2 || got["c"] != 0 {
		t.Fatalf("copies per serving member (d Joining, x another set's): %v", got)
	}
	if uneven, why := unevenRecorded(got); !uneven || !strings.Contains(why, "a 3") || !strings.Contains(why, "c 0") {
		t.Fatalf("3/2/0 is uneven: %v %s", uneven, why)
	}
	if uneven, _ := unevenRecorded(map[string]int{"a": 3, "b": 2, "c": 2}); uneven {
		t.Fatal("3/2/2 is within [floor, ceil] of the mean 2.3")
	}
	// The same rule as #53's planner: mean 2 exactly, so 3 and 1 are outside [2, 2].
	if uneven, _ := unevenRecorded(map[string]int{"a": 3, "b": 1, "c": 2}); !uneven {
		t.Fatal("3/1/2 is uneven")
	}
	if !layoutEven(map[string]int{"a": 5}) || !layoutEven(nil) {
		t.Fatal("one member or none is even")
	}
	if in := InputsFor(set, list, nil, t0); in.Members != 4 || in.ScaleInProgress != dJoining {
		t.Fatalf("%+v", in)
	}
	// Draining and Drained members are leaving: their copies are not counted (ServingMembers
	// includes them).
	set.Status.Members[0].Phase = sqlv1alpha1.MemberDraining
	set.Status.Members[2].Phase = sqlv1alpha1.MemberDrained
	if got := recordedCopies(set, list); len(got) != 1 || got["b"] != 2 {
		t.Fatalf("a Draining, c Drained: %v", got)
	}
}

// Re-review of #54: while a True condition is kept across a restart or when no member answers,
// the Prometheus gauge stays 1 under the kept rule reason and the message refreshes after
// messageRefresh instead of leaving stale numbers.
func TestRunnerKeptTrueKeepsMetricAndRefreshesMessage(t *testing.T) {
	set, sec := capacitySet()
	copies := int64(120)
	failMap := map[string]bool{}
	s := &scriptedSampler{
		raw: func(string) Raw {
			return Raw{MaxWorkers: 576, Workers: 40, PLE: 4000, Copies: copies, DataVolumePercent: 30}
		},
		fail: failMap,
	}
	r, c, rec, now := newRunner(t, s, set, sec)
	*now = now.Add(time.Minute)
	r.Pass(context.Background())
	if cnd := condOf(t, c); cnd == nil || cnd.Status != metav1.ConditionTrue || cnd.Reason != RuleCopiesPerMember {
		t.Fatalf("expected True/CopiesPerMember, got %+v", cnd)
	}
	<-rec.Events // drain initial Warning

	// Simulate restart with normal load (short window -> KeepPrevious=true).
	r2 := &Runner{Reader: c, Client: c, Recorder: rec, SQL: s, Now: r.Now, Collector: NewCollector()}
	copies = 10
	*now = now.Add(time.Minute)
	r2.Pass(context.Background())
	reg := prometheus.NewPedanticRegistry()
	reg.MustRegister(r2.Collector)
	if err := testutil.GatherAndCompare(reg, strings.NewReader(`
# HELP sqlop_capacity_scale_out_recommended 1 while condition ScaleOutRecommended is True; reason = the rule, or why not.
# TYPE sqlop_capacity_scale_out_recommended gauge
sqlop_capacity_scale_out_recommended{namespace="sqlop",reason="CopiesPerMember",set="tier1"} 1
`), scaleOutMetric); err != nil {
		t.Fatalf("gauge must stay 1 while True is kept: %v", err)
	}
	if len(rec.Events) != 0 {
		t.Fatalf("no event while True is kept")
	}

	// Now all members stop answering; after messageRefresh the stale "Now: ..." message is
	// replaced with a no-recent-sample notice, while True and the gauge remain.
	failMap["10.0.0.1"], failMap["10.0.0.2"], failMap["10.0.0.3"] = true, true, true
	*now = now.Add(messageRefresh + time.Minute)
	r2.Pass(context.Background())
	cnd := condOf(t, c)
	if cnd.Status != metav1.ConditionTrue || cnd.Reason != RuleCopiesPerMember {
		t.Fatalf("condition must stay True/CopiesPerMember: %+v", cnd)
	}
	if !strings.Contains(cnd.Message, "no recent sample of the members") || strings.Contains(cnd.Message, "Now:") {
		t.Fatalf("expected stale Now numbers replaced after messageRefresh: %s", cnd.Message)
	}
	if err := testutil.GatherAndCompare(reg, strings.NewReader(`
# HELP sqlop_capacity_scale_out_recommended 1 while condition ScaleOutRecommended is True; reason = the rule, or why not.
# TYPE sqlop_capacity_scale_out_recommended gauge
sqlop_capacity_scale_out_recommended{namespace="sqlop",reason="CopiesPerMember",set="tier1"} 1
`), scaleOutMetric); err != nil {
		t.Fatalf("gauge must stay 1 while members are silent: %v", err)
	}
	if len(rec.Events) != 0 {
		t.Fatalf("no event while True is kept without answers")
	}
}

func placementSet() (*sqlv1alpha1.SQLInstanceSet, *corev1.Secret) {
	set, sec := capacitySet()
	set.Generation = 2
	set.Spec.Placement = &sqlv1alpha1.InstanceSetPlacement{
		NodeSelector: map[string]string{"workload": "sql-ag"},
	}
	set.Status.Conditions = []metav1.Condition{
		{Type: instanceset.CondValid, Status: metav1.ConditionTrue, ObservedGeneration: 2},
	}
	for i := range set.Status.Members {
		set.Status.Members[i].Phase = sqlv1alpha1.MemberActive
	}
	return set, sec
}

func getSet(t *testing.T, c client.Client) *sqlv1alpha1.SQLInstanceSet {
	t.Helper()
	set := &sqlv1alpha1.SQLInstanceSet{}
	if err := c.Get(context.Background(), types.NamespacedName{Name: "tier1", Namespace: "sqlop"}, set); err != nil {
		t.Fatal(err)
	}
	return set
}

func TestRunnerAutomaticScaleOut(t *testing.T) {
	// 1. Flag off (default): nothing appended even with spec.placement.
	set, sec := placementSet()
	copies := int64(120)
	s := &scriptedSampler{raw: func(string) Raw {
		return Raw{MaxWorkers: 576, Workers: 40, PLE: 4000, Copies: copies, DataVolumePercent: 30}
	}}
	r, c, _, now := newRunner(t, s, set, sec)
	*now = now.Add(time.Minute)
	r.Pass(context.Background())
	if got := len(getSet(t, c).Spec.Members); got != 3 {
		t.Fatalf("flag off must not scale out, got %d members", got)
	}

	// 2. Pinned set (no spec.placement) with flag on: skipped cleanly.
	pinned, psec := capacitySet()
	pinned.Status.Conditions = []metav1.Condition{
		{Type: instanceset.CondValid, Status: metav1.ConditionTrue, ObservedGeneration: pinned.Generation},
	}
	rPin, cPin, recPin, nowPin := newRunner(t, s, pinned, psec)
	rPin.AllowAutomaticScaleOut = true
	*nowPin = nowPin.Add(time.Minute)
	rPin.Pass(context.Background())
	if got := len(getSet(t, cPin).Spec.Members); got != 3 {
		t.Fatalf("pinned set must not scale out, got %d members", got)
	}
	var gotWarning, gotSkipped bool
	for range len(recPin.Events) {
		e := <-recPin.Events
		if strings.Contains(e, "Warning") {
			gotWarning = true
		}
		if strings.Contains(e, "ScaleOutSkipped") {
			gotSkipped = true
		}
	}
	if !gotWarning || !gotSkipped {
		t.Fatalf("expected Warning + ScaleOutSkipped on pinned set, got warning=%v skipped=%v", gotWarning, gotSkipped)
	}

	// 3. Valid set with spec.placement and flag on: appends d (skipping removed names), then stops
	// on next pass while d has no status; never removes a member when headroom returns.
	set3, sec3 := placementSet()
	set3.Status.RemovedMembers = []sqlv1alpha1.RemovedMember{{Name: "d", RemovedAt: metav1.NewTime(t0.Add(-3 * time.Hour))}}
	rAuto, cAuto, recAuto, nowAuto := newRunner(t, s, set3, sec3)
	rAuto.AllowAutomaticScaleOut = true
	*nowAuto = nowAuto.Add(time.Minute)
	rAuto.Pass(context.Background())
	cur := getSet(t, cAuto)
	if len(cur.Spec.Members) != 4 || cur.Spec.Members[3].Name != "e" {
		t.Fatalf("expected member e appended (d was removed), got %+v", cur.Spec.Members)
	}
	var gotTriggered bool
	for range len(recAuto.Events) {
		if strings.Contains(<-recAuto.Events, "ScaleOutTriggered") {
			gotTriggered = true
		}
	}
	if !gotTriggered {
		t.Fatal("expected ScaleOutTriggered event")
	}
	// Next pass: e is in spec without status -> ScaleInProgress, no second member added.
	*nowAuto = nowAuto.Add(time.Minute)
	rAuto.Pass(context.Background())
	if got := len(getSet(t, cAuto).Spec.Members); got != 4 {
		t.Fatalf("must not append while scale is in progress, got %d", got)
	}
	if cnd := condOf(t, cAuto); cnd.Status != metav1.ConditionFalse || cnd.Reason != ReasonScaleInProgress {
		t.Fatalf("expected ScaleInProgress, got %+v", cnd)
	}
	// Headroom returns: never scales in.
	copies = 10
	*nowAuto = nowAuto.Add(61 * time.Minute)
	rAuto.Pass(context.Background())
	if got := len(getSet(t, cAuto).Spec.Members); got != 4 {
		t.Fatalf("must never remove a member, got %d", got)
	}

	// 4. Guards: stale Valid generation, Rollout in progress, or Drained member hitting spec cap.
	for name, mut := range map[string]func(*sqlv1alpha1.SQLInstanceSet){
		"stale Valid": func(x *sqlv1alpha1.SQLInstanceSet) { x.Status.Conditions[0].ObservedGeneration = 1 },
		"rollout":     func(x *sqlv1alpha1.SQLInstanceSet) { x.Status.Rollout = &sqlv1alpha1.RolloutStatus{Member: "a"} },
		"drained at maxMembers": func(x *sqlv1alpha1.SQLInstanceSet) {
			x.Spec.ScaleOut = &sqlv1alpha1.ScaleOutSpec{MaxMembers: 3}
			x.Status.Members[2].Phase = sqlv1alpha1.MemberDrained
		},
	} {
		copies = 120
		sg, secg := placementSet()
		mut(sg)
		rg, cg, _, nowg := newRunner(t, s, sg, secg)
		rg.AllowAutomaticScaleOut = true
		*nowg = nowg.Add(time.Minute)
		rg.Pass(context.Background())
		if got := len(getSet(t, cg).Spec.Members); got != 3 {
			t.Errorf("%s: expected 3 members (no scale-out), got %d", name, got)
		}
	}
}

func TestNextMemberName(t *testing.T) {
	cases := []struct {
		members []string
		removed []string
		want    string
	}{
		{[]string{"a", "b", "c"}, nil, "d"},
		{[]string{"a", "b", "c"}, []string{"d"}, "e"},
		{[]string{"a", "b", "c", "e"}, nil, "f"},
		{[]string{"x", "y", "z"}, nil, "a"},
		{[]string{"sql1", "sql2"}, []string{"a"}, "b"},
	}
	for _, tc := range cases {
		set := &sqlv1alpha1.SQLInstanceSet{}
		for _, m := range tc.members {
			set.Spec.Members = append(set.Spec.Members, sqlv1alpha1.InstanceSetMember{Name: m})
		}
		for _, rm := range tc.removed {
			set.Status.RemovedMembers = append(set.Status.RemovedMembers, sqlv1alpha1.RemovedMember{Name: rm})
		}
		got, ok := nextMemberName(set)
		if !ok || got != tc.want {
			t.Errorf("members=%v removed=%v: got %q (%v), want %q", tc.members, tc.removed, got, ok, tc.want)
		}
	}
}
