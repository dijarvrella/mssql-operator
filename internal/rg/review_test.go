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

package rg

// Regression tests for the review of PR #18 (S1-S4). The first is the reviewer's probe.

import (
	"context"
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
)

const (
	reasonOff  = "DisabledEverywhere"
	oldVersion = "0123456789ab"
	blutub     = "oms_blutub"
)

// S1 (reviewer): the first member changed holds no primary; broken tenant classification there is
// caught by the probe logins and never marked Applied.
func TestReviewerFirstMemberTenantPathUnproven(t *testing.T) {
	h := newHarness(t)
	h.fake.set(ipA, func(i *fakeInstance) { i.misclassify = true })
	h.reconcileN(1)
	if m := h.member("a"); m.State == StateApplied {
		t.Fatalf("member a marked Applied although its tenant classification is broken: %+v", m)
	}
	if m := h.member("a"); !strings.Contains(m.Message, "probe login") {
		t.Fatalf("the tenant-path probe names the failure: %+v", m)
	}
	if touched(h.fake, ipB) || touched(h.fake, ipC) {
		t.Fatalf("no next member after a failed tenant-path proof")
	}
}

// S1: every member applied carries a tenant-path proof (the probe ran on each).
func TestReviewEveryMemberProbed(t *testing.T) {
	h := newHarness(t)
	h.reconcileN(4)
	for _, ip := range []string{ipA, ipB, ipC} {
		probed := false
		for _, s := range h.fake.stmts(ip) {
			if strings.Contains(s, "DB_ID(N'"+ProbeDatabase+"')") {
				probed = true
			}
		}
		if !probed {
			t.Fatalf("member %s applied without a tenant-path probe", ip)
		}
	}
}

// S2: a failure on the second member returns the first (already changed) to the last configuration
// applied on all members; the failed member returns to it too; the condition names every member.
func TestReviewReturnToLastGood(t *testing.T) {
	h := newHarness(t)
	h.reconcileN(4)
	lastGood := h.set().Status.ResourceGovernor.LastGood
	if lastGood == nil {
		t.Fatalf("a configuration applied on all members becomes the last good one")
	}
	// New classifier-free change (caps) that breaks the tenant path on b only.
	h.fake.set(ipB, func(i *fakeInstance) { i.misclassify = true })
	h.updateSpec(func(s *sqlv1alpha1.ResourceGovernorSpec) { s.Stages.CapCPU = true })
	h.reconcileN(2) // a gets the caps, b fails (values reverted)
	if m := h.member("b"); m.State != StateRolledBack || !strings.Contains(m.Message, "reverted") {
		t.Fatalf("b: a caps-only change is reverted, not DISABLEd: %+v", m)
	}
	if !h.member("b").Enabled {
		t.Fatalf("b stays enabled after a value revert")
	}
	h.fake.set(ipB, func(i *fakeInstance) { i.misclassify = false })
	h.reconcileN(4)
	c := h.cond(CondRolledBack)
	if c == nil || c.Reason != "ReturningToLastGood" || !strings.Contains(c.Message, "a=") {
		t.Fatalf("returning to the last good configuration, naming every member: %+v", c)
	}
	st := h.set().Status.ResourceGovernor
	for _, m := range st.Members {
		if m.State != StateApplied || !m.Enabled {
			t.Fatalf("every member back on the last good configuration: %+v", st.Members)
		}
	}
	if st.Members[0].Fingerprint != st.Members[1].Fingerprint || st.Members[1].Fingerprint != st.Members[2].Fingerprint {
		t.Fatalf("the tier is consistent again: %+v", st.Members)
	}
	if strings.Contains(strings.Join(h.fake.stmts(ipA), "\n"), "CAP_CPU_PERCENT = 50") && !strings.Contains(strings.Join(h.fake.stmts(ipA)[len(h.fake.stmts(ipA))-12:], "\n"), "CAP_CPU_PERCENT = 100") {
		t.Fatalf("a's caps were returned to the last good values")
	}
	if c := h.cond(CondConsistent); c.Status != metav1.ConditionTrue {
		t.Fatalf("consistent: %+v", c)
	}
}

// S2: when returning to the last good configuration fails too, every member is disabled (no
// "disabled on one, enabled on others") and the condition says so.
func TestReviewRestoreFailsDisablesEverywhere(t *testing.T) {
	h := newHarness(t)
	h.reconcileN(4)
	h.fake.set(ipB, func(i *fakeInstance) { i.misclassify = true })
	h.updateSpec(func(s *sqlv1alpha1.ResourceGovernorSpec) { s.Stages.CapCPU = true })
	h.reconcileN(2) // a gets the caps, b fails (values reverted to the last good ones)
	// Returning a to the last good configuration fails as well.
	h.fake.set(ipA, func(i *fakeInstance) { i.misclassify = true })
	h.reconcileN(6)
	c := h.cond(CondRolledBack)
	if c == nil || c.Reason != reasonOff {
		t.Fatalf("disabled everywhere expected: %+v", c)
	}
	for _, m := range h.set().Status.ResourceGovernor.Members {
		if m.Enabled {
			t.Fatalf("no member left enabled while another is disabled: %+v", h.set().Status.ResourceGovernor.Members)
		}
	}
}

// S3: one slow sample is re-probed (median, retries) and does not roll back.
func TestReviewJitterIsReprobed(t *testing.T) {
	h := newHarness(t)
	h.fake.set(ipA, func(i *fakeInstance) { i.slowProbes = 1 })
	h.reconcile()
	if m := h.member("a"); m.State != StateApplied {
		t.Fatalf("a single slow probe must not roll back: %+v", m)
	}
}

// S3: a persistent slowness after a caps-only change reverts the values, never DISABLE.
func TestReviewCapsOnlyFailureReverts(t *testing.T) {
	h := newHarness(t)
	h.reconcileN(4)
	h.updateSpec(func(s *sqlv1alpha1.ResourceGovernorSpec) { s.Stages.CapCPU = true })
	h.fake.set(ipA, func(i *fakeInstance) { i.slowProbes = 10 })
	h.reconcile()
	a := h.fake.stmts(ipA)
	for _, s := range a {
		if s == DisableSQL {
			t.Fatalf("a caps-only change must be reverted, not DISABLEd: %v", a)
		}
	}
	if m := h.member("a"); m.State != StateRolledBack || !m.Enabled || !strings.Contains(m.Message, "reverted") {
		t.Fatalf("reverted and still enabled: %+v", m)
	}
}

// S4: pools no longer wanted are reported; dropped only with the switch and only without groups;
// the pool limit counts the pools that exist on the member.
func TestReviewLeftoverPools(t *testing.T) {
	h := newHarness(t)
	h.fake.set(ipA, func(i *fakeInstance) {
		i.m.Pools = append(i.m.Pools, Pool{Name: "rgp_gone", MaxCPU: 100, CapCPU: 100, MaxMemory: 100}, Pool{Name: "rgp_busy", MaxCPU: 100, CapCPU: 100, MaxMemory: 100})
		i.m.Groups = append(i.m.Groups, Group{Name: "oms_old", Pool: "rgp_busy", RequestMaxMemory: 25})
	})
	h.reconcileN(4)
	if m := h.member("a"); len(m.LeftoverPools) != 1 || m.LeftoverPools[0] != "rgp_gone" {
		t.Fatalf("rgp_gone is a leftover (no group), rgp_busy is not: %+v", m.LeftoverPools)
	}
	for _, s := range h.fake.stmts(ipA) {
		if strings.HasPrefix(s, "DROP RESOURCE POOL") {
			t.Fatalf("never dropped without the switch")
		}
	}
	h.updateSpec(func(s *sqlv1alpha1.ResourceGovernorSpec) { s.DropLeftoverPools = true })
	h.reconcileN(2)
	dropped := false
	for _, s := range h.fake.stmts(ipA) {
		if s == "DROP RESOURCE POOL [rgp_gone];" {
			dropped = true
		}
		if strings.Contains(s, "rgp_busy") {
			t.Fatalf("a pool with a workload group is never dropped")
		}
	}
	if !dropped || len(h.member("a").LeftoverPools) != 0 {
		t.Fatalf("leftover dropped with the switch: %v %+v", h.fake.stmts(ipA), h.member("a"))
	}
}

func TestPlanPoolLimitCountsObservedPools(t *testing.T) {
	d, _ := Desired(spec(), tenants, 2)
	o := member(d)
	for i := range 62 {
		o.Pools = append(o.Pools, Pool{Name: "rgp_old" + strings.Repeat("x", i%3) + string(rune('a'+i%26)) + string(rune('a'+i/26)), MaxCPU: 100, CapCPU: 100, MaxMemory: 100})
	}
	o.Groups = append(o.Groups, Group{Name: "keep", Pool: o.Pools[len(o.Pools)-1].Name})
	r := Plan(d, o, Options{})
	if len(r.Problems) == 0 || !strings.Contains(r.Problems[0], "SQL Server allows 64") || len(r.Statements) != 0 {
		t.Fatalf("the limit counts observed pools: %+v", r.Problems)
	}
	r = Plan(d, o, Options{DropLeftoverPools: true})
	if len(r.Problems) != 0 {
		t.Fatalf("dropping leftovers makes room: %+v", r.Problems)
	}
}

// N1 (reviewer RG2): a last-good record from an older operator carries an older classifier; the
// restore target never asks for it.
func TestReviewerLastGoodOldClassifierNeverConverges(t *testing.T) {
	cur := ClassifierVersion()
	rec := Record(Config{Enabled: true, Classifier: oldVersion})
	target := FromRecord(&rec)
	m := Member{Config: Config{Enabled: true, Classifier: cur}, FunctionVersion: cur}
	if r := Plan(target, m, Options{}); r.ClassifierChange || len(r.Statements) > 0 {
		t.Fatalf("restore target must not want the old classifier: %+v", r)
	}
}

func classifierStatements(f *fakeSQL) int {
	n := 0
	for _, l := range f.all() {
		if strings.Contains(l, "FUNCTION") || strings.Contains(l, "CLASSIFIER_FUNCTION") {
			n++
		}
	}
	return n
}

// N1: operator upgraded (last good recorded with an older classifier), a caps change fails on b:
// every member returns to the last good pools and limits without any classifier statement, and it
// converges (no endless detach / drop / create).
func TestReviewUpgradeRestoreNeverTouchesClassifier(t *testing.T) {
	h := newHarness(t)
	h.reconcileN(4)
	s := h.set()
	s.Status.ResourceGovernor.LastGood.Classifier = oldVersion // recorded by an older operator
	must(t, k8sClient.Status().Update(context.Background(), s))
	n := classifierStatements(h.fake)
	h.fake.set(ipB, func(i *fakeInstance) { i.misclassify = true })
	h.updateSpec(func(s *sqlv1alpha1.ResourceGovernorSpec) { s.Stages.CapCPU = true })
	h.reconcileN(2)
	h.fake.set(ipB, func(i *fakeInstance) { i.misclassify = false })
	h.reconcileN(10)
	if classifierStatements(h.fake) != n {
		t.Fatalf("a restore must never touch the classifier: %d new classifier statements", classifierStatements(h.fake)-n)
	}
	for _, m := range h.set().Status.ResourceGovernor.Members {
		if m.State != StateApplied || !m.Enabled {
			t.Fatalf("converged on the last good configuration: %+v", h.set().Status.ResourceGovernor.Members)
		}
	}
	quiet := len(h.fake.all())
	h.reconcileN(3)
	if len(h.fake.all()) != quiet {
		t.Fatalf("no endless cycle: %v", h.fake.all()[quiet:])
	}
}

// N1: when the failed change was the classifier itself, the restore target is off everywhere.
func TestReviewFailedClassifierMeansOff(t *testing.T) {
	h := newHarness(t)
	h.reconcileN(4)
	s := h.set()
	s.Status.ResourceGovernor.LastGood.Classifier = oldVersion
	must(t, k8sClient.Status().Update(context.Background(), s))
	// a's classifier is old: the next spec change replaces it there, and that fails.
	h.fake.set(ipA, func(i *fakeInstance) {
		i.m.Classifier, i.m.FunctionVersion, i.misclassify = oldVersion, oldVersion, true
	})
	h.updateSpec(func(s *sqlv1alpha1.ResourceGovernorSpec) { s.Stages.CapCPU = true })
	h.reconcileN(4)
	c := h.cond(CondRolledBack)
	if c == nil || c.Reason != reasonOff || !strings.Contains(c.Message, "current classifier itself failed") {
		t.Fatalf("off everywhere when the current classifier failed: %+v", c)
	}
}

// N1 hard guard: the classifier is changed at most once per member for the same spec and operator
// version; a plan that wants it again is refused with a condition.
func TestReviewClassifierChangeLoopGuard(t *testing.T) {
	h := newHarness(t)
	h.reconcileN(4)
	h.fake.set(ipA, func(i *fakeInstance) { i.m.Classifier, i.m.FunctionVersion = "000000000000", "000000000000" })
	n := len(h.fake.stmts(ipA))
	h.reconcileN(3)
	if len(h.fake.stmts(ipA)) != n {
		t.Fatalf("no second classifier change for the same spec: %v", h.fake.stmts(ipA)[n:])
	}
	if m := h.member("a"); m.State != StateRefused || !strings.Contains(m.Message, "loop guard") {
		t.Fatalf("refused by the guard: %+v", m)
	}
	h.updateSpec(func(s *sqlv1alpha1.ResourceGovernorSpec) { s.Stages.RequestsAtOnce = true })
	h.reconcileN(2)
	if m := h.member("a"); m.State != StateApplied || m.ClassifierVersion != ClassifierVersion() {
		t.Fatalf("a spec change allows one more change: %+v", m)
	}
}

// N2 (a): during a group transition, additions (a new tenant's workload group) still go through;
// a cap change waits.
func TestReviewAdditionsPassTheTransitionHold(t *testing.T) {
	h := newHarness(t)
	h.reconcileN(4)
	g := &sqlv1alpha1.SQLDatabaseGroup{}
	must(t, k8sClient.Get(context.Background(), types.NamespacedName{Name: "blutub", Namespace: h.ns}, g))
	g.Status.Transition = &sqlv1alpha1.GroupTransition{Kind: "PlannedMove", Generation: 1}
	must(t, k8sClient.Status().Update(context.Background(), g))
	h.tenant("crusters", "OMS_Crusters", "b", "medium")
	h.reconcileN(4)
	for _, ip := range []string{ipA, ipB, ipC} {
		if !strings.Contains(strings.Join(h.fake.stmts(ip), "\n"), "CREATE WORKLOAD GROUP [oms_crusters]") {
			t.Fatalf("the new tenant's group is created on %s during the transition", ip)
		}
	}
	if c := h.cond(CondHeld); c == nil || !strings.Contains(c.Message, "blutub") {
		t.Fatalf("the hold is still named: %+v", c)
	}
	n := len(h.fake.all())
	h.updateSpec(func(s *sqlv1alpha1.ResourceGovernorSpec) { s.Stages.CapCPU = true })
	h.reconcileN(3)
	if len(h.fake.all()) != n {
		t.Fatalf("a cap change waits for the transition: %v", h.fake.all()[n:])
	}
}

// N2 (c): a refused object (a group in the wrong pool) does not block other groups' additions.
func TestReviewRefusalIsPerObject(t *testing.T) {
	h := newHarness(t)
	h.reconcileN(4)
	h.fake.set(ipA, func(i *fakeInstance) {
		for j := range i.m.Groups {
			if i.m.Groups[j].Name == blutub {
				i.m.Groups[j].Pool = "rgp_medium"
			}
		}
	})
	h.tenant("crusters", "OMS_Crusters", "b", "medium")
	h.reconcileN(3)
	if !strings.Contains(strings.Join(h.fake.stmts(ipA), "\n"), "CREATE WORKLOAD GROUP [oms_crusters]") {
		t.Fatalf("the other group's addition goes through on a")
	}
	if c := h.cond(CondReady); c == nil || c.Status != metav1.ConditionFalse || !strings.Contains(c.Message, "never moved") {
		t.Fatalf("the refusal stays named: %+v", c)
	}
}

// The loop guard does not stop a member rebuilt from an empty volume from getting the classifier.
func TestReviewRebuiltMemberGetsClassifierAgain(t *testing.T) {
	h := newHarness(t)
	h.reconcileN(4)
	h.fake.set(ipA, func(i *fakeInstance) { i.m = Member{ServerMaxDOP: 2} })
	h.reconcileN(2)
	if m := h.member("a"); m.State != StateApplied || m.ClassifierVersion != ClassifierVersion() || !m.Enabled {
		t.Fatalf("a rebuilt member is installed again: %+v", m)
	}
}

// R3-1 (reviewer): a plan that only activates a pending reconfiguration is not an addition.
func TestReviewerR3PendingReconfigureIsNotAnAddition(t *testing.T) {
	cur := ClassifierVersion()
	d := Config{Enabled: true, Classifier: cur, Pools: []Pool{{Name: "rgp_medium", MaxCPU: 100, CapCPU: 30, MaxMemory: 100}}}
	m := Member{Config: d, FunctionVersion: cur, ReconfigurePending: true}
	if r := Plan(d, m, Options{}); r.AdditionsOnly {
		t.Fatalf("plan %v activates a pending change: not additions-only", r.Statements)
	}
	// Additions plus a pending change: not additions-only either.
	d2 := d
	d2.Groups = []Group{{Name: "oms_new", Pool: "rgp_medium", RequestMaxMemory: 25}}
	if r := Plan(d2, m, Options{}); r.AdditionsOnly {
		t.Fatalf("additions with a pending change are not additions-only")
	}
	m.ReconfigurePending = false
	if r := Plan(d2, m, Options{}); !r.AdditionsOnly {
		t.Fatalf("pure additions without a pending change are additions-only: %v", r.Statements)
	}
}

// R3-1: during a transition, a member with a pending reconfiguration waits (even for an addition)
// and the hold condition says why.
func TestReviewPendingReconfigureWaitsDuringTransition(t *testing.T) {
	h := newHarness(t)
	h.reconcileN(4)
	g := &sqlv1alpha1.SQLDatabaseGroup{}
	must(t, k8sClient.Get(context.Background(), types.NamespacedName{Name: "blutub", Namespace: h.ns}, g))
	g.Status.Transition = &sqlv1alpha1.GroupTransition{Kind: "PlannedMove", Generation: 1}
	must(t, k8sClient.Status().Update(context.Background(), g))
	h.fake.set(ipA, func(i *fakeInstance) { i.m.ReconfigurePending = true })
	n := len(h.fake.stmts(ipA))
	h.tenant("crusters", "OMS_Crusters", "b", "medium")
	h.reconcileN(4)
	if len(h.fake.stmts(ipA)) != n {
		t.Fatalf("nothing on a while its reconfiguration is pending during a transition: %v", h.fake.stmts(ipA)[n:])
	}
	if c := h.cond(CondHeld); c == nil || !strings.Contains(c.Message, "a: a pending reconfiguration") {
		t.Fatalf("the hold names the pending reconfiguration: %+v", c)
	}
	if !strings.Contains(strings.Join(h.fake.stmts(ipB), "\n"), "CREATE WORKLOAD GROUP [oms_crusters]") {
		t.Fatalf("other members still get the addition")
	}
}

// R3-2: the operator records that it switched the whole tier off.
func TestReviewOffByOperatorRecorded(t *testing.T) {
	h := newHarness(t)
	h.fake.set(ipA, func(i *fakeInstance) { i.slow = true })
	h.reconcileN(3)
	st := h.set().Status.ResourceGovernor
	if !st.OffByOperator {
		t.Fatalf("off by the operator's own decision, every member disabled: %+v", st)
	}
	h.updateSpec(func(s *sqlv1alpha1.ResourceGovernorSpec) { s.Stages.CapCPU = true })
	h.fake.set(ipA, func(i *fakeInstance) { i.slow = false })
	h.reconcileN(1)
	if h.set().Status.ResourceGovernor.OffByOperator {
		t.Fatalf("no longer off by decision once the spec changed")
	}
}
