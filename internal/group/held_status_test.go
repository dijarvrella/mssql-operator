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
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

// heldSetup: a healthy group on a, b (primary), c in background mode; the cache holds a good check
// of every member taken while the primary showed REQUIRED 0; then the primary shows 1 (a decision
// for the next pass) and a's checks start failing (lose a lock), within the member-check grace.
func heldSetup(t *testing.T) (*harness, *testClock) {
	h := newHarness(t, "")
	ag := h.healthyThree()
	clk := &testClock{t: time.Now()}
	h.cache.TTL, h.cache.MaxStale, h.cache.Background, h.cache.Now, h.cache.Grace = 5*time.Second, 30*time.Second, true, clk.now, time.Minute
	setRequired := func(n int32) {
		h.fake.mu.Lock()
		h.fake.byHost[ipB].ags[ag].required = n
		h.fake.mu.Unlock()
	}
	setRequired(0)
	for _, ip := range []string{ipA, ipB, ipC} {
		if _, err := h.cache.Snapshot(context.Background(), instanceset.Target{Host: ip}); err != nil {
			t.Fatal(err)
		}
	}
	h.reconcile("g") // status from these checks (REQUIRED 0, lastObserved now)
	setRequired(1)
	h.fake.mu.Lock()
	h.fake.byHost[ipA].contended = true
	h.fake.mu.Unlock()
	clk.add(10 * time.Second)
	return h, clk
}

// SQLOP-33 (prod 2026-12-18, #84 live): 48 Seeding groups kept a status 3 h old. The pass that
// would change phase or REQUIRED reached decide on a stale check, ran again on fresh checks, a's
// fresh check failed within the grace, and the held pass returned without writing anything: no
// condition said that the status was old or why. The held pass now reports it (MemberCheckFailing)
// and still decides nothing.
func TestEnvSQLOP33HeldPassReportsWithoutDeciding(t *testing.T) {
	h, _ := heldSetup(t)
	before := h.group("g")
	sent, reruns, held := len(h.fake.all()), testutil.ToFloat64(staleReruns), testutil.ToFloat64(passOutcomes.WithLabelValues("held"))
	h.reconcile("g")
	if got := testutil.ToFloat64(passOutcomes.WithLabelValues("held")) - held; got != 1 {
		t.Fatalf("held outcomes %v, want 1", got)
	}

	if got := testutil.ToFloat64(staleReruns) - reruns; got != 1 {
		t.Fatalf("stale-view reruns %v, want 1 (the stale pass reached the REQUIRED decision)", got)
	}
	for _, s := range h.fake.all()[sent:] {
		if strings.HasSuffix(s, ": REQUIRED") {
			t.Fatalf("a held pass sent %q", s)
		}
	}
	g := h.group("g")
	if g.Status.RequiredSynchronizedSecondaries != before.Status.RequiredSynchronizedSecondaries || g.Status.Phase != before.Status.Phase ||
		g.Status.Primary != before.Status.Primary || g.Status.Generation != before.Status.Generation {
		t.Fatalf("a held pass changed a decision field: REQUIRED %d->%d phase %s->%s primary %s->%s generation %d->%d",
			before.Status.RequiredSynchronizedSecondaries, g.Status.RequiredSynchronizedSecondaries, before.Status.Phase, g.Status.Phase,
			before.Status.Primary, g.Status.Primary, before.Status.Generation, g.Status.Generation)
	}
	if !g.Status.LastObserved.Equal(before.Status.LastObserved) {
		t.Fatalf("lastObserved moved %v -> %v although a was not observed", before.Status.LastObserved, g.Status.LastObserved)
	}
	c := apimeta.FindStatusCondition(g.Status.Conditions, CondMemberCheckFailing)
	if c == nil || c.Status != metav1.ConditionTrue || c.Reason != "HeldWithinGrace" || !strings.Contains(c.Message, "the member checks of a failed") {
		t.Fatalf("held pass: condition %s = %+v, want True naming a (the status is otherwise as last observed)", CondMemberCheckFailing, c)
	}
}

// A pass that finds a's failed check in the cache is held before any decision; it reports MemberCheckFailing; once a answers again the condition is cleared and the decision
// waiting since (REQUIRED 1) is made.
func TestEnvSQLOP33HeldConditionClearsWhenTheMemberAnswers(t *testing.T) {
	h, clk := heldSetup(t)
	h.reconcile("g") // held on a's fresh failed check (previous test)
	// the next pass, within the TTL, is held on a's failed check in the cache, before any decision
	reruns := testutil.ToFloat64(staleReruns)
	h.reconcile("g")
	if got := testutil.ToFloat64(staleReruns) - reruns; got != 0 {
		t.Fatalf("reruns %v, want 0: the pass is held on the cached failure before any decision", got)
	}
	if c := apimeta.FindStatusCondition(h.group("g").Status.Conditions, CondMemberCheckFailing); c == nil || c.Status != metav1.ConditionTrue {
		t.Fatalf("held on a cached failure: condition %+v, want True", c)
	}
	h.fake.mu.Lock()
	h.fake.byHost[ipA].contended = false
	h.fake.mu.Unlock()
	clk.add(40 * time.Second)
	h.advance(failingClearAfter) // the reconciler's clock: no check has failed for failingClearAfter
	h.reconcile("g")
	g := h.group("g")
	if c := apimeta.FindStatusCondition(g.Status.Conditions, CondMemberCheckFailing); c == nil || c.Status != metav1.ConditionFalse {
		t.Fatalf("a answers again: condition %+v, want False", c)
	}
	if g.Status.RequiredSynchronizedSecondaries != 1 {
		t.Fatalf("REQUIRED %d, want 1 once every member answered", g.Status.RequiredSynchronizedSecondaries)
	}
}

// A member past the grace is not observed: the pass writes no lastObserved, and once its other
// findings are written, the next passes write nothing at all. Such a pass is counted (unchanged)
// and logged with the member and the reason.
func TestEnvSQLOP33UnchangedPassIsCountedAndLogged(t *testing.T) {
	h, clk := heldSetup(t)
	h.reconcile("g") // held on a, within the grace
	clk.add(2 * time.Minute)
	h.fake.mu.Lock()
	h.fake.byHost[ipA].contended = false
	h.fake.byHost[ipA].down = true // a does not answer, past the grace
	h.fake.mu.Unlock()
	h.reconcile("g") // reports a as not observed
	clk.add(40 * time.Second)
	h.reconcile("g")
	h.r.notWrittenMu.Lock()
	h.r.notWrittenAt = nil
	h.r.notWrittenMu.Unlock()
	before := h.group("g")
	unchanged := testutil.ToFloat64(passOutcomes.WithLabelValues("unchanged"))
	clk.add(40 * time.Second)
	h.reconcile("g")
	g := h.group("g")
	if g.ResourceVersion != before.ResourceVersion {
		t.Fatalf("setup: the pass wrote a status; want a pass with nothing new (lastObserved %v -> %v)", before.Status.LastObserved, g.Status.LastObserved)
	}
	if got := testutil.ToFloat64(passOutcomes.WithLabelValues("unchanged")) - unchanged; got != 1 {
		t.Fatalf("unchanged outcomes %v, want 1", got)
	}
	h.r.notWrittenMu.Lock()
	_, logged := h.r.notWrittenAt[g.Namespace+"/g"]
	h.r.notWrittenMu.Unlock()
	if !logged {
		t.Fatal("a pass that wrote nothing was not logged")
	}
	if c := apimeta.FindStatusCondition(g.Status.Conditions, CondMemberCheckFailing); c == nil || c.Status != metav1.ConditionTrue ||
		c.Reason != "PastGrace" || !strings.Contains(c.Message, "the member checks of a have failed") {
		t.Fatalf("a past the grace is reported as failing and not observed (not held): MemberCheckFailing %+v, want True PastGrace naming a", c)
	}
}

// advance moves the reconciler's clock (no background job runs in these tests).
func (h *harness) advance(d time.Duration) {
	h.nowMu.Lock()
	h.now = h.now.Add(d)
	h.nowMu.Unlock()
}

// Review of #85: a member whose checks fail and answer by turns (prod 2026-12-18: half of a's checks
// timed out) must not flip MemberCheckFailing on every pass: each flip was a status write and a
// requeue of the group and of its moves. The condition stays True with its first transition time
// while checks keep failing within failingClearAfter, and is cleared once none has for that long.
func TestEnvSQLOP33FailingConditionDoesNotFlap(t *testing.T) {
	h, clk := heldSetup(t)
	h.reconcile("g") // held on a
	first := apimeta.FindStatusCondition(h.group("g").Status.Conditions, CondMemberCheckFailing)
	if first == nil || first.Status != metav1.ConditionTrue {
		t.Fatalf("held: %+v", first)
	}
	setContended := func(on bool) {
		h.fake.mu.Lock()
		h.fake.byHost[ipA].contended = on
		h.fake.mu.Unlock()
	}
	for i := range 6 {
		setContended(i%2 == 1) // answers, fails, answers, ...
		clk.add(6 * time.Second)
		h.advance(6 * time.Second)
		h.reconcile("g")
		c := apimeta.FindStatusCondition(h.group("g").Status.Conditions, CondMemberCheckFailing)
		if c == nil || c.Status != metav1.ConditionTrue || !c.LastTransitionTime.Equal(&first.LastTransitionTime) {
			t.Fatalf("pass %d (a %s): MemberCheckFailing %+v, want True since %v", i, map[bool]string{true: "fails", false: "answers"}[i%2 == 1], c, first.LastTransitionTime)
		}
	}
	setContended(false)
	clk.add(40 * time.Second)
	h.advance(failingClearAfter)
	h.reconcile("g")
	if c := apimeta.FindStatusCondition(h.group("g").Status.Conditions, CondMemberCheckFailing); c == nil || c.Status != metav1.ConditionFalse {
		t.Fatalf("no failing check for failingClearAfter: %+v, want False", c)
	}
}

// Review of #85: a pass whose final status patch is refused (conflict) is counted conflict_status
// only, not also written; a pass whose patch is accepted is counted written once.
func TestEnvSQLOP33WrittenCountedAfterThePatch(t *testing.T) {
	h := newHarness(t, "")
	h.fake.addDB(ipB, stateONLINE)
	h.newGroup("g", "b", nil)
	h.reconcileN("g", 6)
	refuse := true
	h.r.Client = interceptor.NewClient(k8sWatchClient, interceptor.Funcs{
		SubResourcePatch: func(ctx context.Context, c client.Client, sub string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			if _, ok := obj.(*sqlv1alpha1.SQLDatabaseGroup); ok && refuse {
				return apierrors.NewConflict(sqlv1alpha1.GroupVersion.WithResource("sqldatabasegroups").GroupResource(), "g", errors.New("injected"))
			}
			return c.SubResource(sub).Patch(ctx, obj, patch, opts...)
		},
	})
	written, conflict := testutil.ToFloat64(passOutcomes.WithLabelValues("written")), testutil.ToFloat64(passOutcomes.WithLabelValues("conflict_status"))
	h.advance(5 * time.Second) // lastObserved moves: the pass has a change to write
	h.reconcile("g")
	if got := testutil.ToFloat64(passOutcomes.WithLabelValues("written")) - written; got != 0 {
		t.Fatalf("refused patch counted written %v times, want 0", got)
	}
	if got := testutil.ToFloat64(passOutcomes.WithLabelValues("conflict_status")) - conflict; got != 1 {
		t.Fatalf("conflict_status %v, want 1", got)
	}
	refuse = false
	h.advance(5 * time.Second)
	h.reconcile("g")
	if got := testutil.ToFloat64(passOutcomes.WithLabelValues("written")) - written; got != 1 {
		t.Fatalf("accepted patch counted written %v times, want 1", got)
	}
}

// Review of #85 (round 2): the failing times are kept in memory only. After a restart (or a new
// leader) the first pass that finds every member answering must not clear a True condition at
// once, however old its transition time: the clear waits failingClearAfter from that pass.
func TestEnvSQLOP33FailingConditionSurvivesARestart(t *testing.T) {
	h, clk := heldSetup(t)
	h.reconcile("g") // held on a
	if c := apimeta.FindStatusCondition(h.group("g").Status.Conditions, CondMemberCheckFailing); c == nil || c.Status != metav1.ConditionTrue {
		t.Fatalf("held: %+v", c)
	}
	h.r.notWrittenMu.Lock()
	h.r.failingAt = nil // a new process: nothing recorded
	h.r.notWrittenMu.Unlock()
	h.fake.mu.Lock()
	h.fake.byHost[ipA].contended = false
	h.fake.mu.Unlock()
	clk.add(40 * time.Second)
	h.advance(2 * failingClearAfter) // the condition has been True for longer than failingClearAfter
	h.reconcile("g")
	if c := apimeta.FindStatusCondition(h.group("g").Status.Conditions, CondMemberCheckFailing); c == nil || c.Status != metav1.ConditionTrue {
		t.Fatalf("first pass after a restart, a answers: %+v, want still True (failingClearAfter not reached since the restart)", c)
	}
	h.advance(10 * time.Second)
	h.reconcile("g")
	if c := apimeta.FindStatusCondition(h.group("g").Status.Conditions, CondMemberCheckFailing); c == nil || c.Status != metav1.ConditionTrue {
		t.Fatalf("10 s after the restart's first pass: %+v, want still True", c)
	}
	h.advance(failingClearAfter)
	h.reconcile("g")
	if c := apimeta.FindStatusCondition(h.group("g").Status.Conditions, CondMemberCheckFailing); c == nil || c.Status != metav1.ConditionFalse {
		t.Fatalf("failingClearAfter since the restart: %+v, want False", c)
	}
}
