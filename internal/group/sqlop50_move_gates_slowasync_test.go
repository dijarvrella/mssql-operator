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

// SQLOP-50 SC-15 as a new, flagged feature (--slow-member-async, off by default), and the
// planner's set-wide pause after an abort. These tests use names that do not exist on the base.

import (
	"context"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

var reModeSQL = regexp.MustCompile(`MODIFY REPLICA ON N'([^']+)' WITH \(AVAILABILITY_MODE = (\w+)\)`)

// modeExec applies AVAILABILITY_MODE on the fake (the fake knows the mode only as a person's
// switch, setAsync) and records the mode statements.
type modeExec struct {
	*fakeCluster
	sent *[]string
}

func (e modeExec) Exec(ctx context.Context, t instanceset.Target, batch string) error {
	err := e.fakeCluster.Exec(ctx, t, batch)
	if mm := reModeSQL.FindStringSubmatch(batch); err == nil && mm != nil {
		*e.sent = append(*e.sent, t.Host+" "+mm[1]+" "+mm[2])
		e.setAsync(mm[1], mm[2] == modeAsync)
	}
	return err
}

func (h *harness) slowAsyncSetup(mode string) *[]string {
	h.t.Helper()
	h.fake.addDB(ipB, stateONLINE)
	h.newGroup("g", "b", nil)
	h.reconcileN("g", 8)
	if g := h.group("g"); g.Status.Primary != "b" || g.Status.Phase != PhaseHealthy {
		h.t.Fatalf("setup: %s %s", g.Status.Primary, g.Status.Phase)
	}
	sent := &[]string{}
	h.r.Exec = modeExec{fakeCluster: h.fake, sent: sent}
	h.r.SlowMemberAsync = mode
	return sent
}

// modeC is the availability mode of c's copy (the member the tests judge Slow).
func (h *harness) modeC() string {
	h.fake.mu.Lock()
	defer h.fake.mu.Unlock()
	return h.fake.mode(instanceset.PodName(h.set, "c"))
}

// Off (the default): nothing is sent and nothing is reported, whatever the detector says.
func TestSQLOP50SlowAsyncOffDoesNothing(t *testing.T) {
	h := newHarness(t, "")
	sent := h.slowAsyncSetup("")
	h.setVerdict("c", "Slow")
	h.reconcileN("g", 4)
	if len(*sent) != 0 || h.modeC() != modeSync {
		t.Fatalf("off sends nothing: %v", *sent)
	}
	if c := cond(h.group("g"), CondSlowCopyAsync); c != nil {
		t.Fatalf("off reports nothing: %+v", c)
	}
	h.mustAddress("off", ipB)
}

// Report: the group says what it would switch and sends nothing.
func TestSQLOP50SlowAsyncReportOnly(t *testing.T) {
	h := newHarness(t, "")
	sent := h.slowAsyncSetup(SlowAsyncReport)
	h.setVerdict("c", "Slow")
	h.reconcileN("g", 4)
	if len(*sent) != 0 || h.modeC() != modeSync {
		t.Fatalf("report sends nothing: %v", *sent)
	}
	c := cond(h.group("g"), CondSlowCopyAsync)
	if c == nil || c.Reason != reasonSlowCopyReport || !strings.Contains(c.Message, "would set the copy on c to ASYNCHRONOUS_COMMIT") {
		t.Fatalf("report names c: %+v", c)
	}
	if !strings.Contains(h.rec.all(), "SlowCopyAsyncReport") {
		t.Fatalf("an event: %s", h.rec.all())
	}
	if g := h.group("g"); g.Annotations[AnnotationAsyncByOperator] != "" {
		t.Fatalf("no record in report mode: %v", g.Annotations)
	}
}

// On: the Slow member's copy goes asynchronous (another synchronous copy is SYNCHRONIZED), the
// record is written first, no address changes, REQUIRED stays; once Healthy it goes back.
func TestSQLOP50SlowAsyncOnSwitchesAndRestores(t *testing.T) {
	h := newHarness(t, "")
	sent := h.slowAsyncSetup(SlowAsyncOn)
	w := &sliceWrites{}
	h.r.Client = w.client()
	h.setVerdict("c", "Slow")
	h.reconcileN("g", 4)
	if h.modeC() != modeAsync || len(*sent) != 1 || !strings.HasPrefix((*sent)[0], ipB+" ") {
		t.Fatalf("c switched once, on the primary b: %v", *sent)
	}
	g := h.group("g")
	if g.Annotations[AnnotationAsyncByOperator] != "c" {
		t.Fatalf("recorded: %v", g.Annotations)
	}
	if g.Status.RequiredSynchronizedSecondaries != 1 {
		t.Fatalf("REQUIRED unchanged: %d", g.Status.RequiredSynchronizedSecondaries)
	}
	if len(w.writes) != 0 {
		t.Fatalf("no slice writes: %v", w.writes)
	}
	if c := cond(g, CondCommitPathReduced); c == nil || !strings.Contains(c.Message, "The operator switched c") {
		t.Fatalf("CommitPathReduced says the operator switched it: %+v", c)
	}
	// still Slow, then Recovering: kept
	h.setVerdict("c", "Recovering")
	h.reconcileN("g", 3)
	if h.modeC() != modeAsync || len(*sent) != 1 {
		t.Fatalf("kept asynchronous while not Healthy: %v", *sent)
	}
	h.setVerdict("c", "Healthy")
	h.reconcileN("g", 4)
	if h.modeC() != modeSync || len(*sent) != 2 {
		t.Fatalf("switched back once Healthy: %v", *sent)
	}
	if g := h.group("g"); g.Annotations[AnnotationAsyncByOperator] != "" {
		t.Fatalf("record removed once synchronous: %v", g.Annotations)
	}
	h.mustAddress("throughout", ipB)
}

// Prod 2026-12-18: a person set c asynchronous in every group led elsewhere (operator at 0
// replicas). With the switch on, the operator adopts that: it never switches c back, even once c is
// Healthy, and changes no address.
func TestSQLOP50SlowAsyncNeverUndoesPersonsSwitch(t *testing.T) {
	h := newHarness(t, "")
	sent := h.slowAsyncSetup(SlowAsyncOn)
	h.fake.setAsync(instanceset.PodName(h.set, "c"), true)
	h.setVerdict("c", "Slow")
	h.reconcileN("g", 3)
	h.setVerdict("c", "Healthy")
	h.reconcileN("g", 3)
	if len(*sent) != 0 || h.modeC() != modeAsync {
		t.Fatalf("a person's asynchronous copy is left as it is: %v", *sent)
	}
	g := h.group("g")
	if g.Status.Primary != "b" || g.Annotations[AnnotationAsyncByOperator] != "" {
		t.Fatalf("adopted calmly: %+v %v", g.Status.Primary, g.Annotations)
	}
	h.mustAddress("adopted", ipB)
}

// On, but the only other copy is not SYNCHRONIZED: the Slow copy stays synchronous (switching it
// would leave REQUIRED with no copy), and the condition says why.
func TestSQLOP50SlowAsyncNeedsAnotherSynchronizedCopy(t *testing.T) {
	h := newHarness(t, "")
	sent := h.slowAsyncSetup(SlowAsyncOn)
	h.fake.mu.Lock()
	h.fake.disconnect[instanceset.PodName(h.set, "a")] = true
	h.fake.mu.Unlock()
	h.setVerdict("c", "Slow")
	h.reconcileN("g", 4)
	if len(*sent) != 0 || h.modeC() != modeSync {
		t.Fatalf("not switched without another SYNCHRONIZED copy: %v", *sent)
	}
	if c := cond(h.group("g"), CondSlowCopyAsync); c == nil || !strings.Contains(c.Message, "stays synchronous") {
		t.Fatalf("the condition says why: %+v", c)
	}
}

// The planner pauses primary moves in the whole set for rebalanceAbortPause after any abort.
func TestSQLOP50AbortPausesPlannerPrimaryMoves(t *testing.T) {
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	g := sqlv1alpha1.SQLDatabaseGroup{}
	g.Name = "g7"
	g.Status.Conditions = append(g.Status.Conditions, abortConds(now.Add(-10*time.Minute), "x", false)[1])
	if why := abortPause([]sqlv1alpha1.SQLDatabaseGroup{{}, g}, now); !strings.Contains(why, "g7") {
		t.Fatalf("paused, naming the group: %q", why)
	}
	if why := abortPause([]sqlv1alpha1.SQLDatabaseGroup{g}, now.Add(25*time.Minute)); why != "" {
		t.Fatalf("not paused after %s: %q", rebalanceAbortPause, why)
	}
	// a completed move ends the record
	g.Status.Conditions[0].Status = metav1.ConditionFalse
	if why := abortPause([]sqlv1alpha1.SQLDatabaseGroup{g}, now); why != "" {
		t.Fatalf("no pause once a later move completed: %q", why)
	}
}

// The step clock: a step recorded before this process started is measured from when this process
// first saw it; one recorded since is measured on the wall clock.
func TestSQLOP50StepClock(t *testing.T) {
	var c stepClock
	t0 := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	c.touch(t0)
	if a := c.age("k1", t0.Add(-90*time.Second), t0); a != 0 {
		t.Fatalf("a step from before the start: 0 at first sight, got %s", a)
	}
	if a := c.age("k1", t0.Add(-90*time.Second), t0.Add(20*time.Second)); a != 20*time.Second {
		t.Fatalf("then counted from first sight: %s", a)
	}
	if a := c.age("k2", t0.Add(5*time.Second), t0.Add(70*time.Second)); a != 65*time.Second {
		t.Fatalf("a step recorded since: wall age, got %s", a)
	}
	if a := c.age("k3", t0.Add(80*time.Second), t0.Add(70*time.Second)); a != 0 {
		t.Fatalf("never negative: %s", a)
	}
	if !slices.Contains([]string{SlowAsyncOff, SlowAsyncReport, SlowAsyncOn}, "report") || ValidSlowAsyncMode("yes") {
		t.Fatal("modes")
	}
}
