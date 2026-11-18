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
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

// SQLOP-6 part 1: the planned move corrected from the real SQL Server findings
// (docs/design/14-real-sql-findings.md 14.1 items 2, 3, 6 and the coordinator's follow-up runs).

func (h *harness) healthyThree() string {
	h.t.Helper()
	h.fake.addDB(ipB, stateONLINE)
	h.newGroup("g", "b", nil)
	h.reconcileN("g", 8)
	g := h.group("g")
	if g.Status.Phase != PhaseHealthy || g.Status.Primary != "b" {
		h.t.Fatalf("setup: %s %s", g.Status.Phase, g.Status.Primary)
	}
	return AGName(g)
}

// primaryView is what the primary of ag shows for member m (sys.dm_hadr_database_replica_states).
func (h *harness) primaryView(primaryIP, m string) ReplicaInfo {
	h.t.Helper()
	snap, err := h.fake.Snapshot(context.Background(), instanceset.Target{Host: primaryIP})
	if err != nil {
		h.t.Fatal(err)
	}
	return snap.Groups[AGName(h.group("g"))].Replicas[instanceset.PodName(h.set, m)]
}

func countOf(kinds []string, k string) int {
	n := 0
	for _, s := range kinds {
		if s == k {
			n++
		}
	}
	return n
}

// The fake behaves as real SQL Server: after FORCE the third replica is suspended as seen from the
// new primary while its own row says not suspended, RESUME alone does nothing, SET ROLE and RESUME
// back to back do nothing, SET ROLE, a 5 s wait, RESUME works, and with REQUIRED 1 the new primary refuses writes (msg 988) until one is synchronized.
func TestFakeModelsPostForceSuspension(t *testing.T) {
	h := newHarness(t, "")
	ag := h.healthyThree()
	ctx := context.Background()
	f := h.fake
	if err := f.Exec(ctx, instanceset.Target{Host: ipB}, OfflineSQL(ag)); err != nil {
		t.Fatal(err)
	}
	if err := f.Exec(ctx, instanceset.Target{Host: ipC}, ForceFailoverSQL(ag)); err != nil {
		t.Fatal(err)
	}
	local, _ := f.Snapshot(ctx, instanceset.Target{Host: ipA})
	if local.Groups[ag].Replicas[instanceset.PodName(h.set, "a")].Suspended {
		t.Fatalf("a's own row must say not suspended")
	}
	if ri := h.primaryView(ipC, "a"); !ri.Suspended || ri.SyncState != syncNOT {
		t.Fatalf("c must show a suspended: %+v", ri)
	}
	if err := f.tryWrite(ag, 1); err == nil || !strings.Contains(err.Error(), "988") {
		t.Fatalf("REQUIRED 1 and no synchronized secondary: msg 988 expected, got %v", err)
	}
	for range 3 {
		_ = f.Exec(ctx, instanceset.Target{Host: ipA}, ResumeSQL(db))
	}
	if ri := h.primaryView(ipC, "a"); !ri.Suspended {
		t.Fatalf("RESUME alone must not resume a: %+v", ri)
	}
	_ = f.Exec(ctx, instanceset.Target{Host: ipA}, SetRoleSecondarySQL(ag))
	_ = f.Exec(ctx, instanceset.Target{Host: ipA}, ResumeSQL(db))
	if ri := h.primaryView(ipC, "a"); !ri.Suspended {
		t.Fatalf("SET ROLE and RESUME back to back must not resume a: %+v", ri)
	}
	h.now = h.now.Add(fakeResumeWait)
	_ = f.Exec(ctx, instanceset.Target{Host: ipA}, ResumeSQL(db))
	if ri := h.primaryView(ipC, "a"); !synchronized(ri) {
		t.Fatalf("SET ROLE, wait, RESUME must resume a: %+v", ri)
	}
	if err := f.tryWrite(ag, 1); err != nil {
		t.Fatalf("one synchronized secondary: writes accepted, got %v", err)
	}
}

// A planned move on three replicas brings EVERY other replica back (the third one too), and is
// Done only when the new primary shows all of them SYNCHRONIZED and not suspended. With consecutive
// steps in one reconcile it completes in a few reconciles.
func TestMoveResynchronizesEveryReplica(t *testing.T) {
	h := newHarness(t, "")
	h.tick = 3 * time.Second // the ladder's rungs time out in real time
	h.healthyThree()
	h.setPlannedMoves()
	h.annotate(AnnotationMovePrimaryTo, "c")
	n := len(h.fake.all())
	reconciles, published := 0, 0
	for reconciles < 12 && (reconciles == 0 || h.group("g").Status.Transition != nil) {
		h.reconcile("g")
		reconciles++
		if published == 0 && slices.Equal(addresses(h.slice("g")), []string{ipC}) {
			published = reconciles
		}
	}
	g := h.group("g")
	if g.Status.Primary != "c" || g.Status.Transition != nil {
		t.Fatalf("move not Done after %d reconciles: %s %+v", reconciles, g.Status.Primary, g.Status.Transition)
	}
	// start, then OFFLINE + FORCE + SET ROLE/RESUME of the old primary in one reconcile: the new
	// primary's address is out after the second reconcile; the third replica's ladder follows.
	if published == 0 || published > 2 {
		t.Fatalf("consecutive cheap steps must run in one reconcile; address published after %d reconciles", published)
	}
	seq := h.fake.all()[n:]
	for _, m := range []string{ipA, ipB} {
		if countOf(h.fake.kinds(m)[0:], "SETROLE") == 0 || countOf(h.fake.kinds(m), "RESUME") == 0 {
			t.Fatalf("%s needs SET ROLE + RESUME after the promotion: %v", m, seq)
		}
	}
	for _, m := range []string{"a", "b"} {
		if ri := h.primaryView(ipC, m); !synchronized(ri) {
			t.Fatalf("%s not SYNCHRONIZED on the new primary after Done: %+v", m, ri)
		}
	}
	if a := addresses(h.slice("g")); !slices.Equal(a, []string{ipC}) {
		t.Fatalf("slice: %v", a)
	}
	if err := h.fake.tryWrite(AGName(g), 1); err != nil {
		t.Fatalf("writes after the move: %v", err)
	}
	// A second move and the move back must be accepted (the findings' T01 refused the second one).
	h.annotate(AnnotationMovePrimaryTo, "a")
	h.reconcileN("g", 12)
	if g = h.group("g"); g.Status.Primary != "a" || g.Status.Transition != nil {
		t.Fatalf("second move: %s %+v %+v", g.Status.Primary, g.Status.Transition, cond(g, CondMove))
	}
	h.annotate(AnnotationMovePrimaryTo, "b")
	h.reconcileN("g", 12)
	if g = h.group("g"); g.Status.Primary != "b" || g.Status.Transition != nil || g.Status.Phase != PhaseHealthy {
		t.Fatalf("move back: %s %+v %s", g.Status.Primary, g.Status.Transition, g.Status.Phase)
	}
}

// The step record and generation are persisted BEFORE each role-changing statement, also when
// the steps run in one reconcile.
func TestMovePersistsStepBeforeEachStatement(t *testing.T) {
	h := newHarness(t, "")
	h.tick = 3 * time.Second // the ladder's rungs time out in real time
	h.healthyThree()
	h.setPlannedMoves()
	gen0 := h.group("g").Status.Generation
	var problems []string
	h.fake.onExec = func(host, kind string) {
		want := map[string][]string{kOffline: {StepOffline}, kForce: {StepPromote}, "SETROLE": {StepOldSecondary, StepResync}}[kind]
		if want == nil {
			return
		}
		g := &sqlv1alpha1.SQLDatabaseGroup{}
		if err := k8sClient.Get(context.Background(), types.NamespacedName{Name: "g", Namespace: h.ns}, g); err != nil {
			problems = append(problems, err.Error())
			return
		}
		tr := g.Status.Transition
		if tr == nil || tr.Kind != KindPlannedMove || !slices.Contains(want, tr.Step) || g.Status.Generation <= gen0 {
			problems = append(problems, host+" "+kind+": persisted "+g.Status.Phase+" "+func() string {
				if tr == nil {
					return "no transition"
				}
				return tr.Step
			}())
		}
	}
	h.annotate(AnnotationMovePrimaryTo, "c")
	h.reconcileN("g", 12)
	h.fake.onExec = nil
	if len(problems) > 0 {
		t.Fatalf("a statement ran before its step was persisted: %v", problems)
	}
	if g := h.group("g"); g.Status.Primary != "c" || g.Status.Transition != nil {
		t.Fatalf("move: %s %+v", g.Status.Primary, g.Status.Transition)
	}
}

// A replica that does not come back stays in a named step with a condition: never Done, never
// silently degraded. The new primary's address is published once one secondary is synchronized
// (REQUIRED 1 can be met), not before.
func TestMoveStaysResynchronizingWhileAReplicaIsMissing(t *testing.T) {
	h := newHarness(t, "")
	h.tick = 3 * time.Second // the ladder's rungs time out in real time
	h.healthyThree()
	h.setPlannedMoves()
	srvA, srvB := instanceset.PodName(h.set, "a"), instanceset.PodName(h.set, "b")
	h.fake.onExec = func(host, kind string) {
		if kind == kForce { // both other replicas cut off right after the promotion
			h.fake.disconnect[srvA], h.fake.disconnect[srvB] = true, true
		}
	}
	h.annotate(AnnotationMovePrimaryTo, "c")
	h.reconcileN("g", 3)
	h.fake.onExec = nil
	g := h.group("g")
	if g.Status.Transition == nil || g.Status.Transition.Step != StepResync {
		t.Fatalf("the move must wait in %s: %+v", StepResync, g.Status.Transition)
	}
	if c := cond(g, CondMove); c == nil || c.Reason != "Resynchronizing" {
		t.Fatalf("Resynchronizing expected: %+v", c)
	}
	if a := addresses(h.slice("g")); len(a) != 0 {
		t.Fatalf("no secondary synchronized, REQUIRED 1: no address may be published, got %v", a)
	}
	// b comes back: one synchronized secondary meets REQUIRED 1, the address is published, but
	// the move is still not Done while a is missing.
	delete(h.fake.disconnect, srvB)
	h.reconcileN("g", 2)
	g = h.group("g")
	if a := addresses(h.slice("g")); !slices.Equal(a, []string{ipC}) {
		t.Fatalf("one synchronized secondary: the new primary's address, got %v", a)
	}
	if g.Status.Transition == nil || g.Status.Transition.Step != StepResync {
		t.Fatalf("a still missing: the move is not Done: %+v", g.Status.Transition)
	}
	// After the resync bound: a named condition with what a person does.
	h.now = h.now.Add(resyncTimeout + time.Minute)
	h.reconcile("g")
	g = h.group("g")
	c := cond(g, CondMove)
	if c == nil || c.Reason != "ResyncPending" || !strings.Contains(c.Message, "a: ") || !strings.Contains(c.Message, "RESUME alone does nothing") {
		t.Fatalf("ResyncPending expected: %+v", c)
	}
	if g.Status.Transition == nil || g.Status.Phase == PhaseHealthy {
		t.Fatalf("not Done, not Healthy: %+v %s", g.Status.Transition, g.Status.Phase)
	}
	// a returns: the operator still checks, remedies and completes.
	delete(h.fake.disconnect, srvA)
	h.reconcileN("g", 10)
	if g = h.group("g"); g.Status.Transition != nil || g.Status.Primary != "c" {
		t.Fatalf("Done once every replica is SYNCHRONIZED: %+v", g.Status.Transition)
	}
}

// SET ROLE refused with 41104 (as right after OFFLINE) is retried, not treated as a failure.
func TestMoveRetriesSetRoleThrough41104(t *testing.T) {
	h := newHarness(t, "")
	h.tick = 3 * time.Second // the ladder's rungs time out in real time
	h.healthyThree()
	h.setPlannedMoves()
	h.fake.setRoleRefusals[ipA] = 2
	h.annotate(AnnotationMovePrimaryTo, "c")
	h.reconcileN("g", 14)
	g := h.group("g")
	if g.Status.Transition != nil || g.Status.Primary != "c" || g.Status.Phase == PhaseBlocked {
		t.Fatalf("the move completes after the refusals: %+v %s", g.Status.Transition, g.Status.Phase)
	}
	if n := countOf(h.fake.kinds(ipA), "SETROLE"); n < 3 {
		t.Fatalf("SET ROLE on a must be retried: %d", n)
	}
}

// Point 2: a secondary whose own row says fine but which the primary shows suspended is not
// healthy, is not "Protected", and is remedied with SET ROLE + RESUME (join path).
func TestPrimaryViewDecidesSuspension(t *testing.T) {
	h := newHarness(t, "")
	ag := h.healthyThree()
	h.fake.byHost[ipA].ags[ag].suspended = true
	h.fake.byHost[ipA].ags[ag].needsRole = true
	h.fake.byHost[ipA].ags[ag].needsWait = true
	h.tick = 3 * time.Second
	// one observation without acting: health from the primary's view
	h.fake.setRoleRefusals[ipA] = 1
	h.reconcile("g")
	g := h.group("g")
	if g.Status.Phase == PhaseHealthy {
		t.Fatalf("a suspended as seen from the primary: not Healthy")
	}
	if c := cond(g, CondProtected); c == nil || c.Status == "True" {
		t.Fatalf("not Protected while a is suspended on the primary: %+v", c)
	}
	h.reconcileN("g", 6)
	if ri := h.primaryView(ipB, "a"); !synchronized(ri) {
		t.Fatalf("SET ROLE, wait, RESUME must bring a back: %+v", ri)
	}
	if ka := h.fake.kinds(ipA); countOf(ka, "SETROLE") < 1 || countOf(ka, "RESUME") < 1 {
		t.Fatalf("SET ROLE and RESUME on a: %v", ka)
	}
	if g = h.group("g"); g.Status.Phase != PhaseHealthy {
		t.Fatalf("Healthy again: %s", g.Status.Phase)
	}
}

// Point 4: a returned old primary (still PRIMARY, older epoch) is demoted when the recorded
// generation proves the operator promoted the other one: OFFLINE, SET ROLE retried through 41104,
// RESUME, verified from the legitimate primary. The client address never points at it.
func TestReturnedOldPrimaryIsDemoted(t *testing.T) {
	h := newHarness(t, "")
	h.tick = 3 * time.Second // the ladder's rungs time out in real time
	ag := h.healthyThree()
	h.setPlannedMoves()
	oldSeq := h.fake.byHost[ipB].ags[ag].seq
	h.annotate(AnnotationMovePrimaryTo, "c")
	h.reconcileN("g", 12)
	if g := h.group("g"); g.Status.Primary != "c" || g.Status.Transition != nil {
		t.Fatalf("setup move: %+v", g.Status.Transition)
	}
	// b comes back from isolation believing it is PRIMARY under the old epoch.
	b := h.fake.byHost[ipB].ags[ag]
	b.role, b.seq = rolePRIMARY, oldSeq
	h.fake.setRoleRefusals[ipB] = 2
	h.reconcile("g")
	g := h.group("g")
	if g.Status.Transition == nil || g.Status.Transition.Kind != KindDemoteStale || g.Status.Transition.From != "b" {
		t.Fatalf("DemoteStale expected: %+v %+v", g.Status.Transition, cond(g, CondBlocked))
	}
	if a := addresses(h.slice("g")); slices.Contains(a, ipB) {
		t.Fatalf("never the stale primary's address: %v", a)
	}
	h.reconcileN("g", 8)
	g = h.group("g")
	if g.Status.Transition != nil || g.Status.Phase == PhaseBlocked {
		t.Fatalf("recovery must complete: %+v %s %+v", g.Status.Transition, g.Status.Phase, cond(g, CondBlocked))
	}
	kb := h.fake.kinds(ipB)
	if countOf(kb, kOffline) < 2 || countOf(kb, "SETROLE") < 3 || countOf(kb, "RESUME") < 1 {
		t.Fatalf("OFFLINE, SET ROLE retried, RESUME on b: %v", kb)
	}
	if ri := h.primaryView(ipC, "b"); !synchronized(ri) {
		t.Fatalf("b SYNCHRONIZED on c: %+v", ri)
	}
	if a := addresses(h.slice("g")); !slices.Equal(a, []string{ipC}) {
		t.Fatalf("slice: %v", a)
	}
}

// When the generation does not prove which PRIMARY is legitimate (the other one has the higher
// epoch), it stays Blocked and sends nothing, with the corrected manual text.
func TestTwoPrimariesNotProvableStayBlocked(t *testing.T) {
	h := newHarness(t, "")
	ag := h.healthyThree()
	a := h.fake.byHost[ipA].ags[ag]
	a.role, a.seq = rolePRIMARY, h.fake.byHost[ipB].ags[ag].seq+(1<<32)
	n := len(h.fake.all())
	h.reconcileN("g", 2)
	g := h.group("g")
	c := cond(g, CondBlocked)
	if c == nil || c.Reason != reasonTwoPrimaries {
		t.Fatalf("TwoPrimaries expected: %+v", c)
	}
	if len(h.fake.all()) != n {
		t.Fatalf("no statement: %v", h.fake.all()[n:])
	}
	for _, s := range []string{"41104", "about 20 s", "SET (ROLE = SECONDARY)", "SET HADR RESUME", "SYNCHRONIZED and not suspended"} {
		if !strings.Contains(c.Message, s) {
			t.Fatalf("manual text lacks %q: %s", s, c.Message)
		}
	}
}

// The manual recovery text says what really works.
func TestManualRecoveryTextIsCorrected(t *testing.T) {
	h := newHarness(t, "")
	h.healthyThree()
	st := &state{g: h.group("g"), set: h.set, ag: AGName(h.group("g")), members: []string{"a", "b", "c"}, snaps: map[string]*MemberSnapshot{}}
	txt := manualRecovery(st, "")
	for _, s := range []string{"EVERY other member, also one that already reports SECONDARY", "RESUME alone does nothing", "41104", "about 20 s", "msg 988", "CONNECTED, SYNCHRONIZED and not suspended"} {
		if !strings.Contains(txt, s) {
			t.Fatalf("manual text lacks %q: %s", s, txt)
		}
	}
}

// Point 5: Standard sends no REQUIRED, does not claim protection, may be Healthy, and refuses
// planned moves (group and coordinator) saying the no-data-loss guarantee does not hold.
func TestStandardRefusesMovesAndClaimsNoProtection(t *testing.T) {
	h := newHarness(t, sqlv1alpha1.EditionStandardDeveloper)
	h.fake.addDB(ipB, stateONLINE)
	h.newGroup("g", "b", func(g *sqlv1alpha1.SQLDatabaseGroup) { g.Spec.Placement.Members = []string{"a", "b"} })
	h.reconcileN("g", 8)
	g := h.group("g")
	for _, s := range h.fake.all() {
		if strings.HasSuffix(s, ": REQUIRED") {
			t.Fatalf("no REQUIRED statement on Standard (msg 41199): %v", h.fake.all())
		}
	}
	if g.Status.Phase != PhaseHealthy {
		t.Fatalf("Standard group Healthy: %s %+v", g.Status.Phase, g.Status.Conditions)
	}
	if c := cond(g, CondProtected); c == nil || c.Status != "False" || c.Reason != "EditionStandard" || !strings.Contains(c.Message, "does not hold") {
		t.Fatalf("Protected=False EditionStandard: %+v", c)
	}
	h.setPlannedMoves()
	h.annotate(AnnotationMovePrimaryTo, "a")
	n := len(h.fake.all())
	h.reconcileN("g", 3)
	if len(h.fake.all()) != n {
		t.Fatalf("no statement for a move on Standard: %v", h.fake.all()[n:])
	}
	if c := cond(h.group("g"), CondMove); c == nil || c.Reason != reasonRefused || !strings.Contains(c.Message, "Standard") {
		t.Fatalf("move refused on Standard: %+v", c)
	}
	set := &sqlv1alpha1.SQLInstanceSet{}
	_ = k8sClient.Get(context.Background(), types.NamespacedName{Name: "tier1", Namespace: h.ns}, set)
	co := Coordinator{Reader: k8sClient, Writer: k8sClient, Now: func() time.Time { return h.now }, AllowPlannedMoves: true}
	ready, why, err := co.PrepareRestart(context.Background(), set, instanceset.MemberView{Name: "b", Primaries: 1})
	if err != nil || ready || !strings.Contains(why, "Standard") {
		t.Fatalf("coordinator must refuse on Standard: %v %q %v", ready, why, err)
	}
}

// ---- two PRIMARY rows and the escalation ladder ----

// A person runs a non-forced FAILOVER by hand and it does not demote the old primary (run
// 44233465469 RS-F1, the 2026-10-01 incident): two PRIMARY rows. The operator detects them from
// each member's own row, withdraws the address and sends nothing: the generation does not prove
// which one is legitimate (the operator did not promote either); the message names the epochs.
func TestManualFailoverLeavingTwoPrimariesIsDetected(t *testing.T) {
	h := newHarness(t, "")
	ag := h.healthyThree()
	h.fake.failoverNoDemote = true
	if err := h.fake.Exec(context.Background(), instanceset.Target{Host: ipC}, externalCluster+"ALTER AVAILABILITY GROUP ["+ag+"] FAILOVER;"); err != nil {
		t.Fatal(err)
	}
	n := len(h.fake.all())
	h.reconcileN("g", 2)
	g := h.group("g")
	c := cond(g, CondBlocked)
	if c == nil || c.Reason != reasonTwoPrimaries || !strings.Contains(c.Message, "epoch") {
		t.Fatalf("TwoPrimaries with the epochs expected: %+v", c)
	}
	if a := addresses(h.slice("g")); len(a) != 0 {
		t.Fatalf("address withdrawn: %v", a)
	}
	if len(h.fake.all()) != n {
		t.Fatalf("nothing sent: %v", h.fake.all()[n:])
	}
}

// SET ROLE + RESUME that works only on a later attempt: the ladder repeats it, no re-seed.
func TestLadderRepeatsSetRole(t *testing.T) {
	h := newHarness(t, "")
	h.tick = 3 * time.Second
	h.healthyThree()
	h.setPlannedMoves()
	h.fake.setRoleIneffective[instanceset.PodName(h.set, "a")] = 2
	h.annotate(AnnotationMovePrimaryTo, "c")
	h.reconcileN("g", 30)
	g := h.group("g")
	if g.Status.Transition != nil {
		t.Fatalf("Done expected: %+v %+v", g.Status.Transition, cond(g, CondMove))
	}
	if n := countOf(h.fake.kinds(ipA), "SETROLE"); n < 3 {
		t.Fatalf("SET ROLE repeated on a: %d", n)
	}
	if slices.Contains(h.fake.kinds(ipC), kRemove) {
		t.Fatalf("no re-seed when SET ROLE + RESUME works: %v", h.fake.all())
	}
}

// SET ROLE + RESUME never works for a: after the bounded attempts it is re-seeded (REMOVE on the
// primary, drop on a, ADD on the primary, JOIN on a) under a new generation; Done once SYNCHRONIZED.
func TestLadderReseedsAStuckReplica(t *testing.T) {
	h := newHarness(t, "")
	h.tick = 3 * time.Second
	h.healthyThree()
	h.setPlannedMoves()
	h.fake.setRoleIneffective[instanceset.PodName(h.set, "a")] = -1
	h.annotate(AnnotationMovePrimaryTo, "c")
	var genAtRemove int64
	h.fake.onExec = func(host, kind string) {
		if kind == kRemove {
			g := &sqlv1alpha1.SQLDatabaseGroup{}
			_ = k8sClient.Get(context.Background(), types.NamespacedName{Name: "g", Namespace: h.ns}, g)
			if tr := g.Status.Transition; tr != nil && len(tr.Remedies) > 0 && tr.Remedies[0].Rung == RungRejoinRemove {
				genAtRemove = g.Status.Generation
			}
		}
	}
	h.reconcileN("g", 60)
	h.fake.onExec = nil
	g := h.group("g")
	if g.Status.Transition != nil || g.Status.Primary != "c" {
		t.Fatalf("Done after the re-seed: %+v %+v %+v", g.Status.Transition, cond(g, CondMove), cond(g, CondBlocked))
	}
	ka, kc := h.fake.kinds(ipA), h.fake.kinds(ipC)
	if !slices.Contains(kc, kRemove) || !slices.Contains(ka, kDropCopy) || !slices.Contains(kc, kAdd) || countOf(ka, kJoin) < 2 {
		t.Fatalf("REMOVE, drop, ADD, JOIN expected: a=%v c=%v", ka, kc)
	}
	if slices.Contains(h.fake.kinds(ipB), kDropCopy) || slices.Contains(kc, kDropCopy) {
		t.Fatalf("only a's copy may be dropped: %v", h.fake.all())
	}
	if genAtRemove == 0 {
		t.Fatalf("the re-seed rung and a new generation must be persisted before REMOVE REPLICA")
	}
	if ri := h.primaryView(ipC, "a"); !synchronized(ri) {
		t.Fatalf("a SYNCHRONIZED after the re-seed: %+v", ri)
	}
	if !strings.Contains(h.rec.all(), "ReplicaReseed") {
		t.Fatalf("ReplicaReseed event expected: %v", h.rec.all())
	}
}

// The re-seed switch off (reseedMaxSize 0), or a database above the threshold: the move ends in a
// named Blocked state with the size, the expected seeding time and the statements; nothing is
// dropped; the move is not Done.
func TestLadderReseedGuards(t *testing.T) {
	for _, c := range []struct {
		name  string
		max   string
		size  int64
		wants []string
	}{
		{"switch off", "0", 5, []string{"reseedMaxSize = 0", "REMOVE REPLICA", "DROP DATABASE", "expected seeding time"}},
		{"too large", "", 20000, []string{"above spec.resync.reseedMaxSize (10Gi)", "20000 MB", "ADD REPLICA"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newHarness(t, "")
			h.tick = 3 * time.Second
			h.fake.addDB(ipB, stateONLINE)
			d := h.fake.byHost[ipB].dbs[db]
			d.SizeMB = c.size
			h.fake.byHost[ipB].dbs[db] = d
			h.newGroup("g", "b", func(g *sqlv1alpha1.SQLDatabaseGroup) {
				if c.max != "" {
					q := resource.MustParse(c.max)
					g.Spec.Resync.ReseedMaxSize = &q
				}
			})
			h.reconcileN("g", 8)
			h.setPlannedMoves()
			h.fake.setRoleIneffective[instanceset.PodName(h.set, "a")] = -1
			h.annotate(AnnotationMovePrimaryTo, "c")
			h.reconcileN("g", 45)
			g := h.group("g")
			bc := cond(g, CondBlocked)
			if bc == nil || bc.Reason != "ResyncNeedsReseed" {
				t.Fatalf("ResyncNeedsReseed expected: %+v", bc)
			}
			for _, w := range c.wants {
				if !strings.Contains(bc.Message, w) {
					t.Fatalf("message lacks %q: %s", w, bc.Message)
				}
			}
			if g.Status.Transition == nil || g.Status.Transition.Step != StepResync {
				t.Fatalf("not Done: %+v", g.Status.Transition)
			}
			if slices.Contains(h.fake.kinds(ipC), kRemove) || slices.Contains(h.fake.kinds(ipA), kDropCopy) {
				t.Fatalf("nothing removed or dropped: %v", h.fake.all())
			}
			if a := addresses(h.slice("g")); !slices.Equal(a, []string{ipC}) {
				t.Fatalf("c accepts writes (b synchronized): address stays published: %v", a)
			}
		})
	}
}

// Never re-seed from a primary that does not accept writes: with both other replicas stuck, the
// new primary refuses writes (REQUIRED 1, msg 988) and the move blocks instead of dropping a copy.
func TestLadderNoReseedFromUnwritablePrimary(t *testing.T) {
	h := newHarness(t, "")
	h.tick = 3 * time.Second
	h.healthyThree()
	h.setPlannedMoves()
	h.fake.setRoleIneffective[instanceset.PodName(h.set, "a")] = -1
	h.fake.setRoleIneffective[instanceset.PodName(h.set, "b")] = -1
	h.annotate(AnnotationMovePrimaryTo, "c")
	h.reconcileN("g", 45)
	g := h.group("g")
	if bc := cond(g, CondBlocked); bc == nil || bc.Reason != "ResyncNeedsReseed" || !strings.Contains(bc.Message, "does not accept writes") {
		t.Fatalf("blocked expected: %+v", bc)
	}
	if slices.Contains(h.fake.kinds(ipC), kRemove) {
		t.Fatalf("no REMOVE REPLICA: %v", h.fake.all())
	}
	if a := addresses(h.slice("g")); len(a) != 0 {
		t.Fatalf("c refuses writes: no address, got %v", a)
	}
}

// The re-seed waits for a seeding slot of the member (another group holds the only one).
func TestLadderReseedWaitsForSeedingSlot(t *testing.T) {
	h := newHarness(t, "")
	h.tick = 3 * time.Second
	set := &sqlv1alpha1.SQLInstanceSet{}
	_ = k8sClient.Get(context.Background(), types.NamespacedName{Name: "tier1", Namespace: h.ns}, set)
	set.Spec.Seeding.MaxConcurrentPerInstance = 1
	if err := k8sClient.Update(context.Background(), set); err != nil {
		t.Fatal(err)
	}
	h.healthyThree()
	other := "other"
	dur := int32(3600)
	renew := metav1.NewMicroTime(h.now.Add(time.Hour))
	if err := k8sClient.Create(context.Background(), &coordinationv1.Lease{
		ObjectMeta: metav1.ObjectMeta{Name: SeedSlotLeaseName("tier1", "a", 0), Namespace: h.ns,
			Labels: map[string]string{LabelGroup: other, labelMember: "a", labelSeedSlot: "true"}},
		Spec: coordinationv1.LeaseSpec{HolderIdentity: &other, LeaseDurationSeconds: &dur, RenewTime: &renew},
	}); err != nil {
		t.Fatal(err)
	}
	h.setPlannedMoves()
	h.fake.setRoleIneffective[instanceset.PodName(h.set, "a")] = -1
	h.annotate(AnnotationMovePrimaryTo, "c")
	h.reconcileN("g", 45)
	if slices.Contains(h.fake.kinds(ipC), kRemove) {
		t.Fatalf("no re-seed while the slot is held: %v", h.fake.all())
	}
	if c := cond(h.group("g"), CondMove); c == nil || !strings.Contains(c.Message, "seeding slots") {
		t.Fatalf("the condition says why it waits: %+v", c)
	}
}

// The ladder's order and its wait: the old primary first (SET ROLE + immediate RESUME, which ends
// the write outage), the third replica after it, with RESUME at least ResumeWait after its SET ROLE
// (back to back does nothing on real SQL Server); the wait is a persisted step and a requeue, not a
// sleep: the reconcile that sends SET ROLE returns at once with a requeue of about the wait.
func TestLadderWaitsBeforeResumeAndOldPrimaryFirst(t *testing.T) {
	h := newHarness(t, "")
	h.tick = time.Second
	h.healthyThree()
	h.setPlannedMoves()
	type ev struct {
		host, kind string
		at         time.Time
	}
	var evs []ev
	h.fake.onExec = func(host, kind string) { evs = append(evs, ev{host, kind, h.now}) }
	h.annotate(AnnotationMovePrimaryTo, "c")
	var maxReconcile time.Duration
	var requeues []time.Duration
	for range 30 {
		start := time.Now()
		res := h.reconcile("g")
		if d := time.Since(start); d > maxReconcile {
			maxReconcile = d
		}
		requeues = append(requeues, res.RequeueAfter)
		if h.group("g").Status.Transition == nil {
			break
		}
	}
	h.fake.onExec = nil
	if g := h.group("g"); g.Status.Transition != nil {
		t.Fatalf("Done expected: %+v", g.Status.Transition)
	}
	first := func(host, kind string) (time.Time, int) {
		for i, e := range evs {
			if e.host == host && e.kind == kind {
				return e.at, i
			}
		}
		t.Fatalf("no %s on %s: %v", kind, host, evs)
		return time.Time{}, -1
	}
	bSet, bSetI := first(ipB, "SETROLE")
	_, bResI := first(ipB, "RESUME")
	aSet, aSetI := first(ipA, "SETROLE")
	if bResI != bSetI+1 {
		t.Fatalf("the old primary gets RESUME right after SET ROLE: %v", evs)
	}
	if aSetI < bSetI || !aSet.After(bSet) {
		t.Fatalf("the third replica follows the old primary: %v", evs)
	}
	var aRes time.Time
	for _, e := range evs {
		if e.host == ipA && e.kind == kResume && !e.at.Before(aSet) {
			aRes = e.at
			break
		}
	}
	if aRes.IsZero() || aRes.Sub(aSet) < ResumeWait {
		t.Fatalf("RESUME on a only %s after SET ROLE (want >= %s): %v", aRes.Sub(aSet), ResumeWait, evs)
	}
	if maxReconcile > 3*time.Second {
		t.Fatalf("a reconcile took %s: the wait must be a requeue, not a sleep", maxReconcile)
	}
	if !slices.ContainsFunc(requeues, func(d time.Duration) bool { return d > 2*time.Second && d <= ResumeWait }) {
		t.Fatalf("a requeue of up to the wait expected: %v", requeues)
	}
}

// Point 2: the coordinator's "may this member restart / is it back" answer and the status use the
// primary's view: a member whose own row says fine but which the primary shows suspended is not
// "restart complete" and is reported SUSPENDED.
func TestCoordinatorUsesThePrimarysView(t *testing.T) {
	h := newHarness(t, "")
	ag := h.healthyThree()
	h.fake.byHost[ipA].ags[ag].suspended = true
	h.fake.byHost[ipA].ags[ag].needsRole = true
	h.fake.setRoleRefusals[ipA] = 100 // keep the join path from repairing it in this test
	h.reconcile("g")
	g := h.group("g")
	for _, rs := range g.Status.Replicas {
		if rs.Member == "a" && rs.SynchronizationState != "SUSPENDED" {
			t.Fatalf("status of a: %+v", rs)
		}
	}
	set := &sqlv1alpha1.SQLInstanceSet{}
	_ = k8sClient.Get(context.Background(), types.NamespacedName{Name: "tier1", Namespace: h.ns}, set)
	co := Coordinator{Reader: k8sClient, Writer: k8sClient, Now: func() time.Time { return h.now }}
	if done, _, _ := co.RestartComplete(context.Background(), set, instanceset.MemberView{Name: "a"}); done {
		t.Fatalf("a is suspended on the primary: restart not complete")
	}
}
