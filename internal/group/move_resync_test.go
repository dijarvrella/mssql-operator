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
	if err := f.tryWrite(ag); err == nil || !strings.Contains(err.Error(), "988") {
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
	if ri := h.primaryView(ipC, "a"); synchronized(ri) {
		t.Fatalf("SET ROLE and RESUME back to back must not resume a: %+v", ri)
	}
	// RECOVERING after SET ROLE: not suspended on the primary's row, a RESUME now is lost
	if ri := h.primaryView(ipC, "a"); ri.Suspended || synchronized(ri) {
		t.Fatalf("while a recovers the primary shows it neither suspended nor synchronized: %+v", ri)
	}
	h.now = h.now.Add(f.recoverFor)
	if ri := h.primaryView(ipC, "a"); !ri.Suspended || ri.SuspendReason != "SUSPEND_FROM_PARTNER" {
		t.Fatalf("at the end of its recovery the primary suspends a: %+v", ri)
	}
	_ = f.Exec(ctx, instanceset.Target{Host: ipA}, ResumeSQL(db))
	if ri := h.primaryView(ipC, "a"); !synchronized(ri) {
		t.Fatalf("a RESUME after that resumes a: %+v", ri)
	}
	if err := f.tryWrite(ag); err != nil {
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
	// start, then OFFLINE + FORCE + SET ROLE on both replicas in one reconcile; RESUME after the
	// wait (2 s, a requeue): the new primary's address is out by the third reconcile.
	if published == 0 || published > 3 {
		t.Fatalf("consecutive cheap steps must run in one reconcile; address published after %d reconciles", published)
	}
	seq := h.fake.all()[n:]
	for _, m := range []string{ipA, ipB} {
		if countOf(h.fake.kinds(m)[0:], kSetRole) == 0 || countOf(h.fake.kinds(m), kResume) == 0 {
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
	if err := h.fake.tryWrite(AGName(g)); err != nil {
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
		want := map[string][]string{kOffline: {StepOffline}, kForce: {StepPromote}, kSetRole: {StepOldSecondary, StepResync}}[kind]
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
	h.r.AllowAutomaticResync = true // --allow-automatic-resync
	h.tick = 3 * time.Second        // the ladder's rungs time out in real time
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
	// After the resync bound the move ends Done-degraded (review F2): the transition is closed, c is
	// the recorded primary, Protected=False names a, ResyncIncomplete says what remains, a is
	// reported disconnected (not acted on), and further planned moves are refused.
	h.now = h.now.Add(resyncTimeout + time.Minute)
	n := len(h.fake.kinds(ipA))
	h.reconcileN("g", 2)
	g = h.group("g")
	if g.Status.Transition != nil || g.Status.Primary != "c" {
		t.Fatalf("Done-degraded: transition closed, primary c: %+v %s", g.Status.Transition, g.Status.Primary)
	}
	if c := cond(g, CondMove); c == nil || c.Reason != "DoneDegraded" {
		t.Fatalf("PlannedMove DoneDegraded: %+v", c)
	}
	if c := cond(g, CondResyncIncomplete); c == nil || c.Status != metav1.ConditionTrue || !strings.Contains(c.Message, "a: ") {
		t.Fatalf("ResyncIncomplete naming a: %+v", c)
	}
	if c := cond(g, CondProtected); c == nil || c.Status != metav1.ConditionFalse || c.Reason != "ResyncIncomplete" || !strings.Contains(c.Message, "a (") {
		t.Fatalf("Protected=False naming a: %+v", c)
	}
	if c := cond(g, CondReplicaDisconnected); c == nil || c.Status != metav1.ConditionTrue || !strings.Contains(c.Message, "a (") || !strings.Contains(c.Message, "since") {
		t.Fatalf("ReplicaDisconnected with since-when: %+v", c)
	}
	if len(h.fake.kinds(ipA)) != n {
		t.Fatalf("nothing is sent to a disconnected replica: %v", h.fake.kinds(ipA)[n:])
	}
	set := &sqlv1alpha1.SQLInstanceSet{}
	_ = k8sClient.Get(context.Background(), types.NamespacedName{Name: "tier1", Namespace: h.ns}, set)
	co := Coordinator{Reader: k8sClient, Writer: k8sClient, Now: func() time.Time { return h.now }, AllowPlannedMoves: true}
	if ready, why, _ := co.PrepareRestart(context.Background(), set, instanceset.MemberView{Name: "c", Primaries: 1}); ready || !strings.Contains(why, "ended degraded") {
		t.Fatalf("restart of the member holding the degraded group's primary: refused with the reason, got %v %q", ready, why)
	}
	if ready, why, _ := co.PrepareRestart(context.Background(), set, instanceset.MemberView{Name: "b", Primaries: 0}); !ready {
		t.Fatalf("restart of a member holding no primary of it: allowed (primary known), got %q", why)
	}
	h.annotate(AnnotationMovePrimaryTo, "b")
	h.reconcile("g")
	if c := cond(h.group("g"), CondMove); c == nil || c.Reason != reasonRefused || !strings.Contains(c.Message, "ended degraded") {
		t.Fatalf("planned moves refused while degraded: %+v", c)
	}
	h.annotate(AnnotationMovePrimaryTo, "")
	// a returns: normal operation remedies it (bounded) and the degraded state clears.
	delete(h.fake.disconnect, srvA)
	h.reconcileN("g", 12)
	g = h.group("g")
	if c := cond(g, CondResyncIncomplete); c == nil || c.Status != metav1.ConditionFalse {
		t.Fatalf("ResyncIncomplete cleared once every replica is SYNCHRONIZED: %+v", c)
	}
	if g.Status.Phase != PhaseHealthy {
		t.Fatalf("Healthy again: %s", g.Status.Phase)
	}
}

// SET ROLE refused with 41104 (as right after OFFLINE) is retried, not treated as a failure.
func TestMoveRetriesSetRoleThrough41104(t *testing.T) {
	h := newHarness(t, "")
	h.tick = 3 * time.Second // the ladder's rungs time out in real time
	h.healthyThree()
	h.setPlannedMoves()
	h.fake.setRoleRefusedUntil[ipA] = h.now.Add(20 * time.Second)
	h.annotate(AnnotationMovePrimaryTo, "c")
	h.reconcileN("g", 20)
	g := h.group("g")
	if g.Status.Transition != nil || g.Status.Primary != "c" || g.Status.Phase == PhaseBlocked {
		t.Fatalf("the move completes after the refusals: %+v %s", g.Status.Transition, g.Status.Phase)
	}
	if n := countOf(h.fake.kinds(ipA), kSetRole); n < 3 {
		t.Fatalf("SET ROLE on a must be retried: %d", n)
	}
}

// Point 2: a secondary whose own row says fine but which the primary shows suspended is not
// healthy, is not "Protected", and is remedied with SET ROLE + RESUME (join path).
func TestPrimaryViewDecidesSuspension(t *testing.T) {
	h := newHarness(t, "")
	h.r.AllowAutomaticResync = true // --allow-automatic-resync
	ag := h.healthyThree()
	h.fake.byHost[ipA].ags[ag].suspended = true
	h.fake.byHost[ipA].ags[ag].needsRole = true
	h.fake.byHost[ipA].ags[ag].needsWait = true
	h.tick = 3 * time.Second
	h.reconcile("g")
	g := h.group("g")
	if g.Status.Phase == PhaseHealthy {
		t.Fatalf("a suspended as seen from the primary: not Healthy")
	}
	if c := cond(g, CondProtected); c == nil || c.Status == metav1.ConditionTrue {
		t.Fatalf("not Protected while a is suspended on the primary: %+v", c)
	}
	gen := h.group("g").Status.Generation
	h.reconcileN("g", 6)
	if ri := h.primaryView(ipB, "a"); !synchronized(ri) {
		t.Fatalf("SET ROLE, wait, RESUME must bring a back: %+v", ri)
	}
	if g2 := h.group("g"); g2.Status.Generation != gen || g2.Status.Transition != nil {
		t.Fatalf("SET ROLE / RESUME on a secondary take no generation and no transition: %d -> %d %+v", gen, g2.Status.Generation, g2.Status.Transition)
	}
	if ka := h.fake.kinds(ipA); countOf(ka, kSetRole) < 1 || countOf(ka, kResume) < 1 {
		t.Fatalf("SET ROLE and RESUME on a: %v", ka)
	}
	if g = h.group("g"); g.Status.Phase != PhaseHealthy {
		t.Fatalf("Healthy again: %s", g.Status.Phase)
	}
}

// Point 4: a returned old primary (still PRIMARY, older epoch) is demoted when the recorded
// generation proves the operator promoted the other one: OFFLINE, a persisted 16 s wait (41104
// before it), SET ROLE, RESUME, verified from the legitimate primary. The client address never points at it.
func TestReturnedOldPrimaryIsDemoted(t *testing.T) {
	h := newHarness(t, "")
	h.r.AllowAutomaticResync = true // --allow-automatic-resync
	h.tick = 3 * time.Second        // the ladder's rungs time out in real time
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
	var offlineAt, setRoleAt time.Time
	h.fake.onExec = func(host, kind string) {
		if host == ipB && kind == kOffline && offlineAt.IsZero() {
			offlineAt = h.now
		}
		if host == ipB && kind == kSetRole && setRoleAt.IsZero() {
			setRoleAt = h.now
		}
	}
	h.reconcile("g")
	g := h.group("g")
	if g.Status.Transition == nil || g.Status.Transition.Kind != KindDemoteStale || g.Status.Transition.From != "b" {
		t.Fatalf("DemoteStale expected: %+v %+v", g.Status.Transition, cond(g, CondBlocked))
	}
	if a := addresses(h.slice("g")); slices.Contains(a, ipB) {
		t.Fatalf("never the stale primary's address: %v", a)
	}
	h.reconcileN("g", 14)
	g = h.group("g")
	if g.Status.Transition != nil || g.Status.Phase == PhaseBlocked {
		t.Fatalf("recovery must complete: %+v %s %+v", g.Status.Transition, g.Status.Phase, cond(g, CondBlocked))
	}
	h.fake.onExec = nil
	kb := h.fake.kinds(ipB)
	if countOf(kb, kOffline) < 1 || countOf(kb, kSetRole) < 1 || countOf(kb, kResume) < 1 {
		t.Fatalf("OFFLINE, SET ROLE, RESUME on b: %v", kb)
	}
	// the fake refuses SET ROLE with 41104 for 16 s after OFFLINE (as observed): accepted only after
	// retries with backoff, never treated as a failure
	if setRoleAt.Sub(offlineAt) < 16*time.Second || countOf(kb, kSetRole) < 2 {
		t.Fatalf("SET ROLE retried through 41104 until accepted: accepted %s after OFFLINE, %d attempts", setRoleAt.Sub(offlineAt), countOf(kb, kSetRole))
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
	for _, s := range []string{"41104", "about 16 s", "SET (ROLE = SECONDARY)", "SET HADR RESUME", "SYNCHRONIZED and not suspended"} {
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
	for _, s := range []string{"EVERY other member, also one that already reports SECONDARY", "RESUME alone does nothing", "41104", "about 16 s", "msg 988", "CONNECTED, SYNCHRONIZED and not suspended"} {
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
	if c := cond(g, CondProtected); c == nil || c.Status != metav1.ConditionFalse || c.Reason != "EditionStandard" || !strings.Contains(c.Message, "does not hold") {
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

// A RESUME that came too early (the suspension arrived after it) is not "done": the primary's row
// is checked, and the gate is awaited again for a second RESUME; no rejoin.
func TestLadderResumesAgainAfterALostResume(t *testing.T) {
	h := newHarness(t, "")
	h.tick = 3 * time.Second
	h.healthyThree()
	h.setPlannedMoves()
	h.fake.lostResumes[instanceset.PodName(h.set, "a")] = 1
	h.annotate(AnnotationMovePrimaryTo, "c")
	h.reconcileN("g", 30)
	g := h.group("g")
	if g.Status.Transition != nil {
		t.Fatalf("Done expected: %+v %+v", g.Status.Transition, cond(g, CondMove))
	}
	if n := countOf(h.fake.kinds(ipA), kResume); n < 2 {
		t.Fatalf("RESUME sent again on a after the lost one: %d", n)
	}
	if slices.Contains(h.fake.kinds(ipC), kRemove) {
		t.Fatalf("no rejoin when a second RESUME works: %v", h.fake.all())
	}
}

var yes = true

// optInRejoin sets the group's spec.resync.automaticRejoin (the per-group opt-in of D1).
func (h *harness) optInRejoin() {
	h.t.Helper()
	g := h.group("g")
	g.Spec.Resync.AutomaticRejoin = &yes
	if err := k8sClient.Update(context.Background(), g); err != nil {
		h.t.Fatal(err)
	}
}

func (h *harness) updateSet(mutate func(*sqlv1alpha1.SQLInstanceSet)) {
	h.t.Helper()
	set := &sqlv1alpha1.SQLInstanceSet{}
	if err := k8sClient.Get(context.Background(), types.NamespacedName{Name: "tier1", Namespace: h.ns}, set); err != nil {
		h.t.Fatal(err)
	}
	mutate(set)
	if err := k8sClient.Update(context.Background(), set); err != nil {
		h.t.Fatal(err)
	}
}

// SET ROLE / wait / RESUME never works for a: after the bounded rounds it is rejoined KEEPING its
// copy (run 44235077160): REMOVE REPLICA on the primary, DROP AVAILABILITY GROUP on a (database
// kept), a COPY_ONLY log backup on the primary to the instance set's backup location, RESTORE LOG
// on a, ADD REPLICA with manual seeding, JOIN, SET HADR AVAILABILITY GROUP; no DROP DATABASE. Every
// statement is preceded by its rung saved with the lock; membership statements by a new generation.
func TestLadderRejoinKeepsTheCopy(t *testing.T) {
	h := newHarness(t, "")
	h.r.AllowAutomaticResync = true // --allow-automatic-resync
	h.r.AllowAutomaticRejoin = true // --allow-automatic-rejoin (plus the group opt-in, h.optInRejoin)
	h.tick = 3 * time.Second
	h.updateSet(func(s *sqlv1alpha1.SQLInstanceSet) { s.Spec.RejoinBackupDisk = testRejoinDisk })
	h.healthyThree()
	h.optInRejoin()
	h.setPlannedMoves()
	h.fake.setRoleIneffective[instanceset.PodName(h.set, "a")] = -1
	type seen struct {
		kind, rung string
		gen        int64
	}
	var evs []seen
	membership := map[string]bool{kRemove: true, kDropGrp: true, kAdd: true, kJoin: true, kJoinDB: true}
	h.fake.onExec = func(host, kind string) {
		g := &sqlv1alpha1.SQLDatabaseGroup{}
		_ = k8sClient.Get(context.Background(), types.NamespacedName{Name: "g", Namespace: h.ns}, g)
		rung := ""
		for _, r := range g.Status.Resync {
			if r.Member == "a" {
				rung = r.Rung
			}
		}
		evs = append(evs, seen{kind, rung, g.Status.Generation})
	}
	h.annotate(AnnotationMovePrimaryTo, "c")
	h.reconcileN("g", 80)
	h.fake.onExec = nil
	g := h.group("g")
	if ri := h.primaryView(ipC, "a"); !synchronized(ri) {
		t.Fatalf("a SYNCHRONIZED after the rejoin: %+v %+v", ri, cond(g, CondResyncNeedsRejoin))
	}
	ka, kc := h.fake.kinds(ipA), h.fake.kinds(ipC)
	for _, want := range []struct {
		host string
		k    string
	}{{ipC, kRemove}, {ipA, kDropGrp}, {ipC, kBackup}, {ipA, kRestore}, {ipC, kAdd}, {ipA, kJoin}, {ipA, kJoinDB}, {ipC, kModify}} {
		if !slices.Contains(h.fake.kinds(want.host), want.k) {
			t.Fatalf("%s on %s expected: a=%v c=%v", want.k, want.host, ka, kc)
		}
	}
	for _, k := range [][]string{ka, kc, h.fake.kinds(ipB)} {
		if slices.Contains(k, kDropCopy) {
			t.Fatalf("no database copy may be dropped: %v", h.fake.all())
		}
	}
	if len(h.fake.backups) != 1 {
		t.Fatalf("one operator-owned COPY_ONLY log backup: %v", h.fake.backups)
	}
	for f := range h.fake.backups {
		if !strings.HasPrefix(f, "/var/opt/mssql/rejoin/sqlop-rejoin-") {
			t.Fatalf("backup file name: %s", f)
		}
	}
	// rung saved (locked) before each statement; membership statements under a new generation
	var prevGen int64
	for _, e := range evs {
		if !isRejoin(e.rung) && (e.kind == kRemove || e.kind == kDropGrp || e.kind == kBackup || e.kind == kRestore || e.kind == kAdd || e.kind == kModify) {
			t.Fatalf("%s sent with rung %q saved: %+v", e.kind, e.rung, evs)
		}
		if membership[e.kind] && isRejoin(e.rung) && e.gen <= prevGen {
			t.Fatalf("%s not preceded by a new generation: %+v", e.kind, evs)
		}
		if isRejoin(e.rung) {
			prevGen = e.gen
		}
	}
	if !strings.Contains(h.rec.all(), "ReplicaRejoined") {
		t.Fatalf("ReplicaRejoined event expected: %v", h.rec.all())
	}
}

// Without a backup location, dropping the copy and seeding it again is only an explicit opt-in.
func TestLadderReseedOnlyAsOptIn(t *testing.T) {
	h := newHarness(t, "")
	h.r.AllowAutomaticResync = true // --allow-automatic-resync
	h.r.AllowAutomaticRejoin = true // --allow-automatic-rejoin (plus the group opt-in, h.optInRejoin)
	h.tick = 3 * time.Second
	h.fake.addDB(ipB, stateONLINE)
	h.newGroup("g", "b", func(g *sqlv1alpha1.SQLDatabaseGroup) {
		g.Spec.Resync.ReseedWithoutBackup = true
		g.Spec.Resync.AutomaticRejoin = &yes
	})
	h.reconcileN("g", 8)
	h.setPlannedMoves()
	h.fake.setRoleIneffective[instanceset.PodName(h.set, "a")] = -1
	h.annotate(AnnotationMovePrimaryTo, "c")
	h.reconcileN("g", 80)
	ka, kc := h.fake.kinds(ipA), h.fake.kinds(ipC)
	if !slices.Contains(kc, kRemove) || !slices.Contains(ka, kDropCopy) || !slices.Contains(kc, kAdd) || slices.Contains(kc, kBackup) {
		t.Fatalf("opt-in drop-and-seed: REMOVE, DROP copy, ADD, no log backup: a=%v c=%v", ka, kc)
	}
	if ri := h.primaryView(ipC, "a"); !synchronized(ri) {
		t.Fatalf("a SYNCHRONIZED after the re-seed: %+v", ri)
	}
}

// No backup location and no opt-in, or the opt-in above its size bound: nothing is removed or
// dropped; a person is told what to run (ResyncNeedsRejoin, not Blocked); the move ends degraded.
func TestLadderRejoinGuards(t *testing.T) {
	for _, c := range []struct {
		name  string
		optIn bool
		size  int64
		wants []string
	}{
		{"no location, no opt-in", false, 5, []string{"no backup location", "REMOVE REPLICA", "RESTORE LOG", "WITH COPY_ONLY", "reseedWithoutBackup=false"}},
		{"opt-in, too large", true, 20000, []string{"20000 MB", "spec.resync.reseedMaxSize (10Gi)", "expected seeding about"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newHarness(t, "")
			h.r.AllowAutomaticResync = true // --allow-automatic-resync
			h.r.AllowAutomaticRejoin = true
			h.tick = 3 * time.Second
			h.fake.addDB(ipB, stateONLINE)
			d := h.fake.byHost[ipB].dbs[db]
			d.SizeMB = c.size
			h.fake.byHost[ipB].dbs[db] = d
			h.newGroup("g", "b", func(g *sqlv1alpha1.SQLDatabaseGroup) {
				g.Spec.Resync.ReseedWithoutBackup = c.optIn
				g.Spec.Resync.AutomaticRejoin = &yes
			})
			h.reconcileN("g", 8)
			h.setPlannedMoves()
			h.fake.setRoleIneffective[instanceset.PodName(h.set, "a")] = -1
			h.annotate(AnnotationMovePrimaryTo, "c")
			h.reconcileN("g", 50)
			g := h.group("g")
			nc := cond(g, CondResyncNeedsRejoin)
			if nc == nil || nc.Status != metav1.ConditionTrue {
				t.Fatalf("ResyncNeedsRejoin expected: %+v", nc)
			}
			for _, w := range c.wants {
				if !strings.Contains(nc.Message, w) {
					t.Fatalf("message lacks %q: %s", w, nc.Message)
				}
			}
			if g.Status.Phase == PhaseBlocked {
				t.Fatalf("a person is asked; the group is not Blocked: %+v", cond(g, CondBlocked))
			}
			if g.Status.Transition != nil || cond(g, CondResyncIncomplete) == nil || cond(g, CondResyncIncomplete).Status != metav1.ConditionTrue {
				t.Fatalf("the move ended degraded: %+v %+v", g.Status.Transition, cond(g, CondResyncIncomplete))
			}
			if slices.Contains(h.fake.kinds(ipC), kRemove) || slices.Contains(h.fake.kinds(ipA), kDropCopy) {
				t.Fatalf("nothing removed or dropped: %v", h.fake.all())
			}
		})
	}
}

// Never rejoin from a primary that does not accept writes: with both other replicas stuck the new
// primary refuses writes (REQUIRED 1, msg 988); nothing is removed and a person is told.
func TestLadderNoRejoinFromUnwritablePrimary(t *testing.T) {
	h := newHarness(t, "")
	h.r.AllowAutomaticResync = true // --allow-automatic-resync
	h.r.AllowAutomaticRejoin = true // --allow-automatic-rejoin (plus the group opt-in, h.optInRejoin)
	h.tick = 3 * time.Second
	h.updateSet(func(s *sqlv1alpha1.SQLInstanceSet) { s.Spec.RejoinBackupDisk = testRejoinDisk })
	h.healthyThree()
	h.optInRejoin()
	h.setPlannedMoves()
	h.fake.setRoleIneffective[instanceset.PodName(h.set, "a")] = -1
	h.fake.setRoleIneffective[instanceset.PodName(h.set, "b")] = -1
	h.annotate(AnnotationMovePrimaryTo, "c")
	h.reconcileN("g", 30)
	g := h.group("g")
	if nc := cond(g, CondMove); nc == nil || !strings.Contains(nc.Message, "does not accept writes") {
		t.Fatalf("a person is told the primary is not writable: %+v", nc)
	}
	if a := addresses(h.slice("g")); len(a) != 0 {
		t.Fatalf("c refuses writes: no address during the move, got %v", a)
	}
	h.reconcileN("g", 20)
	if slices.Contains(h.fake.kinds(ipC), kRemove) {
		t.Fatalf("no REMOVE REPLICA: %v", h.fake.all())
	}
}

// The opt-in re-seed waits for a seeding slot of the member (another group holds the only one).
func TestLadderReseedWaitsForSeedingSlot(t *testing.T) {
	h := newHarness(t, "")
	h.r.AllowAutomaticResync = true // --allow-automatic-resync
	h.r.AllowAutomaticRejoin = true // --allow-automatic-rejoin (plus the group opt-in, h.optInRejoin)
	h.tick = 3 * time.Second
	h.updateSet(func(s *sqlv1alpha1.SQLInstanceSet) { s.Spec.Seeding.MaxConcurrentPerInstance = 1 })
	h.fake.addDB(ipB, stateONLINE)
	h.newGroup("g", "b", func(g *sqlv1alpha1.SQLDatabaseGroup) {
		g.Spec.Resync.ReseedWithoutBackup = true
		g.Spec.Resync.AutomaticRejoin = &yes
	})
	h.reconcileN("g", 8)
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
	h.reconcileN("g", 30)
	if slices.Contains(h.fake.kinds(ipC), kRemove) {
		t.Fatalf("no re-seed while the slot is held: %v", h.fake.all())
	}
	if c := cond(h.group("g"), CondMove); c == nil || !strings.Contains(c.Message, "seeding slots") {
		t.Fatalf("the condition says why it waits: %+v", c)
	}
}

// The ladder's order and its wait: in the reconcile of the promotion, the old primary first (SET
// ROLE + immediate RESUME, which ends the write outage) and the third replica right after it (it
// must be pointed at the new primary at once: run 44238752070), with RESUME at least ResumeWait after its SET ROLE
// (back to back does nothing on real SQL Server); the wait is a persisted step and a requeue, not a
// sleep: the reconcile that sends SET ROLE returns at once with a requeue of about the wait.
func TestLadderOrderAndWait(t *testing.T) {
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
	bSet, bSetI := first(ipB, kSetRole)
	aSet, aSetI := first(ipA, kSetRole)
	cForce, _ := first(ipC, kForce)
	if aSetI < bSetI || !aSet.Equal(cForce) || !bSet.Equal(cForce) {
		t.Fatalf("both replicas get SET ROLE in the reconcile of the promotion (old primary first): %v", evs)
	}
	// every replica, the old primary included, gets its RESUME only after the wait
	for _, m := range []struct {
		ip  string
		set time.Time
	}{{ipA, aSet}, {ipB, bSet}} {
		var res time.Time
		for _, e := range evs {
			if e.host == m.ip && e.kind == kResume && !e.at.Before(m.set) {
				res = e.at
				break
			}
		}
		if res.IsZero() || res.Sub(m.set) < ResumeWait {
			t.Fatalf("RESUME on %s only %s after SET ROLE (want >= %s): %v", m.ip, res.Sub(m.set), ResumeWait, evs)
		}
	}
	if maxReconcile > 3*time.Second {
		t.Fatalf("a reconcile took %s: the wait must be a requeue, not a sleep", maxReconcile)
	}
	if !slices.ContainsFunc(requeues, func(d time.Duration) bool { return d >= time.Second && d <= ResumeWait }) {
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
	h.fake.setRoleRefusedUntil[ipA] = h.now.Add(time.Hour) // keep the ladder from repairing it in this test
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
