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

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
)

// seedingHarness: a MoveCopy c -> d at step Seeding, d held seeding, the member-check clock is the
// harness clock (failure runs are measured in harness time).
func seedingHarness(t *testing.T, grace time.Duration) *copyHarness {
	c := newCopyHarness(t, nil)
	c.cache.Now = func() time.Time { return c.now }
	c.cache.Grace = grace
	c.holdSeeding()
	c.request(sqlv1alpha1.CopyChangeMove, "c", "d")
	for range 30 {
		if c.step().Status.Placement.Change.Step == sqlv1alpha1.CopyStepSeeding {
			return c
		}
	}
	t.Fatalf("Seeding not reached: %v", c.steps)
	return nil
}

// setIO sets d's I/O latencies (log writes, all I/O).
func (c *copyHarness) setIO(logMs, allMs int64) {
	c.fake.mu.Lock()
	defer c.fake.mu.Unlock()
	c.fake.byHost[ipD].ioLogMs, c.fake.byHost[ipD].ioAllMs = logMs, allMs
}

// setDown makes d's SQL Server answer nothing (or answer again).
func (c *copyHarness) setDown(down bool) {
	c.fake.mu.Lock()
	defer c.fake.mu.Unlock()
	c.fake.byHost[ipD].down = down
}

// setCommitWait sets a's average HADR_SYNC_COMMIT wait.
func (c *copyHarness) setCommitWait(ms int64) {
	c.fake.mu.Lock()
	defer c.fake.mu.Unlock()
	c.fake.byHost[ipA].commitWaitMs = ms
}

// SQLOP-24: slow log writes on the seed's target pause it (the condition says so) and, as commit
// pressure, take the way back after seedCommitAbort (review of #64: other groups' commits stall
// no more than about 30 s), minutes before the 10 min unhealthy rule.
func TestEnvSeedPressurePausesThenAborts(t *testing.T) {
	c := seedingHarness(t, 0)
	c.setIO(400, 5) // log writes average 400 ms on d
	start := c.now
	paused := false
	for range 60 {
		g := c.step()
		p := g.Status.Placement
		if p.Change == nil || p.Change.Step != sqlv1alpha1.CopyStepSeeding {
			break
		}
		if cc := cond(g, sqlv1alpha1.ConditionCopyMove); cc != nil && strings.Contains(cc.Message, "paused: d is under pressure") && strings.Contains(cc.Message, "log writes average 400 ms") {
			paused = true
		}
	}
	if !paused {
		t.Fatalf("no pause reported before the way back (steps %v)", c.steps)
	}
	if took := c.now.Sub(start); took > 60*time.Second {
		t.Fatalf("the way back started %s after the pressure began", took)
	}
	g := c.run(80)
	p := g.Status.Placement
	if p.Change != nil || p.LastAbort == nil || p.LastAbort.To != "d" || !strings.HasPrefix(p.LastAbort.Reason, SeedPressureAbortPrefix) ||
		!strings.Contains(p.LastAbort.Reason, "commits stall") || !slices.Equal(p.Members, []string{"a", "b", "c"}) {
		t.Fatalf("placement %+v (steps %v)", p, c.steps)
	}
	if c.count(ipB, kRemove) == 0 || c.minCopies < 3 || c.requiredLow {
		t.Fatalf("no REMOVE REPLICA ON d, or copies below 3: %v", c.fake.kinds(ipB))
	}
}

// pressureAborts reads d's seed-pressure record (0 = none).
func (c *copyHarness) pressureAborts() int {
	c.t.Helper()
	rec, err := ReadSeedPressure(context.Background(), k8sClient, c.set)
	if err != nil {
		c.t.Fatal(err)
	}
	return rec["d"].Aborts
}

// addSyncCopyOnD records a group g2 whose primary is on primary and which has a copy on d (status
// only: the commit-wait reads take their hosts from the groups' statuses).
func (c *copyHarness) addSyncCopyOnD(primary string) {
	c.t.Helper()
	c.newGroup("g2", "b", func(g *sqlv1alpha1.SQLDatabaseGroup) { g.Spec.DatabaseName = dbG2 })
	g2 := c.group("g2")
	g2.Status.Primary = primary
	g2.Status.Placement = &sqlv1alpha1.GroupPlacementStatus{Members: []string{primary, "c", "d"}, PreferredPrimary: primary, Source: sqlv1alpha1.PlacementFromPlanner}
	if err := k8sClient.Status().Update(context.Background(), g2); err != nil {
		c.t.Fatal(err)
	}
}

// Re-review of #64, major 1: HADR_SYNC_COMMIT is a member's total over all its primaries, so it is
// read only on members that are primary of a group with a copy on d, counts as load (90 s), and a
// way back caused by it alone is not counted against d.
func TestEnvSeedCommitWaitIsAttributedAndNotCounted(t *testing.T) {
	// commits on a wait, but no group with its primary on a has a copy on d: the seed finishes
	c := seedingHarness(t, 0)
	c.setCommitWait(500)
	for range 30 {
		c.step()
	}
	c.releaseSeeding()
	g := c.run(80)
	if p := g.Status.Placement; p.Change != nil || p.LastAbort != nil || !slices.Equal(p.Members, []string{"a", "b", "d"}) {
		t.Fatalf("an unrelated commit wait stopped the seed: %+v (steps %v)", p, c.steps)
	}

	// a is primary of g2 with a copy on d: its waits count, as load, for 90 s
	c = newCopyHarness(t, nil)
	c.cache.Now = func() time.Time { return c.now }
	c.addSyncCopyOnD("a")
	c.holdSeeding()
	c.request(sqlv1alpha1.CopyChangeMove, "c", "d")
	for range 30 {
		if c.step().Status.Placement.Change.Step == sqlv1alpha1.CopyStepSeeding {
			break
		}
	}
	c.setCommitWait(400)
	start := c.now
	for range 60 {
		if ch := c.step().Status.Placement.Change; ch == nil || ch.AbortReason != "" {
			break
		}
	}
	if took := c.now.Sub(start); took < seedPressureAbort || took > 2*time.Minute {
		t.Fatalf("the way back for commit waits started after %s (load: %s)", took, seedPressureAbort)
	}
	g = c.run(80)
	a := g.Status.Placement.LastAbort
	if a == nil || !strings.HasPrefix(a.Reason, SeedCommitWaitAbortPrefix) || !strings.Contains(a.Reason, "commits on a (primary of a group with a copy on d) wait 400 ms") {
		t.Fatalf("lastAbort %+v (steps %v)", a, c.steps)
	}
	if n := c.pressureAborts(); n != 0 {
		t.Fatalf("an unattributed commit wait was counted against d: %d", n)
	}
}

// Re-review of #64, minor 2: ways back for pressure measured on d are counted per member, whatever
// the group, in d's seed-pressure Lease (once per change).
func TestEnvSeedPressureCountedPerMember(t *testing.T) {
	c := seedingHarness(t, 0)
	c.setIO(400, 5)
	g := c.run(80)
	if a := g.Status.Placement.LastAbort; a == nil || !strings.HasPrefix(a.Reason, SeedPressureAbortPrefix) {
		t.Fatalf("lastAbort %+v (steps %v)", a, c.steps)
	}
	if n := c.pressureAborts(); n != 1 {
		t.Fatalf("aborts on d: %d", n)
	}
	// the next seed onto d, after the cool-down, is rolled back too: 2
	c.now = c.now.Add(seedCooldown + time.Minute)
	c.steps = nil
	c.request(sqlv1alpha1.CopyChangeMove, "c", "d")
	g = c.run(120)
	if a := g.Status.Placement.LastAbort; a == nil || !strings.HasPrefix(a.Reason, SeedPressureAbortPrefix) || a.At.Time.Before(c.now.Add(-10*time.Minute)) {
		t.Fatalf("second lastAbort %+v (steps %v)", a, c.steps)
	}
	if n := c.pressureAborts(); n != 2 {
		t.Fatalf("aborts on d after the second: %d", n)
	}
}

func TestEnvSeedPressureThatClearsLetsTheSeedFinish(t *testing.T) {
	c := seedingHarness(t, 0)
	// load pressure (I/O averages 1500 ms), not commit pressure, for 50 s: below seedPressureAbort
	c.setIO(2, 1500)
	for range 10 {
		c.step()
	}
	if cc := cond(c.group("g"), sqlv1alpha1.ConditionCopyMove); cc == nil || !strings.Contains(cc.Message, "I/O averages 1500 ms") {
		t.Fatalf("no pause reported: %+v", cc)
	}
	c.setIO(2, 5)
	for range 6 {
		c.step()
	}
	c.releaseSeeding()
	g := c.run(80)
	p := g.Status.Placement
	if p.Change != nil || p.LastAbort != nil || !slices.Equal(p.Members, []string{"a", "b", "d"}) {
		t.Fatalf("placement %+v (steps %v)", p, c.steps)
	}
}

// A target that stops answering its member check while seeding: the way back is taken after
// seedTargetSilent, although the member-check grace (60 s) would hold the pass longer.
func TestEnvSeedTargetSilentAborts(t *testing.T) {
	c := seedingHarness(t, time.Minute)
	c.setDown(true)
	start := c.now
	for range 30 {
		g := c.step()
		if ch := g.Status.Placement.Change; ch != nil && ch.AbortReason != "" {
			break
		}
	}
	ch := c.group("g").Status.Placement.Change
	if ch == nil || !strings.HasPrefix(ch.AbortReason, SeedPressureAbortPrefix) || !strings.Contains(ch.AbortReason, "has not answered the member check") {
		t.Fatalf("change %+v (steps %v)", ch, c.steps)
	}
	if took := c.now.Sub(start); took > 60*time.Second {
		t.Fatalf("the way back started %s after d stopped answering (grace 60 s)", took)
	}
	c.setDown(false)
	g := c.run(80)
	p := g.Status.Placement
	if p.Change != nil || p.LastAbort == nil || !slices.Equal(p.Members, []string{"a", "b", "c"}) {
		t.Fatalf("placement %+v (steps %v)", p, c.steps)
	}
	if c.hasGroup(ipD) || c.hasDB(ipD) {
		t.Fatal("d keeps the group or the copy")
	}
}

// One seed onto a member at a time: ADD REPLICA waits while another group's copy seeds onto d,
// and proceeds once it ended. The cool-down after a seed, the pressure gate and another group's
// seeding slot on d also keep ADD REPLICA back.
func TestEnvOneSeedPerTargetAndCoolDown(t *testing.T) {
	c := newCopyHarness(t, nil)
	ctx := context.Background()
	c.newGroup("g2", "b", func(g *sqlv1alpha1.SQLDatabaseGroup) { g.Spec.DatabaseName = dbG2 })
	g2 := c.group("g2")
	now := metav1.NewTime(c.now)
	g2.Status.Primary = "b"
	g2.Status.Placement = &sqlv1alpha1.GroupPlacementStatus{Members: []string{"a", "b", "c"}, PreferredPrimary: "b", Source: sqlv1alpha1.PlacementFromPlanner,
		Change: &sqlv1alpha1.GroupCopyChange{Kind: sqlv1alpha1.CopyChangeMove, From: "a", To: "d", RequestedBy: sqlv1alpha1.CopyChangeByPlanner,
			Step: sqlv1alpha1.CopyStepSeeding, Generation: 1, StartedAt: &now}}
	if err := k8sClient.Status().Update(ctx, g2); err != nil {
		t.Fatal(err)
	}
	c.fake.mu.Lock()
	c.fake.byHost[ipB].dbs[dbG2] = DatabaseInfo{Name: dbG2, State: stateONLINE, RecoveryModel: "FULL", Updateability: updRW, SizeMB: 10}
	c.fake.mu.Unlock()
	c.request(sqlv1alpha1.CopyChangeMove, "c", "d")
	for range 4 {
		c.step()
	}
	g := c.group("g")
	if ch := g.Status.Placement.Change; ch == nil || ch.Step != sqlv1alpha1.CopyStepPlanned {
		t.Fatalf("change %+v (refusal %+v)", ch, g.Status.Placement.LastRefusal)
	}
	if cc := cond(g, sqlv1alpha1.ConditionCopyMove); cc == nil || !strings.Contains(cc.Message, "a copy of g2 is seeding onto d") {
		t.Fatalf("condition %+v", cc)
	}
	if n := c.count(ipB, kAdd); n != 0 {
		t.Fatalf("ADD REPLICA sent while another seed onto d is open: %d", n)
	}
	// g2's seed ended
	g2 = c.group("g2")
	g2.Status.Placement.Change = nil
	if err := k8sClient.Status().Update(ctx, g2); err != nil {
		t.Fatal(err)
	}
	g = c.run(80)
	if p := g.Status.Placement; p.Change != nil || !slices.Equal(p.Members, []string{"a", "b", "d"}) {
		t.Fatalf("placement %+v (steps %v)", p, c.steps)
	}

	// the gate itself: cool-down after a seed onto d ended, pressure, another group's slot
	st := &state{g: c.group("g"), set: c.set, podIP: map[string]string{}}
	c.r.markSeedEnd(st, "d")
	if why, err := c.r.seedGate(ctx, st, "d"); err != nil || !strings.Contains(why, "cool-down") {
		t.Fatalf("cool-down: %q %v", why, err)
	}
	c.now = c.now.Add(seedCooldown + time.Second)
	if why, err := c.r.seedGate(ctx, st, "d"); err != nil || why != "" {
		t.Fatalf("after the cool-down: %q %v", why, err)
	}
	c.r.pressureMu.Lock()
	pr := c.r.pressureOf(st.memberID("d"))
	pr.since, pr.at, pr.why = c.now, c.now, "log writes average 300 ms"
	c.r.pressureMu.Unlock()
	if why, _ := c.r.seedGate(ctx, st, "d"); !strings.Contains(why, "under pressure") {
		t.Fatalf("pressure: %q", why)
	}
	c.r.pressureMu.Lock()
	pr.since = time.Time{}
	c.r.pressureMu.Unlock()
	holder := "g2"
	dur := int32(120)
	renew := metav1.NewMicroTime(c.now)
	if err := k8sClient.Create(ctx, &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Name: SeedSlotLeaseName(c.set.Name, "d", 0), Namespace: c.ns,
		Labels: map[string]string{LabelGroup: holder, labelMember: "d", labelSeedSlot: "true"}},
		Spec: coordinationv1.LeaseSpec{HolderIdentity: &holder, LeaseDurationSeconds: &dur, AcquireTime: &renew, RenewTime: &renew}}); err != nil {
		t.Fatal(err)
	}
	if why, _ := c.r.seedGate(ctx, st, "d"); !strings.Contains(why, "g2 holds seeding slot") {
		t.Fatalf("slot: %q", why)
	}
}
