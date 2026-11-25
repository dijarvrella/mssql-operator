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
	"strconv"
	"strings"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

// dbG2 is the database of a second group in copy-change tests.
const dbG2 = "OMS_g2"

// copyHarness is a 4-member set (a, b, c, d; d holds nothing) with one healthy group "g" on a, b,
// c (primary b), copy moves allowed.
type copyHarness struct {
	*harness
	set   *sqlv1alpha1.SQLInstanceSet
	ag    string
	steps []string
	// minCopies / required seen on the primary after every reconcile
	minCopies   int
	requiredLow bool
}

func newCopyHarness(t *testing.T, mutate func(*sqlv1alpha1.SQLDatabaseGroup)) *copyHarness {
	h := newHarness(t, "")
	probe := &sqlv1alpha1.SQLDatabaseGroup{}
	if mutate != nil {
		mutate(probe)
	}
	if probe.Spec.Seeding.Mode == sqlv1alpha1.SeedingManual {
		// a group created by a SQLDatabaseMove: the migration restored the copies on a and c
		h.fake.addDB(ipA, stateRESTORING)
		h.fake.addDB(ipC, stateRESTORING)
	}
	set := h.group0Set()
	set.Spec.Members = append(set.Spec.Members, sqlv1alpha1.InstanceSetMember{Name: "d", NodeSelector: map[string]string{"m": "d"}})
	set.Status.Members = append(set.Status.Members, sqlv1alpha1.MemberStatus{Name: "d", PodIP: ipD, Ready: true, Reachable: true, Configured: true})
	ch := &copyHarness{harness: h, set: set, minCopies: 99}
	h.overrideSet(&ch.set)
	h.fake.add(ipD, instanceset.PodName(set, "d"))
	h.fake.addDB(ipB, stateONLINE)
	pin := func(g *sqlv1alpha1.SQLDatabaseGroup) { g.Spec.Placement.Members = []string{"a", "b", "c"} }
	h.newGroup("g", "b", func(g *sqlv1alpha1.SQLDatabaseGroup) {
		pin(g)
		if mutate != nil {
			mutate(g)
		}
	})
	h.reconcileN("g", 8)
	// managed from here on: the recorded placement stays a, b, c
	g := h.group("g")
	if g.Status.Phase != PhaseHealthy {
		t.Fatalf("setup: %+v", g.Status)
	}
	if !slices.Equal(g.Spec.Placement.Members, []string{"a", "b", "c"}) || mutate == nil {
		g.Spec.Placement.Members = nil
		if err := k8sClient.Update(context.Background(), g); err != nil {
			t.Fatal(err)
		}
	}
	ch.ag = AGName(h.group("g"))
	h.r.AllowCopyMoves = true
	h.tick = 5 * time.Second
	return ch
}

// step reconciles once and records the change's step, the primary's replica count and REQUIRED.
func (c *copyHarness) step() *sqlv1alpha1.SQLDatabaseGroup {
	c.t.Helper()
	c.reconcile("g")
	g := c.group("g")
	s := "-"
	if p := g.Status.Placement; p != nil && p.Change != nil {
		s = p.Change.Step
	}
	if len(c.steps) == 0 || c.steps[len(c.steps)-1] != s {
		c.steps = append(c.steps, s)
	}
	c.fake.mu.Lock()
	if p := c.fake.primaryOf(c.ag); p != nil {
		c.minCopies = min(c.minCopies, len(p.ags[c.ag].servers))
		if p.ags[c.ag].required < 1 {
			c.requiredLow = true
		}
	}
	c.fake.mu.Unlock()
	return g
}

// run reconciles until the change ends (or n passes).
func (c *copyHarness) run(n int) *sqlv1alpha1.SQLDatabaseGroup {
	c.t.Helper()
	var g *sqlv1alpha1.SQLDatabaseGroup
	for range n {
		g = c.step()
		if g.Status.Placement.Change == nil && len(c.steps) > 1 {
			return g
		}
	}
	return g
}

// holdSeeding keeps a JOIN on d being seeded until releaseSeeding; the other replicas stay
// SYNCHRONIZED.
func (c *copyHarness) holdSeeding() {
	c.fake.mu.Lock()
	defer c.fake.mu.Unlock()
	c.fake.holdSeed = map[string]bool{instanceset.PodName(c.set, "d"): true}
}

func (c *copyHarness) releaseSeeding() {
	c.fake.mu.Lock()
	defer c.fake.mu.Unlock()
	c.fake.holdSeed = nil
	if a := c.fake.byHost[ipD].ags[c.ag]; a != nil {
		a.seedPending = false
	}
}

func (c *copyHarness) request(kind, from, to string) {
	c.t.Helper()
	c.annotate(sqlv1alpha1.AnnotationPlacementRequest, CopyRequest(kind, from, to, "planner-1"))
}

func (c *copyHarness) hasGroup(ip string) bool {
	c.fake.mu.Lock()
	defer c.fake.mu.Unlock()
	return c.fake.byHost[ip].ags[c.ag] != nil
}

func (c *copyHarness) hasDB(ip string) bool {
	c.fake.mu.Lock()
	defer c.fake.mu.Unlock()
	_, ok := c.fake.byHost[ip].dbs[db]
	return ok
}

func (c *copyHarness) defined() []string {
	c.fake.mu.Lock()
	defer c.fake.mu.Unlock()
	p := c.fake.primaryOf(c.ag)
	out := slices.Clone(p.ags[c.ag].servers)
	slices.Sort(out)
	return out
}

func pods(set *sqlv1alpha1.SQLInstanceSet, ms ...string) []string {
	out := make([]string, 0, len(ms))
	for _, m := range ms {
		out = append(out, instanceset.PodName(set, m))
	}
	slices.Sort(out)
	return out
}

func (c *copyHarness) count(ip, kind string) int {
	n := 0
	for _, k := range c.fake.kinds(ip) {
		if k == kind {
			n++
		}
	}
	return n
}

// MoveCopy c -> d (design 5.3): every step in order, recorded before it runs; never fewer than
// 3 replicas defined; REQUIRED stays 1; the new placement a, b, d; c's group and copy removed.
func TestEnvCopyMoveSteps(t *testing.T) {
	c := newCopyHarness(t, nil)
	gen0 := c.group("g").Status.Generation
	c.request(sqlv1alpha1.CopyChangeMove, "c", "d")
	g := c.run(60)
	want := []string{sqlv1alpha1.CopyStepPlanned, sqlv1alpha1.CopyStepAddReplica, sqlv1alpha1.CopyStepJoin, sqlv1alpha1.CopyStepSeeding,
		sqlv1alpha1.CopyStepSettle, sqlv1alpha1.CopyStepRemoveSource, sqlv1alpha1.CopyStepDetachSource, sqlv1alpha1.CopyStepDropSourceCopy, "-"}
	if !slices.Equal(c.steps, want) {
		t.Fatalf("steps %v, want %v", c.steps, want)
	}
	p := g.Status.Placement
	if p.Change != nil || !slices.Equal(p.Members, []string{"a", "b", "d"}) || p.Source != sqlv1alpha1.PlacementFromPlanner {
		t.Fatalf("placement %+v", p)
	}
	if cc := cond(g, sqlv1alpha1.ConditionCopyMove); cc == nil || cc.Reason != copyDone {
		t.Fatalf("condition %+v", cc)
	}
	if c.minCopies < 3 || c.requiredLow {
		t.Fatalf("replicas defined went down to %d, REQUIRED below 1: %v", c.minCopies, c.requiredLow)
	}
	if got := c.defined(); !slices.Equal(got, pods(c.set, "a", "b", "d")) {
		t.Fatalf("defined %v", got)
	}
	if c.hasGroup(ipC) || c.hasDB(ipC) {
		t.Fatalf("c keeps its group or copy")
	}
	if g.Status.Generation < gen0+3 {
		t.Fatalf("generation %d -> %d: Planned, AddReplica and RemoveSource each bump it", gen0, g.Status.Generation)
	}
	if c.count(ipB, kAdd) != 1 || c.count(ipB, kRemove) != 1 || c.count(ipD, kJoin) != 1 {
		t.Fatalf("statements: b %v d %v", c.fake.kinds(ipB), c.fake.kinds(ipD))
	}
	// the order across members: ADD (b) < JOIN (d) < REMOVE (b) < DROP GROUP (c) < DROP COPY (c)
	order := []string{ipB + ": " + kAdd, ipD + ": " + kJoin, ipB + ": " + kRemove, ipC + ": " + kDropGrp, ipC + ": " + kDropCopy}
	idx := 0
	for _, l := range c.fake.all() {
		if idx < len(order) && l == order[idx] {
			idx++
		}
	}
	if idx != len(order) {
		t.Fatalf("statement order: %v", c.fake.all())
	}
	if c.group("g").Status.Phase != PhaseHealthy {
		t.Fatalf("not Healthy after the move")
	}
}

// AddCopy (2 -> 3) and RemoveCopy (3 -> 2).
func TestEnvAddAndRemoveCopy(t *testing.T) {
	c := newCopyHarness(t, func(g *sqlv1alpha1.SQLDatabaseGroup) { g.Spec.Placement.Members = []string{"a", "b"} })
	g := c.group("g")
	g.Spec.Placement.Members = nil
	if err := k8sClient.Update(context.Background(), g); err != nil {
		t.Fatal(err)
	}
	c.request(sqlv1alpha1.CopyChangeAdd, "", "d")
	g = c.run(60)
	if p := g.Status.Placement; p.Change != nil || !slices.Equal(p.Members, []string{"a", "b", "d"}) {
		t.Fatalf("after AddCopy %+v (steps %v)", p, c.steps)
	}
	if slices.Contains(c.steps, sqlv1alpha1.CopyStepRemoveSource) {
		t.Fatalf("AddCopy removed something: %v", c.steps)
	}
	c.steps, c.minCopies = nil, 99
	c.request(sqlv1alpha1.CopyChangeRemove, "a", "")
	g = c.run(60)
	if p := g.Status.Placement; p.Change != nil || !slices.Equal(p.Members, []string{"b", "d"}) {
		t.Fatalf("after RemoveCopy %+v (steps %v)", p, c.steps)
	}
	if c.hasGroup(ipA) || c.hasDB(ipA) || c.requiredLow {
		t.Fatalf("a keeps its copy, or REQUIRED went below 1")
	}
	if !slices.Equal(c.defined(), pods(c.set, "b", "d")) {
		t.Fatalf("defined %v", c.defined())
	}
	// below 2 copies is refused
	c.reconcileN("g", 4)
	c.request(sqlv1alpha1.CopyChangeRemove, "d", "")
	c.reconcileN("g", 2)
	if cc := cond(c.group("g"), sqlv1alpha1.ConditionCopyMove); cc == nil || cc.Reason != "Refused" || !strings.Contains(cc.Message, "never goes below 2") {
		t.Fatalf("condition %+v", cc)
	}
}

// T32 (fake part): the operator stops right after recording each step (before its statement) and
// a new process continues from the recorded step: the move ends the same way, ADD and REMOVE are
// each sent once, nothing is removed twice, no replica is defined that the placement does not know.
func TestEnvCopyMoveCrashAtEveryStep(t *testing.T) {
	for _, step := range []string{sqlv1alpha1.CopyStepPlanned, sqlv1alpha1.CopyStepAddReplica, sqlv1alpha1.CopyStepJoin, sqlv1alpha1.CopyStepSeeding,
		sqlv1alpha1.CopyStepSettle, sqlv1alpha1.CopyStepRemoveSource, sqlv1alpha1.CopyStepDetachSource, sqlv1alpha1.CopyStepDropSourceCopy} {
		t.Run(step, func(t *testing.T) {
			c := newCopyHarness(t, nil)
			crashed := false
			c.r.crashAt = func(p string) bool {
				if p == "copy:"+step && !crashed {
					crashed = true
					return true
				}
				return false
			}
			c.request(sqlv1alpha1.CopyChangeMove, "c", "d")
			for range 60 {
				c.step()
				if crashed {
					break
				}
			}
			if !crashed {
				t.Fatalf("step %s not reached: %v", step, c.steps)
			}
			// a new process: fresh caches, the same API state
			c.cache = &SnapshotCache{Observer: c.fake, TTL: time.Nanosecond}
			c.r = &Reconciler{Client: c.r.Client, Snapshots: c.cache, Exec: c.fake, Query: c.fake, Recorder: c.rec, Now: c.r.Now, AllowCopyMoves: true, ResyncSettle: c.r.ResyncSettle}
			g := c.run(60)
			if p := g.Status.Placement; p.Change != nil || !slices.Equal(p.Members, []string{"a", "b", "d"}) {
				t.Fatalf("after the restart %+v (steps %v)", p, c.steps)
			}
			if c.count(ipB, kAdd) != 1 || c.count(ipB, kRemove) != 1 || c.minCopies < 3 || c.requiredLow {
				t.Fatalf("ADD %d REMOVE %d min replicas %d: %v", c.count(ipB, kAdd), c.count(ipB, kRemove), c.minCopies, c.fake.kinds(ipB))
			}
			if !slices.Equal(c.defined(), pods(c.set, "a", "b", "d")) || c.hasDB(ipC) {
				t.Fatalf("defined %v, c db %v", c.defined(), c.hasDB(ipC))
			}
		})
	}
}

// The way back (design 5.4): the abort annotation during seeding, a failed seed, a seed without
// progress, an unhealthy target, failing JOINs. The new copy is removed, the placement unchanged,
// the target is recorded in lastAbort, nothing is lost.
func TestEnvCopyMoveWayBack(t *testing.T) {
	cases := []struct {
		name   string
		before func(c *copyHarness) // after Seeding is reached
		setup  func(c *copyHarness)
		reason string
	}{
		{name: "abort annotation", before: func(c *copyHarness) {
			c.annotate(sqlv1alpha1.AnnotationAbortCopyMove, strconv.FormatInt(c.group("g").Status.Placement.Change.Generation, 10))
		}, reason: "requested by annotation"},
		{name: "seeding failed", before: func(c *copyHarness) {
			c.fake.mu.Lock()
			c.fake.copySeed = map[string][2]string{instanceset.PodName(c.set, "d"): {"FAILED|SEEDING_CHECK_LOG_SEGMENTS_FAILED|5120", "10|100"}}
			c.fake.mu.Unlock()
		}, reason: "failed on the primary"},
		{name: "no progress", before: func(c *copyHarness) {
			c.fake.mu.Lock()
			c.fake.copySeed = map[string][2]string{instanceset.PodName(c.set, "d"): {"SEEDING||", "10|100"}}
			c.fake.mu.Unlock()
			c.tick = time.Minute
		}, reason: "no progress"},
		{name: "target unhealthy", before: func(c *copyHarness) {
			c.tick = time.Minute
			c.set.Status.Members[3].Reachable = false
		}, reason: "unhealthy"},
		{name: "join fails", setup: func(c *copyHarness) {
			c.fake.joinErrNotJoined[instanceset.PodName(c.set, "d")] = -1
			c.tick = time.Minute
		}, reason: "JOIN on d failed"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := newCopyHarness(t, nil)
			c.holdSeeding() // d stays seeding until the test says otherwise
			if tc.setup != nil {
				tc.setup(c)
			}
			c.request(sqlv1alpha1.CopyChangeMove, "c", "d")
			if tc.before != nil {
				for range 30 {
					if c.step().Status.Placement.Change.Step == sqlv1alpha1.CopyStepSeeding {
						break
					}
				}
				tc.before(c)
			}
			g := c.run(80)
			p := g.Status.Placement
			if p.Change != nil || !slices.Equal(p.Members, []string{"a", "b", "c"}) || p.LastAbort == nil || p.LastAbort.To != "d" || !strings.Contains(p.LastAbort.Reason, tc.reason) {
				t.Fatalf("placement %+v (steps %v)", p, c.steps)
			}
			if !slices.Contains(c.steps, sqlv1alpha1.CopyStepAbortRemoveTarget) {
				t.Fatalf("steps %v", c.steps)
			}
			if cc := cond(g, sqlv1alpha1.ConditionCopyMove); cc == nil || cc.Reason != copyRolledBack {
				t.Fatalf("condition %+v", cc)
			}
			if got := c.defined(); !slices.Equal(got, pods(c.set, "a", "b", "c")) {
				t.Fatalf("defined %v", got)
			}
			if tc.name != "target unhealthy" && (c.hasGroup(ipD) || c.hasDB(ipD)) {
				t.Fatalf("d keeps the group or the copy")
			}
			if c.count(ipB, kRemove) == 0 && tc.name != "join fails" {
				t.Fatalf("no REMOVE REPLICA ON d: %v", c.fake.kinds(ipB))
			}
			if c.count(ipC, kRemove)+c.count(ipC, kDropGrp)+c.count(ipC, kDropCopy) != 0 || c.minCopies < 3 || c.requiredLow {
				t.Fatalf("the source was touched, or copies went below 3: %v", c.fake.kinds(ipC))
			}
			if _, ok := g.Annotations[sqlv1alpha1.AnnotationAbortCopyMove]; ok {
				t.Fatalf("abort annotation left")
			}
		})
	}
}

// After RemoveSource there is no way back: the abort annotation is refused and removed, the move
// completes. A source that does not answer for its clean-up is left with its copy (Done, named).
func TestEnvCopyMoveForwardOnlyAndUnreachableSource(t *testing.T) {
	c := newCopyHarness(t, nil)
	c.request(sqlv1alpha1.CopyChangeMove, "c", "d")
	for range 40 {
		if c.step().Status.Placement.Change.Step == sqlv1alpha1.CopyStepDetachSource {
			break
		}
	}
	c.fake.mu.Lock()
	c.fake.byHost[ipC].down = true
	c.fake.mu.Unlock()
	c.annotate(sqlv1alpha1.AnnotationAbortCopyMove, strconv.FormatInt(c.group("g").Status.Placement.Change.Generation, 10))
	c.tick = time.Minute
	g := c.run(40)
	p := g.Status.Placement
	if p.Change != nil || !slices.Equal(p.Members, []string{"a", "b", "d"}) || p.LastAbort != nil {
		t.Fatalf("placement %+v", p)
	}
	cc := cond(g, sqlv1alpha1.ConditionCopyMove)
	if cc == nil || cc.Reason != copyDone || !strings.Contains(cc.Message, "left there") {
		t.Fatalf("condition %+v", cc)
	}
	if !strings.Contains(c.rec.all(), "CopyMoveAbortRefused") {
		t.Fatalf("no refusal event: %s", c.rec.all())
	}
}

// T34 (first half) and T35: the source member fails during seeding: the move continues and
// completes with T. The primary is not observed: the change pauses (nothing sent) and continues
// once it is.
func TestEnvCopyMoveSourceFailsAndPrimaryPause(t *testing.T) {
	c := newCopyHarness(t, nil)
	c.holdSeeding()
	c.request(sqlv1alpha1.CopyChangeMove, "c", "d")
	for range 30 {
		if c.step().Status.Placement.Change.Step == sqlv1alpha1.CopyStepSeeding {
			break
		}
	}
	c.fake.mu.Lock()
	c.fake.byHost[ipB].down = true
	c.fake.mu.Unlock()
	before := len(c.fake.all())
	for range 5 {
		c.step()
	}
	if got := c.fake.all()[before:]; len(got) != 0 {
		t.Fatalf("statements while the primary was not observed: %v", got)
	}
	if cc := cond(c.group("g"), sqlv1alpha1.ConditionCopyMove); cc == nil || cc.Reason != "Paused" {
		t.Fatalf("condition %+v", cc)
	}
	c.fake.mu.Lock()
	c.fake.byHost[ipB].down = false
	c.fake.byHost[ipC].down = true // the source fails
	c.fake.mu.Unlock()
	c.releaseSeeding()
	c.tick = time.Minute
	g := c.run(60)
	if p := g.Status.Placement; p.Change != nil || !slices.Equal(p.Members, []string{"a", "b", "d"}) {
		t.Fatalf("placement %+v (steps %v)", p, c.steps)
	}
}

// Requests that the Planned preconditions refuse, and a planned move refused while a change runs.
func TestEnvCopyRequestRefusals(t *testing.T) {
	c := newCopyHarness(t, nil)
	refused := func(what, want string) {
		t.Helper()
		c.reconcileN("g", 2)
		g := c.group("g")
		if g.Status.Placement.Change != nil {
			t.Fatalf("%s: accepted", what)
		}
		if cc := cond(g, sqlv1alpha1.ConditionCopyMove); cc == nil || cc.Reason != "Refused" || !strings.Contains(cc.Message, want) {
			t.Fatalf("%s: condition %+v", what, cc)
		}
		if _, ok := g.Annotations[sqlv1alpha1.AnnotationPlacementRequest]; ok {
			t.Fatalf("%s: request annotation left", what)
		}
	}
	c.request(sqlv1alpha1.CopyChangeMove, "b", "d")
	refused("from the primary", "is the primary")
	c.request(sqlv1alpha1.CopyChangeAdd, "", "d")
	refused("a fourth copy", "already has 3 copies")
	c.fake.mu.Lock()
	c.fake.byHost[ipD].dbs[db] = DatabaseInfo{Name: db, State: stateONLINE}
	c.fake.mu.Unlock()
	c.request(sqlv1alpha1.CopyChangeMove, "c", "d")
	refused("a same-named database on the target", "already exists on d")
	c.fake.mu.Lock()
	delete(c.fake.byHost[ipD].dbs, db)
	c.fake.mu.Unlock()
	c.r.AllowCopyMoves = false
	c.request(sqlv1alpha1.CopyChangeMove, "c", "d")
	refused("flag off", "--allow-copy-moves")
	c.r.AllowCopyMoves = true
	c.annotate(sqlv1alpha1.AnnotationPlacementRequest, "MoveCopy:c:d")
	refused("malformed", "is not")

	// a planned move waits while a change is open
	c.set.Spec.Failover.PlannedMoves = true
	c.r.AllowPlannedMoves = true
	c.holdSeeding()
	c.request(sqlv1alpha1.CopyChangeMove, "c", "d")
	for range 10 {
		c.step()
	}
	c.annotate(AnnotationMovePrimaryTo, "a")
	c.reconcileN("g", 2)
	if mc := cond(c.group("g"), CondMove); mc == nil || mc.Reason != reasonRefused || !strings.Contains(mc.Message, "copy change") {
		t.Fatalf("planned move during a change: %+v", mc)
	}
	// flag off pauses an open change: nothing is sent
	c.r.AllowCopyMoves = false
	before := len(c.fake.all())
	c.reconcileN("g", 3)
	for _, l := range c.fake.all()[before:] {
		if strings.Contains(l, kAdd) || strings.Contains(l, kRemove) || strings.Contains(l, kDropCopy) {
			t.Fatalf("membership statement while paused: %s", l)
		}
	}
	if cc := cond(c.group("g"), sqlv1alpha1.ConditionCopyMove); cc == nil || cc.Reason != "Paused" {
		t.Fatalf("condition %+v", cc)
	}
}

// failover makes the replica on toIP the primary behind the operator's back (a person's failover).
func (c *copyHarness) failover(toIP string) {
	c.fake.mu.Lock()
	defer c.fake.mu.Unlock()
	old := c.fake.primaryOf(c.ag)
	nw := c.fake.byHost[toIP]
	oa, na := old.ags[c.ag], nw.ags[c.ag]
	na.role, oa.role = rolePRIMARY, roleSECONDARY
	na.servers, na.required = slices.Clone(oa.servers), oa.required
	na.seq = oa.seq + 1<<32
	oa.seq = na.seq
	d := nw.dbs[db]
	d.State, d.Updateability, d.InGroup = stateONLINE, updRW, true
	nw.dbs[db] = d
	o := old.dbs[db]
	o.State = stateRESTORING
	old.dbs[db] = o
}

// newAddCopyHarness: the group on a and b (primary b), managed; AddCopy to d requested and run
// until the new copy is in step Settle (SYNCHRONIZED).
func newAddCopyHarness(t *testing.T) *copyHarness {
	c := newCopyHarness(t, func(g *sqlv1alpha1.SQLDatabaseGroup) { g.Spec.Placement.Members = []string{"a", "b"} })
	c.request(sqlv1alpha1.CopyChangeAdd, "", "d")
	for range 30 {
		if g := c.step(); g.Status.Placement.Change != nil && g.Status.Placement.Change.Step == sqlv1alpha1.CopyStepSettle {
			return c
		}
	}
	t.Fatalf("Settle not reached: %v", c.steps)
	return nil
}

func (c *copyHarness) abortNow() {
	c.t.Helper()
	c.annotate(sqlv1alpha1.AnnotationAbortCopyMove, strconv.FormatInt(c.group("g").Status.Placement.Change.Generation, 10))
}

// Review of #53, blocker: on the way back a SYNCHRONIZED target that is the only SYNCHRONIZED
// secondary is not removed (REMOVE would stop every commit); the way back holds until the quorum
// holds without it, then removes it.
func TestEnvWayBackHoldsWhileTheTargetKeepsTheQuorum(t *testing.T) {
	c := newAddCopyHarness(t)
	c.fake.mu.Lock()
	c.fake.disconnect[instanceset.PodName(c.set, "a")] = true // d is now the only SYNCHRONIZED secondary
	c.fake.mu.Unlock()
	c.abortNow()
	before := c.count(ipB, kRemove)
	for range 8 {
		c.step()
	}
	g := c.group("g")
	if g.Status.Placement.Change == nil || g.Status.Placement.Change.Step != sqlv1alpha1.CopyStepAbortRemoveTarget {
		t.Fatalf("steps %v", c.steps)
	}
	if c.count(ipB, kRemove) != before {
		t.Fatalf("REMOVE REPLICA sent while the target kept the commit quorum: %v", c.fake.kinds(ipB))
	}
	if cc := cond(g, sqlv1alpha1.ConditionCopyMove); cc == nil || !strings.Contains(cc.Message, "way back holds") {
		t.Fatalf("condition %+v", cc)
	}
	c.fake.mu.Lock()
	delete(c.fake.disconnect, instanceset.PodName(c.set, "a"))
	c.fake.mu.Unlock()
	g = c.run(30)
	if p := g.Status.Placement; p.Change != nil || !slices.Equal(p.Members, []string{"a", "b"}) || p.LastAbort == nil || p.LastAbort.To != "d" {
		t.Fatalf("placement %+v (steps %v)", p, c.steps)
	}
	if c.count(ipB, kRemove) != before+1 || c.requiredLow {
		t.Fatalf("REMOVE count %d, REQUIRED low %v", c.count(ipB, kRemove), c.requiredLow)
	}
}

// Review of #53, blocker: the ladder working on another replica does not take the way back once
// the new copy is SYNCHRONIZED (it may be what keeps the quorum): the change finishes forward.
func TestEnvLadderDoesNotAbortASynchronizedTarget(t *testing.T) {
	c := newAddCopyHarness(t)
	g := c.group("g")
	g.Status.Resync = []sqlv1alpha1.ReplicaRemedy{{Member: "a", Rung: RungSetRole}}
	if err := k8sClient.Status().Update(context.Background(), g); err != nil {
		t.Fatal(err)
	}
	g = c.run(30)
	if p := g.Status.Placement; p.Change != nil || !slices.Equal(p.Members, []string{"a", "b", "d"}) || p.LastAbort != nil {
		t.Fatalf("placement %+v (steps %v)", p, c.steps)
	}
	if slices.Contains(c.steps, sqlv1alpha1.CopyStepAbortRemoveTarget) {
		t.Fatalf("took the way back: %v", c.steps)
	}
}

// Review of #53, blocker: a person makes the target the primary during the change: REMOVE is never
// sent to it, an abort request is refused, and the AddCopy ends forward.
func TestEnvTargetBecomesPrimaryDuringTheChange(t *testing.T) {
	c := newAddCopyHarness(t)
	c.failover(ipD)
	c.abortNow()
	removes := c.count(ipB, kRemove) + c.count(ipD, kRemove)
	g := c.run(30)
	if p := g.Status.Placement; p.Change != nil || !slices.Equal(p.Members, []string{"a", "b", "d"}) || p.LastAbort != nil {
		t.Fatalf("placement %+v (steps %v)", p, c.steps)
	}
	if g.Status.Primary != "d" {
		t.Fatalf("primary %s", g.Status.Primary)
	}
	if n := c.count(ipB, kRemove) + c.count(ipD, kRemove); n != removes {
		t.Fatalf("REMOVE REPLICA sent after the target became primary: b %v d %v", c.fake.kinds(ipB), c.fake.kinds(ipD))
	}
	if !strings.Contains(c.rec.all(), "CopyMoveAbortRefused") {
		t.Fatalf("abort not refused: %s", c.rec.all())
	}
}

// Review of #53, minor: a RemoveCopy whose source became the primary gives up after an hour, like
// MoveCopy; nothing is sent.
func TestEnvRemoveCopyGivesUpWhenTheSourceStaysPrimary(t *testing.T) {
	c := newCopyHarness(t, nil)
	c.request(sqlv1alpha1.CopyChangeRemove, "a", "")
	c.step() // Planned recorded
	c.failover(ipA)
	c.tick = 10 * time.Minute
	before := len(c.fake.all())
	g := c.run(20)
	p := g.Status.Placement
	if p.Change != nil || !slices.Equal(p.Members, []string{"a", "b", "c"}) || p.LastAbort == nil || !strings.Contains(p.LastAbort.Reason, "primary for more than") {
		t.Fatalf("placement %+v (steps %v)", p, c.steps)
	}
	for _, l := range c.fake.all()[before:] {
		if strings.HasSuffix(l, kRemove) || strings.HasSuffix(l, kDropCopy) || strings.HasSuffix(l, kDropGrp) {
			t.Fatalf("membership statement: %s", l)
		}
	}
}

// Review of #53, major 3: a MoveCopy removes its source only while every other replica is
// SYNCHRONIZED. With a third replica down at Settle the new copy alone would meet REQUIRED; the
// source stays until the third replica is back.
func TestEnvMoveCopyWaitsForEveryOtherReplica(t *testing.T) {
	c := newCopyHarness(t, nil)
	c.holdSeeding()
	c.request(sqlv1alpha1.CopyChangeMove, "c", "d")
	for range 30 {
		if c.step().Status.Placement.Change.Step == sqlv1alpha1.CopyStepSeeding {
			break
		}
	}
	c.fake.mu.Lock()
	c.fake.byHost[ipA].down = true // the third replica
	c.fake.mu.Unlock()
	c.releaseSeeding()
	removes := c.count(ipB, kRemove)
	for range 20 {
		c.step()
	}
	g := c.group("g")
	if p := g.Status.Placement; p.Change == nil || p.Change.Step != sqlv1alpha1.CopyStepSettle || c.count(ipB, kRemove) != removes {
		t.Fatalf("the source was removed with a third replica down: steps %v, b %v", c.steps, c.fake.kinds(ipB))
	}
	if cc := cond(g, sqlv1alpha1.ConditionCopyMove); cc == nil || !strings.Contains(cc.Message, "a not SYNCHRONIZED") {
		t.Fatalf("condition %+v", cc)
	}
	c.fake.mu.Lock()
	c.fake.byHost[ipA].down = false
	c.fake.mu.Unlock()
	g = c.run(30)
	if p := g.Status.Placement; p.Change != nil || !slices.Equal(p.Members, []string{"a", "b", "d"}) {
		t.Fatalf("placement %+v (steps %v)", p, c.steps)
	}
}

// Review of #53, major 1: a target whose data volume cannot hold the database with margin, would
// pass spec.rebalance.maxDataVolumePercent, or cannot be read, is refused; the refusal is recorded
// (lastAbort, "refused: ...") so the planner backs off from it.
func TestEnvTargetCapacityRefusals(t *testing.T) {
	c := newCopyHarness(t, nil)
	pod := instanceset.PodName(c.set, "d")
	for _, tc := range []struct {
		vol  [2]int64
		want string
	}{
		{[2]int64{100 << 30, 1 << 20}, "MB free"},
		{[2]int64{100 << 30, 20 << 30}, "would be 80% full"},
	} {
		c.fake.mu.Lock()
		c.fake.volume = map[string][2]int64{pod: tc.vol}
		c.fake.mu.Unlock()
		c.request(sqlv1alpha1.CopyChangeMove, "c", "d")
		c.reconcileN("g", 2)
		g := c.group("g")
		p := g.Status.Placement
		if p.Change != nil || p.LastRefusal == nil || p.LastRefusal.To != "d" || !strings.Contains(p.LastRefusal.Reason, tc.want) || p.LastAbort != nil {
			t.Fatalf("%v: placement %+v", tc.vol, p)
		}
	}
	// unreadable volume (no usable row)
	c.fake.mu.Lock()
	c.fake.volume = map[string][2]int64{pod: {0, 0}}
	c.fake.mu.Unlock()
	c.request(sqlv1alpha1.CopyChangeMove, "c", "d")
	c.reconcileN("g", 2)
	if p := c.group("g").Status.Placement; p.Change != nil || !strings.Contains(p.LastRefusal.Reason, "cannot be read") {
		t.Fatalf("unknown free space accepted: %+v", p)
	}
	c.fake.mu.Lock()
	c.fake.volume = nil
	c.fake.mu.Unlock()
	c.request(sqlv1alpha1.CopyChangeMove, "c", "d")
	c.reconcileN("g", 1)
	if p := c.group("g").Status.Placement; p.Change == nil {
		t.Fatalf("a target with room refused: %+v", p)
	}
}

// Review of #53, minor 4: with the flag off a change that reached Join sends nothing at all (no
// JOIN, no seeding) and resumes once the flag is back.
func TestEnvPausedChangeSendsNoSQL(t *testing.T) {
	c := newCopyHarness(t, nil)
	c.request(sqlv1alpha1.CopyChangeMove, "c", "d")
	for range 10 {
		if c.step().Status.Placement.Change.Step == sqlv1alpha1.CopyStepJoin {
			break
		}
	}
	c.r.AllowCopyMoves = false
	before := len(c.fake.all())
	c.reconcileN("g", 4)
	if got := c.fake.all()[before:]; len(got) != 0 {
		t.Fatalf("statements while paused: %v", got)
	}
	if c.count(ipD, kJoin) != 0 {
		t.Fatalf("JOIN sent while paused")
	}
	c.r.AllowCopyMoves = true
	if p := c.run(60).Status.Placement; p.Change != nil || !slices.Equal(p.Members, []string{"a", "b", "d"}) {
		t.Fatalf("placement %+v", p)
	}
}

// Review of #53, minor 5: the change is recorded before the request annotation is removed; a stop
// in between leaves both, the planner counts the group open, and the next pass removes the
// annotation and runs the one change.
func TestEnvRequestRecordedBeforeAnnotationRemoved(t *testing.T) {
	c := newCopyHarness(t, nil)
	crashed := false
	c.r.crashAt = func(p string) bool {
		if p == "copy:"+sqlv1alpha1.CopyStepPlanned && !crashed {
			crashed = true
			return true
		}
		return false
	}
	c.request(sqlv1alpha1.CopyChangeMove, "c", "d")
	c.reconcile("g")
	g := c.group("g")
	if !crashed || g.Status.Placement.Change == nil || g.Annotations[sqlv1alpha1.AnnotationPlacementRequest] == "" {
		t.Fatalf("after the stop: change %+v annotation %q", g.Status.Placement.Change, g.Annotations[sqlv1alpha1.AnnotationPlacementRequest])
	}
	if _, open := groupOpen(g); !open {
		t.Fatalf("the planner would not count the group open")
	}
	c.reconcile("g")
	if _, ok := c.group("g").Annotations[sqlv1alpha1.AnnotationPlacementRequest]; ok {
		t.Fatalf("annotation left beside the open change")
	}
	if p := c.run(60).Status.Placement; p.Change != nil || !slices.Equal(p.Members, []string{"a", "b", "d"}) || c.count(ipB, kAdd) != 1 {
		t.Fatalf("placement %+v, ADD %d", p, c.count(ipB, kAdd))
	}
}

// Re-review of #53, minor 3: a refusal that is not about the target names no target (the whole
// group backs off), and a refusal never overwrites a real abort whose 6 h back-off still runs.
func TestEnvRefusalScopeAndUnexpiredAbort(t *testing.T) {
	c := newCopyHarness(t, nil)
	ctx := context.Background()
	g := c.group("g")
	dur := int32(120)
	holder := "backup-job"
	now := metav1.NewMicroTime(c.now)
	lease := &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Name: BackupLeaseName(g), Namespace: c.ns},
		Spec: coordinationv1.LeaseSpec{HolderIdentity: &holder, LeaseDurationSeconds: &dur, AcquireTime: &now, RenewTime: &now}}
	if err := k8sClient.Create(ctx, lease); err != nil {
		t.Fatal(err)
	}
	c.request(sqlv1alpha1.CopyChangeMove, "c", "d")
	c.reconcileN("g", 2)
	if a := c.group("g").Status.Placement.LastRefusal; a == nil || a.To != "" || !strings.Contains(a.Reason, "backup") {
		t.Fatalf("a group-wide refusal must name no target: %+v", a)
	}
	if err := k8sClient.Delete(ctx, lease); err != nil {
		t.Fatal(err)
	}
	// a real abort 1 h ago is kept when a later request is refused
	g = c.group("g")
	g.Status.Placement.LastAbort = &sqlv1alpha1.CopyChangeAbort{To: "d", At: metav1.NewTime(c.now.Add(-time.Hour)), Reason: "seeding failed"}
	if err := k8sClient.Status().Update(ctx, g); err != nil {
		t.Fatal(err)
	}
	c.request(sqlv1alpha1.CopyChangeMove, "b", "d") // refused: b is the primary
	c.reconcileN("g", 2)
	p := c.group("g").Status.Placement
	if a := p.LastAbort; a == nil || a.Reason != "seeding failed" {
		t.Fatalf("an unexpired abort was overwritten: %+v", a)
	}
	// follow-up of #53: the refusal is recorded all the same, in its own slot, so the planner
	// backs off from it while the abort's 6 h back-off runs
	if rf := p.LastRefusal; rf == nil || rf.To != "" || !strings.Contains(rf.Reason, "is the primary") {
		t.Fatalf("the refusal beside an unexpired abort was not recorded: %+v", rf)
	}
}

// Re-review of #53, minor 4: the free-space check counts the copies other open changes are still
// seeding onto the same target, and refuses when one of their sizes is unknown.
func TestEnvCapacityCountsCopiesSeedingOntoTheTarget(t *testing.T) {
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
	// g2's database is not on its primary: its size is unknown
	c.request(sqlv1alpha1.CopyChangeMove, "c", "d")
	c.reconcileN("g", 2)
	if a := c.group("g").Status.Placement.LastRefusal; a == nil || !strings.Contains(a.Reason, "size cannot be read") {
		t.Fatalf("unknown size of a copy seeding onto d: %+v", a)
	}
	// g2 is large: with it, d has too little room (default volume 1 TiB, half free)
	c.fake.mu.Lock()
	c.fake.byHost[ipB].dbs[dbG2] = DatabaseInfo{Name: dbG2, State: stateONLINE, RecoveryModel: "FULL", Updateability: updRW, SizeMB: 600_000}
	c.fake.mu.Unlock()
	c.request(sqlv1alpha1.CopyChangeMove, "c", "d")
	c.reconcileN("g", 2)
	if a := c.group("g").Status.Placement.LastRefusal; a == nil || !strings.Contains(a.Reason, "still seeding onto it: g2 600000 MB") {
		t.Fatalf("the copy seeding onto d was not counted: %+v", a)
	}
}

// Follow-up of #53, item 2: a refusal because this group's own database size cannot be read is
// about the group, not the target: it names no target, so the planner does not try the next one.
func TestEnvOwnSizeUnknownIsGroupWide(t *testing.T) {
	c := newCopyHarness(t, nil)
	c.request(sqlv1alpha1.CopyChangeMove, "c", "d")
	c.fake.mu.Lock()
	kept := c.fake.byHost[ipB].dbs[db]
	delete(c.fake.byHost[ipB].dbs, db) // the primary's snapshot lacks the database in this pass
	c.fake.mu.Unlock()
	c.reconcile("g")
	c.fake.mu.Lock()
	c.fake.byHost[ipB].dbs[db] = kept
	c.fake.mu.Unlock()
	p := c.group("g").Status.Placement
	if p.Change != nil || p.LastRefusal == nil || p.LastRefusal.To != "" || !strings.Contains(p.LastRefusal.Reason, "size of "+db+" cannot be read") {
		t.Fatalf("own size unknown: %+v", p.LastRefusal)
	}
}

// dev 2026-11-25 (main e699336): a copy move of a group created by a SQLDatabaseMove (seeding mode
// Manual) added its target with SEEDING_MODE = MANUAL and waited for a restored copy nobody makes.
// A copy change always seeds its target automatically (design 18, 5.3): ADD REPLICA ... AUTOMATIC,
// JOIN with GRANT CREATE ANY DATABASE and a seeding slot, no SET HADR AVAILABILITY GROUP; once the
// target settled SYNCHRONIZED its replica is set back to the group's MANUAL before the source goes.
func TestEnvCopyMoveManualGroupSeedsAutomatically(t *testing.T) {
	c := newCopyHarness(t, func(g *sqlv1alpha1.SQLDatabaseGroup) {
		g.Spec.Seeding.Mode = sqlv1alpha1.SeedingManual
		g.Spec.Placement.Members = []string{"a", "b", "c"}
	})
	g := c.group("g")
	g.Spec.Placement.Members = nil
	if err := k8sClient.Update(context.Background(), g); err != nil {
		t.Fatal(err)
	}
	c.reconcileN("g", 2)
	n := len(c.fake.all())
	c.fake.mu.Lock()
	sent0 := len(c.fake.sent)
	c.fake.mu.Unlock()
	c.request(sqlv1alpha1.CopyChangeMove, "c", "d")
	g = c.run(60)
	if p := g.Status.Placement; p.Change != nil || !slices.Equal(p.Members, []string{"a", "b", "d"}) {
		t.Fatalf("the move did not end on a, b, d: steps %v, placement %+v, CopyMove %+v", c.steps, p, cond(g, sqlv1alpha1.ConditionCopyMove))
	}
	if cc := cond(g, sqlv1alpha1.ConditionCopyMove); cc == nil || cc.Reason != copyDone {
		t.Fatalf("condition %+v", cc)
	}
	var kinds []string
	for _, l := range c.fake.all()[n:] {
		if k, ok := strings.CutPrefix(l, ipD+": "); ok {
			kinds = append(kinds, k)
		}
	}
	if slices.Contains(kinds, kJoinDB) || !slices.Contains(kinds, kJoin) {
		t.Fatalf("d must be joined for automatic seeding (JOIN, no SET HADR AVAILABILITY GROUP): %v", kinds)
	}
	c.fake.mu.Lock()
	sent := slices.Clone(c.fake.sent[sent0:])
	c.fake.mu.Unlock()
	pod := instanceset.PodName(c.set, "d")
	add, join, back := -1, -1, -1
	for i, b := range sent {
		switch {
		case strings.Contains(b, "ADD REPLICA ON N'"+pod+"'"):
			if !strings.Contains(b, "SEEDING_MODE = AUTOMATIC") {
				t.Fatalf("ADD REPLICA of the target without automatic seeding: %s", b)
			}
			add = i
		case strings.Contains(b, " JOIN WITH") && join < 0:
			if !strings.Contains(b, "GRANT CREATE ANY DATABASE") {
				t.Fatalf("JOIN of the target without GRANT CREATE ANY DATABASE: %s", b)
			}
			join = i
		case strings.Contains(b, "MODIFY REPLICA ON N'"+pod+"' WITH (SEEDING_MODE = MANUAL)"):
			back = i
		}
	}
	if add < 0 || join < add || back < join {
		t.Fatalf("ADD REPLICA AUTOMATIC (%d) < JOIN (%d) < SEEDING_MODE = MANUAL (%d) expected", add, join, back)
	}
	c.fake.mu.Lock()
	manual := c.fake.manualSeed[pod]
	c.fake.mu.Unlock()
	if !manual {
		t.Fatal("the target's replica is not back on the group's MANUAL seeding mode")
	}
	if g.Status.Phase != PhaseHealthy {
		t.Fatalf("not Healthy after the move: %s", g.Status.Phase)
	}
}

// An Automatic group's copy change sends no seeding-mode change.
func TestEnvCopyMoveAutomaticGroupKeepsItsMode(t *testing.T) {
	c := newCopyHarness(t, nil)
	c.request(sqlv1alpha1.CopyChangeMove, "c", "d")
	c.run(60)
	c.fake.mu.Lock()
	defer c.fake.mu.Unlock()
	for _, b := range c.fake.sent {
		if strings.Contains(b, "SEEDING_MODE = MANUAL") {
			t.Fatalf("a MANUAL seeding mode was sent for an Automatic group: %s", b)
		}
	}
}
