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

package placement

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"reflect"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
)

var t0 = time.Date(2026, 11, 24, 2, 0, 0, 0, time.UTC)

func members(names ...string) []Member {
	out := make([]Member, 0, len(names))
	for _, n := range names {
		out = append(out, Member{Name: n, Active: true, Healthy: true, Placeable: true, DataVolumePercent: -1})
	}
	return out
}

func open(in Input) Input {
	in.InWindow, in.CopyMovesLeft, in.PrimaryMovesLeft, in.PrimaryMoves = true, -1, -1, true
	return in
}

// apply executes an action on the recorded layout as a completed change would.
func apply(in *Input, a *Action) {
	for i := range in.Groups {
		g := &in.Groups[i]
		if g.Name != a.Group {
			continue
		}
		switch a.Kind {
		case KindAddCopy:
			g.Members = append(g.Members, a.To)
		case KindMoveCopy:
			g.Members = append(slices.DeleteFunc(slices.Clone(g.Members), func(m string) bool { return m == a.From }), a.To)
		case KindRemoveCopy:
			g.Members = slices.DeleteFunc(slices.Clone(g.Members), func(m string) bool { return m == a.From })
		case KindMovePrimary:
			g.Primary = a.To
		}
		sort.Strings(g.Members)
	}
}

// restart is an operator restart between passes: the planner's input is rebuilt from what was
// recorded (here: serialized and read back).
func restart(t *testing.T, in Input) Input {
	t.Helper()
	raw, err := json.Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	var out Input
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatal(err)
	}
	return out
}

func counts(in Input) (copies, primaries map[string]int) {
	copies, primaries = map[string]int{}, map[string]int{}
	for _, g := range in.Groups {
		for _, m := range g.Members {
			copies[m]++
		}
		primaries[g.Primary]++
	}
	return copies, primaries
}

// minMoves is the fewest single moves that bring counts over the layout members to within one
// of each other: max(excess over ceil, deficit under floor).
func minMoves(c map[string]int, layout []string) int {
	total := 0
	for _, m := range layout {
		total += c[m]
	}
	n := len(layout)
	lo, hi := total/n, total/n
	if total%n != 0 {
		hi++
	}
	e, d := 0, 0
	for _, m := range layout {
		e += max(0, c[m]-hi)
		d += max(0, lo-c[m])
	}
	return max(e, d)
}

func sumSquares(c map[string]int, layout []string) int {
	s := 0
	for _, m := range layout {
		s += c[m] * c[m]
	}
	return s
}

// T36: 85 groups over 2 -> 3 -> 4 -> 5 members, random fixed groups and sizes, an operator restart
// between every two passes. The planner is deterministic (same input, same answer; also after the
// restart), converges to even, uses exactly the minimum number of copy moves and of primary moves
// for its rule (with groups fixed by a person: never more copy moves than that minimum, and only
// spread-lowering primary moves), never moves a copy or a primary back, and is idempotent: once even it asks for
// nothing.
func TestT36PlannerConvergesMinimallyWithoutOscillation(t *testing.T) {
	for seed := int64(1); seed <= 12; seed++ {
		withFixed := seed%2 == 0
		t.Run(fmt.Sprintf("seed-%d-fixed-%v", seed, withFixed), func(t *testing.T) {
			rnd := rand.New(rand.NewSource(seed))
			names := []string{"a", "b", "c", "d", "e"}
			in := open(Input{Now: t0, Members: members("a", "b")})
			for i := range 85 {
				g := Group{Name: fmt.Sprintf("oms-%02d", i), Members: []string{"a", "b"}, Primary: names[rnd.Intn(2)],
					SizeMB: int64(rnd.Intn(20000)), Eligible: true}
				if withFixed && rnd.Intn(8) == 0 {
					g.Spec = []string{"a", "b"} // fixed by a person
				}
				in.Groups = append(in.Groups, g)
			}
			for n := 2; n <= 5; n++ {
				in.Members = members(names[:n]...)
				ph := &t36Phase{t: t, layout: names[:n], withFixed: withFixed, moved: map[string]bool{}, copyMin: -1, primMin: -1}
				in = ph.run(in)
				t.Logf("%d members: copy moves %d (min %d), primary moves %d (min %d)", n, ph.copyMoves, ph.copyMin, ph.primMoves, ph.primMin)
			}
		})
	}
}

// t36Phase runs the planner to the end for one member count.
type t36Phase struct {
	t                    *testing.T
	layout               []string
	withFixed            bool
	moved                map[string]bool
	copyMoves, primMoves int
	copyMin, primMin     int
}

func (ph *t36Phase) run(in Input) Input {
	t, n := ph.t, len(ph.layout)
	for pass := 0; ; pass++ {
		if pass > 2000 {
			t.Fatalf("%d members: no convergence after %d passes", n, pass)
		}
		in = restart(t, in)
		r1, r2 := Plan(in), Plan(restart(t, in))
		if !reflect.DeepEqual(r1, r2) {
			t.Fatalf("%d members pass %d: not deterministic across a restart: %+v vs %+v", n, pass, r1.Action, r2.Action)
		}
		if r1.Action == nil {
			ph.stopped(in, r1)
			return in
		}
		ph.step(&in, r1.Action)
	}
}

// stopped: nothing more to do; primaries even, copies even unless fixed groups prevent it; the
// number of moves is the minimum for the rule; every group has its copy count.
func (ph *t36Phase) stopped(in Input, r Result) {
	t, n := ph.t, len(ph.layout)
	_, p := counts(in)
	lo, hi := 1<<30, 0
	for _, m := range ph.layout {
		lo, hi = min(lo, p[m]), max(hi, p[m])
	}
	if hi-lo > 1 && (!ph.withFixed || r.Reason != ReasonNoCandidate) {
		// with fixed groups a member may hold no copy of the groups whose primary could move to it
		t.Fatalf("%d members: primaries stopped uneven (%s): %s", n, r.Reason, r.Uneven)
	}
	if !r.Even && (!ph.withFixed || r.Reason != ReasonNoCandidate) {
		t.Fatalf("%d members: stopped uneven (%s): %s", n, r.Reason, r.Uneven) // only fixed groups may keep copies uneven
	}
	if again := Plan(in); again.Action != nil {
		t.Fatalf("not idempotent: %v", again.Action)
	}
	if ph.copyMin >= 0 && (ph.copyMoves > ph.copyMin || (!ph.withFixed && ph.copyMoves != ph.copyMin)) {
		t.Fatalf("%d members: %d copy moves, minimum %d", n, ph.copyMoves, ph.copyMin)
	}
	// With fixed groups a primary move may have to take a pair other than (most, fewest): each
	// still strictly lowers the spread (step), so the count stays bounded, not minimal.
	if ph.primMin >= 0 && ((!ph.withFixed && ph.primMoves != ph.primMin) || ph.primMoves > 2*ph.primMin) {
		t.Fatalf("%d members: %d primary moves, minimum %d", n, ph.primMoves, ph.primMin)
	}
	for _, g := range in.Groups {
		want := min(3, n)
		if g.Fixed() {
			want = len(g.Spec)
		}
		if len(g.Members) != want {
			t.Fatalf("%d members: group %s has %d copies, want %d", n, g.Name, len(g.Members), want)
		}
	}
}

// step checks one action and applies it.
func (ph *t36Phase) step(in *Input, a *Action) {
	t := ph.t
	c, p := counts(*in)
	switch a.Rule {
	case RuleProtection:
		if a.Kind != KindAddCopy {
			t.Fatalf("protection action %v", a)
		}
	case RuleCopies:
		if ph.copyMin < 0 {
			ph.copyMin = minMoves(c, ph.layout)
		}
		ph.copyMoves++
	case RulePrimaries:
		if ph.primMin < 0 {
			ph.primMin = minMoves(p, ph.layout)
		}
		ph.primMoves++
	default:
		t.Fatalf("unexpected rule %d: %v", a.Rule, a)
	}
	if a.Kind == KindMoveCopy || a.Kind == KindMovePrimary {
		if ph.moved[a.Kind+a.Group+"/"+a.To+"/"+a.From] {
			t.Fatalf("oscillation: %v reverses an earlier move", a)
		}
		ph.moved[a.Kind+a.Group+"/"+a.From+"/"+a.To] = true
	}
	for _, g := range in.Groups {
		if g.Name == a.Group && g.Fixed() && a.Kind != KindMovePrimary {
			t.Fatalf("a fixed group's copy was moved: %v", a)
		}
	}
	apply(in, a)
	c2, p2 := counts(*in)
	// every rebalancing move strictly lowers the spread (no oscillation possible)
	if a.Rule == RuleCopies && sumSquares(c2, ph.layout) >= sumSquares(c, ph.layout) {
		t.Fatalf("copy spread did not shrink with %v", a)
	}
	if a.Rule == RulePrimaries && sumSquares(p2, ph.layout) >= sumSquares(p, ph.layout) {
		t.Fatalf("primary spread did not shrink with %v", a)
	}
}

// Drain: primaries leave first, then copies; the drained member ends with nothing.
func TestPlannerDrain(t *testing.T) {
	in := open(Input{Now: t0, Members: members("a", "b", "c", "d")})
	for i := range 12 {
		in.Groups = append(in.Groups, Group{Name: fmt.Sprintf("g%02d", i), Members: []string{"a", "b", "d"}, Primary: []string{"a", "b", "d"}[i%3], Eligible: true})
	}
	in.Members[3].Draining = true
	sawCopy := false
	for range 100 {
		r := Plan(in)
		if r.Action == nil {
			break
		}
		if r.Action.Rule != RuleDrain && r.Action.Rule != RuleCopies && r.Action.Rule != RulePrimaries {
			t.Fatalf("unexpected %v", r.Action)
		}
		if r.Action.Rule == RuleDrain && r.Action.Kind == KindMovePrimary && sawCopy {
			t.Fatalf("a primary moved after copies started: %v", r.Action)
		}
		if r.Action.Rule == RuleDrain && r.Action.Kind == KindMoveCopy {
			sawCopy = true
		}
		if r.Action.To == "d" {
			t.Fatalf("a draining member received something: %v", r.Action)
		}
		apply(&in, r.Action)
	}
	c, p := counts(in)
	if c["d"] != 0 || p["d"] != 0 {
		t.Fatalf("d still holds %d copies, %d primaries", c["d"], p["d"])
	}
	// three other members: every group keeps 3 copies (moved, not removed)
	for _, g := range in.Groups {
		if len(g.Members) != 3 {
			t.Fatalf("%s has %v", g.Name, g.Members)
		}
	}
}

// Drain with only two other members: copies are removed (3 -> 2), never below 2.
func TestPlannerDrainRemovesWhenNoRoom(t *testing.T) {
	in := open(Input{Now: t0, Members: members("a", "b", "c")})
	in.Groups = []Group{{Name: "g", Members: []string{"a", "b", "c"}, Primary: "a", Eligible: true}}
	in.Members[2].Draining = true
	r := Plan(in)
	if r.Action == nil || r.Action.Kind != KindRemoveCopy || r.Action.From != "c" {
		t.Fatalf("got %v", r.Action)
	}
	apply(&in, r.Action)
	if r := Plan(in); r.Action != nil {
		t.Fatalf("after the removal: %v", r.Action)
	}
}

// A person edits a fixed group's list: the change is executed without a window.
func TestPlannerFixedGroupEdit(t *testing.T) {
	in := Input{Now: t0, Members: members("a", "b", "c", "d"), CopyMovesLeft: -1, PrimaryMovesLeft: -1, PrimaryMoves: true}
	in.Groups = []Group{{Name: "g", Members: []string{"a", "b", "c"}, Spec: []string{"a", "b", "d"}, Primary: "a", Eligible: true}}
	r := Plan(in)
	if r.Action == nil || r.Action.Kind != KindMoveCopy || r.Action.From != "c" || r.Action.To != "d" || r.Action.Rule != RuleFixed {
		t.Fatalf("got %v", r.Action)
	}
	// the primary is no longer in the list: it moves first
	in.Groups[0].Spec = []string{"b", "c", "d"}
	if r := Plan(in); r.Action == nil || r.Action.Kind != KindMovePrimary || r.Action.From != "a" {
		t.Fatalf("got %v", r.Action)
	}
}

// A rolled-back target is not chosen again for that group within 6 hours.
func TestPlannerAvoidsLastAbortTarget(t *testing.T) {
	in := open(Input{Now: t0, Members: members("a", "b", "c")})
	in.Groups = []Group{{Name: "g", Members: []string{"a", "b"}, Primary: "a", Eligible: true, LastAbortTo: "c", LastAbortAt: t0.Add(-time.Hour)}}
	if r := Plan(in); r.Action != nil {
		t.Fatalf("retried the aborted target: %v", r.Action)
	}
	in.Now = t0.Add(6 * time.Hour)
	if r := Plan(in); r.Action == nil || r.Action.To != "c" {
		t.Fatalf("after 6 h: %v", r.Action)
	}
}

// T37 (planner part): copy and primary moves need a window (or rebalance-now) and stay below the
// per-window caps; protection does not need a window; primary moves need the planned-move switches;
// caps on copies per member and data volume keep a member from receiving copies.
func TestT37PlannerWindowsCapsAndSwitches(t *testing.T) {
	base := Input{Now: t0, Members: members("a", "b", "c", "d")}
	for i := range 8 {
		base.Groups = append(base.Groups, Group{Name: fmt.Sprintf("g%d", i), Members: []string{"a", "b", "c"}, Primary: "a", Eligible: true})
	}
	cases := []struct {
		name   string
		mut    func(*Input)
		kind   string
		reason string
	}{
		{"outside a window", func(in *Input) {}, "", ReasonOutsideWindow},
		{"window open", func(in *Input) { in.InWindow, in.CopyMovesLeft = true, -1 }, KindMoveCopy, ""},
		{"copy cap reached", func(in *Input) { in.InWindow, in.CopyMovesLeft = true, 0 }, "", ReasonWindowCap},
		{"target full by copies", func(in *Input) {
			in.InWindow, in.CopyMovesLeft, in.MaxCopiesPerMember = true, -1, 1
			in.Groups[0].Members = []string{"a", "b", "d"}
		}, "", ReasonNoCandidate},
		{"target volume full", func(in *Input) {
			in.InWindow, in.CopyMovesLeft, in.MaxDataVolumePercent = true, -1, 75
			in.Members[3].DataVolumePercent = 80
		}, "", ReasonNoCandidate},
		{"protection outside a window", func(in *Input) { in.Groups[0].Members = []string{"a", "b"} }, KindAddCopy, ""},
		{"group not eligible", func(in *Input) {
			in.InWindow, in.CopyMovesLeft = true, -1
			for i := range in.Groups {
				in.Groups[i].Eligible = false
			}
		}, "", ReasonNoCandidate},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			in := base
			in.Groups = nil
			for _, g := range base.Groups {
				g.Members = slices.Clone(g.Members)
				in.Groups = append(in.Groups, g)
			}
			in.Members = slices.Clone(base.Members)
			c.mut(&in)
			r := Plan(in)
			switch {
			case c.kind == "" && r.Action != nil:
				t.Fatalf("acted: %v", r.Action)
			case c.kind != "" && (r.Action == nil || r.Action.Kind != c.kind):
				t.Fatalf("want %s, got %v (%s)", c.kind, r.Action, r.Reason)
			case c.reason != "" && r.Reason != c.reason:
				t.Fatalf("reason %q, want %q (%s)", r.Reason, c.reason, r.Uneven)
			}
		})
	}
	// primaries: copies even, primaries all on a
	in := Input{Now: t0, Members: members("a", "b", "c"), InWindow: true, CopyMovesLeft: -1, PrimaryMovesLeft: -1}
	for i := range 6 {
		in.Groups = append(in.Groups, Group{Name: fmt.Sprintf("g%d", i), Members: []string{"a", "b", "c"}, Primary: "a", Eligible: true})
	}
	if r := Plan(in); r.Action != nil || r.Reason != ReasonPrimaryMovesOff {
		t.Fatalf("primary moves off: %v %s", r.Action, r.Reason)
	}
	in.PrimaryMoves = true
	if r := Plan(in); r.Action == nil || r.Action.Kind != KindMovePrimary || r.Action.From != "a" {
		t.Fatalf("primary move: %v %s", r.Action, r.Reason)
	}
	in.PrimaryMovesLeft = 0
	if r := Plan(in); r.Action != nil || r.Reason != ReasonWindowCap {
		t.Fatalf("primary cap: %v %s", r.Action, r.Reason)
	}
}

// T37 (gates): each gate holds the planner with its reason; the switches come first.
func TestT37Gates(t *testing.T) {
	ok := GateInput{AllowCopyMoves: true, Enabled: true, MaxConcurrent: 1}
	cases := []struct {
		name string
		mut  func(*GateInput)
		want string
	}{
		{"all pass", func(*GateInput) {}, ""},
		{"flag off", func(g *GateInput) { g.AllowCopyMoves = false; g.RolloutOpen = true }, ReasonFlagOff},
		{"spec off", func(g *GateInput) { g.Enabled = false }, ReasonSpecOff},
		{"standard", func(g *GateInput) { g.Standard = true }, ReasonStandard},
		{"member joining", func(g *GateInput) { g.NotReady = []string{"d (Joining)"} }, ReasonMemberNotActive},
		{"rollout", func(g *GateInput) { g.RolloutOpen = true }, ReasonRollout},
		{"database move restoring", func(g *GateInput) { g.HoldingMoves = []string{"m (Restoring)"} }, ReasonDatabaseMove},
		{"moves in flight", func(g *GateInput) { g.Open = 1 }, ReasonConcurrency},
	}
	for _, c := range cases {
		g := ok
		c.mut(&g)
		if got, msg := Gate(g); got != c.want {
			t.Fatalf("%s: got %q (%s), want %q", c.name, got, msg, c.want)
		}
	}
	if !HoldingMovePhases["Restoring"] || !HoldingMovePhases["CuttingOver"] || !HoldingMovePhases["RollingBack"] || HoldingMovePhases["Following"] {
		t.Fatalf("R7 phases %v", HoldingMovePhases)
	}
}

func TestRebalanceNowAndWindows(t *testing.T) {
	now := time.Date(2026, 11, 24, 2, 30, 0, 0, time.UTC) // a Tuesday
	for v, want := range map[string]bool{
		"":                          false,
		"garbage":                   false,
		"2026-11-24T02:00:00Z":      true,
		"2026-11-24T01:30:00Z":      false, // an hour old
		"2026-11-24T03:00:00Z":      false, // future
		"2026-11-24T03:15:00+01:00": true,  // 02:15 UTC
	} {
		if got, why := RebalanceNow(v, now); got != want {
			t.Fatalf("rebalance-now %q: %v (%s), want %v", v, got, why, want)
		}
	}
	w := []sqlv1alpha1.MaintenanceWindow{{Days: []string{"Tue"}, Start: "02:00", End: "04:00", TimeZone: "UTC"}}
	if open, _, end, _ := Window(w, now); !open || !end.Equal(time.Date(2026, 11, 24, 4, 0, 0, 0, time.UTC)) {
		t.Fatalf("window: %v %v", open, end)
	}
	if open, _, _, _ := Window(w, now.Add(2*time.Hour)); open {
		t.Fatalf("window open at its end")
	}
	if open, _, _, _ := Window([]sqlv1alpha1.MaintenanceWindow{{Days: []string{"Monday"}, Start: "02:00", End: "04:00"}}, now); open {
		t.Fatalf("window open on another day")
	}
	ny := []sqlv1alpha1.MaintenanceWindow{{Days: []string{"Mon"}, Start: "21:00", End: "22:00", TimeZone: "America/New_York"}}
	if open, _, _, _ := Window(ny, now); !open {
		t.Fatalf("New York Monday 21:30 is open")
	}
	if open, _, _, probs := Window([]sqlv1alpha1.MaintenanceWindow{{Days: []string{"Tue"}, Start: "02:00", End: "04:00", TimeZone: "Nowhere/Else"}}, now); open || len(probs) == 0 {
		t.Fatalf("unknown time zone: %v %v", open, probs)
	}
}

// Review of #53, major 2: a refused request backs the planner off that target (or, for a refusal
// that named none, that group) for RetryAfterRefusal; it does not ask again every pass.
func TestPlannerBacksOffAfterARefusal(t *testing.T) {
	in := open(Input{Now: t0, Members: members("a", "b", "c", "d")})
	in.Groups = []Group{{Name: "g", Members: []string{"a", "b"}, Primary: "a", Eligible: true,
		LastAbortTo: "c", LastAbortAt: t0.Add(-10 * time.Minute), LastRefused: true}}
	r := Plan(in)
	if r.Action == nil || r.Action.To != "d" {
		t.Fatalf("the refused target must be skipped: %v", r.Action)
	}
	in.Groups[0].LastAbortTo = ""
	in.Groups[0].Members = []string{"a", "b", "c", "d"}
	in.Members[3].Draining = true
	if r := Plan(in); r.Action != nil && r.Action.Group == "g" && r.Action.Kind == KindRemoveCopy {
		t.Fatalf("a group refused without a target must wait: %v", r.Action)
	}
	in.Now = t0.Add(time.Hour)
	if r := Plan(in); r.Action == nil {
		t.Fatalf("after the back-off the planner acts again (%s)", r.Reason)
	}
}

// Follow-up of #53, item 1: a refusal has its own slot beside an unexpired abort: the planner backs
// off from the refused target (and, for a group-wide refusal, from the whole group) for 30 minutes
// while the abort's 6 h back-off on another target still runs.
func TestPlannerRefusalBesideAnAbort(t *testing.T) {
	in := open(Input{Now: t0, Members: members("a", "b", "c", "d", "e")})
	in.Groups = []Group{{Name: "g", Members: []string{"a", "b"}, Primary: "a", Eligible: true,
		LastAbortTo: "c", LastAbortAt: t0.Add(-time.Hour), // aborted toward c an hour ago
		RefusalTo: "d", RefusalAt: t0.Add(-5 * time.Minute)}} // refused toward d five minutes ago
	if r := Plan(in); r.Action == nil || r.Action.To != "e" {
		t.Fatalf("c (aborted) and d (refused) must both be skipped: %v", r.Action)
	}
	in.Groups[0].RefusalTo = "" // a refusal of the whole group
	if r := Plan(in); r.Action != nil {
		t.Fatalf("a group refused as a whole must wait: %v", r.Action)
	}
	in.Now = t0.Add(31 * time.Minute)
	if r := Plan(in); r.Action == nil || r.Action.To == "c" {
		t.Fatalf("after 30 min the group acts again, still not toward the aborted c: %v", r.Action)
	}
}

// dev 2026-11-25: the planner's first copy move took the first group by name because no size
// reached it. Smallest known size first, unknown sizes after every known one, then name.
func TestPlannerSmallestDatabaseFirst(t *testing.T) {
	groups := []Group{
		{Name: "a-unknown", Members: []string{"a", "b", "c"}, Primary: "a", Eligible: true},
		{Name: "b-large", Members: []string{"a", "b", "c"}, Primary: "a", SizeMB: 9000, Eligible: true},
		{Name: "c-small", Members: []string{"a", "b", "c"}, Primary: "a", SizeMB: 12, Eligible: true},
		{Name: "d-small", Members: []string{"a", "b", "c"}, Primary: "a", SizeMB: 12, Eligible: true},
	}
	l := &layout{in: Input{Now: t0}}
	order := make([]string, 0, len(groups))
	for _, g := range l.groupsBySize(groups, func(Group) bool { return true }) {
		order = append(order, g.Name)
	}
	if want := []string{"c-small", "d-small", "b-large", "a-unknown"}; !slices.Equal(order, want) {
		t.Fatalf("order %v, want %v", order, want)
	}
	in := open(Input{Now: t0, Members: members("a", "b", "c", "d"), Groups: groups})
	if r := Plan(in); r.Action == nil || r.Action.Kind != KindMoveCopy || r.Action.Group != "c-small" || r.Action.To != "d" {
		t.Fatalf("first copy move %+v, want c-small to d", r.Action)
	}
}

// Design 6.3 rule 4: sources with equal copies and primaries are taken by name ascending (a
// before b); the old reverse comparator took b first.
func TestPlannerSourceTieBreakByName(t *testing.T) {
	in := open(Input{Now: t0, Members: members("a", "b", "c", "d")})
	// a and b: 2 copies and 1 primary each; c: 2 copies, 0 primaries; d: none.
	in.Groups = []Group{
		{Name: "g1", Members: []string{"a", "b", "c"}, Primary: "a", Eligible: true, SizeMB: 10},
		{Name: "g2", Members: []string{"a", "b", "c"}, Primary: "b", Eligible: true, SizeMB: 10},
	}
	r := Plan(in)
	if r.Action == nil || r.Action.Kind != KindMoveCopy || r.Action.From != "a" || r.Action.To != "d" {
		t.Fatalf("got %+v, want a MoveCopy from a (ties: most primaries, then name) to d", r.Action)
	}
}

// SQLOP-24 (dev 2026-11-25): the planner moved a primary onto the new member d while copies were
// still to move onto d, so d took primary load during its own seeding. A member that is the target
// of an open copy change (or a request not taken yet), or onto which rule 4 would still move a
// copy, receives no primary; the primary goes elsewhere or waits (CopyPending).
func TestPlannerNoPrimaryOntoACopyTarget(t *testing.T) {
	// primaries a=3, b=1, c=1, d=0; copies even (a, b, c 4, d 3): rule 5 wants a primary from a
	// onto d, which holds a copy of g1 and g2
	base := func() Input {
		in := open(Input{Now: t0, Members: members("a", "b", "c", "d")})
		in.Groups = []Group{
			{Name: "g1", Members: []string{"a", "b", "d"}, Primary: "a", Eligible: true},
			{Name: "g2", Members: []string{"a", "c", "d"}, Primary: "a", Eligible: true},
			{Name: "g3", Members: []string{"a", "b", "c"}, Primary: "a", Eligible: true},
			{Name: "g4", Members: []string{"b", "c", "d"}, Primary: "b", Eligible: true},
			{Name: "g6", Members: []string{"a", "b", "c"}, Primary: "c", Eligible: true},
		}
		return in
	}
	in := base()
	if r := Plan(in); r.Action == nil || r.Action.Kind != KindMovePrimary || r.Action.To != "d" {
		t.Fatalf("setup: a primary moves onto d: %+v", r.Action)
	}
	// an open copy change onto d (another group, not eligible while it runs)
	in = base()
	in.Groups = append(in.Groups, Group{Name: "g5", Members: []string{"b", "c", "d"}, Primary: "b", ChangeTo: "d"})
	if r := Plan(in); r.Action != nil && r.Action.Kind == KindMovePrimary && r.Action.To == "d" {
		t.Fatalf("a primary moved onto d while a copy seeds onto it: %+v", r.Action)
	} else if r.Action == nil && r.Reason != ReasonCopyPending {
		t.Fatalf("reason: %q", r.Reason)
	}
	// copies uneven: rule 4 would still move a copy (of an eligible group) onto e; e receives no
	// primary meanwhile
	in = open(Input{Now: t0, Members: members("a", "b", "c", "e")})
	in.Groups = []Group{
		{Name: "g1", Members: []string{"a", "b", "c"}, Primary: "a", Eligible: true},
		{Name: "g2", Members: []string{"a", "b", "c"}, Primary: "a", Eligible: true},
		{Name: "g3", Members: []string{"a", "b", "e"}, Primary: "a", Eligible: true},
	}
	l := newLayout(in)
	if !l.copyPending("e") || l.copyPending("b") {
		t.Fatalf("pending: e %v, b %v", l.copyPending("e"), l.copyPending("b"))
	}
	if r := Plan(in); r.Action != nil && r.Action.Kind == KindMovePrimary && r.Action.To == "e" {
		t.Fatalf("a primary moved onto e while copies are still to move onto it: %+v", r.Action)
	}
	// a drain does not move a primary onto a pending target either: it takes another member
	in = base()
	in.Members[0].Draining = true
	in.Groups = append(in.Groups, Group{Name: "g5", Members: []string{"b", "c", "d"}, Primary: "b", ChangeTo: "d"})
	r := Plan(in)
	if r.Action == nil || r.Action.Kind != KindMovePrimary || r.Action.To == "d" {
		t.Fatalf("drain: %+v (reason %q)", r.Action, r.Reason)
	}
}

// Review of #64, major 1: a drain is a person's request; a copy the layout would still move onto
// its candidates (speculative) never blocks it. Only an open change's target is avoided.
func TestPlannerDrainNotBlockedBySpeculativePending(t *testing.T) {
	in := open(Input{Now: t0, Members: members("a", "b", "c", "d", "e", "f")})
	in.Members[0].Draining = true
	in.Groups = []Group{
		{Name: "g1", Members: []string{"a", "b", "c"}, Primary: "a", Eligible: true},
		{Name: "g3", Members: []string{"d", "e", "f"}, Primary: "d", Eligible: true},
		{Name: "g4", Members: []string{"d", "e", "f"}, Primary: "e", Eligible: true},
		{Name: "g5", Members: []string{"d", "e", "f"}, Primary: "f", Eligible: true},
	}
	l := newLayout(in)
	if !l.copyPending("b") || !l.copyPending("c") {
		t.Fatalf("setup: b and c are speculative copy targets: %v %v", l.copyPending("b"), l.copyPending("c"))
	}
	r := Plan(in)
	if r.Action == nil || r.Action.Kind != KindMovePrimary || r.Action.From != "a" || (r.Action.To != "b" && r.Action.To != "c") {
		t.Fatalf("drain blocked: %+v (reason %q)", r.Action, r.Reason)
	}
	// a group that stays ineligible does not make a member pending for rule 5 either
	for i := 1; i < len(in.Groups); i++ {
		in.Groups[i].Eligible = false
	}
	if l := newLayout(in); l.copyPending("b") {
		t.Fatal("an ineligible group made b pending")
	}
}

// Review of #64, major 2 (re-review: counted per member): after a way back for seeding
// back-pressure measured on d, no group receives a copy on d for 6 h; after the second onto d
// (any groups), never, and LayoutUneven says d needs sizing and how to reset.
func TestPlannerSeedPressureBackOff(t *testing.T) {
	in := open(Input{Now: t0, Members: members("a", "b", "c", "d")})
	in.Members[3].SeedPressureAborts, in.Members[3].SeedPressureLast = 1, t0.Add(-time.Hour)
	in.Groups = []Group{
		{Name: "g1", Members: []string{"a", "b", "c"}, Primary: "a", Eligible: true},
		{Name: "g2", Members: []string{"a", "b"}, Primary: "a", Eligible: true},
	}
	if r := Plan(in); r.Action == nil || r.Action.Kind != KindAddCopy || r.Action.Group != "g2" || r.Action.To != "c" {
		t.Fatalf("within 6 h no group seeds onto d: %+v", r.Action)
	}
	in.Now = t0.Add(6 * time.Hour)
	if r := Plan(in); r.Action == nil || r.Action.To != "d" {
		t.Fatalf("after 6 h d is a target again: %+v", r.Action)
	}
	in = open(Input{Now: t0.Add(30 * 24 * time.Hour), Members: members("a", "b", "d")})
	in.Members[2].SeedPressureAborts, in.Members[2].SeedPressureLast, in.Members[2].SeedPressureReset = 2, t0, "kubectl -n ns delete lease x"
	in.Groups = []Group{{Name: "g1", Members: []string{"a", "b"}, Primary: "a", Eligible: true}}
	r := Plan(in)
	if r.Action != nil || r.Reason != ReasonSeedPressure || !strings.Contains(r.Uneven, "no copy is planned onto d (2 seeds rolled back; reset: kubectl -n ns delete lease x)") {
		t.Fatalf("a member with two pressure aborts is closed: %+v %q %q", r.Action, r.Reason, r.Uneven)
	}
}
