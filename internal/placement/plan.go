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

// Package placement is the scale-out planner (docs/design/18-scale-out.md section 6): a pure,
// deterministic function from the recorded layout of a set (members, the groups' recorded
// placements and primaries) to at most one action. It does no I/O; the runner in internal/group
// builds its input from recorded state only and writes the request.
package placement

import (
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

// Action kinds.
const (
	KindAddCopy     = "AddCopy"
	KindMoveCopy    = "MoveCopy"
	KindRemoveCopy  = "RemoveCopy"
	KindMovePrimary = "MovePrimary"
)

// Rule numbers of design 6.3 (Action.Rule).
const (
	RuleFixed      = 1 // a fixed group's spec list differs from its recorded placement
	RuleDrain      = 2 // a copy or a primary on a draining member
	RuleProtection = 3 // a managed group with fewer copies than its count
	RuleCopies     = 4 // copies not even
	RulePrimaries  = 5 // primaries not even
)

// Reasons the planner does nothing although the layout is not even (Result.Reason).
const (
	ReasonNoCandidate     = "NoCandidate"
	ReasonOutsideWindow   = "OutsideWindow"
	ReasonWindowCap       = "WindowCapReached"
	ReasonPrimaryMovesOff = "PrimaryMovesDisabled"
	// ReasonCopyPending: the only primary moves possible would go onto a member that is the target
	// of an open or pending copy change (SQLOP-24).
	ReasonCopyPending = "CopyPending"
	// ReasonSeedPressure: a move is not planned because seeding onto its target was rolled back
	// twice for I/O back-pressure: the member's volume needs sizing (SQLOP-24).
	ReasonSeedPressure = "SeedPressure"
)

// RetryAfterRefusal: the planner does not ask a group again for the same target (or, for a refusal
// that named none, at all) within this time of a refused request (review of #53: no loop).
const RetryAfterRefusal = 30 * time.Minute

// RetryAfterAbort: the planner does not choose the same target for a group within this time of
// a rolled-back change.
const RetryAfterAbort = 6 * time.Hour

// Member is one member of the set as the planner sees it.
type Member struct {
	Name string
	// Active: passed the add-member gate (a pre-SQLOP-19 member counts as Active).
	Active bool
	// Healthy: ready, reachable and configured now.
	Healthy bool
	// Draining: spec.members[].drain; its target is 0 copies and 0 primaries.
	Draining bool
	// Placeable: the member may receive a copy or a primary (instanceset.Placeable: the one rule
	// every controller uses).
	Placeable bool
	// DataVolumePercent: how full its data volume is (<0 unknown).
	DataVolumePercent int32
}

// Group is one group as the planner sees it: recorded state only.
type Group struct {
	Name string
	// Members: the recorded placement (plus the target of an open change). Empty: not recorded;
	// the group is counted nowhere and never acted on.
	Members []string
	// Primary: the recorded primary.
	Primary string
	// Spec: spec.placement.members; non-empty = a fixed placement.
	Spec []string
	// SizeMB of the database as its recorded primary reports it; smaller moves first. 0 = unknown:
	// after every known size (a database nothing is known about is never preferred), then by name.
	SizeMB int64
	// Eligible: healthy, every replica SYNCHRONIZED, no transition, no change, no ladder, no
	// request pending: it may be the subject of a new action.
	Eligible bool
	// LastAbortTo / LastAbortAt: the target of its last rolled-back change (or refused request:
	// LastRefused; "" with LastRefused = a refusal that named no target).
	LastAbortTo string
	LastRefused bool
	LastAbortAt time.Time
	// RefusalTo / RefusalAt: its last refused request (status.placement.lastRefusal): the target it
	// was refused for, "" for the whole group; zero RefusalAt = none.
	RefusalTo string
	RefusalAt time.Time
	// ChangeTo: the target of the group's open copy change (not on its way back) or of its
	// request not taken yet; "" = none.
	ChangeTo string
	// LastAbortPressure: the last rolled-back change was taken for seeding back-pressure on its
	// target (SQLOP-24): no group receives a copy on that member for RetryAfterAbort.
	// LastAbortRepeated: it was the second for this group and that target: the planner never plans
	// it again (a person sizes the member's volume and removes lastAbort).
	LastAbortPressure, LastAbortRepeated bool
}

// Fixed reports whether the group's placement is fixed by a person.
func (g Group) Fixed() bool { return len(g.Spec) > 0 }

// Input is the layout and the limits of one pass.
type Input struct {
	Members []Member
	Groups  []Group
	Now     time.Time
	// Standard edition: 2 copies always (the planner does not run there; the count rule still holds).
	Standard bool
	// MaxCopiesPerMember: a member at or above it never receives a copy (0 = no limit).
	MaxCopiesPerMember int
	// MaxDataVolumePercent: a member fuller than this never receives a copy (0 = no limit).
	MaxDataVolumePercent int32
	// InWindow: inside a maintenance window or a valid rebalance-now (rules 4 and 5 need it).
	InWindow bool
	// CopyMovesLeft / PrimaryMovesLeft in this window (rules 4 and 5); negative = no limit.
	CopyMovesLeft, PrimaryMovesLeft int
	// PrimaryMoves: planned moves are allowed (spec.failover.plannedMoves and
	// --allow-planned-moves); PrimaryMovesOff says why not.
	PrimaryMoves    bool
	PrimaryMovesOff string
}

// Action is one request.
type Action struct {
	Kind  string
	Group string
	From  string
	To    string
	Rule  int
	Why   string
}

func (a Action) String() string {
	switch a.Kind {
	case KindAddCopy:
		return fmt.Sprintf("AddCopy %s to %s (%s)", a.Group, a.To, a.Why)
	case KindRemoveCopy:
		return fmt.Sprintf("RemoveCopy %s from %s (%s)", a.Group, a.From, a.Why)
	}
	return fmt.Sprintf("%s %s %s -> %s (%s)", a.Kind, a.Group, a.From, a.To, a.Why)
}

// Result is the planner's answer.
type Result struct {
	// Action is nil when nothing is to be done now.
	Action *Action
	// Copies and Primaries per layout member (Active, not draining), recorded state.
	Copies, Primaries map[string]int
	// Even: every layout member within +-1 of the mean, for copies and for primaries, no group
	// short of copies, no draining member holding anything, no fixed group off its list.
	Even bool
	// Uneven explains what is not even (numbers); Reason is a short code when nothing is done
	// although the layout is not even: NoCandidate, OutsideWindow, WindowCapReached,
	// PrimaryMovesDisabled.
	Uneven string
	Reason string
}

type layout struct {
	in        Input
	members   map[string]Member
	layoutM   []string // Active, not draining, sorted
	copies    map[string]int
	primaries map[string]int
	count     int // copies of a managed group
}

func newLayout(in Input) *layout {
	l := &layout{in: in, members: map[string]Member{}, copies: map[string]int{}, primaries: map[string]int{}}
	for _, m := range in.Members {
		l.members[m.Name] = m
		if m.Active && !m.Draining {
			l.layoutM = append(l.layoutM, m.Name)
		}
	}
	sort.Strings(l.layoutM)
	for _, g := range in.Groups {
		for _, m := range g.Members {
			l.copies[m]++
		}
		if g.Primary != "" && len(g.Members) > 0 {
			l.primaries[g.Primary]++
		}
	}
	l.count = 3
	if in.Standard {
		l.count = 2
	}
	l.count = max(2, min(l.count, len(l.layoutM)))
	return l
}

// target: m may receive a copy of g.
func (l *layout) target(g Group, m string) bool {
	mm, ok := l.members[m]
	if !ok || !mm.Placeable || !mm.Active || !mm.Healthy || mm.Draining || slices.Contains(g.Members, m) {
		return false
	}
	if l.in.MaxCopiesPerMember > 0 && l.copies[m] >= l.in.MaxCopiesPerMember {
		return false
	}
	if l.in.MaxDataVolumePercent > 0 && mm.DataVolumePercent > l.in.MaxDataVolumePercent {
		return false
	}
	if l.backedOff(g, m) || l.pressured(m) {
		return false
	}
	return true
}

// pressured: some group's last change onto m was rolled back for seeding back-pressure within
// RetryAfterAbort, or twice: m receives no copy of any group meanwhile (SQLOP-24).
func (l *layout) pressured(m string) bool {
	for _, g := range l.in.Groups {
		if g.LastAbortPressure && g.LastAbortTo == m && (g.LastAbortRepeated || l.in.Now.Sub(g.LastAbortAt) < RetryAfterAbort) {
			return true
		}
	}
	return false
}

// bestTarget: fewest copies, then fewest primaries, then name.
func (l *layout) bestTarget(g Group) string {
	var cands []string
	for _, m := range l.layoutM {
		if l.target(g, m) {
			cands = append(cands, m)
		}
	}
	sort.Slice(cands, func(i, j int) bool { return l.lessLoaded(cands[i], cands[j]) })
	if len(cands) == 0 {
		return ""
	}
	return cands[0]
}

// moreLoaded orders sources: most copies, then most primaries, then name ascending (design 6.3,
// rule 4). Not the reverse of lessLoaded: that would also reverse the names (b before a).
func (l *layout) moreLoaded(a, b string) bool {
	if l.copies[a] != l.copies[b] {
		return l.copies[a] > l.copies[b]
	}
	if l.primaries[a] != l.primaries[b] {
		return l.primaries[a] > l.primaries[b]
	}
	return a < b
}

// morePrimaries orders the sources of rule 5: most primaries, then name ascending.
func (l *layout) morePrimaries(a, b string) bool {
	if l.primaries[a] != l.primaries[b] {
		return l.primaries[a] > l.primaries[b]
	}
	return a < b
}

func (l *layout) lessLoaded(a, b string) bool {
	if l.copies[a] != l.copies[b] {
		return l.copies[a] < l.copies[b]
	}
	if l.primaries[a] != l.primaries[b] {
		return l.primaries[a] < l.primaries[b]
	}
	return a < b
}

// backedOff: m is the target of the group's last rolled-back change (6 h) or of its last refused
// request (30 min); m == "" asks for a refusal of the whole group.
func (l *layout) backedOff(g Group, m string) bool {
	if !g.RefusalAt.IsZero() && g.RefusalTo == m && l.in.Now.Sub(g.RefusalAt) < RetryAfterRefusal {
		return true
	}
	if g.LastAbortTo != m || g.LastAbortAt.IsZero() {
		return false
	}
	if g.LastAbortRepeated {
		return true // twice rolled back for seeding back-pressure: never again by itself
	}
	d := RetryAfterAbort
	if g.LastRefused {
		d = RetryAfterRefusal
	}
	return l.in.Now.Sub(g.LastAbortAt) < d
}

// groupsBySize: eligible groups, smallest first (unknown sizes last), then by name; a group whose
// last request was refused without a target (a RemoveCopy) waits RetryAfterRefusal.
func (l *layout) groupsBySize(gs []Group, keep func(Group) bool) []Group {
	var out []Group
	for _, g := range gs {
		if g.Eligible && len(g.Members) > 0 && keep(g) && !l.backedOff(g, "") {
			out = append(out, g)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		a, b := out[i].SizeMB, out[j].SizeMB
		if (a > 0) != (b > 0) {
			return a > 0 // a known size before an unknown one
		}
		if a != b {
			return a < b
		}
		return out[i].Name < out[j].Name
	})
	return out
}

func minus(a, b []string) []string {
	var out []string
	for _, x := range a {
		if !slices.Contains(b, x) {
			out = append(out, x)
		}
	}
	sort.Strings(out)
	return out
}

// Plan returns at most one action for this pass (design 6.3, first rule that applies). It is a
// pure function of its input: the same input gives the same answer.
func Plan(in Input) Result {
	l := newLayout(in)
	res := Result{Copies: map[string]int{}, Primaries: map[string]int{}}
	for _, m := range l.layoutM {
		res.Copies[m] = l.copies[m]
		res.Primaries[m] = l.primaries[m]
	}
	res.Uneven = l.unevenText()
	res.Even = res.Uneven == ""
	for _, rule := range []func() (*Action, string){l.ruleFixed, l.ruleDrain, l.ruleProtection, l.ruleCopies, l.rulePrimaries} {
		a, reason := rule()
		if a != nil {
			res.Action = a
			return res
		}
		if reason != "" && res.Reason == "" {
			res.Reason = reason
		}
	}
	if res.Even {
		res.Reason = ""
	} else {
		if note := l.pressureNote(); note != "" {
			res.Reason = ReasonSeedPressure
			res.Uneven += "; " + note
		}
		if res.Reason == "" {
			res.Reason = ReasonNoCandidate
		}
	}
	return res
}

// pressureNote names the members whose seeds were rolled back twice for I/O back-pressure.
func (l *layout) pressureNote() string {
	var ms []string
	for _, g := range l.in.Groups {
		if g.LastAbortPressure && g.LastAbortRepeated && !slices.Contains(ms, g.LastAbortTo) {
			ms = append(ms, g.LastAbortTo)
		}
	}
	if len(ms) == 0 {
		return ""
	}
	sort.Strings(ms)
	return fmt.Sprintf("seeding onto %s was rolled back twice for I/O back-pressure: those moves are not planned again until a person sizes the member's data volume for the I/O (Cinder IOPS scale with size) and removes the groups' lastAbort", strings.Join(ms, ", "))
}

// openTarget: m is the target of an open copy change or of a request not taken yet.
func (l *layout) openTarget(m string) bool {
	for _, g := range l.in.Groups {
		if g.ChangeTo == m {
			return true
		}
	}
	return false
}

// copyPending: m is an open target, or a copy the layout still asks for would go onto m: a managed
// group short of copies, or one rule 4 could move, that is eligible now and not backed off from m.
// Rule 5 never moves a primary onto such a member (SQLOP-24, dev 2026-11-25: a primary moved onto
// the new member d while d's copy moves were pending, so d took primary load during its own
// seeding). Only eligible groups count, so a group that stays ineligible cannot block primaries.
func (l *layout) copyPending(m string) bool {
	if l.openTarget(m) {
		return true
	}
	for _, g := range l.in.Groups {
		if g.Eligible && !g.Fixed() && len(g.Members) > 0 && len(g.Members) < l.count && l.bestTarget(g) == m {
			return true
		}
	}
	if !l.copiesUneven() {
		return false
	}
	for _, s := range l.layoutM {
		if l.copies[s]-l.copies[m] < 2 {
			continue
		}
		for _, g := range l.in.Groups {
			if g.Eligible && !g.Fixed() && slices.Contains(g.Members, s) && g.Primary != s && l.target(g, m) {
				return true
			}
		}
	}
	return false
}

// preferNotOpen orders a person's primary move (drain, fixed list): members that are not the target
// of an open copy change first; a pending (speculative) copy never blocks it, and when every
// candidate is an open target it waits for those changes to end (they always end). pending reports
// that candidates were held back.
func (l *layout) preferNotOpen(ms []string) (out []string, pending bool) {
	for _, m := range ms {
		if l.openTarget(m) {
			pending = true
			continue
		}
		out = append(out, m)
	}
	return out, pending
}

// ruleFixed: a fixed group whose spec list differs from its recorded placement (a person's request).
func (l *layout) ruleFixed() (*Action, string) {
	reason := ""
	for _, g := range l.groupsBySize(l.in.Groups, func(g Group) bool { return g.Fixed() }) {
		extra, missing := minus(g.Members, g.Spec), minus(g.Spec, g.Members)
		if len(extra) == 0 && len(missing) == 0 {
			continue
		}
		if slices.Contains(extra, g.Primary) {
			stay := minus(intersect(g.Members, g.Spec), []string{g.Primary})
			sort.Slice(stay, func(i, j int) bool { return l.lessPrimaries(stay[i], stay[j]) })
			if !l.in.PrimaryMoves {
				reason = ReasonPrimaryMovesOff
				continue
			}
			stay, pending := l.preferNotOpen(stay)
			if pending && len(stay) == 0 && reason == "" {
				reason = ReasonCopyPending
			}
			if len(stay) > 0 {
				return &Action{Kind: KindMovePrimary, Group: g.Name, From: g.Primary, To: stay[0], Rule: RuleFixed, Why: "the spec list no longer holds the primary"}, ""
			}
			continue
		}
		healthyTarget := func(m string) bool {
			mm, ok := l.members[m]
			return ok && mm.Placeable && mm.Active && mm.Healthy && !l.backedOff(g, m)
		}
		switch {
		case len(extra) > 0 && len(missing) > 0:
			for _, to := range missing {
				if healthyTarget(to) {
					return &Action{Kind: KindMoveCopy, Group: g.Name, From: extra[0], To: to, Rule: RuleFixed, Why: "the spec list was edited"}, ""
				}
			}
		case len(missing) > 0 && len(g.Members) < 3:
			for _, to := range missing {
				if healthyTarget(to) {
					return &Action{Kind: KindAddCopy, Group: g.Name, To: to, Rule: RuleFixed, Why: "the spec list was edited"}, ""
				}
			}
		case len(extra) > 0 && len(g.Members) > 2:
			return &Action{Kind: KindRemoveCopy, Group: g.Name, From: extra[0], Rule: RuleFixed, Why: "the spec list was edited"}, ""
		}
	}
	return nil, reason
}

func intersect(a, b []string) []string {
	var out []string
	for _, x := range a {
		if slices.Contains(b, x) {
			out = append(out, x)
		}
	}
	return out
}

func (l *layout) lessPrimaries(a, b string) bool {
	if l.primaries[a] != l.primaries[b] {
		return l.primaries[a] < l.primaries[b]
	}
	return a < b
}

// ruleDrain: primaries off a draining member first, then its copies (managed groups).
func (l *layout) ruleDrain() (*Action, string) {
	reason := ""
	var draining []string
	for _, m := range l.in.Members {
		if m.Draining {
			draining = append(draining, m.Name)
		}
	}
	sort.Strings(draining)
	for _, d := range draining {
		for _, g := range l.groupsBySize(l.in.Groups, func(g Group) bool { return g.Primary == d }) {
			if !l.in.PrimaryMoves {
				reason = ReasonPrimaryMovesOff
				break
			}
			var to []string
			for _, m := range g.Members {
				if mm, ok := l.members[m]; ok && m != d && mm.Active && mm.Healthy && !mm.Draining {
					to = append(to, m)
				}
			}
			sort.Slice(to, func(i, j int) bool { return l.lessPrimaries(to[i], to[j]) })
			to, pending := l.preferNotOpen(to)
			if len(to) > 0 {
				return &Action{Kind: KindMovePrimary, Group: g.Name, From: d, To: to[0], Rule: RuleDrain, Why: "member " + d + " is draining"}, ""
			}
			if pending && reason == "" {
				reason = ReasonCopyPending
			}
		}
		if reason != "" {
			continue // copies move once the primaries are off
		}
		held := false
		for _, g := range l.in.Groups {
			held = held || g.Primary == d
		}
		if held {
			continue
		}
		for _, g := range l.groupsBySize(l.in.Groups, func(g Group) bool { return !g.Fixed() && slices.Contains(g.Members, d) && g.Primary != d }) {
			if to := l.bestTarget(g); to != "" {
				return &Action{Kind: KindMoveCopy, Group: g.Name, From: d, To: to, Rule: RuleDrain, Why: "member " + d + " is draining"}, ""
			}
			if len(g.Members) > 2 {
				return &Action{Kind: KindRemoveCopy, Group: g.Name, From: d, Rule: RuleDrain, Why: "member " + d + " is draining and no other member can take the copy"}, ""
			}
		}
	}
	return nil, reason
}

// ruleProtection: a managed group with fewer copies than min(3, members) gets one more (outside
// windows too: it adds protection and changes no role).
func (l *layout) ruleProtection() (*Action, string) {
	for _, g := range l.groupsBySize(l.in.Groups, func(g Group) bool { return !g.Fixed() && len(g.Members) < l.count }) {
		if to := l.bestTarget(g); to != "" {
			return &Action{Kind: KindAddCopy, Group: g.Name, To: to, Rule: RuleProtection,
				Why: fmt.Sprintf("%d of %d copies", len(g.Members), l.count)}, ""
		}
	}
	return nil, ""
}

// ruleCopies: from the member with the most copies to the one with the fewest, only while they
// differ by 2 or more (each move then strictly lowers the spread: the planner converges and never
// oscillates). The smallest eligible database holding a secondary on the source and nothing on
// the target moves.
func (l *layout) ruleCopies() (*Action, string) {
	if !l.copiesUneven() {
		return nil, ""
	}
	if !l.in.InWindow {
		return nil, ReasonOutsideWindow
	}
	if l.in.CopyMovesLeft == 0 {
		return nil, ReasonWindowCap
	}
	srcs := slices.Clone(l.layoutM)
	sort.SliceStable(srcs, func(i, j int) bool { return l.moreLoaded(srcs[i], srcs[j]) })
	tgts := slices.Clone(l.layoutM)
	sort.SliceStable(tgts, func(i, j int) bool { return l.lessLoaded(tgts[i], tgts[j]) })
	for _, s := range srcs {
		for _, t := range tgts {
			if l.copies[s]-l.copies[t] < 2 {
				continue
			}
			for _, g := range l.groupsBySize(l.in.Groups, func(g Group) bool {
				return !g.Fixed() && slices.Contains(g.Members, s) && g.Primary != s && l.target(g, t)
			}) {
				return &Action{Kind: KindMoveCopy, Group: g.Name, From: s, To: t, Rule: RuleCopies,
					Why: fmt.Sprintf("copies %s=%d, %s=%d", s, l.copies[s], t, l.copies[t])}, ""
			}
		}
	}
	return nil, ReasonNoCandidate
}

// rulePrimaries: once copies are even (or no copy move is possible: fixed groups can keep them
// uneven), from the member with the most primaries to the one with
// the fewest that holds a copy of such a group, while they differ by 2 or more.
func (l *layout) rulePrimaries() (*Action, string) {
	if !l.primariesUneven() {
		return nil, ""
	}
	if !l.in.InWindow {
		return nil, ReasonOutsideWindow
	}
	if !l.in.PrimaryMoves {
		return nil, ReasonPrimaryMovesOff
	}
	if l.in.PrimaryMovesLeft == 0 {
		return nil, ReasonWindowCap
	}
	srcs := slices.Clone(l.layoutM)
	sort.SliceStable(srcs, func(i, j int) bool { return l.morePrimaries(srcs[i], srcs[j]) })
	tgts := slices.Clone(l.layoutM)
	sort.SliceStable(tgts, func(i, j int) bool { return l.lessPrimaries(tgts[i], tgts[j]) })
	reason := ReasonNoCandidate
	for _, s := range srcs {
		for _, t := range tgts {
			if l.primaries[s]-l.primaries[t] < 2 {
				continue
			}
			mt := l.members[t]
			if !mt.Healthy {
				continue
			}
			if l.copyPending(t) {
				reason = ReasonCopyPending
				continue
			}
			for _, g := range l.groupsBySize(l.in.Groups, func(g Group) bool { return g.Primary == s && slices.Contains(g.Members, t) }) {
				return &Action{Kind: KindMovePrimary, Group: g.Name, From: s, To: t, Rule: RulePrimaries,
					Why: fmt.Sprintf("primaries %s=%d, %s=%d", s, l.primaries[s], t, l.primaries[t])}, ""
			}
		}
	}
	return nil, reason
}

// copiesUneven / primariesUneven use the one "even" rule (instanceset.CountsEven) over the layout
// members (Active, not draining).
func (l *layout) copiesUneven() bool { return !instanceset.CountsEven(l.copies, l.layoutM) }

func (l *layout) primariesUneven() bool { return !instanceset.CountsEven(l.primaries, l.layoutM) }

// unevenText is "" when the layout is even (design 6.2), else the numbers.
func (l *layout) unevenText() string {
	var parts []string
	if l.copiesUneven() {
		parts = append(parts, "copies "+l.numbers(l.copies))
	}
	if l.primariesUneven() {
		parts = append(parts, "primaries "+l.numbers(l.primaries))
	}
	short := 0
	for _, g := range l.in.Groups {
		if !g.Fixed() && len(g.Members) > 0 && len(g.Members) < l.count {
			short++
		}
	}
	if short > 0 {
		parts = append(parts, fmt.Sprintf("%d group(s) with fewer than %d copies", short, l.count))
	}
	for _, m := range l.in.Members {
		if m.Draining && (l.copies[m.Name] > 0 || l.primaries[m.Name] > 0) {
			parts = append(parts, fmt.Sprintf("draining %s holds %d copies, %d primaries", m.Name, l.copies[m.Name], l.primaries[m.Name]))
		}
	}
	fixed := 0
	for _, g := range l.in.Groups {
		if g.Fixed() && len(g.Members) > 0 && (len(minus(g.Members, g.Spec)) > 0 || len(minus(g.Spec, g.Members)) > 0) {
			fixed++
		}
	}
	if fixed > 0 {
		parts = append(parts, fmt.Sprintf("%d fixed group(s) differ from their spec list", fixed))
	}
	return strings.Join(parts, "; ")
}

func (l *layout) numbers(count map[string]int) string {
	var b strings.Builder
	total := 0
	for i, m := range l.layoutM {
		if i > 0 {
			b.WriteString(", ")
		}
		fmt.Fprintf(&b, "%s=%d", m, count[m])
		total += count[m]
	}
	if n := len(l.layoutM); n > 0 {
		fmt.Fprintf(&b, " (mean %.2f)", float64(total)/float64(n))
	}
	return b.String()
}
