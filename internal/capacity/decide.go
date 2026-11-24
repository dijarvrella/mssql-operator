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
	"fmt"
	"math"
	"sort"
	"strings"
	"time"
)

// Decision S6 (coordinator, 2026-11-24): scale-out is recommended when, for its window, one of
// these holds. Rules that a rebalance could fix on its own (one member hot, short of memory, full
// or out of workers) count only while the layout is even; the set-wide CPU and the mean copies per
// member do not change with the layout.
const (
	SetCPUPercent    = 65.0
	SetCPUWindow     = 60 * time.Minute
	MemberCPUPercent = 80.0
	MemberCPUWindow  = 30 * time.Minute
	MinPLESeconds    = 300
	MemoryWindow     = 30 * time.Minute
	WorkersPercent   = 70.0
	// WorkersWindow is not fixed by S6; 10 min keeps a burst of parallel queries from firing it.
	WorkersWindow = 10 * time.Minute
	// CoolDown after any scale event (a member added or removed).
	CoolDown = 2 * time.Hour
	// MaxGap: two samples further apart than this break a run (the operator stopped, the member did
	// not answer): the window is measured again.
	MaxGap = 3 * time.Minute

	DefaultMaxCopiesPerMember   = 100
	DefaultMaxDataVolumePercent = 75
	DefaultMaxMembers           = 16
)

// Rules (the condition's reason when it fires).
const (
	RuleSetCPU          = "SetCPU"
	RuleMemberCPU       = "MemberCPU"
	RuleMemoryPressure  = "MemoryPressure"
	RuleCopiesPerMember = "CopiesPerMember"
	RuleDataVolume      = "DataVolume"
	RuleWorkerThreads   = "WorkerThreads"
)

// Reasons of a condition that is False.
const (
	ReasonHeadroom        = "Headroom"
	ReasonCoolDown        = "CoolDown"
	ReasonMaxMembers      = "MaxMembers"
	ReasonLayoutUneven    = "LayoutUneven"
	ReasonScaleInProgress = "ScaleInProgress"
	ReasonNotMeasured     = "NotMeasured"
)

// Inputs is everything the decision reads; Decide has no other input (no clock, no API).
type Inputs struct {
	Now   time.Time
	Ticks []Tick // oldest first
	// Members is the number of members in spec.
	Members              int
	MaxMembers           int32
	MaxCopiesPerMember   int32
	MaxDataVolumePercent int32
	// LayoutUneven: condition LayoutUneven is True on the set (the planner, SQLOP-19).
	LayoutUneven bool
	// PlannerCanAct: spec.rebalance.enabled and condition RebalanceOff not True. Only then is an
	// uneven layout something a rebalance will fix, so only then are the per-member rules held
	// back by it (review of #54: nothing rebalances otherwise, and the gate would hold forever).
	PlannerCanAct bool
	// RecordedCopies are the copies per serving member from the groups' recorded placement
	// (status.placement); nil = none recorded. Uneven per layoutEven.
	RecordedCopies map[string]int
	// LastScaleEvent is the newest member added (activeSince) or removed (removedAt).
	LastScaleEvent time.Time
	// ScaleInProgress says why a scale event is running now (a member Joining or Draining); "" = none.
	ScaleInProgress string
}

// Finding is a rule that holds.
type Finding struct {
	Rule   string
	Member string // "" for set-wide rules
	Since  time.Time
	Text   string
}

// Result is the decision.
type Result struct {
	Recommended bool
	// Reason is the rule that fired (True), or why not (False).
	Reason  string
	Message string
	// Finding is the rule that holds, also when the cool-down, maxMembers or a running scale event
	// hold the recommendation back.
	Finding *Finding
	// KeepPrevious: the window is too short to judge (an operator restart, a leader change, no
	// member answered): a True condition is kept rather than replaced, so its Warning event is not
	// sent again when the rule holds once more.
	KeepPrevious bool
}

func withDefaults(in Inputs) Inputs {
	if in.MaxMembers <= 0 {
		in.MaxMembers = DefaultMaxMembers
	}
	if in.MaxCopiesPerMember <= 0 {
		in.MaxCopiesPerMember = DefaultMaxCopiesPerMember
	}
	if in.MaxDataVolumePercent <= 0 {
		in.MaxDataVolumePercent = DefaultMaxDataVolumePercent
	}
	return in
}

// run returns since when pred has held without a break, walking back from the newest tick: a tick
// where pred is false ends it; a tick where it cannot be judged (a member did not answer) is
// skipped, and a gap of more than MaxGap between judged ticks ends it. Zero = not now.
func run(now time.Time, ticks []Tick, pred func(Tick) (holds, known bool)) time.Time {
	var since time.Time
	next := now // the newest judged tick must be recent too
	for i := len(ticks) - 1; i >= 0; i-- {
		t := ticks[i]
		if next.Sub(t.At) > MaxGap {
			break
		}
		h, k := pred(t)
		if !k {
			continue
		}
		if !h {
			break
		}
		since, next = t.At, t.At
	}
	return since
}

func held(now, since time.Time, window time.Duration) bool {
	return !since.IsZero() && now.Sub(since) >= window
}

// setCPU is the CPU used by all expected members over the sum of their limits, in percent.
func setCPU(t Tick) (float64, bool) {
	if len(t.Expected) == 0 {
		return 0, false
	}
	var used, limit float64
	for _, n := range t.Expected {
		m, ok := t.Members[n]
		if !ok || !m.HasCPU || m.CPULimitCores <= 0 {
			return 0, false
		}
		used += m.CPUCores
		limit += m.CPULimitCores
	}
	return 100 * used / limit, true
}

func memberNames(t Tick) []string {
	out := make([]string, 0, len(t.Members))
	for n := range t.Members {
		out = append(out, n)
	}
	sort.Strings(out)
	return out
}

// perMember finds the member with the longest run of pred that is held for window.
func perMember(in Inputs, rule string, window time.Duration, pred func(Measure) (bool, bool), text func(Measure) string) *Finding {
	last := in.Ticks[len(in.Ticks)-1]
	var best *Finding
	for _, n := range memberNames(last) {
		since := run(in.Now, in.Ticks, func(t Tick) (bool, bool) {
			m, ok := t.Members[n]
			if !ok {
				return false, false
			}
			return pred(m)
		})
		if held(in.Now, since, window) && (best == nil || since.Before(best.Since)) {
			best = &Finding{Rule: rule, Member: n, Since: since, Text: text(last.Members[n])}
		}
	}
	return best
}

// layoutEven is THE even rule: each serving member's recorded copies within [floor(mean),
// ceil(mean)] (Draining and Drained members are already left out by recordedCopies). It is the
// rule #53 adds as an exported helper in internal/instanceset; once that lands this body becomes
// the one call to it, and nothing else here judges evenness.
func layoutEven(copies map[string]int) bool {
	if len(copies) < 2 {
		return true
	}
	sum := 0
	for _, c := range copies {
		sum += c
	}
	lo, hi := sum/len(copies), (sum+len(copies)-1)/len(copies)
	for _, c := range copies {
		if c < lo || c > hi {
			return false
		}
	}
	return true
}

// unevenRecorded says whether the recorded copies per serving member are uneven (layoutEven), and
// lists them for the message.
func unevenRecorded(copies map[string]int) (bool, string) {
	if copies == nil || layoutEven(copies) {
		return false, ""
	}
	names := make([]string, 0, len(copies))
	for n := range copies {
		names = append(names, n)
	}
	sort.Strings(names)
	out := make([]string, 0, len(names))
	for _, n := range names {
		out = append(out, fmt.Sprintf("%s %d", n, copies[n]))
	}
	return true, "recorded copies per member not within floor/ceil of the mean: " + strings.Join(out, ", ")
}

// Decide applies decision S6 to a set's window.
func Decide(in Inputs) Result {
	in = withDefaults(in)
	if len(in.Ticks) == 0 || in.Now.Sub(in.Ticks[len(in.Ticks)-1].At) > MaxGap || len(in.Ticks[len(in.Ticks)-1].Members) == 0 {
		return Result{Reason: ReasonNotMeasured, KeepPrevious: true, Message: "no recent sample of the members (none answered, or the operator started measuring only now); nothing is recommended or ruled out until they are measured again"}
	}
	last := in.Ticks[len(in.Ticks)-1]
	uneven, unevenWhy := false, ""
	if in.PlannerCanAct {
		uneven, unevenWhy = unevenRecorded(in.RecordedCopies)
		if in.LayoutUneven {
			uneven, unevenWhy = true, "condition LayoutUneven is True"
		}
	}

	var always, gated []*Finding
	if since := run(in.Now, in.Ticks, func(t Tick) (bool, bool) {
		p, ok := setCPU(t)
		return p > SetCPUPercent, ok
	}); held(in.Now, since, SetCPUWindow) {
		p, _ := setCPU(last)
		always = append(always, &Finding{Rule: RuleSetCPU, Since: since,
			Text: fmt.Sprintf("the members used %.0f%% of their CPU limits together, above %.0f%% for %s", p, SetCPUPercent, SetCPUWindow)})
	}
	if f := copiesFinding(in, last); f != nil {
		always = append(always, f)
	}
	if f := perMember(in, RuleMemberCPU, MemberCPUWindow, func(m Measure) (bool, bool) {
		p, ok := m.CPUPercent()
		return p > MemberCPUPercent, ok
	}, func(m Measure) string {
		p, _ := m.CPUPercent()
		return fmt.Sprintf("used %.0f%% of its CPU limit, above %.0f%% for %s", p, MemberCPUPercent, MemberCPUWindow)
	}); f != nil {
		gated = append(gated, f)
	}
	if f := perMember(in, RuleMemoryPressure, MemoryWindow, func(m Measure) (bool, bool) {
		return m.PLE < MinPLESeconds || m.GrantsPending > 0, m.PLE >= 0 && m.GrantsPending >= 0
	}, func(m Measure) string {
		return fmt.Sprintf("page life expectancy %d s (below %d s) or memory grants pending %d (above 0) for %s", m.PLE, MinPLESeconds, m.GrantsPending, MemoryWindow)
	}); f != nil {
		gated = append(gated, f)
	}
	if f := perMember(in, RuleDataVolume, 0, func(m Measure) (bool, bool) {
		return m.DataVolumePercent > float64(in.MaxDataVolumePercent), m.DataVolumePercent >= 0
	}, func(m Measure) string {
		return fmt.Sprintf("data volume %.0f%% full, above maxDataVolumePercent %d%%", m.DataVolumePercent, in.MaxDataVolumePercent)
	}); f != nil {
		// Never held back by the layout: moving copies off a full volume needs room elsewhere
		// first, and the planner refuses targets above maxDataVolumePercent anyway.
		always = append(always, f)
	}
	if f := perMember(in, RuleWorkerThreads, WorkersWindow, func(m Measure) (bool, bool) {
		p, ok := m.WorkersPercent()
		return p > WorkersPercent, ok
	}, func(m Measure) string {
		p, _ := m.WorkersPercent()
		return fmt.Sprintf("%d of %d worker threads in use (%.0f%%, above %.0f%%; %d running availability group work) for %s",
			m.Workers, m.MaxWorkers, p, WorkersPercent, m.HADRRequests, WorkersWindow)
	}); f != nil {
		gated = append(gated, f)
	}

	found := always
	if !uneven {
		found = append(found, gated...)
	}
	head := headroom(in, last)
	if len(found) == 0 {
		if len(gated) > 0 {
			return Result{Reason: ReasonLayoutUneven, Finding: gated[0], Message: fmt.Sprintf("%s; not recommended: the layout is uneven (%s) and the planner is on, so spreading the copies evenly may fix it. %s",
				describe(gated[0]), unevenWhy, head)}
		}
		if covered := in.Now.Sub(in.Ticks[0].At); covered < SetCPUWindow {
			// Headroom is a claim about every rule's window; before the longest one is measured it
			// is not known (review of #54).
			return Result{Reason: ReasonNotMeasured, KeepPrevious: true, Message: fmt.Sprintf("measured for %s of the %s the longest rule needs; no rule holds so far. %s",
				covered.Round(time.Minute), SetCPUWindow, head)}
		}
		return Result{Reason: ReasonHeadroom, Message: head}
	}
	f := found[0]
	what := describe(f)
	switch {
	case in.ScaleInProgress != "":
		return Result{Reason: ReasonScaleInProgress, Finding: f, Message: fmt.Sprintf("%s; not recommended while a scale event runs (%s). %s", what, in.ScaleInProgress, head)}
	case !in.LastScaleEvent.IsZero() && in.Now.Before(in.LastScaleEvent.Add(CoolDown)):
		return Result{Reason: ReasonCoolDown, Finding: f, Message: fmt.Sprintf("%s; not recommended before %s (2 h after the last scale event at %s). %s",
			what, in.LastScaleEvent.Add(CoolDown).UTC().Format(time.RFC3339), in.LastScaleEvent.UTC().Format(time.RFC3339), head)}
	case int32(in.Members) >= in.MaxMembers:
		return Result{Reason: ReasonMaxMembers, Finding: f, Message: fmt.Sprintf("%s; the set already has %d members, spec.scaleOut.maxMembers is %d. %s", what, in.Members, in.MaxMembers, head)}
	}
	return Result{Recommended: true, Reason: f.Rule, Finding: f, Message: fmt.Sprintf(
		"%s. Recommended: append one member to spec.members (%d now, maxMembers %d); the operator adds none by itself. %s", what, in.Members, in.MaxMembers, head)}
}

func copiesFinding(in Inputs, last Tick) *Finding {
	pred := func(t Tick) (bool, bool) {
		if len(t.Members) == 0 {
			return false, false
		}
		var sum int64
		for _, m := range t.Members {
			sum += m.Copies
		}
		return float64(sum)/float64(len(t.Members)) > float64(in.MaxCopiesPerMember), true
	}
	since := run(in.Now, in.Ticks, pred)
	if since.IsZero() {
		return nil
	}
	var sum int64
	for _, m := range last.Members {
		sum += m.Copies
	}
	return &Finding{Rule: RuleCopiesPerMember, Since: since, Text: fmt.Sprintf("%.1f copies per member on average, above maxCopiesPerMember %d",
		float64(sum)/float64(len(last.Members)), in.MaxCopiesPerMember)}
}

func describe(f *Finding) string {
	who := "the set"
	if f.Member != "" {
		who = "member " + f.Member
	}
	return fmt.Sprintf("%s: %s %s, since %s", f.Rule, who, f.Text, f.Since.UTC().Format(time.RFC3339))
}

// headroom states the current numbers against each rule.
func headroom(in Inputs, last Tick) string {
	var p []string
	if c, ok := setCPU(last); ok {
		p = append(p, fmt.Sprintf("set CPU %.0f%% of limits (rule %.0f%% for 60 min)", c, SetCPUPercent))
	} else {
		p = append(p, "set CPU not measured yet")
	}
	var busy, lowPLE, full, workers string
	var busyP, fullP, workersP float64 = -1, -1, -1
	var ple, grants int64 = math.MaxInt64, 0
	var copies int64
	for _, n := range memberNames(last) {
		m := last.Members[n]
		if c, ok := m.CPUPercent(); ok && c > busyP {
			busy, busyP = n, c
		}
		if m.PLE >= 0 && m.PLE < ple {
			lowPLE, ple = n, m.PLE
		}
		grants = max(grants, m.GrantsPending)
		if m.DataVolumePercent > fullP {
			full, fullP = n, m.DataVolumePercent
		}
		if w, ok := m.WorkersPercent(); ok && w > workersP {
			workers, workersP = n, w
		}
		copies += m.Copies
	}
	if busy != "" {
		p = append(p, fmt.Sprintf("busiest member %s %.0f%% (rule %.0f%% for 30 min)", busy, busyP, MemberCPUPercent))
	}
	if lowPLE != "" {
		p = append(p, fmt.Sprintf("lowest page life expectancy %d s on %s (rule below %d s)", ple, lowPLE, MinPLESeconds))
	}
	p = append(p, fmt.Sprintf("memory grants pending at most %d", grants))
	if n := len(last.Members); n > 0 {
		p = append(p, fmt.Sprintf("%.1f copies per member (max %d)", float64(copies)/float64(n), in.MaxCopiesPerMember))
	}
	if full != "" && fullP >= 0 {
		p = append(p, fmt.Sprintf("fullest data volume %.0f%% on %s (max %d%%)", fullP, full, in.MaxDataVolumePercent))
	}
	if workers != "" {
		p = append(p, fmt.Sprintf("most worker threads %.0f%% of max on %s (rule %.0f%%)", workersP, workers, WorkersPercent))
	}
	var noLimit []string
	for _, n := range memberNames(last) {
		if last.Members[n].CPULimitCores <= 0 {
			noLimit = append(noLimit, n)
		}
	}
	if len(noLimit) > 0 {
		p = append(p, "no CPU limit on "+strings.Join(noLimit, ", ")+" (the CPU rules are judged against limits only, so not for them)")
	}
	measured := in.Now.Sub(in.Ticks[0].At).Round(time.Minute)
	return fmt.Sprintf("Now: %s; measured over the last %s.", strings.Join(p, "; "), measured)
}
