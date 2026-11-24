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
	"strings"
	"testing"
	"time"
)

var t0 = time.Date(2026, 11, 24, 12, 0, 0, 0, time.UTC)

// quiet is a member with headroom on every rule: 1 core limit, 20% used, PLE 5000 s, no grants,
// 10 copies, 40% data volume, 50 of 576 workers.
func quiet() Measure {
	return Measure{CPUCores: 0.2, HasCPU: true, CPULimitCores: 1, PLE: 5000, Copies: 10, Workers: 50, MaxWorkers: 576, DataVolumePercent: 40}
}

// series builds one tick per minute for the last `minutes` minutes up to now (inclusive), members
// a, b, c from fn (nil = quiet).
func series(now time.Time, minutes int, fn func(i int, member string, m *Measure)) []Tick {
	var out []Tick
	for i := minutes; i >= 0; i-- {
		t := Tick{At: now.Add(-time.Duration(i) * time.Minute), Members: map[string]Measure{}, Expected: []string{"a", "b", "c"}}
		for _, n := range []string{"a", "b", "c"} {
			m := quiet()
			if fn != nil {
				fn(i, n, &m)
			}
			t.Members[n] = m
		}
		out = append(out, t)
	}
	return out
}

func decide(ticks []Tick, mut func(*Inputs)) Result {
	in := Inputs{Now: ticks[len(ticks)-1].At, Ticks: ticks, Members: 3}
	if mut != nil {
		mut(&in)
	}
	return Decide(in)
}

func TestSetCPUNeedsItsWholeWindow(t *testing.T) {
	hot := func(_ int, _ string, m *Measure) { m.CPUCores = 0.7 } // 70% of the limits together
	r := decide(series(t0, 60, hot), nil)
	if !r.Recommended || r.Reason != RuleSetCPU || !strings.Contains(r.Message, "70%") {
		t.Fatalf("60 min above 65%%: %+v", r)
	}
	if r := decide(series(t0, 59, hot), nil); r.Recommended || r.Reason != ReasonNotMeasured || !r.KeepPrevious {
		t.Fatalf("59 min is not the window, and not headroom either: %+v", r)
	}
	// One minute at 60% in the middle breaks the run.
	r = decide(series(t0, 60, func(i int, n string, m *Measure) {
		m.CPUCores = 0.7
		if i == 30 {
			m.CPUCores = 0.6
		}
	}), nil)
	if r.Recommended {
		t.Fatalf("a dip resets the window: %+v", r)
	}
	// A gap longer than MaxGap breaks it too.
	ticks := series(t0, 60, hot)
	ticks = append(ticks[:20], ticks[25:]...)
	if r := decide(ticks, nil); r.Recommended {
		t.Fatalf("a 5 min gap resets the window: %+v", r)
	}
	// A member that did not answer in a tick: the set-wide figure is unknown there, and the tick
	// is skipped, not a reset (review of #54).
	ticks = series(t0, 60, hot)
	delete(ticks[10].Members, "b")
	if r := decide(ticks, nil); !r.Recommended || r.Reason != RuleSetCPU {
		t.Fatalf("one missing tick does not reset the window: %+v", r)
	}
	// Unknown for longer than MaxGap: the known ticks are too far apart, the run ends there.
	ticks = series(t0, 60, hot)
	for i := 10; i < 15; i++ {
		delete(ticks[i].Members, "b")
	}
	if r := decide(ticks, nil); r.Recommended {
		t.Fatalf("5 unknown ticks in a row are a gap: %+v", r)
	}
}

func TestPerMemberRuleSkipsAMissingTick(t *testing.T) {
	ticks := series(t0, 30, func(_ int, n string, m *Measure) {
		if n == "a" {
			m.CPUCores = 0.85
		}
	})
	delete(ticks[15].Members, "a")
	if r := decide(ticks, nil); !r.Recommended || r.Reason != RuleMemberCPU {
		t.Fatalf("a missed one tick of 30 min above 80%%: %+v", r)
	}
}

func TestMemberCPUOnlyWithAnEvenLayout(t *testing.T) {
	hotA := func(_ int, n string, m *Measure) {
		if n == "a" {
			m.CPUCores = 0.85
		}
	}
	r := decide(series(t0, 30, hotA), nil)
	if !r.Recommended || r.Reason != RuleMemberCPU || r.Finding.Member != "a" {
		t.Fatalf("a above 80%% for 30 min: %+v", r)
	}
	if r := decide(series(t0, 29, hotA), nil); r.Recommended {
		t.Fatalf("29 min: %+v", r)
	}
	r = decide(series(t0, 30, hotA), func(in *Inputs) { in.LayoutUneven, in.PlannerCanAct = true, true })
	if r.Recommended || r.Reason != ReasonLayoutUneven || !strings.Contains(r.Message, "LayoutUneven is True") {
		t.Fatalf("an uneven layout (condition) holds a per-member rule back: %+v", r)
	}
	// The groups' recorded placement outside [floor, ceil] of the mean counts as uneven too.
	uneven := map[string]int{"a": 14, "b": 10, "c": 10}
	r = decide(series(t0, 30, hotA), func(in *Inputs) { in.RecordedCopies, in.PlannerCanAct = uneven, true })
	if r.Recommended || r.Reason != ReasonLayoutUneven || !strings.Contains(r.Message, "a 14") {
		t.Fatalf("recorded copies uneven: %+v", r)
	}
	// Even recorded placement: the rule counts.
	if r := decide(series(t0, 30, hotA), func(in *Inputs) {
		in.RecordedCopies, in.PlannerCanAct = map[string]int{"a": 11, "b": 10, "c": 10}, true
	}); !r.Recommended {
		t.Fatalf("recorded copies even: %+v", r)
	}
	// Uneven, but nothing will rebalance (spec.rebalance off, or RebalanceOff True): no gate.
	if r := decide(series(t0, 30, hotA), func(in *Inputs) { in.RecordedCopies, in.LayoutUneven = uneven, true }); !r.Recommended || r.Reason != RuleMemberCPU {
		t.Fatalf("uneven with the planner off must not hold the rule back forever: %+v", r)
	}
}

func TestDataVolumeIsNeverGated(t *testing.T) {
	r := decide(series(t0, 1, func(_ int, n string, m *Measure) {
		if n == "c" {
			m.DataVolumePercent = 90
		}
	}), func(in *Inputs) { in.LayoutUneven, in.PlannerCanAct = true, true })
	if !r.Recommended || r.Reason != RuleDataVolume || r.Finding.Member != "c" {
		t.Fatalf("uneven layout and a full data volume: %+v", r)
	}
}

func TestMemoryPressure(t *testing.T) {
	for name, fn := range map[string]func(int, string, *Measure){
		"ple":    func(_ int, n string, m *Measure) { m.PLE = map[bool]int64{true: 200, false: 5000}[n == "b"] },
		"grants": func(_ int, n string, m *Measure) { m.GrantsPending = map[bool]int64{true: 1, false: 0}[n == "b"] },
	} {
		r := decide(series(t0, 30, fn), nil)
		if !r.Recommended || r.Reason != RuleMemoryPressure || r.Finding.Member != "b" {
			t.Fatalf("%s: %+v", name, r)
		}
		if r := decide(series(t0, 29, fn), nil); r.Recommended {
			t.Fatalf("%s for 29 min: %+v", name, r)
		}
	}
	// PLE unknown (-1): never judged.
	if r := decide(series(t0, 40, func(_ int, _ string, m *Measure) { m.PLE = -1 }), nil); r.Recommended {
		t.Fatalf("unknown PLE: %+v", r)
	}
}

func TestCopiesPerMemberAndDataVolume(t *testing.T) {
	r := decide(series(t0, 1, func(_ int, _ string, m *Measure) { m.Copies = 101 }), nil)
	if !r.Recommended || r.Reason != RuleCopiesPerMember {
		t.Fatalf("101 copies per member, default max 100: %+v", r)
	}
	r = decide(series(t0, 1, func(_ int, _ string, m *Measure) { m.Copies = 11 }), func(in *Inputs) { in.MaxCopiesPerMember = 10 })
	if !r.Recommended || r.Reason != RuleCopiesPerMember {
		t.Fatalf("spec.rebalance.maxCopiesPerMember 10: %+v", r)
	}
	full := func(_ int, n string, m *Measure) {
		if n == "c" {
			m.DataVolumePercent = 80
		}
	}
	r = decide(series(t0, 1, full), nil)
	if !r.Recommended || r.Reason != RuleDataVolume || r.Finding.Member != "c" {
		t.Fatalf("c 80%% full, default max 75%%: %+v", r)
	}
	if r := decide(series(t0, 1, full), func(in *Inputs) { in.MaxDataVolumePercent = 85 }); r.Recommended {
		t.Fatalf("maxDataVolumePercent 85: %+v", r)
	}
}

func TestWorkerThreads(t *testing.T) {
	busy := func(_ int, n string, m *Measure) {
		if n == "a" {
			m.Workers, m.HADRRequests = 450, 120 // 78% of 576
		}
	}
	r := decide(series(t0, 10, busy), nil)
	if !r.Recommended || r.Reason != RuleWorkerThreads || !strings.Contains(r.Message, "120 running availability group work") {
		t.Fatalf("workers above 70%% for 10 min: %+v", r)
	}
	if r := decide(series(t0, 9, busy), nil); r.Recommended {
		t.Fatalf("9 min: %+v", r)
	}
}

func TestCoolDownCapAndScaleInProgress(t *testing.T) {
	hot := series(t0, 60, func(_ int, _ string, m *Measure) { m.CPUCores = 0.7 })
	r := decide(hot, func(in *Inputs) { in.LastScaleEvent = t0.Add(-time.Hour) })
	if r.Recommended || r.Reason != ReasonCoolDown || r.Finding == nil || r.Finding.Rule != RuleSetCPU || !strings.Contains(r.Message, "2026-11-24T13:00:00Z") {
		t.Fatalf("1 h after a scale event: %+v", r)
	}
	if r := decide(hot, func(in *Inputs) { in.LastScaleEvent = t0.Add(-2 * time.Hour) }); !r.Recommended {
		t.Fatalf("2 h after a scale event: %+v", r)
	}
	r = decide(hot, func(in *Inputs) { in.Members, in.MaxMembers = 5, 5 })
	if r.Recommended || r.Reason != ReasonMaxMembers {
		t.Fatalf("at maxMembers: %+v", r)
	}
	if r := decide(hot, func(in *Inputs) { in.Members = 16 }); r.Recommended || r.Reason != ReasonMaxMembers {
		t.Fatalf("default maxMembers 16: %+v", r)
	}
	r = decide(hot, func(in *Inputs) { in.ScaleInProgress = dJoining })
	if r.Recommended || r.Reason != ReasonScaleInProgress || !strings.Contains(r.Message, dJoining) {
		t.Fatalf("scale event running: %+v", r)
	}
}

func TestHeadroomAndNotMeasured(t *testing.T) {
	r := decide(series(t0, 90, nil), nil)
	if r.Recommended || r.Reason != ReasonHeadroom {
		t.Fatalf("%+v", r)
	}
	for _, want := range []string{"set CPU 20% of limits", "busiest member", "lowest page life expectancy 5000 s", "10.0 copies per member (max 100)",
		"fullest data volume 40%", "most worker threads 9% of max", "measured over the last 1h30m0s"} {
		if !strings.Contains(r.Message, want) {
			t.Errorf("headroom message lacks %q: %s", want, r.Message)
		}
	}
	if r := Decide(Inputs{Now: t0}); r.Reason != ReasonNotMeasured || !r.KeepPrevious {
		t.Fatalf("no ticks: %+v", r)
	}
	// Just after a restart or a leader change: a few quiet minutes are not headroom.
	r = decide(series(t0, 0, nil), nil)
	if r.Reason != ReasonNotMeasured || !r.KeepPrevious || strings.Contains(r.Message, "measured over the last 0s") {
		t.Fatalf("an empty window: %+v", r)
	}
	if r := decide(series(t0, 5, nil), nil); r.Reason != ReasonNotMeasured || !strings.Contains(r.Message, "measured for 5m0s of the 1h0m0s") {
		t.Fatalf("5 min measured: %+v", r)
	}
	// Nobody answered in the newest tick.
	ticks := series(t0, 90, nil)
	ticks[len(ticks)-1].Members = map[string]Measure{}
	if r := decide(ticks, nil); r.Reason != ReasonNotMeasured || !r.KeepPrevious {
		t.Fatalf("no member answered: %+v", r)
	}
	// Members without a CPU limit are named, not judged.
	r = decide(series(t0, 90, func(_ int, n string, m *Measure) {
		if n == "b" {
			m.CPULimitCores = 0
		}
	}), nil)
	if r.Reason != ReasonHeadroom || !strings.Contains(r.Message, "no CPU limit on b") {
		t.Fatalf("no CPU limit: %+v", r)
	}
	if r := Decide(Inputs{Now: t0.Add(10 * time.Minute), Ticks: series(t0, 5, nil), Members: 3}); r.Reason != ReasonNotMeasured {
		t.Fatalf("stale ticks: %+v", r)
	}
}

func TestWindowCPUFromCounters(t *testing.T) {
	w := &Window{Keep: 10 * time.Minute}
	m := w.Measure("a", "10.0.0.1", Raw{ProcessCPUms: 1000, Ticks: 100000}, 1)
	if m.HasCPU {
		t.Fatal("the first reading has no CPU")
	}
	m = w.Measure("a", "10.0.0.1", Raw{ProcessCPUms: 31000, Ticks: 160000}, 1) // 30 s CPU in 60 s
	if !m.HasCPU || m.CPUCores != 0.5 {
		t.Fatalf("%+v", m)
	}
	if p, ok := m.CPUPercent(); !ok || p != 50 {
		t.Fatalf("%v %v", p, ok)
	}
	if m := w.Measure("a", "10.0.0.1", Raw{ProcessCPUms: 10, Ticks: 50}, 1); m.HasCPU {
		t.Fatal("a restart (counters lower) has no CPU")
	}
	if m := w.Measure("a", "10.0.0.2", Raw{ProcessCPUms: 99999, Ticks: 999999}, 1); m.HasCPU {
		t.Fatal("a new pod (address changed) has no CPU")
	}
	if _, ok := (Measure{HasCPU: true, CPUCores: 1}).CPUPercent(); ok {
		t.Fatal("no limit: no percentage")
	}
	for i := range 15 {
		w.Add(Tick{At: t0.Add(time.Duration(i) * time.Minute)})
	}
	if len(w.Ticks) != 11 || !w.Ticks[0].At.Equal(t0.Add(4*time.Minute)) {
		t.Fatalf("keep 10 min: %d ticks from %s", len(w.Ticks), w.Ticks[0].At)
	}
	w.Measure("b", "10.0.0.3", Raw{ProcessCPUms: 1, Ticks: 1}, 1)
	w.Prune(map[string]bool{"a": true})
	if _, ok := w.prev["b"]; ok || len(w.prev) != 1 {
		t.Fatalf("a removed member's reading is pruned: %+v", w.prev)
	}
}
