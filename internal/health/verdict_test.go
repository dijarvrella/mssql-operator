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

package health

import (
	"encoding/csv"
	"fmt"
	"maps"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

var t0 = time.Date(2026, 12, 15, 15, 30, 0, 0, time.UTC)

// member is a window of a member with enough of everything to be judged; wait is its commit wait.
func member(ms, wait float64, sync ...string) Input {
	const writes = 6000
	return Input{LogWriteMs: ms, LogWrites: writes, WorkWrites: writes, WorkBytes: writes * 4096,
		CommitWaitMs: wait, CommitWaits: 200, SyncOn: sync, SyncKnown: true}
}

func TestJudge(t *testing.T) {
	// 2026-12-15 20:25Z, 30 s SQL-level sample: secondary log latency, log writes per second, commit
	// waits on a and on b itself. c was not sampled; it is given a's numbers.
	incident := func() map[string]Input {
		return map[string]Input{
			"a": {LogWriteMs: 1.6, LogWrites: 79 * 60, WorkWrites: 175 * 60, WorkBytes: 1 << 20, CommitWaitMs: 992, CommitWaits: 400, SyncOn: []string{"b", "c"}, SyncKnown: true},
			"b": {LogWriteMs: 8.0, LogWrites: 325 * 60, WorkWrites: 382 * 60, WorkBytes: 1 << 21, CommitWaitMs: 171, CommitWaits: 442, SyncOn: []string{"a", "c"}, SyncKnown: true},
			"c": {LogWriteMs: 1.6, LogWrites: 79 * 60, WorkWrites: 175 * 60, WorkBytes: 1 << 20, CommitWaitMs: 992, CommitWaits: 400, SyncOn: []string{"a", "b"}, SyncKnown: true},
		}
	}
	with := func(in map[string]Input, m string, f func(*Input)) map[string]Input {
		i := in[m]
		f(&i)
		in[m] = i
		return in
	}
	for _, c := range []struct {
		name string
		in   map[string]Input
		want string // kinds of a, b, c, d
		why  string // reason of b
		tier bool
	}{
		{"the incident: b is slow although it did 2.2x the work", incident(), "HSH", ReasonOutlierAndCommits, false},
		{"its work explains its latency", with(incident(), "b", func(i *Input) { i.WorkWrites = 175 * 60 * 6 }), "HBH", ReasonBusy, false},
		{"nobody waits", map[string]Input{"a": member(1.5, 5, "b", "c"), "b": member(9, 5, "a", "c"), "c": member(1.5, 5, "a", "b")}, "HsH", ReasonOutlier, false},
		{"b is asynchronous: a's and c's waits do not point at it", map[string]Input{"a": member(1.5, 400, "c"), "b": member(9, 5, "a", "c"), "c": member(1.5, 400, "a")}, "HsH", ReasonAmbiguous, false},
		{"only a waits, for b or c", map[string]Input{"a": member(1.5, 400, "b", "c"), "b": member(9, 5, "a", "c"), "c": member(1.5, 5, "a", "b")}, "HsH", ReasonAmbiguous, false},
		{"a's copies could not be read", with(incident(), "a", func(i *Input) { i.SyncKnown = false }), "HsH", ReasonAmbiguous, false},
		{"commits wait for b, its disk is fine", map[string]Input{"a": member(1.5, 400, "b", "c"), "b": member(1.6, 5, "a", "c"), "c": member(1.5, 400, "a", "b")}, "HsH", ReasonCommitsOnly, false},
		{"below the floor", map[string]Input{"a": member(0.8, 400, "b", "c"), "b": member(3.9, 5, "a", "c"), "c": member(0.8, 5, "a", "b")}, "HHH", "", false},
		{"between healthy and outlier", map[string]Input{"a": member(3, 5, "b"), "b": member(6, 5, "a"), "c": member(3, 5, "a")}, "HeH", "", false},
		{"a bursty tenant slows every member", map[string]Input{"a": member(15, 400, "b", "c"), "b": member(16, 400, "a", "c"), "c": member(14, 400, "a", "b")}, "eee", ReasonTier, true},
		{"all slow, one worst: still the tier", map[string]Input{"a": member(11, 400, "b", "c"), "b": member(60, 5, "a", "c"), "c": member(12, 400, "a", "b")}, "ese", ReasonTier, true},
		{"b is being seeded", with(incident(), "b", func(i *Input) { i.Excluded = excludedSeeding }), "UUU", excludedSeeding, false},
		{"b did not answer twice", with(incident(), "b", func(i *Input) { i.Missing = 2 }), "UUU", ReasonMissing, false},
		{"one lost reading is not enough to give up", with(incident(), "b", func(i *Input) { i.Missing = 1 }), "HSH", ReasonOutlierAndCommits, false},
		{"a host that stopped answering is not heard", with(with(incident(), "c", func(i *Input) { i.CommitWaits = 0 }), "a", func(i *Input) { i.Missing, i.SyncOn = 2, []string{"b"} }), "UUU", ReasonNoPeers, false},
		{"four members, one host without readings is not heard", map[string]Input{"a": func() Input { i := member(1.5, 400, "b"); i.Missing = 2; return i }(), "b": member(9, 5, "c"), "c": member(1.5, 5, "d"), "d": member(1.5, 5, "c")}, "UsHH", ReasonOutlier, false},
		{"hardly any log writes", with(incident(), "b", func(i *Input) { i.LogWrites = 99 }), "UUU", ReasonTooFew, false},
		{"two members: no median", map[string]Input{"a": member(1.5, 400, "b"), "b": member(9, 5, "a")}, "UU", ReasonNoPeers, false},
		{"four members, the waits leave one", map[string]Input{"a": member(1.5, 400, "b", "c"), "b": member(9, 5, "a"), "c": member(1.5, 5, "d"), "d": member(1.5, 400, "a", "b")}, "HSHH", ReasonOutlierAndCommits, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			got, tier := Judge(DefaultConfig(), c.in)
			kinds := ""
			for _, m := range slices.Sorted(maps.Keys(got)) {
				kinds += string(rune(got[m].Kind))
			}
			if kinds != c.want || got["b"].Reason != c.why || tier != c.tier {
				t.Errorf("windows %s reason %q tier %v, want %s %q %v (b: %+v)", kinds, got["b"].Reason, tier, c.want, c.why, c.tier, got["b"])
			}
		})
	}
}

// feed adds windows a minute apart and returns the verdict after each, as initials.
func feed(tr *Track, at *time.Time, windows string) string {
	out := make([]string, 0, len(windows))
	for _, k := range windows {
		*at = at.Add(time.Minute)
		tr.Add(DefaultConfig(), Kind(k), *at)
		out = append(out, string(tr.Verdict)[0:2])
	}
	return strings.Join(out, " ")
}

func TestTrack(t *testing.T) {
	for _, c := range []struct{ name, windows, want string }{
		{"four slow of five", "HSSHSS", "He He Su Su Su Sl"},
		{"one slow window is nothing", "HHSHHHH", "He He He He He He He"},
		{"two separate blips, five minutes apart", "SHHHHSHHHH", "He He He He He He He He He He"},
		{"busy is never Slow", "BBBBBB", "He Su Su Su Su Su"},
		{"suspect is never Slow", "ssssss", "He Su Su Su Su Su"},
		{"suspect until five clean windows", "ssHHHHH", "He Su Su Su Su Su He"},
		{"a lost window does not end Slow", "SSSSUHHHH", "He Su Su Sl Sl Sl Sl Sl Sl"},
		{"slow, then clean, then slow again", "SSSSHHHHHS", "He Su Su Sl Sl Sl Sl Sl Re Sl"},
		{"three unknown of five", "HHUUUHH", "He He He He Un Un He"},
		{"unknown while slow comes back Recovering at best", "SSSSUUUHH", "He Su Su Sl Sl Sl Un Un Re"},
		{"unknown while slow, still slow", "SSSSUUUsS", "He Su Su Sl Sl Sl Un Un Sl"},
		{"busy while recovering stays recovering", "SSSSHHHHHB", "He Su Su Sl Sl Sl Sl Sl Re Re"},
		{"slow while recovering is slow again", "SSSSHHHHHs", "He Su Su Sl Sl Sl Sl Sl Re Sl"},
		{"one unknown after leaving unknown", "HHUUUHHU", "He He He He Un Un He He"},
		{"three new unknown after leaving unknown", "HHUUUHHUUU", "He He He He Un Un He He He Un"},
	} {
		t.Run(c.name, func(t *testing.T) {
			at := t0
			if got := feed(NewTrack(at), &at, c.windows); got != c.want {
				t.Errorf("%s\n got %s\nwant %s", c.windows, got, c.want)
			}
		})
	}
	t.Run("Recovering lasts healthyFor", func(t *testing.T) {
		at := t0
		tr := NewTrack(at)
		feed(tr, &at, "SSSS"+"HHHHH")
		feed(tr, &at, strings.Repeat("H", 29))
		if tr.Verdict != Recovering {
			t.Fatalf("after 29 min: %s", tr.Verdict)
		}
		if feed(tr, &at, "H"); tr.Verdict != Healthy {
			t.Errorf("after 30 min: %s", tr.Verdict)
		}
	})
}

// disk is one recorded minute of the three data disks (node level, production, 1 min rates).
type disk struct {
	at                time.Time
	ms, writes, bytes map[string]float64
}

func load(t *testing.T, file string) []disk {
	t.Helper()
	f, err := os.Open("testdata/" + file)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	rows, err := csv.NewReader(f).ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	out := make([]disk, 0, len(rows))
	for _, r := range rows {
		v := make([]float64, len(r))
		for i := range r {
			if v[i], err = strconv.ParseFloat(r[i], 64); err != nil {
				t.Fatal(err)
			}
		}
		three := func(i int) map[string]float64 { return map[string]float64{"a": v[i], "b": v[i+1], "c": v[i+2]} }
		out = append(out, disk{at: time.Unix(int64(v[0]), 0).UTC(), ms: three(1), writes: three(4), bytes: three(7)})
	}
	return out
}

// replay feeds recorded minutes to the judge. Nobody recorded commit waits by the minute, so waiting
// says on which members they are assumed to wait; sync gives the copies at that time.
func replay(rows []disk, sync func(time.Time) map[string][]string, waiting string) (firstSlow map[string]time.Time, tierSlow []string) {
	cfg := DefaultConfig()
	cfg.TierLogWriteMs = 10 // node-level data: the default is for SQL Server's own latency
	tracks := map[string]*Track{"a": NewTrack(t0), "b": NewTrack(t0), "c": NewTrack(t0)}
	tier, firstSlow := TierTrack{}, map[string]time.Time{}
	for _, r := range rows {
		in := map[string]Input{}
		for m := range tracks {
			i := Input{LogWriteMs: r.ms[m], LogWrites: int64(r.writes[m] * 60), WorkWrites: int64(r.writes[m] * 60),
				WorkBytes: int64(r.bytes[m] * 60e6), SyncOn: sync(r.at)[m], SyncKnown: true}
			if strings.Contains(waiting, m) {
				i.CommitWaitMs, i.CommitWaits = 400, 500
			}
			in[m] = i
		}
		got, slow := Judge(cfg, in)
		bad := 0
		for m, tr := range tracks {
			tr.Add(cfg, got[m].Kind, r.at)
			if tr.Verdict == Slow && firstSlow[m].IsZero() {
				firstSlow[m] = r.at
			}
			if tr.Verdict == Slow || tr.Verdict == Suspect {
				bad++
			}
		}
		was := tier.Slow
		if tier.Add(cfg, slow, bad >= 2, r.at); tier.Slow && !was {
			tierSlow = append(tierSlow, r.at.Format("02 15:04"))
		}
	}
	return firstSlow, tierSlow
}

// 2026-12-15: every group had synchronous copies on both other members. b must be Slow well before
// the stall at 20:39Z, and nobody else ever.
func TestReplayIncident(t *testing.T) {
	all := map[string][]string{"a": {"b", "c"}, "b": {"a", "c"}, "c": {"a", "b"}}
	slow, tier := replay(load(t, "disk-1215.csv"), func(time.Time) map[string][]string { return all }, "abc")
	t.Logf("first Slow %v, tier slow at %v", slow, tier)
	stall := time.Date(2026, 12, 15, 20, 39, 0, 0, time.UTC)
	if b, ok := slow["b"]; !ok || b.After(stall.Add(-20*time.Minute)) || len(slow) != 1 {
		t.Errorf("first Slow = %v, want only b, at least 20 min before %s", slow, stall.Format("15:04"))
	}
}

// 2026-12-16/17: all three disks under load, up to 15 ms per write and more. b was asynchronous until
// 19:09Z on the 17th and again from 19:57Z. Whoever's commits are assumed to wait, nobody is Slow,
// and the spells of all three are reported as the tier's.
func TestReplayBusyDays(t *testing.T) {
	rows := load(t, "disk-1216.csv")
	back, out := time.Date(2026, 12, 17, 19, 9, 0, 0, time.UTC), time.Date(2026, 12, 17, 19, 57, 0, 0, time.UTC)
	sync := func(at time.Time) map[string][]string {
		if at.After(back) && at.Before(out) {
			return map[string][]string{"a": {"b", "c"}, "b": {"a", "c"}, "c": {"a", "b"}}
		}
		return map[string][]string{"a": {"c"}, "b": {"a", "c"}, "c": {"a"}}
	}
	for _, waiting := range []string{"", "a", "b", "c", "ab", "ac", "bc", "abc"} {
		t.Run(fmt.Sprintf("waiting %q", waiting), func(t *testing.T) {
			slow, tier := replay(rows, sync, waiting)
			t.Logf("%d tier spells: %v", len(tier), tier)
			if len(slow) != 0 {
				t.Errorf("called Slow: %v", slow)
			}
			if len(tier) == 0 || len(tier) > 10 {
				t.Errorf("%d tier spells in 32 hours, want a few", len(tier))
			}
		})
	}
}

func TestStalled(t *testing.T) {
	iv := func(ms, wait float64, sync ...string) Interval {
		return Interval{Valid: true, LogWriteMs: ms, LogWrites: 2000, CommitWaitMs: wait, CommitWaits: 100, SyncOn: sync}
	}
	lost := Interval{}
	// The waits of 2026-12-17 19:22:14Z; b's latency is its WRITELOG wait in that sample.
	stall := map[string]Interval{"a": iv(1.5, 109, "b", "c"), "b": iv(11.9, 5, "a", "c"), "c": iv(1.5, 155, "a", "b")}
	for _, c := range []struct {
		name string
		in   map[string]Interval
		want string
	}{
		{"recorded stall", stall, "b"},
		{"b asynchronous", map[string]Interval{"a": iv(1.5, 109, "c"), "b": stall["b"], "c": iv(1.5, 155, "a")}, ""},
		{"nobody waits", map[string]Interval{"a": iv(1.5, 20, "b", "c"), "b": stall["b"], "c": iv(1.5, 20, "a", "b")}, ""},
		{"all slow at once", map[string]Interval{"a": iv(14, 109, "b", "c"), "b": iv(16, 120, "a", "c"), "c": iv(15, 155, "a", "b")}, ""},
		// Dev T47: the whole set throttled; in this interval b is 4 x the others, who are slow too.
		{"one other is busy, the other fast", map[string]Interval{"a": iv(1.5, 150, "b", "c"), "b": iv(40, 120, "a", "c"), "c": iv(9, 155, "a", "b")}, "b"},
		{"the others are slow too", map[string]Interval{"a": iv(8, 109, "b", "c"), "b": iv(40, 120, "a", "c"), "c": iv(9, 155, "a", "b")}, ""},
		{"frozen node: no reading", map[string]Interval{"a": stall["a"], "b": lost, "c": stall["c"]}, ""},
	} {
		if got := strings.Join(stalled(c.in, DefaultConfig().TierLogWriteMs), ""); got != c.want {
			t.Errorf("%s: %q, want %q", c.name, got, c.want)
		}
	}
	// 19:22Z (two samples) and 19:56Z: two stalls within the hour, which 4 of 5 windows never see.
	var s Stalls
	at := time.Date(2026, 12, 17, 19, 22, 14, 0, time.UTC)
	if !s.Add(at) || s.Add(at.Add(14*time.Second)) || !s.Add(at.Add(34*time.Minute)) {
		t.Error("want a new stall, the same one, a new one")
	}
	if n := s.Count(at.Add(40 * time.Minute)); n != 2 {
		t.Errorf("count = %d, want 2", n)
	}
	if n := s.Count(at.Add(61 * time.Minute)); n != 1 {
		t.Errorf("count after an hour = %d, want 1", n)
	}
}
