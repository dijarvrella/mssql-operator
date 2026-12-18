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

// Package health finds the SQL member whose disk is slow while its peers' are not, and whose slowness
// the commits of other members wait for (SQLOP-48, docs/design/19-slow-member.md section 2). It reads
// and reports: status.memberHealth, conditions, events and metrics. It sends no statement that changes
// anything and writes nothing but the set's status.
package health

import (
	"slices"
	"strings"
	"time"
)

// Config are the thresholds of a verdict (spec.slowMember; section 2.7).
type Config struct {
	// LogWriteFloorMs: below it a log write is never slow, whatever the peers do.
	LogWriteFloorMs float64
	// PeerRatio: a member is an outlier from this many times the median of the others.
	PeerRatio float64
	// CommitWaitMs: commits on a host wait from this average HADR_SYNC_COMMIT wait.
	CommitWaitMs float64
	// BusyRatio: a member writing more log than this many times the median of the others is busy.
	BusyRatio float64
	// TierLogWriteMs: when every member needs at least this much per log write, the tier is slow and
	// no member is singled out. Measured by SQL Server on its log files, not by the node on the disk:
	// the node's average also holds data files and tempdb and is a different scale. Provisional
	// (design 2.3): a healthy member had 1.6 ms, b 8.0 ms in the incident.
	TierLogWriteMs float64
	// SlowWindows of the last verdictWindows make the verdict Slow.
	SlowWindows int
	// HealthyFor is how long a member stays Recovering.
	HealthyFor time.Duration
}

// DefaultConfig are the starting values of design 2.7.
func DefaultConfig() Config {
	return Config{LogWriteFloorMs: 4, PeerRatio: 3, CommitWaitMs: 50, BusyRatio: 2, TierLogWriteMs: 5, SlowWindows: 4, HealthyFor: 30 * time.Minute}
}

const (
	// verdictWindows is how many windows a verdict looks at, keptWindows how many are kept.
	verdictWindows = 5
	keptWindows    = 10
	// minLogWrites and minCommitWaits per window: below them an average is noise, so it is no data.
	minLogWrites   = 100
	minCommitWaits = 20
	// maxMissing intervals without a reading in a window; more make it Unknown.
	maxMissing = 1
	// healthyRatio: below this many times the peers' median a member's log writes are healthy.
	healthyRatio = 1.5
)

// Kind is the class of one member's window, as the letter kept in status.
type Kind byte

// The kinds of a window.
const (
	WindowHealthy Kind = 'H'
	// WindowElevated: slower than the peers but no outlier, and nobody's commits point at it.
	WindowElevated Kind = 'e'
	// WindowBusy: an outlier that its own extra work explains. Counts as Suspect, never as Slow.
	WindowBusy    Kind = 'B'
	WindowSuspect Kind = 's'
	WindowSlow    Kind = 'S'
	WindowUnknown Kind = 'U'
)

func (k Kind) suspicious() bool { return k == WindowSlow || k == WindowSuspect || k == WindowBusy }

// Reasons of a window.
const (
	ReasonOutlierAndCommits = "SlowAndCommitsWait"
	ReasonOutlier           = "SlowNobodyWaits"
	ReasonAmbiguous         = "SlowCommitsPointAtSeveral"
	ReasonCommitsOnly       = "CommitsWaitDiskNotSlow"
	ReasonBusy              = "Busy"
	ReasonTier              = "TierSlow"
	ReasonMissing           = "NoReading"
	ReasonTooFew            = "TooFewLogWrites"
	ReasonNoPeers           = "NoPeers"
)

// Input is what one member did in one window.
type Input struct {
	// Missing counts the intervals without a usable reading; Excluded says why the window must not be
	// judged (the member is being seeded or restored onto), "" = judge it.
	Missing  int
	Excluded string
	// LogWriteMs and LogWrites: average write latency and count on the log files of the member's
	// secondary copies, which is what a primary elsewhere waits for.
	LogWriteMs float64
	LogWrites  int64
	// WorkWrites and WorkBytes: log writes and bytes of every database of the member.
	WorkWrites, WorkBytes int64
	// CommitWaitMs and CommitWaits: HADR_SYNC_COMMIT on the member as a primary host.
	CommitWaitMs float64
	CommitWaits  int64
	// SyncOn are the members that hold a connected synchronous copy of one of its primaries.
	// SyncKnown is false when that could not be read.
	SyncOn    []string
	SyncKnown bool
}

// Window is the judgement of one member's window.
type Window struct {
	Kind         Kind
	Reason       string
	LogWriteMs   float64
	PeerMedianMs float64
	Ratio        float64
	WorkRatio    float64
	// ImplicatedBy are the hosts whose commit waits point at this member, with their average wait.
	ImplicatedBy map[string]float64
}

func median(v []float64) float64 {
	if len(v) == 0 {
		return 0
	}
	s := slices.Sorted(slices.Values(v))
	if n := len(s); n%2 == 0 {
		return (s[n/2-1] + s[n/2]) / 2
	}
	return s[len(s)/2]
}

// Judge classifies one window of every member of a set, and says whether the whole tier is slow:
// at least two members judged and every one of them above TierLogWriteMs.
func Judge(cfg Config, in map[string]Input) (map[string]Window, bool) {
	out := map[string]Window{}
	var judged []string
	for m, i := range in {
		w := Window{Kind: WindowUnknown, LogWriteMs: i.LogWriteMs}
		switch {
		case i.Excluded != "":
			w.Reason = i.Excluded
		case i.Missing > maxMissing:
			w.Reason = ReasonMissing
		case i.LogWrites < minLogWrites:
			w.Reason = ReasonTooFew
		default:
			judged = append(judged, m)
		}
		out[m] = w
	}
	tier := len(judged) >= 2
	for _, m := range judged {
		tier = tier && in[m].LogWriteMs >= cfg.TierLogWriteMs
	}
	outlier := map[string]bool{}
	for _, m := range judged {
		w := out[m]
		var lat, writes, size []float64
		for _, o := range judged {
			if o != m {
				lat, writes, size = append(lat, in[o].LogWriteMs), append(writes, float64(in[o].WorkWrites)), append(size, float64(in[o].WorkBytes))
			}
		}
		if len(lat) < 2 {
			w.Reason = ReasonNoPeers // one peer cannot say which of the two is the odd one
			out[m] = w
			continue
		}
		w.PeerMedianMs = median(lat)
		w.Ratio = w.LogWriteMs / max(w.PeerMedianMs, 0.1)
		w.WorkRatio = max(float64(in[m].WorkWrites)/max(median(writes), 1), float64(in[m].WorkBytes)/max(median(size), 1))
		outlier[m] = w.LogWriteMs >= max(cfg.LogWriteFloorMs, cfg.PeerRatio*w.PeerMedianMs)
		out[m] = w
	}
	culprit, hosts := implicated(cfg, in, outlier)
	for _, m := range judged {
		w := out[m]
		if w.Reason == ReasonNoPeers {
			continue
		}
		if m == culprit {
			w.ImplicatedBy = hosts
		}
		w.Kind, w.Reason = classify(cfg, w, outlier[m], m == culprit, len(hosts) > 0, tier)
		out[m] = w
	}
	return out, tier
}

func classify(cfg Config, w Window, outlier, culprit, impact, tier bool) (Kind, string) {
	// The member's extra work explains its latency: it writes over BusyRatio times as much as the
	// others, and its latency is not further from theirs than its work is.
	busy := w.WorkRatio > cfg.BusyRatio && w.Ratio <= w.WorkRatio
	switch {
	case outlier && tier:
		return WindowSuspect, ReasonTier
	case outlier && busy:
		return WindowBusy, ReasonBusy
	case outlier && culprit:
		return WindowSlow, ReasonOutlierAndCommits
	case outlier && impact:
		return WindowSuspect, ReasonAmbiguous
	case outlier:
		return WindowSuspect, ReasonOutlier
	case tier:
		return WindowElevated, ReasonTier
	case culprit:
		return WindowSuspect, ReasonCommitsOnly
	case w.LogWriteMs < cfg.LogWriteFloorMs || w.Ratio < healthyRatio:
		return WindowHealthy, ""
	}
	return WindowElevated, ""
}

// implicated finds the one member that every host with waiting commits keeps synchronous copies on
// (section 2.3 T), and those hosts with their waits. "" when the waits point at several members or at
// none; hosts is non-empty whenever some host's commits wait.
//
// A host whose own log writes are an outlier is not heard: its commits wait for its own disk too. On
// 2026-12-15 20:25Z b's own primaries waited 171 ms while a's waited 992 ms; with b heard as a host
// the waits would have pointed at nobody (b cannot be a copy of its own primaries).
func implicated(cfg Config, in map[string]Input, outlier map[string]bool) (string, map[string]float64) {
	hosts := map[string]float64{}
	var common []string
	for _, p := range slices.Sorted(mapKeys(in)) {
		i := in[p]
		if outlier[p] || i.Missing > maxMissing || i.CommitWaits < minCommitWaits || i.CommitWaitMs < cfg.CommitWaitMs {
			continue
		}
		targets := i.SyncOn
		if !i.SyncKnown {
			targets = nil
		}
		if len(hosts) == 0 {
			common = slices.Clone(targets)
		} else {
			common = slices.DeleteFunc(common, func(m string) bool { return !slices.Contains(targets, m) })
		}
		hosts[p] = i.CommitWaitMs
	}
	if len(common) != 1 {
		return "", hosts
	}
	return common[0], hosts
}

func mapKeys[V any](m map[string]V) func(func(string) bool) {
	return func(yield func(string) bool) {
		for k := range m {
			if !yield(k) {
				return
			}
		}
	}
}

// Verdict of a member over its last windows (section 2.4).
type Verdict string

// The verdicts.
const (
	Healthy    Verdict = "Healthy"
	Suspect    Verdict = "Suspect"
	Slow       Verdict = "Slow"
	Recovering Verdict = "Recovering"
	Unknown    Verdict = "Unknown"
)

// Verdicts lists every verdict (the label values of sqlop_member_health).
var Verdicts = []Verdict{Healthy, Suspect, Slow, Recovering, Unknown}

// Track is one member's verdict and its last windows, newest last.
type Track struct {
	Verdict Verdict
	Since   time.Time
	Windows []Kind
	// WasSlow: the member was Slow or Recovering when it became Unknown. It must still prove
	// HealthyFor; a gap in the readings does not make a slow disk healthy.
	WasSlow bool
	// known counts the windows since the member left Unknown, until there are verdictWindows of
	// them (0 = more than that). Only those windows can send it back to Unknown: the unknown
	// windows from before must not count twice.
	known int
}

// NewTrack starts a member as Healthy.
func NewTrack(at time.Time) *Track { return &Track{Verdict: Healthy, Since: at} }

func (t *Track) set(v Verdict, at time.Time) {
	if t.Verdict != v {
		t.Verdict, t.Since = v, at
	}
}

// String is the last verdictWindows windows, newest last.
func (t *Track) String() string {
	var b strings.Builder
	for _, k := range t.last() {
		b.WriteByte(byte(k))
	}
	return b.String()
}

func (t *Track) last() []Kind { return t.Windows[max(0, len(t.Windows)-verdictWindows):] }

func (t *Track) count(f func(Kind) bool) int {
	n := 0
	for _, k := range t.last() {
		if f(k) {
			n++
		}
	}
	return n
}

// SlowWindows is how many of the last windows were Slow.
func (t *Track) SlowWindows() int { return t.count(func(k Kind) bool { return k == WindowSlow }) }

// Add records a window and moves the verdict.
func (t *Track) Add(cfg Config, k Kind, at time.Time) {
	t.Windows = append(t.Windows, k)
	if n := len(t.Windows); n > keptWindows {
		t.Windows = slices.Clone(t.Windows[n-keptWindows:])
	}
	if t.Verdict == Unknown {
		t.leaveUnknown(at)
		return
	}
	unknown := t.count(func(k Kind) bool { return k == WindowUnknown })
	if t.known > 0 {
		if t.known++; t.known >= verdictWindows {
			t.known = 0
		} else {
			unknown = 0
			for _, w := range t.Windows[len(t.Windows)-t.known:] {
				if w == WindowUnknown {
					unknown++
				}
			}
		}
	}
	if unknown >= 3 {
		t.WasSlow = t.Verdict == Slow || t.Verdict == Recovering
		t.set(Unknown, at)
		return
	}
	suspicious := t.count(Kind.suspicious)
	// clean: a full set of windows, all known, none suspicious.
	clean := len(t.last()) == verdictWindows && suspicious == 0 && unknown == 0
	if t.SlowWindows() >= cfg.SlowWindows {
		t.set(Slow, at)
		return
	}
	switch t.Verdict {
	case Healthy:
		if suspicious >= 2 {
			t.set(Suspect, at)
		}
	case Suspect:
		if clean {
			t.set(Healthy, at)
		}
	case Slow:
		if clean {
			t.set(Recovering, at)
		}
	case Recovering:
		switch {
		// Busy is explained by the member's own work: it does not make a recovering disk slow again.
		case k == WindowSlow || k == WindowSuspect:
			t.set(Slow, at)
		case at.Sub(t.Since) >= cfg.HealthyFor:
			t.set(Healthy, at)
		}
	}
}

// leaveUnknown: two known windows in a row decide.
func (t *Track) leaveUnknown(at time.Time) {
	n := len(t.Windows)
	if n < 2 || t.Windows[n-1] == WindowUnknown || t.Windows[n-2] == WindowUnknown {
		return
	}
	bad := t.Windows[n-1].suspicious() || t.Windows[n-2].suspicious()
	switch {
	case bad && t.WasSlow:
		t.set(Slow, at)
	case t.WasSlow:
		t.set(Recovering, at)
	case bad:
		t.set(Suspect, at)
	default:
		t.set(Healthy, at)
	}
	t.WasSlow, t.known = false, 2
}

// TierTrack is the set's own state: TierSlow while the whole tier is slow, or while two members are
// Slow or Suspect at once (then no single one may be acted on).
type TierTrack struct {
	Slow    bool
	Since   time.Time
	windows []bool
	// lastBad is the end of the last bad window. The state ends HealthyFor after it, not at the first
	// good spell: the load of 2026-12-16/17 went over and under the limit some 60 times in 32 hours.
	lastBad time.Time
}

// Add records one window of the set. several: two or more members are Slow or Suspect.
func (t *TierTrack) Add(cfg Config, tier, several bool, at time.Time) {
	t.windows = append(t.windows, tier || several)
	if n := len(t.windows); n > verdictWindows {
		t.windows = slices.Clone(t.windows[n-verdictWindows:])
	}
	if tier || several {
		t.lastBad = at
	}
	n := 0
	for _, w := range t.windows {
		if w {
			n++
		}
	}
	switch {
	case !t.Slow && n >= cfg.SlowWindows:
		t.Slow, t.Since = true, at
	case t.Slow && at.Sub(t.lastBad) >= cfg.HealthyFor:
		t.Slow, t.Since = false, at
	}
}
