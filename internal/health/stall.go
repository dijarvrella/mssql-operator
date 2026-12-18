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
	"slices"
	"time"
)

// Short stalls (SQLOP-48, not in design 19 yet: proposed, reported only). A disk that stops for
// seconds twice an hour never fills 4 of 5 one-minute windows, yet every stall holds the commits of
// every group with a synchronous copy there. 2026-12-17: b, back in the commit path from 19:09Z to
// 19:56Z, did this at 19:22Z and 19:56Z with acceptable averages in between. A stall is one 10 s
// interval in which the member's log writes were very slow, its peers' were not, and commits elsewhere
// waited. Two separate ones within an hour are reported. They do not change the verdict.
//
// The other members must be fast in that interval too, below the tier limit: when the whole set is
// slow, its members stall in turn, each one 4 x the others in some interval, and none of them is the
// cause (dev T47, 2026-12-18: a uniform throttle made a and c "stall" twice while TierSlow was set).
//
// The log write threshold is low on purpose: an average over 10 s hides most of a stop of one or two
// seconds behind the thousands of fast writes around it. In the 8 s sample of 19:22:14Z b's own
// WRITELOG wait averaged 12 ms (1.6 ms before and after) while commits on a and c waited 109 and
// 155 ms. The thresholds rest on that one night; b's secondary log latency was not recorded then.
const (
	stallLogWriteMs   = 10
	stallPeerRatio    = 4
	stallCommitWaitMs = 100
	stallMinWrites    = 20
	stallMinWaits     = 5
	// stallGap: stall intervals closer than this are one stall.
	stallGap = time.Minute
	// stallKeep and stallRepeated: this many stalls within this time are reported.
	stallKeep     = time.Hour
	stallRepeated = 2
)

// Interval is what one member did between two readings. Valid is false without a usable pair of
// readings: a frozen member's missed readings, and the first one after them, whose counters hold the
// whole freeze. That is what keeps the known 25 s node freezes out.
type Interval struct {
	Valid      bool
	LogWriteMs float64
	LogWrites  int64
	// CommitWaitMs and CommitWaits of the member as a primary host; SyncOn as in Input.
	CommitWaitMs float64
	CommitWaits  int64
	SyncOn       []string
}

// stalled returns the members that stalled in an interval. fastMs is the tier limit: when every
// other member is at or above it the tier is slow, not one member, and nothing is recorded. One
// busy peer does not hide a stall.
func stalled(iv map[string]Interval, fastMs float64) []string {
	var out []string
	for m, i := range iv {
		if !i.Valid || i.LogWrites < stallMinWrites || i.LogWriteMs < stallLogWriteMs {
			continue
		}
		var peers []float64
		waited := false
		for o, j := range iv {
			if o == m || !j.Valid {
				continue
			}
			if j.LogWrites >= stallMinWrites {
				peers = append(peers, j.LogWriteMs)
			}
			if j.CommitWaits >= stallMinWaits && j.CommitWaitMs >= stallCommitWaitMs {
				for _, s := range j.SyncOn {
					waited = waited || s == m
				}
			}
		}
		if waited && len(peers) >= 2 && slices.Min(peers) < fastMs && i.LogWriteMs >= stallPeerRatio*median(peers) {
			out = append(out, m)
		}
	}
	return out
}

// Stalls are a member's stalls of the last hour.
type Stalls struct {
	starts []time.Time
	last   time.Time
}

// Add records a stall interval and reports whether it began a new stall.
func (s *Stalls) Add(at time.Time) bool {
	begins := s.last.IsZero() || at.Sub(s.last) > stallGap
	s.last = at
	if begins {
		s.starts = append(s.starts, at)
	}
	return begins
}

// Count is how many stalls began within the last hour.
func (s *Stalls) Count(now time.Time) int {
	for len(s.starts) > 0 && now.Sub(s.starts[0]) > stallKeep {
		s.starts = s.starts[1:]
	}
	return len(s.starts)
}
