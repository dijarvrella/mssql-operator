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

import "time"

// sums are the counters' growth over one interval or one window.
type sums struct {
	secondary, primary, tempdb File
	// work: every log file of the member, whatever its role.
	work            File
	commit, logWait Wait
}

func (f *File) add(o File) {
	f.StallMs += o.StallMs
	f.Writes += o.Writes
	f.Bytes += o.Bytes
}

func (w *Wait) add(o Wait) { w.Ms += o.Ms; w.N += o.N }

func (s *sums) add(o sums) {
	s.secondary.add(o.secondary)
	s.primary.add(o.primary)
	s.tempdb.add(o.tempdb)
	s.work.add(o.work)
	s.commit.add(o.commit)
	s.logWait.add(o.logWait)
}

func avg(ms, n int64) float64 {
	if n <= 0 {
		return 0
	}
	return float64(ms) / float64(n)
}

func (f File) ms() float64 { return avg(f.StallMs, f.Writes) }
func (w Wait) ms() float64 { return avg(w.Ms, w.N) }

// between is the growth from one reading to the next. ok is false when the instance restarted in
// between. A file that is new, changed role or went backwards (its database was dropped and its id
// reused) is left out of this interval.
func between(a, b *Counters) (sums, bool) {
	var s sums
	if a == nil || a.Started != b.Started || b.Commit.N < a.Commit.N || b.LogWait.N < a.LogWait.N ||
		b.Commit.Ms < a.Commit.Ms || b.LogWait.Ms < a.LogWait.Ms {
		return s, false
	}
	for k, f := range b.Files {
		o, ok := a.Files[k]
		if !ok || o.Kind != f.Kind || f.Writes < o.Writes || f.StallMs < o.StallMs || f.Bytes < o.Bytes {
			continue
		}
		d := File{StallMs: f.StallMs - o.StallMs, Writes: f.Writes - o.Writes, Bytes: f.Bytes - o.Bytes}
		switch f.Kind {
		case "tempdb":
			s.tempdb.add(d)
			continue
		case "secondary":
			s.secondary.add(d)
		case "primary":
			s.primary.add(d)
		}
		s.work.add(d)
	}
	s.commit = Wait{Ms: b.Commit.Ms - a.Commit.Ms, N: b.Commit.N - a.Commit.N}
	s.logWait = Wait{Ms: b.LogWait.Ms - a.LogWait.Ms, N: b.LogWait.N - a.LogWait.N}
	return s, true
}

// memberState is what the runner remembers of one member.
type memberState struct {
	host   string
	last   *Counters
	lastAt time.Time
	// The open window: its growth and its intervals without a usable pair of readings.
	open    sums
	missing int
	// prev is the interval before the newest one.
	prev Interval
	// copies of its primaries on other members, as last read.
	copies   []Copy
	copiesAt time.Time
	// excluded as of the last window's end.
	excluded string

	track  *Track
	stalls Stalls
	// stallsReported: the event for repeated stalls was sent and they have not ended since.
	stallsReported bool
	// The last closed window.
	window   Window
	closed   sums
	windowAt time.Time
}

// reading records one reading (c == nil: it failed) and returns the interval that ends with it.
// maxGap is how old the previous reading may be.
func (s *memberState) reading(host string, c *Counters, at time.Time, maxGap time.Duration) (sums, bool) {
	prev, prevAt := s.last, s.lastAt
	if host != s.host {
		prev = nil // another pod: other counters
	}
	s.host, s.last, s.lastAt = host, c, at
	if c != nil && prev != nil && at.Sub(prevAt) <= maxGap {
		if d, ok := between(prev, c); ok {
			s.open.add(d)
			return d, true
		}
	}
	s.missing++
	return sums{}, false
}
