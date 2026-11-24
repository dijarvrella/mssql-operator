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
	"time"
)

// Measure is one member's numbers at one tick.
type Measure struct {
	// CPUCores is the CPU SQL Server used since the previous sample, in cores; HasCPU is false for
	// the first sample after a start, a restart or a new pod (no previous reading to compare).
	CPUCores float64
	HasCPU   bool
	// CPULimitCores is the member's CPU limit (its resources, else the set's); 0 = no limit.
	CPULimitCores     float64
	PLE               int64
	GrantsPending     int64
	Copies            int64
	Workers           int64
	MaxWorkers        int64
	HADRRequests      int64
	DataVolumePercent float64
}

// CPUPercent is the CPU used as a percentage of the limit (ok false without a reading or a limit).
func (m Measure) CPUPercent() (float64, bool) {
	if !m.HasCPU || m.CPULimitCores <= 0 {
		return 0, false
	}
	return 100 * m.CPUCores / m.CPULimitCores, true
}

// WorkersPercent is the worker threads in use as a percentage of max worker threads.
func (m Measure) WorkersPercent() (float64, bool) {
	if m.MaxWorkers <= 0 {
		return 0, false
	}
	return 100 * float64(m.Workers) / float64(m.MaxWorkers), true
}

// Tick is one sampling pass over a set: every member that answered.
type Tick struct {
	At      time.Time
	Members map[string]Measure
	// Expected are the members that were to be sampled (Active members with a pod IP); a member
	// missing from Members did not answer.
	Expected []string
}

// Window keeps a set's ticks for Keep (the longest rule window plus margin) in memory. A restart
// of the operator starts it empty: no rule fires before its window is measured again.
type Window struct {
	Keep  time.Duration
	Ticks []Tick
	prev  map[string]prevRaw
}

type prevRaw struct {
	host string
	raw  Raw
}

// DefaultKeep holds the 60 min CPU window, the 2 h cool-down is read from the set's status.
const DefaultKeep = 75 * time.Minute

// cpuCores is the CPU used between two readings of the same instance, in cores.
func cpuCores(prev, cur Raw) (float64, bool) {
	dt := cur.Ticks - prev.Ticks
	dc := cur.ProcessCPUms - prev.ProcessCPUms
	if dt <= 0 || dc < 0 {
		return 0, false // a restart (counters started again) or a clock that did not move
	}
	return float64(dc) / float64(dt), true
}

// Measure turns a member's reading into its numbers, using the member's previous reading from the
// same host for the CPU.
func (w *Window) Measure(member, host string, raw Raw, limitCores float64) Measure {
	if w.prev == nil {
		w.prev = map[string]prevRaw{}
	}
	m := Measure{CPULimitCores: limitCores, PLE: raw.PLE, GrantsPending: raw.GrantsPending, Copies: raw.Copies,
		Workers: raw.Workers, MaxWorkers: raw.MaxWorkers, HADRRequests: raw.HADRRequests, DataVolumePercent: raw.DataVolumePercent}
	if p, ok := w.prev[member]; ok && p.host == host {
		m.CPUCores, m.HasCPU = cpuCores(p.raw, raw)
	}
	w.prev[member] = prevRaw{host: host, raw: raw}
	return m
}

// Add appends a tick and drops what is older than Keep.
func (w *Window) Add(t Tick) {
	keep := w.Keep
	if keep <= 0 {
		keep = DefaultKeep
	}
	w.Ticks = append(w.Ticks, t)
	cut := 0
	for cut < len(w.Ticks) && t.At.Sub(w.Ticks[cut].At) > keep {
		cut++
	}
	w.Ticks = w.Ticks[cut:]
}

// Prune drops the previous readings of members no longer in keep (removed members).
func (w *Window) Prune(keep map[string]bool) {
	for m := range w.prev {
		if !keep[m] {
			delete(w.prev, m)
		}
	}
}
