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
	"fmt"
	"strings"
	"time"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
)

// Gate reasons (condition RebalanceOff when the switches are off, LayoutUneven otherwise).
const (
	ReasonFlagOff         = "FlagOff"
	ReasonSpecOff         = "SpecOff"
	ReasonStandard        = "StandardEdition"
	ReasonMemberNotActive = "MemberNotActive"
	ReasonRollout         = "RolloutOpen"
	ReasonDatabaseMove    = "DatabaseMoveOpen"
	ReasonConcurrency     = "MovesInFlight"
)

// HoldingMovePhases are the SQLDatabaseMove phases that hold the planner (decision R7): a move in
// Following (which can last days) does not.
var HoldingMovePhases = map[string]bool{"Restoring": true, "CuttingOver": true, "RollingBack": true}

// GateInput is everything the gates of design 6.4 look at, from recorded state.
type GateInput struct {
	// AllowCopyMoves is --allow-copy-moves; Enabled is spec.rebalance.enabled.
	AllowCopyMoves, Enabled bool
	Standard                bool
	// NotReady lists members that are not Active and healthy ("d (Joining)").
	NotReady []string
	// RolloutOpen: status.rollout is set.
	RolloutOpen bool
	// HoldingMoves lists SQLDatabaseMoves of the set in a holding phase ("m1 (Restoring)").
	HoldingMoves []string
	// Open is the number of copy changes and planned moves open or requested in the set.
	Open, MaxConcurrent int
}

// Gate returns "" when the planner may request an action now, else a reason code and a message.
// The switches come first: with them off the reason is RebalanceOff's.
func Gate(in GateInput) (reason, msg string) {
	switch {
	case !in.AllowCopyMoves:
		return ReasonFlagOff, "the operator runs without --allow-copy-moves"
	case !in.Enabled:
		return ReasonSpecOff, "spec.rebalance.enabled is false"
	case in.Standard:
		return ReasonStandard, "Standard edition: basic groups hold at most 2 replicas; copies stay 2 and the planner is off (design 18 6.8)"
	case len(in.NotReady) > 0:
		return ReasonMemberNotActive, "not every member is Active and healthy: " + strings.Join(in.NotReady, ", ")
	case in.RolloutOpen:
		return ReasonRollout, "a member rollout is in progress (status.rollout)"
	case len(in.HoldingMoves) > 0:
		return ReasonDatabaseMove, "a SQLDatabaseMove on the set is restoring, cutting over or rolling back: " + strings.Join(in.HoldingMoves, ", ")
	case in.MaxConcurrent > 0 && in.Open >= in.MaxConcurrent:
		return ReasonConcurrency, fmt.Sprintf("%d change(s) or planned move(s) open, spec.rebalance.maxConcurrentMoves=%d", in.Open, in.MaxConcurrent)
	}
	return "", ""
}

// Holds reports whether a reason the runner writes on LayoutUneven means the planner is held and
// cannot act now (a member not Active and healthy, a rollout, a database move). The switches
// (RebalanceOff) and moves already in flight are not "held": the first are reported elsewhere,
// the second mean the planner is acting.
func Holds(reason string) bool {
	return reason == ReasonMemberNotActive || reason == ReasonRollout || reason == ReasonDatabaseMove
}

// SwitchReason reports whether a gate reason belongs to RebalanceOff (a switch or the edition).
func SwitchReason(reason string) bool {
	return reason == ReasonFlagOff || reason == ReasonSpecOff || reason == ReasonStandard
}

// RebalanceNow reports whether the rebalance-now annotation value is a person's go valid now: an
// RFC 3339 time not in the future and less than an hour old.
func RebalanceNow(value string, now time.Time) (bool, string) {
	if value == "" {
		return false, ""
	}
	t, err := time.Parse(time.RFC3339, value)
	switch {
	case err != nil:
		return false, fmt.Sprintf("rebalance-now=%q is not an RFC 3339 time", value)
	case t.After(now):
		return false, fmt.Sprintf("rebalance-now=%s is in the future", value)
	case now.Sub(t) >= time.Hour:
		return false, fmt.Sprintf("rebalance-now=%s is more than an hour old", value)
	}
	return true, ""
}

var weekdays = map[string]time.Weekday{"sun": time.Sunday, "mon": time.Monday, "tue": time.Tuesday, "wed": time.Wednesday,
	"thu": time.Thursday, "fri": time.Friday, "sat": time.Saturday}

// Window reports whether now is inside one of the weekly windows (each in its own time zone, no
// midnight crossing) and, if so, when that window started and ends. An unreadable window (time
// zone, day or time) is never open; problems lists it.
func Window(windows []sqlv1alpha1.MaintenanceWindow, now time.Time) (open bool, start, end time.Time, problems []string) {
	for i, w := range windows {
		tz := w.TimeZone
		if tz == "" {
			tz = "UTC"
		}
		loc, err := time.LoadLocation(tz)
		if err != nil {
			problems = append(problems, fmt.Sprintf("window %d: time zone %q: %v", i, tz, err))
			continue
		}
		local := now.In(loc)
		sh, sm, ok1 := hhmm(w.Start)
		eh, em, ok2 := hhmm(w.End)
		if !ok1 || !ok2 || eh*60+em <= sh*60+sm {
			problems = append(problems, fmt.Sprintf("window %d: start %q / end %q (HH:MM, end after start)", i, w.Start, w.End))
			continue
		}
		today := false
		for _, d := range w.Days {
			key := strings.ToLower(strings.TrimSpace(d))
			if len(key) >= 3 {
				key = key[:3]
			}
			wd, ok := weekdays[key]
			if !ok {
				problems = append(problems, fmt.Sprintf("window %d: day %q", i, d))
				continue
			}
			today = today || wd == local.Weekday()
		}
		if !today {
			continue
		}
		s := time.Date(local.Year(), local.Month(), local.Day(), sh, sm, 0, 0, loc)
		e := time.Date(local.Year(), local.Month(), local.Day(), eh, em, 0, 0, loc)
		if !local.Before(s) && local.Before(e) {
			return true, s, e, problems
		}
	}
	return false, time.Time{}, time.Time{}, problems
}

func hhmm(v string) (int, int, bool) {
	t, err := time.Parse("15:04", v)
	if err != nil {
		return 0, 0, false
	}
	return t.Hour(), t.Minute(), true
}
