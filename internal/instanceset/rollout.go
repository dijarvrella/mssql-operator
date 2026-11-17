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

package instanceset

import (
	"context"
	"fmt"
	"sort"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
)

// Rollout phases recorded in status.rollout.phase.
const (
	PhasePreparing  = "Preparing"
	PhaseRestarting = "Restarting"
	PhaseVerifying  = "Verifying"
)

// MemberView is what the rollout planner knows about one member.
type MemberView struct {
	Name string
	// StatefulSetExists is false until the member's StatefulSet has been created.
	StatefulSetExists bool
	PodExists         bool
	PodUID            string
	// Terminating means the pod has a deletion timestamp: it is going away even if still Ready.
	Terminating bool
	Ready       bool
	Reachable   bool
	Configured  bool
	// RevisionKnown means the StatefulSet status reflects its current spec, so UpToDate is reliable.
	RevisionKnown bool
	// UpToDate means the pod runs the StatefulSet's update revision (meaningful when RevisionKnown).
	UpToDate bool
	// Primaries is the number of availability groups this member is primary for; -1 unknown.
	Primaries int32
}

// healthy is the health gate for one member: its StatefulSet exists and it has exactly one pod
// that is not terminating, is Ready, answers the operator's TDS probe and is configured. A pod is
// looked up by its fixed name, so a member never counts more than one pod.
func (m MemberView) healthy() bool {
	return m.StatefulSetExists && m.PodExists && !m.Terminating && m.Ready && m.Reachable && m.Configured
}

func (m MemberView) outdated() bool {
	return m.PodExists && !m.Terminating && m.RevisionKnown && !m.UpToDate
}

// Action is the next rollout step.
type Action string

const (
	// ActionNone: nothing to roll out.
	ActionNone Action = "None"
	// ActionWait: something blocks progress; Reason says what.
	ActionWait Action = "Wait"
	// ActionStart: begin restarting Member (record phase Preparing and the pod UID).
	ActionStart Action = "Start"
	// ActionPrepare: ask the group coordinator whether Member may restart.
	ActionPrepare Action = "Prepare"
	// ActionVerify: the new pod is healthy; ask the coordinator whether its groups caught up.
	ActionVerify Action = "Verify"
	// ActionAbort: the recorded step no longer applies; clear the rollout and plan again.
	ActionAbort Action = "Abort"
	// ActionRevert: a restart was recorded but the pod is still there and the health gate now fails;
	// go back to Preparing (recorded intent is permission to re-evaluate, never to act).
	ActionRevert Action = "Revert"
	// ActionRecover: Member is the only unhealthy member and is outdated; it may be restarted once
	// per revision to converge, if it holds no primaries.
	ActionRecover Action = "Recover"
)

// Decision is the planner's output.
type Decision struct {
	Action Action
	Member string
	Reason string
}

func gate(members []MemberView) (string, bool) {
	for _, o := range members {
		if !o.healthy() {
			return fmt.Sprintf("health gate: member %s is not ready, reachable and configured (or its pod is terminating)", o.Name), false
		}
	}
	return "", true
}

// planCurrent decides the next step of a rollout that is already recorded.
func planCurrent(members []MemberView, current *sqlv1alpha1.RolloutStatus) Decision {
	byName := map[string]MemberView{}
	for _, m := range members {
		byName[m.Name] = m
	}
	m, ok := byName[current.Member]
	if !ok {
		return Decision{Action: ActionAbort, Member: current.Member, Reason: "member under rollout is not part of the set"}
	}
	switch current.Phase {
	case PhasePreparing:
		if !m.PodExists || m.PodUID != current.PodUID {
			return Decision{Action: ActionAbort, Member: m.Name, Reason: "the pod recorded at start was replaced"}
		}
		if !m.outdated() {
			return Decision{Action: ActionAbort, Member: m.Name, Reason: "the member is no longer outdated"}
		}
		if reason, ok := gate(members); !ok {
			return Decision{Action: ActionWait, Member: m.Name, Reason: reason}
		}
		return Decision{Action: ActionPrepare, Member: m.Name}
	case PhaseRestarting:
		if m.PodExists && m.PodUID == current.PodUID {
			if m.Terminating {
				return Decision{Action: ActionWait, Member: m.Name, Reason: "waiting for the old pod to terminate"}
			}
			// The delete did not happen (API error, operator restart). The recorded intent is not
			// permission to act: re-check everything before deleting.
			if current.Recovery {
				return Decision{Action: ActionRecover, Member: m.Name}
			}
			if !m.outdated() {
				return Decision{Action: ActionAbort, Member: m.Name, Reason: "the member is no longer outdated"}
			}
			if reason, ok := gate(members); !ok {
				return Decision{Action: ActionRevert, Member: m.Name, Reason: reason}
			}
			return Decision{Action: ActionPrepare, Member: m.Name}
		}
		if current.Recovery && m.PodExists && !m.Terminating && m.RevisionKnown && m.UpToDate {
			// A recovery restart is done once the member runs the current revision; whether it
			// is healthy is reported by the Ready condition, not retried.
			return Decision{Action: ActionVerify, Member: m.Name}
		}
		if !m.PodExists || m.Terminating {
			return Decision{Action: ActionWait, Member: m.Name, Reason: "waiting for the new pod"}
		}
		if !m.RevisionKnown {
			return Decision{Action: ActionWait, Member: m.Name, Reason: "waiting for the StatefulSet status to catch up"}
		}
		if !m.UpToDate {
			// The spec changed again while restarting: this pod is already outdated. Plan again.
			return Decision{Action: ActionAbort, Member: m.Name, Reason: "the update revision changed during the restart"}
		}
		if !m.healthy() {
			return Decision{Action: ActionWait, Member: m.Name, Reason: "waiting for the new pod to be ready, reachable and configured"}
		}
		return Decision{Action: ActionVerify, Member: m.Name}
	case PhaseVerifying:
		if !m.healthy() && !current.Recovery {
			return Decision{Action: ActionWait, Member: m.Name, Reason: "waiting for the new pod to be healthy"}
		}
		return Decision{Action: ActionVerify, Member: m.Name}
	default:
		return Decision{Action: ActionAbort, Member: m.Name, Reason: "unknown rollout phase " + current.Phase}
	}
}

// PlanRollout decides the next step of the staged rollout. It restarts at most one member at a
// time, starts only when every member is healthy (the health gate), prefers the outdated member
// with the fewest primaries, and finishes a member only when its new pod is healthy. A step whose
// premise no longer holds (pod replaced, member no longer outdated, revision moved on) is aborted
// and planned again, never carried out on a different pod.
func PlanRollout(members []MemberView, current *sqlv1alpha1.RolloutStatus) Decision {
	if current != nil {
		return planCurrent(members, current)
	}

	var outdated []MemberView
	for _, m := range members {
		if m.outdated() {
			outdated = append(outdated, m)
		}
	}
	if len(outdated) == 0 {
		return Decision{Action: ActionNone}
	}
	if reason, ok := gate(members); !ok {
		var unhealthy []MemberView
		for _, m := range members {
			if !m.healthy() {
				unhealthy = append(unhealthy, m)
			}
		}
		if len(unhealthy) == 1 && unhealthy[0].outdated() {
			return Decision{Action: ActionRecover, Member: unhealthy[0].Name,
				Reason: "member is the only unhealthy member and runs an outdated revision"}
		}
		return Decision{Action: ActionWait, Member: outdated[0].Name, Reason: reason}
	}
	sort.SliceStable(outdated, func(i, j int) bool {
		pi, pj := outdated[i].Primaries, outdated[j].Primaries
		if pi < 0 {
			pi = 1 << 30
		}
		if pj < 0 {
			pj = 1 << 30
		}
		if pi != pj {
			return pi < pj
		}
		return outdated[i].Name < outdated[j].Name
	})
	return Decision{Action: ActionStart, Member: outdated[0].Name}
}

// GroupCoordinator is the seam between the instance set rollout and the availability groups.
// SQLOP-5/6 implement it by moving primaries off the member (planned failover) and by checking
// that every replica on the restarted member is synchronized again.
type GroupCoordinator interface {
	// PrepareRestart returns ready=true when the member may be restarted now.
	PrepareRestart(ctx context.Context, set *sqlv1alpha1.SQLInstanceSet, member MemberView) (ready bool, reason string, err error)
	// RestartComplete returns done=true when the restarted member's groups have caught up.
	RestartComplete(ctx context.Context, set *sqlv1alpha1.SQLInstanceSet, member MemberView) (done bool, reason string, err error)
}

// RefuseWithPrimaries is the coordinator until SQLOP-5/6 arrive: it never moves a primary, so it
// refuses to restart a member that holds any primary (or whose primary count is unknown).
type RefuseWithPrimaries struct{}

// PrepareRestart refuses unless the member is known to hold no primary.
func (RefuseWithPrimaries) PrepareRestart(_ context.Context, _ *sqlv1alpha1.SQLInstanceSet, m MemberView) (bool, string, error) {
	switch {
	case m.Primaries < 0:
		return false, fmt.Sprintf("member %s: number of primaries is unknown; not restarting", m.Name), nil
	case m.Primaries > 0:
		return false, fmt.Sprintf("member %s holds %d primary replica(s); moving primaries off a member is not implemented yet (SQLOP-5/6), not restarting", m.Name, m.Primaries), nil
	default:
		return true, "", nil
	}
}

// RestartComplete accepts a healthy restarted member (no groups to check yet).
func (RefuseWithPrimaries) RestartComplete(_ context.Context, _ *sqlv1alpha1.SQLInstanceSet, _ MemberView) (bool, string, error) {
	return true, "", nil
}
