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
	Name       string
	PodExists  bool
	PodUID     string
	Ready      bool
	Reachable  bool
	Configured bool
	// UpToDate means the pod runs the StatefulSet's update revision.
	UpToDate bool
	// Primaries is the number of availability groups this member is primary for; -1 unknown.
	Primaries int32
}

func (m MemberView) healthy() bool {
	return m.PodExists && m.Ready && m.Reachable && m.Configured
}

// Action is the next rollout step.
type Action string

const (
	// ActionNone: nothing to roll out.
	ActionNone Action = "None"
	// ActionWait: something blocks progress; Reason says what.
	ActionWait Action = "Wait"
	// ActionStart: begin restarting Member (record phase Preparing).
	ActionStart Action = "Start"
	// ActionPrepare: ask the group coordinator whether Member may restart.
	ActionPrepare Action = "Prepare"
	// ActionDeletePod: delete Member's pod so the StatefulSet recreates it at the new revision.
	ActionDeletePod Action = "DeletePod"
	// ActionVerify: the new pod is healthy; ask the coordinator whether its groups caught up.
	ActionVerify Action = "Verify"
)

// Decision is the planner's output.
type Decision struct {
	Action Action
	Member string
	Reason string
}

// PlanRollout decides the next step of the staged rollout. It restarts at most one member at a
// time, starts only when every member is healthy (the health gate), prefers the outdated member
// with the fewest primaries, and finishes a member only when its new pod is healthy.
func PlanRollout(members []MemberView, current *sqlv1alpha1.RolloutStatus) Decision {
	byName := map[string]MemberView{}
	for _, m := range members {
		byName[m.Name] = m
	}
	if current != nil {
		m, ok := byName[current.Member]
		if !ok {
			return Decision{Action: ActionWait, Member: current.Member, Reason: "member under rollout is not part of the set"}
		}
		switch current.Phase {
		case PhasePreparing:
			// Re-check the gate: never take a member down while another one is unhealthy.
			for _, o := range members {
				if !o.healthy() {
					return Decision{Action: ActionWait, Member: m.Name,
						Reason: fmt.Sprintf("health gate: member %s is not ready, reachable and configured", o.Name)}
				}
			}
			return Decision{Action: ActionPrepare, Member: m.Name}
		case PhaseRestarting:
			if m.PodExists && m.PodUID == current.PodUID {
				// Still the old pod: the delete has not happened or not been observed yet.
				return Decision{Action: ActionDeletePod, Member: m.Name}
			}
			if !m.PodExists || !m.UpToDate {
				return Decision{Action: ActionWait, Member: m.Name, Reason: "waiting for the new pod"}
			}
			if !m.healthy() {
				return Decision{Action: ActionWait, Member: m.Name, Reason: "waiting for the new pod to be ready, reachable and configured"}
			}
			return Decision{Action: ActionVerify, Member: m.Name}
		case PhaseVerifying:
			return Decision{Action: ActionVerify, Member: m.Name}
		default:
			return Decision{Action: ActionWait, Member: m.Name, Reason: "unknown rollout phase " + current.Phase}
		}
	}

	var outdated []MemberView
	for _, m := range members {
		if m.PodExists && !m.UpToDate {
			outdated = append(outdated, m)
		}
	}
	if len(outdated) == 0 {
		return Decision{Action: ActionNone}
	}
	for _, m := range members {
		if !m.healthy() {
			return Decision{Action: ActionWait, Member: m.Name,
				Reason: fmt.Sprintf("health gate: member %s is not ready, reachable and configured", m.Name)}
		}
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
