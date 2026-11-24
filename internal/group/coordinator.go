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

package group

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"strings"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

// Coordinator is the instance set's restart coordinator (instanceset.GroupCoordinator). It knows a
// member's primaries from the groups' own recorded state (status.primary, written from each
// member's own view of its role), never from a peer's DMV view, and an unknown count is never
// zero: a group whose state is stale, in transition or without a recorded primary refuses.
type Coordinator struct {
	// Reader reads groups from the API server (no cache).
	Reader client.Reader
	// Writer sets the move-primary-off annotation when planned moves are enabled.
	Writer client.Writer
	Now    func() time.Time
	// AllowPlannedMoves is the operator flag --allow-planned-moves.
	AllowPlannedMoves bool
}

var _ instanceset.GroupCoordinator = Coordinator{}

func (c Coordinator) now() time.Time {
	if c.Now != nil {
		return c.Now()
	}
	return time.Now()
}

func (c Coordinator) groups(ctx context.Context, set *sqlv1alpha1.SQLInstanceSet) ([]sqlv1alpha1.SQLDatabaseGroup, error) {
	list := &sqlv1alpha1.SQLDatabaseGroupList{}
	if err := c.Reader.List(ctx, list, client.InNamespace(set.Namespace)); err != nil {
		return nil, err
	}
	var out []sqlv1alpha1.SQLDatabaseGroup
	for _, g := range list.Items {
		if g.Spec.InstanceSet == set.Name {
			out = append(out, g)
		}
	}
	return out, nil
}

// primariesOn counts the groups recorded with member as primary. ok=false (with a reason) when any
// group with a replica on member cannot be relied on.
func (c Coordinator) primariesOn(set *sqlv1alpha1.SQLInstanceSet, groups []sqlv1alpha1.SQLDatabaseGroup, member string) ([]*sqlv1alpha1.SQLDatabaseGroup, string) {
	var held []*sqlv1alpha1.SQLDatabaseGroup
	var unknown []string
	for i := range groups {
		g := &groups[i]
		if len(Members(g, set)) == 0 && g.Status.AvailabilityGroupName != "" {
			// bootstrapped, placement not recorded yet: which members hold it is not known
			unknown = append(unknown, g.Name+" (placement not recorded yet)")
			continue
		}
		if !holdsReplica(g, set, member) {
			continue
		}
		switch {
		case g.Status.Placement != nil && g.Status.Placement.Change != nil:
			unknown = append(unknown, g.Name+" (copy change "+g.Status.Placement.Change.Kind+" in progress)")
		case g.Status.LastObserved == nil || c.now().Sub(g.Status.LastObserved.Time) > observedFresh:
			unknown = append(unknown, g.Name+" (state not observed recently)")
		case g.Status.Transition != nil:
			unknown = append(unknown, g.Name+" (transition "+g.Status.Transition.Kind+" in progress)")
		case g.Status.Primary == "" && g.Status.Phase != PhaseBootstrapping:
			unknown = append(unknown, g.Name+" (no recorded primary)")
		case g.Status.Primary == member:
			held = append(held, g)
		}
	}
	if len(unknown) > 0 {
		sort.Strings(unknown)
		return nil, "primary unknown for " + strings.Join(unknown, ", ")
	}
	return held, ""
}

// PrepareRestart allows a restart only when the member holds no primary by the groups' recorded
// state AND by its own probe. With spec.failover.plannedMoves and --allow-planned-moves it asks
// the affected groups to move their primary (annotation), at most maxParallelRoleChanges moves in
// flight across the set, and waits; otherwise it refuses.
func (c Coordinator) PrepareRestart(ctx context.Context, set *sqlv1alpha1.SQLInstanceSet, m instanceset.MemberView) (bool, string, error) {
	groups, err := c.groups(ctx, set)
	if err != nil {
		return false, "", err
	}
	held, unknown := c.primariesOn(set, groups, m.Name)
	if unknown != "" {
		return false, fmt.Sprintf("member %s: %s; not restarting", m.Name, unknown), nil
	}
	if m.Primaries < 0 {
		return false, fmt.Sprintf("member %s: its own primary count is unknown; not restarting", m.Name), nil
	}
	if int(m.Primaries) != len(held) {
		return false, fmt.Sprintf("member %s reports %d primary replica(s) but the groups record %d; not restarting until they agree",
			m.Name, m.Primaries, len(held)), nil
	}
	if len(held) == 0 {
		return true, "", nil
	}
	names := make([]string, 0, len(held))
	for _, g := range held {
		names = append(names, g.Name)
	}
	if !set.Spec.Failover.PlannedMoves || !c.AllowPlannedMoves || instanceset.Edition(set).IsStandard() {
		why := "planned moves are disabled (spec.failover.plannedMoves=false)"
		switch {
		case instanceset.Edition(set).IsStandard():
			why = StandardNoGuarantee
		case set.Spec.Failover.PlannedMoves:
			why = instanceset.PlannedMovesRefusedMessage
		}
		return false, fmt.Sprintf("member %s holds %d primary replica(s) (%s); %s; not restarting",
			m.Name, len(held), strings.Join(names, ", "), why), nil
	}
	var aborted []string
	for _, g := range held {
		if mc := findCond(g, CondMove); mc != nil && mc.Reason == ReasonMoveAborted {
			aborted = append(aborted, g.Name)
		}
	}
	var degraded []string
	for _, g := range held {
		if c := findCond(g, CondResyncIncomplete); c != nil && c.Status == "True" {
			degraded = append(degraded, g.Name)
		}
	}
	if len(degraded) > 0 {
		return false, fmt.Sprintf("member %s holds the primary of %s, whose last move ended degraded (ResyncIncomplete): planned moves of it are refused until every replica is SYNCHRONIZED; not restarting",
			m.Name, strings.Join(degraded, ", ")), nil
	}
	if len(aborted) > 0 {
		return false, fmt.Sprintf("member %s: the planned move of %s was aborted; a person must re-request it (annotation %s) before this member restarts",
			m.Name, strings.Join(aborted, ", "), AnnotationMovePrimaryTo), nil
	}
	// maxParallelRoleChanges bounds the moves in flight across the set: transitions running plus
	// requests already made.
	limit := int(set.Spec.Failover.MaxParallelRoleChanges)
	if limit <= 0 {
		limit = 8
	}
	inFlight := 0
	for i := range groups {
		g := &groups[i]
		if (g.Status.Transition != nil && g.Status.Transition.Kind == KindPlannedMove) ||
			(g.Annotations[AnnotationMovePrimaryOff] != "" && g.Annotations[AnnotationMovePrimaryOff] == g.Status.Primary) ||
			g.Annotations[AnnotationMovePrimaryTo] != "" {
			inFlight++
		}
	}
	if c.Writer != nil {
		for _, g := range held {
			if g.Annotations[AnnotationMovePrimaryOff] == m.Name {
				continue
			}
			if inFlight >= limit {
				break
			}
			cp := g.DeepCopy()
			if cp.Annotations == nil {
				cp.Annotations = map[string]string{}
			}
			cp.Annotations[AnnotationMovePrimaryOff] = m.Name
			if err := c.Writer.Patch(ctx, cp, client.MergeFrom(g)); err != nil {
				return false, "", err
			}
			inFlight++
		}
	}
	return false, fmt.Sprintf("moving %d primary replica(s) off member %s (%s); %d move(s) in flight, spec.failover.maxParallelRoleChanges=%d",
		len(held), m.Name, strings.Join(names, ", "), inFlight, limit), nil
}

// RestartComplete is done when every group with a replica on the member reports that replica
// joined and SYNCHRONIZED again (or primary), from a fresh observation.
func (c Coordinator) RestartComplete(ctx context.Context, set *sqlv1alpha1.SQLInstanceSet, m instanceset.MemberView) (bool, string, error) {
	groups, err := c.groups(ctx, set)
	if err != nil {
		return false, "", err
	}
	var waiting []string
	for i := range groups {
		g := &groups[i]
		if len(Members(g, set)) == 0 && g.Status.AvailabilityGroupName != "" {
			waiting = append(waiting, g.Name+" (placement not recorded yet)")
			continue
		}
		if !holdsReplica(g, set, m.Name) {
			continue
		}
		if g.Status.LastObserved == nil || c.now().Sub(g.Status.LastObserved.Time) > observedFresh {
			waiting = append(waiting, g.Name+" (not observed)")
			continue
		}
		ok := false
		for _, rs := range g.Status.Replicas {
			if rs.Member == m.Name && rs.Joined && ((rs.Connected && rs.SynchronizationState == stateSYNCED) || g.Status.Primary == m.Name) {
				ok = true
			}
		}
		if !ok {
			waiting = append(waiting, g.Name)
		}
	}
	if len(waiting) > 0 {
		sort.Strings(waiting)
		return false, fmt.Sprintf("waiting for member %s to be SYNCHRONIZED again in %s", m.Name, strings.Join(waiting, ", ")), nil
	}
	return true, "", nil
}

var _ instanceset.DrainCoordinator = Coordinator{}

// movesOnto lists the SQLDatabaseMoves of the set that are not finished (Finalized, RolledBack,
// Invalid) and restore onto, or cut over to, member: a database there that belongs to no group yet.
// A move without explicit members, that has recorded none yet, counts for every member.
func (c Coordinator) movesOnto(ctx context.Context, set *sqlv1alpha1.SQLInstanceSet, member string) ([]string, error) {
	list := &sqlv1alpha1.SQLDatabaseMoveList{}
	if err := c.Reader.List(ctx, list, client.InNamespace(set.Namespace)); err != nil {
		return nil, err
	}
	var out []string
	for _, mv := range list.Items {
		if mv.Spec.InstanceSet != set.Name {
			continue
		}
		switch mv.Status.Phase {
		case "Finalized", "RolledBack", "Invalid":
			continue
		}
		on := slices.Contains(mv.Spec.Group.Members, member) || (len(mv.Spec.Group.Members) == 0 && len(mv.Status.Members) == 0)
		for _, m := range mv.Status.Members {
			on = on || m.Member == member
		}
		if on {
			out = append(out, mv.Name)
		}
	}
	sort.Strings(out)
	return out, nil
}

// DrainProgress reports what still holds a draining member and decides, with the member's own
// probe (instanceset), when it is Drained (design 18, 7.1). It moves nothing: the rebalance planner
// owns the moves of a drain (its primaries by planned moves, its copies by copy changes). A group
// whose state is not known, an unfinished SQLDatabaseMove onto the member, a primary or a copy
// (recorded placement, or the target or source of an open copy change) keeps it Draining.
func (c Coordinator) DrainProgress(ctx context.Context, set *sqlv1alpha1.SQLInstanceSet, member string) (bool, string, error) {
	moving, err := c.movesOnto(ctx, set, member)
	if err != nil {
		return false, "", err
	}
	if len(moving) > 0 {
		return false, fmt.Sprintf("database move(s) %s restore onto or cut over to %s; the drain waits until they are finalized or rolled back",
			strings.Join(moving, ", "), member), nil
	}
	groups, err := c.groups(ctx, set)
	if err != nil {
		return false, "", err
	}
	held, unknown := c.primariesOn(set, groups, member)
	if unknown != "" {
		return false, unknown, nil
	}
	if len(held) > 0 {
		names := make([]string, 0, len(held))
		for _, g := range held {
			names = append(names, g.Name)
		}
		return false, fmt.Sprintf("%d primary replica(s) on %s (%s); the rebalance planner moves them (planned moves)",
			len(held), member, strings.Join(names, ", ")), nil
	}
	var copies []string
	for i := range groups {
		if holdsReplica(&groups[i], set, member) {
			copies = append(copies, groups[i].Name)
		}
	}
	if len(copies) > 0 {
		sort.Strings(copies)
		return false, fmt.Sprintf("%d group(s) still hold a copy on %s (%s); the rebalance planner moves them (copy changes)",
			len(copies), member, strings.Join(copies, ", ")), nil
	}
	return true, "", nil
}
