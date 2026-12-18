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

	corev1 "k8s.io/api/core/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

// Recorded placement (docs/design/18-scale-out.md 5.1). A group's replicas are
// status.placement.members, recorded by the operator: at bootstrap (the spec list, or the
// operator's choice of min(3, members)), on upgrade from the replicas the primary defines (no SQL
// is sent), and by a completed copy change. The set's member list is never read as a group's
// membership: adding, removing or renaming a member of the set changes no group.

// reasonMembershipDrift: the primary defines replicas the recorded placement does not know, or
// misses one it knows (outside a copy change): Blocked, nothing is changed.
const reasonMembershipDrift = "MembershipChangeNotSupported"

// CondPlacementRecorded says whether the group's placement is recorded, and from where.
const CondPlacementRecorded = "PlacementRecorded"

// observationMembers are the members a group with no placement yet reads: every member the set
// lists in spec or status (a member's snapshot is shared by all groups, so reading one more costs
// nothing). They are read, never acted on as the group's placement.
func observationMembers(set *sqlv1alpha1.SQLInstanceSet) []string {
	var out []string
	for _, m := range set.Spec.Members {
		out = append(out, m.Name)
	}
	for _, ms := range set.Status.Members {
		if !slices.Contains(out, ms.Name) {
			out = append(out, ms.Name)
		}
	}
	return out
}

// MemberActive: the member may receive a copy, a new group's primary or a move (one rule, kept in
// instanceset.Placeable for every controller): Active, or without a phase under an operator that
// predates SQLOP-19; never Joining (a member the spec lists without a status entry yet was just
// appended), Draining, Drained, asked to drain, or no longer listed by the accepted spec.
func MemberActive(set *sqlv1alpha1.SQLInstanceSet, name string) bool {
	return instanceset.Placeable(set, name)
}

// persistPlacement writes status.placement with the optimistic lock (and, with bump, generation+1
// first: a membership statement follows, design 3.1 mechanism 3). conds are written in the same
// patch. st.orig and st.g carry the result, so the reconcile's final status patch neither repeats
// nor undoes it.
func (r *Reconciler) persistPlacement(ctx context.Context, st *state, p *sqlv1alpha1.GroupPlacementStatus, bump bool, conds ...metav1.Condition) error {
	decide(ctx)
	base := st.orig.DeepCopy()
	next := st.orig.DeepCopy()
	p = p.DeepCopy()
	if bump {
		next.Status.Generation++
		if p != nil && p.Change != nil {
			p.Change.Generation = next.Status.Generation
		}
	}
	next.Status.Placement = p
	for _, c := range conds {
		c.ObservedGeneration = st.g.Generation
		apimeta.SetStatusCondition(&next.Status.Conditions, c)
	}
	if err := r.Status().Patch(ctx, next, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})); err != nil {
		return err
	}
	for _, o := range []*sqlv1alpha1.SQLDatabaseGroup{st.orig, st.g} {
		o.Status.Placement = p.DeepCopy()
		o.Status.Generation = next.Status.Generation
		for _, c := range conds {
			c.ObservedGeneration = st.g.Generation
			apimeta.SetStatusCondition(&o.Status.Conditions, c)
		}
		o.ResourceVersion = next.ResourceVersion
	}
	return nil
}

// recordObservedPlacement records the placement of a group bootstrapped by an operator that
// recorded none: the replicas its primary defines (from the snapshot already read; no SQL is
// sent). A group whose primary is not observed, or whose primary defines a replica that is no
// member the set knows, records nothing and waits (the condition says why).
func (r *Reconciler) recordObservedPlacement(ctx context.Context, st *state) error {
	g := st.g
	if !st.unrecorded || g.Status.AvailabilityGroupName == "" {
		return nil
	}
	notYet := func(msg string) error {
		setCond(g, CondPlacementRecorded, metav1.ConditionFalse, "NotObserved", msg)
		return nil
	}
	prim := g.Status.Primary
	snap := st.snaps[prim]
	if prim == "" || snap == nil || snap.Groups[st.ag] == nil || snap.Groups[st.ag].LocalRole != rolePRIMARY {
		return notYet(fmt.Sprintf("the placement is recorded from the replicas the primary defines; the recorded primary %q is not observed as PRIMARY of %s yet; nothing is changed meanwhile", prim, st.ag))
	}
	byPod := map[string]string{}
	for _, m := range observationMembers(st.set) {
		byPod[instanceset.PodName(st.set, m)] = m
	}
	var members, unknown []string
	for server := range snap.Groups[st.ag].Replicas {
		if m, ok := byPod[server]; ok {
			members = append(members, m)
		} else {
			unknown = append(unknown, server)
		}
	}
	// a replica the ladder is rejoining belongs to the group even when the primary does not define
	// it right now (between the rejoin's REMOVE and ADD rungs): leaving it out would strand it, the
	// ladder only walks placement members. Only a rejoin rung counts: another (or leftover) entry
	// of a member the primary does not define holds no replica.
	for _, rem := range g.Status.Resync {
		if _, known := byPod[instanceset.PodName(st.set, rem.Member)]; known && isRejoin(rem.Rung) && !slices.Contains(members, rem.Member) {
			members = append(members, rem.Member)
		}
	}
	if len(unknown) > 0 {
		sort.Strings(unknown)
		return notYet(fmt.Sprintf("the primary %s defines replicas that are no member of SQLInstanceSet %s (%s); the placement is not recorded and nothing is changed; a person checks them",
			prim, st.set.Name, strings.Join(unknown, ", ")))
	}
	sort.Strings(members)
	pp := g.Spec.Placement.PreferredPrimary
	if !slices.Contains(members, pp) {
		pp = prim
	}
	p := &sqlv1alpha1.GroupPlacementStatus{Members: members, PreferredPrimary: pp, Source: sqlv1alpha1.PlacementObserved}
	msg := fmt.Sprintf("recorded from the replicas the primary %s defines: %s", prim, strings.Join(members, ", "))
	if err := r.persistPlacement(ctx, st, p, false, metav1.Condition{Type: CondPlacementRecorded, Status: metav1.ConditionTrue, Reason: string(sqlv1alpha1.PlacementObserved), Message: msg}); err != nil {
		return err
	}
	r.event(g, corev1.EventTypeNormal, "PlacementRecorded", msg)
	st.members = slices.Clone(members)
	st.unrecorded = false
	// the observation was judged complete against every member the set lists; judge it again
	// against the recorded members: a recorded replica that was not read leaves lastObserved as it was
	for _, m := range st.members {
		if st.snaps[m] == nil {
			g.Status.LastObserved = st.orig.Status.LastObserved.DeepCopy()
			break
		}
	}
	return nil
}

// choosePlacement is the placement a group gets at bootstrap: the spec list (fixed), else the
// members the SQLDatabaseMove that created it restored onto (annotation initial-members), else the
// operator's choice of min(3, Active members) (2 on Standard): the preferred primary (the database
// is there) and the others with the fewest copies, then the fewest primaries, then by name. msg is
// non-empty when no placement can be chosen yet.
func (r *Reconciler) choosePlacement(ctx context.Context, st *state) ([]string, sqlv1alpha1.PlacementSource, string, error) {
	g, set := st.g, st.set
	if spec := g.Spec.Placement.Members; len(spec) > 0 {
		for _, m := range spec {
			if !MemberActive(set, m) {
				return nil, "", fmt.Sprintf("placement member %s is not an Active member of SQLInstanceSet %s (Joining, Draining, Drained or not listed); "+
					"a group is created only on Active members", m, set.Name), nil
			}
		}
		return slices.Clone(spec), sqlv1alpha1.PlacementFromSpec, "", nil
	}
	pp := g.Spec.Placement.PreferredPrimary
	if v := strings.TrimSpace(g.Annotations[sqlv1alpha1.AnnotationInitialMembers]); v != "" {
		var out []string
		for m := range strings.SplitSeq(v, ",") {
			if m = strings.TrimSpace(m); m != "" && !slices.Contains(out, m) {
				out = append(out, m)
			}
		}
		if !slices.Contains(out, pp) {
			return nil, "", fmt.Sprintf("annotation %s=%s does not contain the preferred primary %s", sqlv1alpha1.AnnotationInitialMembers, v, pp), nil
		}
		return out, sqlv1alpha1.PlacementFromPlanner, "", nil
	}
	var eligible []string
	for _, m := range set.Spec.Members {
		if MemberActive(set, m.Name) {
			eligible = append(eligible, m.Name)
		}
	}
	if !slices.Contains(eligible, pp) {
		return nil, "", fmt.Sprintf("the preferred primary %s (where the database is) is not an Active member of SQLInstanceSet %s", pp, set.Name), nil
	}
	n := 3
	if instanceset.Edition(set).IsStandard() {
		n = 2
	}
	n = min(n, len(eligible))
	if n < 2 {
		return nil, "", fmt.Sprintf("SQLInstanceSet %s has %d Active member(s); a group needs 2", set.Name, len(eligible)), nil
	}
	list := &sqlv1alpha1.SQLDatabaseGroupList{}
	if err := r.reader().List(ctx, list, client.InNamespace(g.Namespace)); err != nil {
		return nil, "", "", err
	}
	copies, primaries := map[string]int{}, map[string]int{}
	for i := range list.Items {
		o := &list.Items[i]
		if o.Spec.InstanceSet != set.Name || o.Name == g.Name {
			continue
		}
		for _, m := range Members(o, set) {
			copies[m]++
		}
		if c := o.Status.Placement; c != nil && c.Change != nil && c.Change.To != "" {
			copies[c.Change.To]++ // a copy on its way counts already
		}
		if o.Status.Primary != "" {
			primaries[o.Status.Primary]++
		}
	}
	others := slices.DeleteFunc(slices.Clone(eligible), func(m string) bool { return m == pp })
	sort.SliceStable(others, func(i, j int) bool {
		a, b := others[i], others[j]
		if copies[a] != copies[b] {
			return copies[a] < copies[b]
		}
		if primaries[a] != primaries[b] {
			return primaries[a] < primaries[b]
		}
		return a < b
	})
	out := append([]string{pp}, others[:n-1]...)
	sort.Strings(out)
	return out, sqlv1alpha1.PlacementFromPlanner, "", nil
}

// recordBootstrapPlacement chooses and records the placement right before CREATE (the replicas
// CREATE defines are exactly the recorded ones). wait is non-empty when it cannot yet.
func (r *Reconciler) recordBootstrapPlacement(ctx context.Context, st *state) (string, error) {
	if !st.unrecorded {
		return "", nil
	}
	defer r.lockSet(st)() // fewest copies is read from the other groups, then recorded (SQLOP-33)
	members, source, msg, err := r.choosePlacement(ctx, st)
	if err != nil || msg != "" {
		return msg, err
	}
	p := &sqlv1alpha1.GroupPlacementStatus{Members: members, PreferredPrimary: st.g.Spec.Placement.PreferredPrimary, Source: source}
	cmsg := fmt.Sprintf("chosen at bootstrap (%s): %s", source, strings.Join(members, ", "))
	if err := r.persistPlacement(ctx, st, p, false, metav1.Condition{Type: CondPlacementRecorded, Status: metav1.ConditionTrue, Reason: string(source), Message: cmsg}); err != nil {
		return "", err
	}
	st.members = members
	st.unrecorded = false
	return "", nil
}

// placementUnrecorded: a bootstrapped group whose placement is not recorded yet does nothing but
// observe (and keep its address as the endpoint rules say) until it is.
func (r *Reconciler) placementUnrecorded(st *state) (time.Duration, error) {
	if c := findCond(st.g, CondPlacementRecorded); c == nil || c.Status != metav1.ConditionFalse {
		setCond(st.g, CondPlacementRecorded, metav1.ConditionFalse, "NotObserved", "the placement is not recorded yet; nothing is changed meanwhile")
	}
	return 15 * time.Second, nil
}

// syncPreferredPrimary keeps the recorded preferred primary of a managed group on its primary
// after a planned move (the planner's target wins once the group exists, design 2.2).
func (st *state) syncPreferredPrimary() {
	p := st.g.Status.Placement
	if p == nil || p.Change != nil || st.g.Status.Transition != nil || Fixed(st.g) {
		return
	}
	if prim := st.g.Status.Primary; prim != "" && slices.Contains(p.Members, prim) && p.PreferredPrimary != prim && len(st.primaries()) == 1 && st.primaries()[0] == prim {
		p.PreferredPrimary = prim
	}
}

// changeExtra are the members a copy change reads besides the placement: its target while it is
// not (or no longer) a placement member, its source once it was removed from the placement.
func changeExtra(g *sqlv1alpha1.SQLDatabaseGroup) []string {
	p := g.Status.Placement
	if p == nil || p.Change == nil {
		return nil
	}
	var out []string
	for _, m := range []string{p.Change.To, p.Change.From} {
		if m != "" && !slices.Contains(p.Members, m) && !slices.Contains(out, m) {
			out = append(out, m)
		}
	}
	return out
}

// holdsReplica: m holds (or is about to hold, or still holds) a replica of the group: a placement
// member, or the target or source of its open copy change.
func holdsReplica(g *sqlv1alpha1.SQLDatabaseGroup, set *sqlv1alpha1.SQLInstanceSet, m string) bool {
	if slices.Contains(Members(g, set), m) {
		return true
	}
	if p := g.Status.Placement; p != nil && p.Change != nil {
		return p.Change.To == m || p.Change.From == m
	}
	return false
}

// CondPlacementDiffersFromSpec: a fixed group's spec list differs from its recorded placement; the
// group itself changes no replica for it (the planner executes it as copy changes).
const CondPlacementDiffersFromSpec = "PlacementDiffersFromSpec"

// specDiffers reports a person's edit of a fixed group's list that is not (yet) its placement.
func (st *state) specDiffers() {
	g := st.g
	spec, p := g.Spec.Placement.Members, g.Status.Placement
	if len(spec) == 0 || p == nil || len(p.Members) == 0 {
		if c := findCond(g, CondPlacementDiffersFromSpec); c != nil && c.Status == metav1.ConditionTrue {
			setCond(g, CondPlacementDiffersFromSpec, metav1.ConditionFalse, "Same", "")
		}
		return
	}
	a, b := slices.Clone(spec), slices.Clone(p.Members)
	sort.Strings(a)
	sort.Strings(b)
	if slices.Equal(a, b) {
		if c := findCond(g, CondPlacementDiffersFromSpec); c != nil && c.Status == metav1.ConditionTrue {
			setCond(g, CondPlacementDiffersFromSpec, metav1.ConditionFalse, "Same", "")
		}
		return
	}
	msg := fmt.Sprintf("spec.placement.members is %s but the group's replicas are recorded on %s; the group changes no replica for it: "+
		"a person's edit is executed as copy changes by the rebalance planner (docs/design/18-scale-out.md 6.3 rule 1); until then nothing is changed",
		strings.Join(a, ", "), strings.Join(b, ", "))
	if prev := findCond(st.orig, CondPlacementDiffersFromSpec); prev == nil || prev.Status != metav1.ConditionTrue || prev.Message != msg {
		st.events = append(st.events, [3]string{corev1.EventTypeWarning, CondPlacementDiffersFromSpec, msg})
	}
	setCond(g, CondPlacementDiffersFromSpec, metav1.ConditionTrue, "SpecEdited", msg)
}
