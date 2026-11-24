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
	"slices"
	"sort"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
)

// Member life cycle of scale-out (docs/design/18-scale-out.md sections 4 and 7).

// ActiveAfter is how long a Joining member must pass the add-member gate without a break before it
// becomes Active.
const ActiveAfter = 2 * time.Minute

// rgStateApplied is the Resource Governor member state "Applied" (internal/rg, which imports this
// package).
const rgStateApplied = "Applied"

// specAccepted reports whether the set controller found THIS generation of the spec valid: Valid is
// True and was written for metadata.generation. Right after a spec edit the generation moves on
// while the stored condition still describes the previous spec, so the edit is not accepted yet
// (review of PR #52: groups requeued by the edit must not act on it before the set controller has).
func specAccepted(set *sqlv1alpha1.SQLInstanceSet) bool {
	c := apimeta.FindStatusCondition(set.Status.Conditions, CondValid)
	return c != nil && c.Status == metav1.ConditionTrue && c.ObservedGeneration == set.Generation
}

// EffectiveMembers are the members every controller works with: spec.members once the set
// controller accepted this generation of the spec (or for a set it never observed), otherwise the
// members of the last valid state (status.members, with their spec entry when the name is still
// there). An edited member list therefore reaches the groups, logins, Resource Governor, moves and
// probes only after the set controller accepted it, and an invalid one never (review point 2 of
// design 18).
func EffectiveMembers(set *sqlv1alpha1.SQLInstanceSet) []sqlv1alpha1.InstanceSetMember {
	if specAccepted(set) || len(set.Status.Members) == 0 {
		return set.Spec.Members
	}
	spec := map[string]sqlv1alpha1.InstanceSetMember{}
	for _, m := range set.Spec.Members {
		spec[m.Name] = m
	}
	out := make([]sqlv1alpha1.InstanceSetMember, 0, len(set.Status.Members))
	for _, ms := range set.Status.Members {
		m, ok := spec[ms.Name]
		if !ok {
			m = sqlv1alpha1.InstanceSetMember{Name: ms.Name}
		}
		out = append(out, m)
	}
	return out
}

// PhaseOf returns a member's recorded phase ("" when the set's operator predates SQLOP-19 or the
// member was never observed).
func PhaseOf(set *sqlv1alpha1.SQLInstanceSet, member string) sqlv1alpha1.MemberPhase {
	for _, ms := range set.Status.Members {
		if ms.Name == member {
			return ms.Phase
		}
	}
	return ""
}

// IsJoining reports a member that was added and has not become Active yet: its phase is Joining,
// or the set lists it and has no status entry for it yet (just appended, or a set the set
// controller has not observed). It holds no replica and no login yet, and is left out of everything
// that needs "every member" (design 18, 4.2). One rule for every controller (with Placeable).
func IsJoining(set *sqlv1alpha1.SQLInstanceSet, member string) bool {
	for _, ms := range set.Status.Members {
		if ms.Name == member {
			return ms.Phase == sqlv1alpha1.MemberJoining
		}
	}
	return true
}

// Placeable reports whether a new replica, a new group's primary or a move may go to the member:
// listed by the spec and by the effective members (the accepted spec, else the last valid state),
// not asked to drain, not Joining, Draining or Drained. A member without a phase under an operator
// that predates SQLOP-19 is Active.
func Placeable(set *sqlv1alpha1.SQLInstanceSet, member string) bool {
	m, inSpec := memberByName(set, member)
	if !inSpec || m.Drain || IsJoining(set, member) {
		return false
	}
	if !slices.ContainsFunc(EffectiveMembers(set), func(e sqlv1alpha1.InstanceSetMember) bool { return e.Name == member }) {
		return false
	}
	switch PhaseOf(set, member) {
	case sqlv1alpha1.MemberDraining, sqlv1alpha1.MemberDrained:
		return false
	}
	return true
}

// PlaceableMembers are the effective members that may receive a new replica: the default placement
// of a new group and of a move.
func PlaceableMembers(set *sqlv1alpha1.SQLInstanceSet) []string {
	var out []string
	for _, m := range EffectiveMembers(set) {
		if Placeable(set, m.Name) {
			out = append(out, m.Name)
		}
	}
	return out
}

// ServingMembers are the effective members that are not Joining, in spec order: the members a
// group's default placement, the tenant logins and a move's default members cover.
func ServingMembers(set *sqlv1alpha1.SQLInstanceSet) []string {
	var out []string
	for _, m := range EffectiveMembers(set) {
		if !IsJoining(set, m.Name) {
			out = append(out, m.Name)
		}
	}
	return out
}

// initPhase gives a member without a phase its phase. Joining is for a member appended to a set
// that already ran: one that is not in the previous status of a set that had members. The members
// of a new set, and the members a set had under an operator that predates SQLOP-19, are Active at
// once (nothing runs on a new set yet, and an existing member is already part of every group).
func initPhase(ms *sqlv1alpha1.MemberStatus, known, setExisted bool, now time.Time) {
	if ms.Phase != "" {
		return
	}
	if setExisted && !known {
		ms.Phase = sqlv1alpha1.MemberJoining
		return
	}
	t := metav1.NewTime(now)
	ms.Phase, ms.ActiveSince = sqlv1alpha1.MemberActive, &t
}

// joinGate returns why statuses[i] (a Joining member) does not pass the add-member gate yet, ""
// when it does (design 18, 4.3): healthy (pod Ready, reachable, configured with every known peer
// certificate), its own certificate stored, trusted by every other non-Joining member (each is
// Configured with the current peer set, which includes this member's certificate), the backup
// credential applied when the set has one, and Resource Governor applied when the set uses it.
func joinGate(set *sqlv1alpha1.SQLInstanceSet, statuses []sqlv1alpha1.MemberStatus, views []MemberView, i int, acc *sqlAccess) string {
	ms := statuses[i]
	if !views[i].healthy() {
		return "waiting for the pod to be ready, reachable and configured"
	}
	if acc == nil || len(acc.certs.BinaryData[ms.Name]) == 0 {
		return "waiting for its endpoint certificate to be stored"
	}
	for j, o := range statuses {
		if j != i && o.Phase != sqlv1alpha1.MemberJoining && !o.Configured {
			return fmt.Sprintf("waiting for member %s to trust its endpoint certificate", o.Name)
		}
	}
	if v := acc.versions[ms.Name]; v != "" {
		for _, o := range statuses {
			if ov := acc.versions[o.Name]; o.Name != ms.Name && o.Phase != sqlv1alpha1.MemberJoining && ov != "" && ov != v {
				return fmt.Sprintf("it runs SQL Server %s and member %s runs %s; a member joins only on the set's build", v, o.Name, ov)
			}
		}
	}
	if acc.credential != nil && ms.CredentialHash != acc.credential.Hash() {
		return "waiting for the backup credential"
	}
	if set.Spec.ResourceGovernor != nil {
		state := "unknown"
		if rg := set.Status.ResourceGovernor; rg != nil {
			for _, m := range rg.Members {
				if m.Name == ms.Name {
					state = m.State
				}
			}
		}
		if state != rgStateApplied {
			return fmt.Sprintf("waiting for Resource Governor (state %s)", state)
		}
	}
	return ""
}

// updatePhases moves Joining members to Active after the gate held for ActiveAfter, and follows
// spec.members[].drain for the others (Active <-> Draining; Drained is decided by reconcileDrain).
func (r *Reconciler) updatePhases(set *sqlv1alpha1.SQLInstanceSet, statuses []sqlv1alpha1.MemberStatus, views []MemberView, acc *sqlAccess, now time.Time) {
	for i := range statuses {
		ms := &statuses[i]
		spec, _ := memberByName(set, ms.Name)
		if ms.Phase == sqlv1alpha1.MemberJoining {
			if why := joinGate(set, statuses, views, i, acc); why != "" {
				ms.ActiveSince = nil
				if ms.Message == "" {
					ms.Message = "joining: " + why
				}
				continue
			}
			if ms.ActiveSince == nil {
				t := metav1.NewTime(now)
				ms.ActiveSince = &t
			}
			if held := now.Sub(ms.ActiveSince.Time); held < ActiveAfter {
				ms.Message = fmt.Sprintf("joining: add-member gate passed %s ago; Active after %s", held.Round(time.Second), ActiveAfter)
				continue
			}
			ms.Phase, ms.Message = sqlv1alpha1.MemberActive, ""
			r.event(set, corev1.EventTypeNormal, "MemberActive", "member "+ms.Name+" passed the add-member gate and is Active")
			continue
		}
		switch {
		case spec.Drain && ms.Phase == sqlv1alpha1.MemberActive:
			ms.Phase = sqlv1alpha1.MemberDraining
			r.event(set, corev1.EventTypeNormal, "MemberDraining", "member "+ms.Name+": spec.members[].drain is set")
		case !spec.Drain && (ms.Phase == sqlv1alpha1.MemberDraining || ms.Phase == sqlv1alpha1.MemberDrained):
			ms.Phase = sqlv1alpha1.MemberActive
			r.event(set, corev1.EventTypeNormal, "MemberUndrained", "member "+ms.Name+": spec.members[].drain was cleared; nothing moves back until the planner does")
		}
	}
}

// DrainCoordinator is implemented by the group coordinator: it moves a draining member's primaries
// off (planned moves, when allowed) and reports what still holds the member.
type DrainCoordinator interface {
	// DrainProgress returns done=true when no group holds a primary or a copy on member; otherwise
	// what it waits for (and it may have requested planned moves).
	DrainProgress(ctx context.Context, set *sqlv1alpha1.SQLInstanceSet, member string) (done bool, waiting string, err error)
}

// reconcileDrain decides Drained for every Draining (or Drained) member: the groups record nothing
// on it (DrainProgress) and its own probe shows no availability group replica at all.
func (r *Reconciler) reconcileDrain(ctx context.Context, st *reconcileState) error {
	set := st.set
	for i := range set.Status.Members {
		ms := &set.Status.Members[i]
		if ms.Phase != sqlv1alpha1.MemberDraining && ms.Phase != sqlv1alpha1.MemberDrained {
			continue
		}
		if _, pending := st.pendingRemoval[ms.Name]; pending {
			continue // left the list; removeMembers re-checks it every pass
		}
		dc, ok := r.Coordinator.(DrainCoordinator)
		if !ok {
			ms.Phase, ms.Message = sqlv1alpha1.MemberDraining, "draining: no group coordinator in this operator; nothing is moved"
			continue
		}
		done, waiting, err := dc.DrainProgress(ctx, set, ms.Name)
		if err != nil {
			return fmt.Errorf("drain progress of %s: %w", ms.Name, err)
		}
		switch {
		case !done:
			ms.Phase, ms.Message = sqlv1alpha1.MemberDraining, "draining: "+waiting
		case !ms.Reachable || ms.Primaries != 0 || st.replicas == nil || st.replicas[ms.Name] != 0 || st.standalone[ms.Name] != 0:
			ms.Phase = sqlv1alpha1.MemberDraining
			ms.Message = fmt.Sprintf("draining: the groups and moves record nothing on %s, but its own probe must show no availability group replica "+
				"and no user database outside a group (reachable %v, primaries %d, replicas %d, databases outside a group %d)",
				ms.Name, ms.Reachable, ms.Primaries, st.replicas[ms.Name], st.standalone[ms.Name])
		default:
			if ms.Phase != sqlv1alpha1.MemberDrained {
				r.event(set, corev1.EventTypeNormal, "MemberDrained", "member "+ms.Name+" holds no primary and no copy; it may now be removed from spec.members")
			}
			ms.Phase, ms.Message = sqlv1alpha1.MemberDrained, "drained: it may be removed from spec.members (its PVC is kept)"
		}
	}
	return nil
}

// reportRemovalRefused sets MemberRemovalRefused for members that left spec.members while they
// still hold something (not Drained, not Joining).
func reportRemovalRefused(set *sqlv1alpha1.SQLInstanceSet) {
	inSpec := map[string]bool{}
	for _, m := range set.Spec.Members {
		inSpec[m.Name] = true
	}
	var refused []string
	for _, ms := range set.Status.Members {
		if !inSpec[ms.Name] && ms.Phase != sqlv1alpha1.MemberDrained && ms.Phase != sqlv1alpha1.MemberJoining {
			refused = append(refused, fmt.Sprintf("%s (phase %q)", ms.Name, ms.Phase))
		}
	}
	if len(refused) == 0 {
		setCond(set, sqlv1alpha1.ConditionMemberRemovalRefused, metav1.ConditionFalse, "None", "")
		return
	}
	setCond(set, sqlv1alpha1.ConditionMemberRemovalRefused, metav1.ConditionTrue, "NotDrained",
		"removed from spec.members before they were drained: "+strings.Join(refused, ", ")+
			"; they stay members and are still probed. Put them back, set spec.members[].drain and remove them once Drained")
}

func setCond(set *sqlv1alpha1.SQLInstanceSet, typ string, s metav1.ConditionStatus, reason, msg string) {
	apimeta.SetStatusCondition(&set.Status.Conditions, metav1.Condition{
		Type: typ, Status: s, Reason: reason, Message: msg, ObservedGeneration: set.Generation,
	})
}

// removeMembers removes the members that left spec.members after they were Drained (or while still
// Joining): their StatefulSet is scaled to 0 replicas (the operator never deletes a StatefulSet; a
// person may delete the empty object), their PVC is kept (retention Retain), their name goes to
// status.removedMembers and is never accepted again, and their endpoint certificate leaves the
// peer set of the others.
func (r *Reconciler) removeMembers(ctx context.Context, st *reconcileState) error {
	set := st.set
	st.pendingRemoval = map[string]string{}
	inSpec := map[string]bool{}
	for _, m := range set.Spec.Members {
		inSpec[m.Name] = true
	}
	for _, ms := range set.Status.Members {
		if inSpec[ms.Name] || (ms.Phase != sqlv1alpha1.MemberDrained && ms.Phase != sqlv1alpha1.MemberJoining) {
			continue
		}
		why, err := r.removable(ctx, set, ms.Name, ms.Phase)
		if err != nil {
			return err
		}
		if why != "" {
			st.pendingRemoval[ms.Name] = why
			continue
		}
		sts := &appsv1.StatefulSet{}
		err = r.Get(ctx, types.NamespacedName{Name: StatefulSetName(set, ms.Name), Namespace: set.Namespace}, sts)
		switch {
		case apierrors.IsNotFound(err):
		case err != nil:
			return err
		case sts.Labels[LabelInstanceSet] != set.Name:
			st.adopt("StatefulSet", sts.Name)
		case sts.Spec.Replicas == nil || *sts.Spec.Replicas != 0:
			zero := int32(0)
			sts.Spec.Replicas = &zero
			if err := r.Update(ctx, sts); err != nil {
				return fmt.Errorf("scale removed member %s to 0: %w", ms.Name, err)
			}
		}
		cm := &corev1.ConfigMap{}
		err = r.Get(ctx, types.NamespacedName{Name: CertConfigMapName(set), Namespace: set.Namespace}, cm)
		switch {
		case apierrors.IsNotFound(err):
		case err != nil:
			return err
		case cm.Labels[LabelInstanceSet] == set.Name && cm.BinaryData[ms.Name] != nil:
			delete(cm.BinaryData, ms.Name)
			if err := r.Update(ctx, cm); err != nil {
				return fmt.Errorf("drop the certificate of removed member %s: %w", ms.Name, err)
			}
		}
		if !slices.ContainsFunc(set.Status.RemovedMembers, func(rm sqlv1alpha1.RemovedMember) bool { return rm.Name == ms.Name }) {
			set.Status.RemovedMembers = append(set.Status.RemovedMembers, sqlv1alpha1.RemovedMember{
				Name: ms.Name, RemovedAt: metav1.NewTime(r.now()), PVC: PVCName(set, ms.Name)})
			r.event(set, corev1.EventTypeNormal, "MemberRemoved", fmt.Sprintf(
				"member %s removed: StatefulSet scaled to 0, PVC %s kept; the name is never used again", ms.Name, PVCName(set, ms.Name)))
		}
	}
	return nil
}

// removable re-checks in this pass, right before a member's StatefulSet is scaled to 0, that
// nothing is left on it ("" = removable): the groups and moves record nothing there (the drain
// coordinator; required for a Drained member) and, when its pod runs, its own probe now shows no
// primary, no availability group replica and no user database outside a group.
func (r *Reconciler) removable(ctx context.Context, set *sqlv1alpha1.SQLInstanceSet, member string, phase sqlv1alpha1.MemberPhase) (string, error) {
	dc, ok := r.Coordinator.(DrainCoordinator)
	switch {
	case ok:
		done, waiting, err := dc.DrainProgress(ctx, set, member)
		if err != nil {
			return "", err
		}
		if !done {
			return waiting, nil
		}
	case phase == sqlv1alpha1.MemberDrained:
		return "no group coordinator in this operator to confirm the drain", nil
	}
	pod := &corev1.Pod{}
	err := r.Get(ctx, types.NamespacedName{Name: PodName(set, member), Namespace: set.Namespace}, pod)
	switch {
	case apierrors.IsNotFound(err):
		return "", nil
	case err != nil:
		return "", err
	case pod.Status.PodIP == "" || !podReady(pod):
		return "", nil // SQL Server does not run there (never scheduled, or not up)
	}
	ref := set.Spec.SAPasswordSecretRef
	sa, err := r.secretValue(ctx, set.Namespace, ref.Name, ref.Key)
	if err != nil {
		return "sa password: " + err.Error(), nil
	}
	info, err := r.SQL.Probe(ctx, Target{Host: pod.Status.PodIP, Port: SQLPort, User: "sa", Password: sa})
	if err != nil {
		return "its pod runs but cannot be probed now: " + err.Error(), nil
	}
	if info.Primaries != 0 || info.Replicas != 0 || info.Standalone != 0 {
		return fmt.Sprintf("its probe now shows %d primary replica(s), %d availability group replica(s) and %d user database(s) outside a group",
			info.Primaries, info.Replicas, info.Standalone), nil
	}
	return "", nil
}

// unschedulableReason is the scheduler's reason while the pod cannot be scheduled, "" otherwise.
func unschedulableReason(p *corev1.Pod) string {
	if p.Spec.NodeName != "" {
		return ""
	}
	for _, c := range p.Status.Conditions {
		if c.Type == corev1.PodScheduled && c.Status == corev1.ConditionFalse && c.Reason == corev1.PodReasonUnschedulable {
			return c.Message
		}
	}
	return ""
}

// reportScheduling sets MemberUnschedulable (the scheduler's reason per member) and
// MembersShareNode (two members on one node, possible with spread Preferred).
func (r *Reconciler) reportScheduling(set *sqlv1alpha1.SQLInstanceSet, statuses []sqlv1alpha1.MemberStatus) {
	var pending []string
	byNode := map[string][]string{}
	for _, ms := range statuses {
		if ms.Scheduling != "" {
			pending = append(pending, fmt.Sprintf("%s: %s", ms.Name, ms.Scheduling))
		}
		if ms.Node != "" {
			byNode[ms.Node] = append(byNode[ms.Node], ms.Name)
		}
	}
	if len(pending) > 0 {
		msg := strings.Join(pending, "; ")
		prev := apimeta.FindStatusCondition(set.Status.Conditions, sqlv1alpha1.ConditionMemberUnschedulable)
		if prev == nil || prev.Status != metav1.ConditionTrue || prev.Message != msg {
			r.event(set, corev1.EventTypeWarning, sqlv1alpha1.ConditionMemberUnschedulable, msg)
		}
		setCond(set, sqlv1alpha1.ConditionMemberUnschedulable, metav1.ConditionTrue, "Unschedulable", msg)
	} else {
		setCond(set, sqlv1alpha1.ConditionMemberUnschedulable, metav1.ConditionFalse, "None", "")
	}
	var shared []string
	for node, ms := range byNode {
		if len(ms) > 1 {
			sort.Strings(ms)
			shared = append(shared, fmt.Sprintf("%s on %s", strings.Join(ms, ", "), node))
		}
	}
	sort.Strings(shared)
	if len(shared) > 0 {
		setCond(set, sqlv1alpha1.ConditionMembersShareNode, metav1.ConditionTrue, "SharedNode",
			strings.Join(shared, "; ")+": losing that node loses those members together")
	} else {
		setCond(set, sqlv1alpha1.ConditionMembersShareNode, metav1.ConditionFalse, "OnePerNode", "every member runs on its own node")
	}
}

// observeOnly reads and probes the members of the last valid state while the spec is invalid
// (review point 2 of design 18): pod, node, IP, readiness, reachability and primaries are kept
// current for the groups; nothing is created, changed or configured, and a member counts as
// configured only while it runs the pod it was configured on.
func (r *Reconciler) observeOnly(ctx context.Context, set *sqlv1alpha1.SQLInstanceSet) {
	acc, accProblem := r.loadSQLAccess(ctx, set)
	now := metav1.NewTime(r.now())
	for i := range set.Status.Members {
		ms := &set.Status.Members[i]
		pod := &corev1.Pod{}
		err := r.Get(ctx, types.NamespacedName{Name: PodName(set, ms.Name), Namespace: set.Namespace}, pod)
		if err != nil {
			if apierrors.IsNotFound(err) {
				ms.Ready, ms.Reachable, ms.Configured, ms.PodIP, ms.Primaries = false, false, false, "", -1
				ms.Message = "pod not found"
			}
			continue
		}
		ms.Node, ms.PodIP, ms.Ready = pod.Spec.NodeName, pod.Status.PodIP, podReady(pod)
		ms.Scheduling = unschedulableReason(pod)
		if ms.ConfiguredPodUID != string(pod.UID) {
			ms.Configured = false
		}
		ms.Reachable, ms.Primaries = false, -1
		switch {
		case acc == nil:
			ms.Message = accProblem
			continue
		case pod.DeletionTimestamp != nil:
			ms.Message = "pod is terminating"
			continue
		case ms.PodIP == "" || !ms.Ready:
			ms.Message = "pod not ready"
			continue
		}
		info, perr := r.SQL.Probe(ctx, Target{Host: ms.PodIP, Port: SQLPort, User: "sa", Password: acc.saPassword})
		ms.LastProbe = &now
		if perr != nil {
			ms.ConsecutiveProbeFailures++
			ms.Message = "probe: " + perr.Error()
			continue
		}
		ms.ConsecutiveProbeFailures = 0
		ms.Reachable, ms.Primaries = true, info.Primaries
		ms.Message = "spec invalid: probed only, nothing configured"
	}
}
