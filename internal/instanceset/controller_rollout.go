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
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/selection"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
)

// reconcileRollout runs one step of the staged rollout and returns a requeue interval. Every
// change of status.rollout is written at once with an optimistic lock (persistStatus) before any
// pod is deleted; a conflict stops the step without acting.
func (r *Reconciler) reconcileRollout(ctx context.Context, st *reconcileState,
	views []MemberView, stsByMember map[string]*appsv1.StatefulSet) (time.Duration, error) {
	set := st.set
	d := PlanRollout(views, set.Status.Rollout)
	viewOf := func(name string) MemberView {
		for _, v := range views {
			if v.Name == name {
				return v
			}
		}
		return MemberView{Name: name, Primaries: -1}
	}
	revisionOf := func(member string) string {
		if sts := stsByMember[member]; sts != nil {
			return sts.Status.UpdateRevision
		}
		return ""
	}
	if d.Action != ActionRecover {
		r.setCondition(set, CondRecoveryBlocked, metav1.ConditionFalse, "None", "")
	}
	switch d.Action {
	case ActionNone:
		r.setCondition(set, CondRolloutInProgress, metav1.ConditionFalse, "UpToDate", "every member runs the current revision")
		return 0, nil

	case ActionWait:
		if set.Status.Rollout != nil {
			set.Status.Rollout.Message = d.Reason
		}
		r.setCondition(set, CondRolloutInProgress, metav1.ConditionTrue, "Waiting", d.Reason)
		return 10 * time.Second, nil

	case ActionAbort:
		if err := r.persistStatus(ctx, st, func(s *sqlv1alpha1.SQLInstanceSetStatus) { s.Rollout = nil }); err != nil {
			return 0, err
		}
		r.event(set, corev1.EventTypeNormal, "RolloutStepAborted", fmt.Sprintf("member %s: %s; planning again", d.Member, d.Reason))
		r.setCondition(set, CondRolloutInProgress, metav1.ConditionTrue, "Replanning", d.Reason)
		return time.Second, nil

	case ActionRevert:
		next := *set.Status.Rollout
		next.Phase, next.Message = PhasePreparing, d.Reason
		if err := r.persistStatus(ctx, st, func(s *sqlv1alpha1.SQLInstanceSetStatus) { s.Rollout = next.DeepCopy() }); err != nil {
			return 0, err
		}
		r.event(set, corev1.EventTypeWarning, "RestartReverted",
			fmt.Sprintf("member %s: restart was recorded but not done; back to Preparing: %s", d.Member, d.Reason))
		r.setCondition(set, CondRolloutInProgress, metav1.ConditionTrue, "Reverted", d.Reason)
		return 10 * time.Second, nil

	case ActionStart:
		v := viewOf(d.Member)
		now := metav1.NewTime(r.now())
		start := &sqlv1alpha1.RolloutStatus{
			Member: d.Member, Revision: revisionOf(d.Member), Phase: PhasePreparing, PodUID: v.PodUID, StartedAt: &now,
		}
		if err := r.persistStatus(ctx, st, func(s *sqlv1alpha1.SQLInstanceSetStatus) { s.Rollout = start.DeepCopy() }); err != nil {
			return 0, err
		}
		r.setCondition(set, CondRolloutInProgress, metav1.ConditionTrue, "Started", "restarting member "+d.Member)
		r.event(set, corev1.EventTypeNormal, "RolloutStarted", "member "+d.Member)
		return time.Second, nil

	case ActionPrepare:
		return r.prepareAndRestart(ctx, st, viewOf(d.Member))

	case ActionRecover:
		return r.recoverMember(ctx, st, views, viewOf(d.Member), revisionOf(d.Member))

	case ActionVerify:
		done, reason, err := r.Coordinator.RestartComplete(ctx, set, viewOf(d.Member))
		if err != nil {
			return 0, fmt.Errorf("verify restart of %s: %w", d.Member, err)
		}
		if !done {
			next := *set.Status.Rollout
			next.Phase, next.Message = PhaseVerifying, reason
			if err := r.persistStatus(ctx, st, func(s *sqlv1alpha1.SQLInstanceSetStatus) { s.Rollout = next.DeepCopy() }); err != nil {
				return 0, err
			}
			return 10 * time.Second, nil
		}
		if err := r.persistStatus(ctx, st, func(s *sqlv1alpha1.SQLInstanceSetStatus) { s.Rollout = nil }); err != nil {
			return 0, err
		}
		r.event(set, corev1.EventTypeNormal, "RolloutMemberDone", "member "+d.Member)
		r.setCondition(set, CondRolloutInProgress, metav1.ConditionFalse, "MemberDone", "member "+d.Member+" restarted")
		return time.Second, nil
	}
	return 0, nil
}

// prepareAndRestart asks the coordinator; on refusal it records Preparing with the reason (also when
// a restart had been recorded but not carried out); on consent it records Restarting with the pod
// UID and only then deletes that pod.
func (r *Reconciler) prepareAndRestart(ctx context.Context, st *reconcileState, v MemberView) (time.Duration, error) {
	set := st.set
	ready, reason, err := r.Coordinator.PrepareRestart(ctx, set, v)
	if err != nil {
		return 0, fmt.Errorf("prepare restart of %s: %w", v.Name, err)
	}
	cur := *set.Status.Rollout
	if !ready {
		if cur.Message != reason || cur.Phase != PhasePreparing {
			r.event(set, corev1.EventTypeWarning, "RestartRefused", reason)
			next := cur
			next.Phase, next.Message = PhasePreparing, reason
			if err := r.persistStatus(ctx, st, func(s *sqlv1alpha1.SQLInstanceSetStatus) { s.Rollout = next.DeepCopy() }); err != nil {
				return 0, err
			}
		}
		r.setCondition(set, CondRolloutInProgress, metav1.ConditionTrue, "RestartRefused", reason)
		return 30 * time.Second, nil
	}
	next := cur
	next.Phase, next.PodUID, next.Message = PhaseRestarting, v.PodUID, ""
	if err := r.persistStatus(ctx, st, func(s *sqlv1alpha1.SQLInstanceSetStatus) { s.Rollout = next.DeepCopy() }); err != nil {
		return 0, err
	}
	return 5 * time.Second, r.deleteMemberPod(ctx, set, v.Name, v.PodUID)
}

// maxRecoveryRecords bounds status.recoveryRestarts (oldest dropped first).
const maxRecoveryRecords = 20

// recoverMember restarts a member that is the only unhealthy member and runs an outdated revision
// (for example a bad image that was reverted), so the set can converge. It requires that the member
// holds no primaries, by its own probe or, when it cannot answer, by every healthy peer's view; an
// unknown count refuses. At most one recovery restart per member and revision; after that the
// condition RecoveryBlocked names the manual step.
func (r *Reconciler) recoverMember(ctx context.Context, st *reconcileState, views []MemberView, v MemberView, revision string) (time.Duration, error) {
	set := st.set
	block := func(reason string) (time.Duration, error) {
		msg := fmt.Sprintf("member %s (pod %s) is unhealthy and outdated: %s. Manual step: check that it holds no primary replica, "+
			"then delete the pod by hand (kubectl -n %s delete pod %s) or fix the image", v.Name, PodName(set, v.Name), reason,
			set.Namespace, PodName(set, v.Name))
		r.setCondition(set, CondRecoveryBlocked, metav1.ConditionTrue, "RecoveryRefused", msg)
		r.setCondition(set, CondRolloutInProgress, metav1.ConditionTrue, "Blocked", msg)
		if set.Status.Rollout != nil && set.Status.Rollout.Recovery {
			if err := r.persistStatus(ctx, st, func(s *sqlv1alpha1.SQLInstanceSetStatus) { s.Rollout = nil }); err != nil {
				return 0, err
			}
		}
		return time.Minute, nil
	}
	resuming := set.Status.Rollout != nil && set.Status.Rollout.Recovery && set.Status.Rollout.PodUID == v.PodUID
	if !resuming {
		for _, rr := range set.Status.RecoveryRestarts {
			if rr.Member == v.Name && rr.Revision == revision {
				return block(fmt.Sprintf("one recovery restart was already done for revision %s", revision))
			}
		}
	}
	// Re-check the premise: still the only unhealthy member.
	for _, o := range views {
		if o.Name != v.Name && !o.healthy() {
			return block(fmt.Sprintf("member %s is unhealthy too", o.Name))
		}
	}
	primaries := v.Primaries
	if !v.Reachable {
		primaries = r.primariesByPeers(ctx, set, views, v.Name)
	}
	switch {
	case primaries < 0:
		return block("its number of primary replicas is unknown")
	case primaries > 0:
		return block(fmt.Sprintf("it holds %d primary replica(s)", primaries))
	}
	now := metav1.NewTime(r.now())
	rollout := &sqlv1alpha1.RolloutStatus{Member: v.Name, Revision: revision, Phase: PhaseRestarting, PodUID: v.PodUID,
		StartedAt: &now, Recovery: true, Message: "recovery restart: only unhealthy member, outdated, no primaries"}
	if err := r.persistStatus(ctx, st, func(s *sqlv1alpha1.SQLInstanceSetStatus) {
		s.Rollout = rollout.DeepCopy()
		if !resuming {
			s.RecoveryRestarts = append(s.RecoveryRestarts, sqlv1alpha1.RecoveryRestart{Member: v.Name, Revision: revision, At: now})
			if len(s.RecoveryRestarts) > maxRecoveryRecords {
				s.RecoveryRestarts = s.RecoveryRestarts[len(s.RecoveryRestarts)-maxRecoveryRecords:]
			}
		}
	}); err != nil {
		return 0, err
	}
	r.event(set, corev1.EventTypeWarning, "RecoveryRestart", fmt.Sprintf("member %s: %s", v.Name, rollout.Message))
	return 5 * time.Second, r.deleteMemberPod(ctx, set, v.Name, v.PodUID)
}

// primariesByPeers asks every healthy peer how many groups it sees with member as PRIMARY. Any
// peer that cannot answer makes the result unknown (-1).
func (r *Reconciler) primariesByPeers(ctx context.Context, set *sqlv1alpha1.SQLInstanceSet, views []MemberView, member string) int32 {
	sa, err := r.secretValue(ctx, set.Namespace, set.Spec.SAPasswordSecretRef.Name, set.Spec.SAPasswordSecretRef.Key)
	if err != nil {
		return -1
	}
	ips := map[string]string{}
	for _, ms := range set.Status.Members {
		ips[ms.Name] = ms.PodIP
	}
	var maxSeen int32
	asked := 0
	for _, o := range views {
		if o.Name == member {
			continue
		}
		if !o.healthy() || ips[o.Name] == "" {
			return -1
		}
		n, err := r.SQL.PrimariesOf(ctx, Target{Host: ips[o.Name], Port: SQLPort, User: "sa", Password: sa}, PodName(set, member))
		if err != nil {
			return -1
		}
		asked++
		maxSeen = max(maxSeen, n)
	}
	if asked == 0 {
		return -1
	}
	return maxSeen
}

// deleteMemberPod deletes the member pod only if it is still the pod recorded in the rollout
// (UID precondition), so a pod that was already replaced is never deleted.
func (r *Reconciler) deleteMemberPod(ctx context.Context, set *sqlv1alpha1.SQLInstanceSet, member, uid string) error {
	if uid == "" {
		return fmt.Errorf("refusing to delete pod of member %s without a recorded UID", member)
	}
	pod := &corev1.Pod{}
	pod.Name, pod.Namespace = PodName(set, member), set.Namespace
	u := types.UID(uid)
	err := r.Delete(ctx, pod, client.Preconditions{UID: &u})
	if err == nil {
		r.event(set, corev1.EventTypeNormal, "MemberRestart", "deleted pod "+pod.Name+" for the rollout")
		return nil
	}
	if apierrors.IsNotFound(err) || apierrors.IsConflict(err) {
		return nil
	}
	return err
}

// summarize sets phase and the Ready/Configured conditions.
func (r *Reconciler) summarize(set *sqlv1alpha1.SQLInstanceSet, views []MemberView) {
	healthy, configured := 0, 0
	for _, v := range views {
		if v.healthy() {
			healthy++
		}
		if v.Configured {
			configured++
		}
	}
	n := len(views)
	switch {
	case set.Status.Rollout != nil:
		set.Status.Phase = PhaseSetRollingOut
	case healthy == n:
		set.Status.Phase = PhaseSetReady
	case healthy == 0:
		set.Status.Phase = PhaseSetPending
	default:
		set.Status.Phase = PhaseSetDegraded
	}
	msg := fmt.Sprintf("%d/%d members ready, reachable and configured", healthy, n)
	if healthy == n {
		r.setCondition(set, CondReady, metav1.ConditionTrue, "AllMembersHealthy", msg)
	} else {
		r.setCondition(set, CondReady, metav1.ConditionFalse, "MembersNotHealthy", msg)
	}
	cmsg := fmt.Sprintf("%d/%d members configured (endpoint, certificates, sp_configure, credential)", configured, n)
	if configured == n {
		r.setCondition(set, CondConfigured, metav1.ConditionTrue, "Configured", cmsg)
	} else {
		r.setCondition(set, CondConfigured, metav1.ConditionFalse, "NotConfigured", cmsg)
	}
}

// mapByLabel enqueues the set named in an object's instance-set label.
func mapByLabel(_ context.Context, obj client.Object) []reconcile.Request {
	name, ok := obj.GetLabels()[LabelInstanceSet]
	if !ok || name == "" {
		return nil
	}
	return []reconcile.Request{{NamespacedName: types.NamespacedName{Name: name, Namespace: obj.GetNamespace()}}}
}

// SetupWithManager registers the controller with its own cache that holds only objects carrying
// the instance-set label (StatefulSets, Pods, PVCs, ConfigMaps, Services, NetworkPolicies, PDBs),
// so this controller adds no cluster-wide informer. Secrets and PersistentVolumes are read
// directly from the API server and never cached. Children are watched by label, not owner
// reference, because the set owns nothing in the garbage-collection sense.
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.Coordinator == nil {
		r.Coordinator = RefuseWithPrimaries{}
	}
	if r.SQL == nil {
		r.SQL = TDSClient{}
	}
	req, err := labels.NewRequirement(LabelInstanceSet, selection.Exists, nil)
	if err != nil {
		return err
	}
	sel := labels.NewSelector().Add(*req)
	scoped := map[client.Object]cache.ByObject{}
	for _, obj := range []client.Object{&appsv1.StatefulSet{}, &corev1.Pod{}, &corev1.PersistentVolumeClaim{},
		&corev1.ConfigMap{}, &corev1.Service{}, &networkingv1.NetworkPolicy{}, &policyv1.PodDisruptionBudget{}} {
		scoped[obj] = cache.ByObject{Label: sel}
	}
	c, err := cache.New(mgr.GetConfig(), cache.Options{Scheme: mgr.GetScheme(), Mapper: mgr.GetRESTMapper(), ByObject: scoped})
	if err != nil {
		return err
	}
	if err := mgr.Add(c); err != nil {
		return err
	}
	cl, err := client.New(mgr.GetConfig(), client.Options{
		Scheme: mgr.GetScheme(), Mapper: mgr.GetRESTMapper(),
		Cache: &client.CacheOptions{Reader: c, DisableFor: []client.Object{&corev1.Secret{}, &corev1.PersistentVolume{}}},
	})
	if err != nil {
		return err
	}
	r.Client = cl
	r.APIReader = mgr.GetAPIReader()

	b := ctrl.NewControllerManagedBy(mgr).For(&sqlv1alpha1.SQLInstanceSet{}).Named("sqlinstanceset")
	for _, obj := range []client.Object{&appsv1.StatefulSet{}, &corev1.Pod{}, &networkingv1.NetworkPolicy{}} {
		b = b.WatchesRawSource(source.Kind(c, obj, handler.EnqueueRequestsFromMapFunc(mapByLabel)))
	}
	return b.Complete(r)
}
