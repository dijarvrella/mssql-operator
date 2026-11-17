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
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
)

// reconcileRollout runs one step of the staged rollout and returns a requeue interval.
func (r *Reconciler) reconcileRollout(ctx context.Context, set *sqlv1alpha1.SQLInstanceSet,
	views []MemberView, stsByMember map[string]*appsv1.StatefulSet) (time.Duration, error) {
	d := PlanRollout(views, set.Status.Rollout)
	viewOf := func(name string) MemberView {
		for _, v := range views {
			if v.Name == name {
				return v
			}
		}
		return MemberView{Name: name, Primaries: -1}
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

	case ActionStart:
		v := viewOf(d.Member)
		now := metav1.NewTime(r.now())
		rev := ""
		if sts := stsByMember[d.Member]; sts != nil {
			rev = sts.Status.UpdateRevision
		}
		set.Status.Rollout = &sqlv1alpha1.RolloutStatus{
			Member: d.Member, Revision: rev, Phase: PhasePreparing, PodUID: v.PodUID, StartedAt: &now,
		}
		r.setCondition(set, CondRolloutInProgress, metav1.ConditionTrue, "Started", "restarting member "+d.Member)
		r.event(set, corev1.EventTypeNormal, "RolloutStarted", "member "+d.Member)
		return time.Second, nil

	case ActionPrepare:
		v := viewOf(d.Member)
		ready, reason, err := r.Coordinator.PrepareRestart(ctx, set, v)
		if err != nil {
			return 0, fmt.Errorf("prepare restart of %s: %w", d.Member, err)
		}
		if !ready {
			set.Status.Rollout.Message = reason
			r.setCondition(set, CondRolloutInProgress, metav1.ConditionTrue, "RestartRefused", reason)
			r.event(set, corev1.EventTypeWarning, "RestartRefused", reason)
			return 30 * time.Second, nil
		}
		set.Status.Rollout.Phase = PhaseRestarting
		set.Status.Rollout.PodUID = v.PodUID
		set.Status.Rollout.Message = ""
		return time.Second, r.deleteMemberPod(ctx, set, d.Member, v.PodUID)

	case ActionDeletePod:
		return 5 * time.Second, r.deleteMemberPod(ctx, set, d.Member, set.Status.Rollout.PodUID)

	case ActionVerify:
		set.Status.Rollout.Phase = PhaseVerifying
		done, reason, err := r.Coordinator.RestartComplete(ctx, set, viewOf(d.Member))
		if err != nil {
			return 0, fmt.Errorf("verify restart of %s: %w", d.Member, err)
		}
		if !done {
			set.Status.Rollout.Message = reason
			return 10 * time.Second, nil
		}
		r.event(set, corev1.EventTypeNormal, "RolloutMemberDone", "member "+d.Member)
		set.Status.Rollout = nil
		r.setCondition(set, CondRolloutInProgress, metav1.ConditionFalse, "MemberDone", "member "+d.Member+" restarted")
		return time.Second, nil
	}
	return 0, nil
}

// deleteMemberPod deletes the member pod only if it is still the pod recorded in the rollout
// (UID precondition), so a pod that was already replaced is never deleted again.
func (r *Reconciler) deleteMemberPod(ctx context.Context, set *sqlv1alpha1.SQLInstanceSet, member, uid string) error {
	pod := &corev1.Pod{}
	pod.Name, pod.Namespace = PodName(set, member), set.Namespace
	opts := []client.DeleteOption{}
	if uid != "" {
		u := types.UID(uid)
		opts = append(opts, client.Preconditions{UID: &u})
	}
	err := r.Delete(ctx, pod, opts...)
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

// SetupWithManager registers the controller. Children are watched by label, not by owner
// reference, because the set owns nothing in the garbage-collection sense.
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.Coordinator == nil {
		r.Coordinator = RefuseWithPrimaries{}
	}
	if r.SQL == nil {
		r.SQL = TDSClient{}
	}
	h := handler.EnqueueRequestsFromMapFunc(mapByLabel)
	return ctrl.NewControllerManagedBy(mgr).
		For(&sqlv1alpha1.SQLInstanceSet{}).
		Watches(&appsv1.StatefulSet{}, h).
		Watches(&corev1.Pod{}, h).
		Watches(&networkingv1.NetworkPolicy{}, h).
		Named("sqlinstanceset").
		Complete(r)
}
