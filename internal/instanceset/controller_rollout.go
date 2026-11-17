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

	case ActionAbort:
		r.event(set, corev1.EventTypeNormal, "RolloutStepAborted", fmt.Sprintf("member %s: %s; planning again", d.Member, d.Reason))
		set.Status.Rollout = nil
		r.setCondition(set, CondRolloutInProgress, metav1.ConditionTrue, "Replanning", d.Reason)
		return time.Second, nil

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
			if set.Status.Rollout.Message != reason {
				// Emit once per new reason, not on every requeue.
				r.event(set, corev1.EventTypeWarning, "RestartRefused", reason)
			}
			set.Status.Rollout.Message = reason
			r.setCondition(set, CondRolloutInProgress, metav1.ConditionTrue, "RestartRefused", reason)
			return 30 * time.Second, nil
		}
		// Persist Phase=Restarting with the target pod UID BEFORE deleting the pod. If this write
		// fails (conflict, API error), nothing is deleted. After a crash the recorded UID makes
		// sure only that pod is ever deleted.
		next := *set.Status.Rollout
		next.Phase, next.PodUID, next.Message = PhaseRestarting, v.PodUID, ""
		if err := r.persistRollout(ctx, set, &next); err != nil {
			return 0, fmt.Errorf("record restart of %s before deleting its pod: %w", d.Member, err)
		}
		return 5 * time.Second, r.deleteMemberPod(ctx, set, d.Member, v.PodUID)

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

// persistRollout writes status.rollout immediately, with an optimistic lock on the object's
// resourceVersion, and updates set to the stored state.
func (r *Reconciler) persistRollout(ctx context.Context, set *sqlv1alpha1.SQLInstanceSet, rollout *sqlv1alpha1.RolloutStatus) error {
	base := set.DeepCopy()
	set.Status.Rollout = rollout
	return r.Status().Patch(ctx, set, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{}))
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
