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
	"maps"
	"time"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/selection"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
)

// setChangeConcernsGroups lets an SQLInstanceSet event requeue its groups only when it changes
// something a group decides on: the spec (generation), a member's pod IP, or the set's deletion.
// Probe results, rollout progress and condition updates do not fan out to ~85 groups; the groups
// see them on their own requeue (30 s healthy, 10-15 s otherwise).
func setChangeConcernsGroups() predicate.Predicate {
	return predicate.Funcs{
		UpdateFunc: func(e event.UpdateEvent) bool {
			o, ok1 := e.ObjectOld.(*sqlv1alpha1.SQLInstanceSet)
			n, ok2 := e.ObjectNew.(*sqlv1alpha1.SQLInstanceSet)
			if !ok1 || !ok2 {
				return true
			}
			if o.Generation != n.Generation || !n.DeletionTimestamp.IsZero() {
				return true
			}
			ips := func(s *sqlv1alpha1.SQLInstanceSet) map[string]string {
				m := map[string]string{}
				for _, ms := range s.Status.Members {
					m[ms.Name] = ms.PodIP
				}
				return m
			}
			return !maps.Equal(ips(o), ips(n))
		},
	}
}

// Workers is the number of reconcile workers for a --*-concurrency value: at least 1.
func Workers(n int) int {
	return max(n, 1)
}

// SetupWithManager registers the controller with its own cache holding only Services and
// EndpointSlices labelled with a group; groups, sets, Secrets and Leases are read from the API
// server. Changes of an SQLInstanceSet requeue its groups.
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.Snapshots == nil {
		pool := &Pool{MaxConns: Workers(r.MaxConcurrentReconciles)}
		r.Snapshots = &SnapshotCache{Observer: pool, TTL: 5 * time.Second, MaxConcurrent: 3, Grace: r.CheckGrace, Slow: r.CheckSlow}
		if r.Exec == nil {
			r.Exec = pool
		}
		if r.Query == nil {
			r.Query = pool
		}
	}
	req, err := labels.NewRequirement(LabelGroup, selection.Exists, nil)
	if err != nil {
		return err
	}
	sel := labels.NewSelector().Add(*req)
	c, err := cache.New(mgr.GetConfig(), cache.Options{Scheme: mgr.GetScheme(), Mapper: mgr.GetRESTMapper(),
		ByObject: map[client.Object]cache.ByObject{
			&corev1.Service{}:            {Label: sel},
			&discoveryv1.EndpointSlice{}: {Label: sel},
		}})
	if err != nil {
		return err
	}
	if err := mgr.Add(c); err != nil {
		return err
	}
	cl, err := client.New(mgr.GetConfig(), client.Options{Scheme: mgr.GetScheme(), Mapper: mgr.GetRESTMapper(),
		Cache: &client.CacheOptions{Reader: c, DisableFor: []client.Object{&corev1.Secret{}}}})
	if err != nil {
		return err
	}
	r.Client = cl
	r.APIReader = mgr.GetAPIReader()
	if r.Moves == nil {
		r.Moves = mgr.GetCache() // the move controller watches them anyway: no list from the API server per pass
	}
	if r.Groups == nil {
		r.Groups = mgr.GetCache()
	}
	if r.Recorder == nil {
		r.Recorder = mgr.GetEventRecorder("sqldatabasegroup-controller")
	}
	apiReader := mgr.GetAPIReader()
	setToGroups := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, obj client.Object) []reconcile.Request {
		list := &sqlv1alpha1.SQLDatabaseGroupList{}
		if err := apiReader.List(ctx, list, client.InNamespace(obj.GetNamespace())); err != nil {
			return nil
		}
		var out []reconcile.Request
		for _, g := range list.Items {
			if g.Spec.InstanceSet == obj.GetName() {
				out = append(out, reconcile.Request{NamespacedName: types.NamespacedName{Name: g.Name, Namespace: g.Namespace}})
			}
		}
		return out
	})
	byLabel := handler.EnqueueRequestsFromMapFunc(func(_ context.Context, obj client.Object) []reconcile.Request {
		if n := obj.GetLabels()[LabelGroup]; n != "" {
			return []reconcile.Request{{NamespacedName: types.NamespacedName{Name: n, Namespace: obj.GetNamespace()}}}
		}
		return nil
	})
	b := ctrl.NewControllerManagedBy(mgr).
		// SQLOP-33: the pass's own status patch (lastObserved, lastHardenedLSN) does not queue the
		// group again; the periodic requeue (30 s healthy, 10 s otherwise) reads them.
		For(&sqlv1alpha1.SQLDatabaseGroup{}, builder.WithPredicates(IgnoreObservationOnly())).
		Named("sqldatabasegroup").
		WithOptions(controller.Options{MaxConcurrentReconciles: Workers(r.MaxConcurrentReconciles)}).
		Watches(&sqlv1alpha1.SQLInstanceSet{}, setToGroups, builder.WithPredicates(setChangeConcernsGroups())).
		WatchesRawSource(source.Kind(c, client.Object(&discoveryv1.EndpointSlice{}), byLabel))
	if r.MovePriority {
		late := make(chan event.GenericEvent)
		if err := mgr.Add(manager.RunnableFunc(func(ctx context.Context) error { return r.sweepOverdue(ctx, late) })); err != nil {
			return err
		}
		b = b.Watches(&sqlv1alpha1.SQLDatabaseGroup{}, r.moveEvents()).WatchesRawSource(source.Channel(late, overdueEvents()))
	}
	return b.Complete(r)
}
