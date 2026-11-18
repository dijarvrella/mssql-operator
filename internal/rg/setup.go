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

package rg

import (
	"context"
	"maps"
	"reflect"
	"sync"

	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
)

// setChanged: the set's spec, a member's pod IP or the end of a rollout.
func setChanged() predicate.Predicate {
	return predicate.Funcs{UpdateFunc: func(e event.UpdateEvent) bool {
		o, ok1 := e.ObjectOld.(*sqlv1alpha1.SQLInstanceSet)
		n, ok2 := e.ObjectNew.(*sqlv1alpha1.SQLInstanceSet)
		if !ok1 || !ok2 {
			return true
		}
		ips := func(s *sqlv1alpha1.SQLInstanceSet) map[string]string {
			m := map[string]string{}
			for _, ms := range s.Status.Members {
				m[ms.Name] = ms.PodIP
			}
			return m
		}
		return o.Generation != n.Generation || !maps.Equal(ips(o), ips(n)) || (o.Status.Rollout != nil) != (n.Status.Rollout != nil)
	}}
}

// groupChanged: what the configuration depends on (class, recorded login) or the end of a transition.
func groupChanged() predicate.Predicate {
	return predicate.Funcs{UpdateFunc: func(e event.UpdateEvent) bool {
		o, ok1 := e.ObjectOld.(*sqlv1alpha1.SQLDatabaseGroup)
		n, ok2 := e.ObjectNew.(*sqlv1alpha1.SQLDatabaseGroup)
		if !ok1 || !ok2 {
			return true
		}
		name := func(g *sqlv1alpha1.SQLDatabaseGroup) string {
			if g.Status.Login == nil {
				return ""
			}
			return g.Status.Login.Name
		}
		return o.Spec.ResourceClass != n.Spec.ResourceClass || name(o) != name(n) ||
			(o.Status.Transition != nil) != (n.Status.Transition != nil) || !reflect.DeepEqual(o.Spec.Login != nil, n.Spec.Login != nil)
	}}
}

var (
	collectorOnce sync.Once
	collector     *Collector
	collectorErr  error
)

// sharedCollector registers one collector per process (the metrics registry is global; tests start
// several managers).
func sharedCollector() (*Collector, error) {
	collectorOnce.Do(func() {
		collector = NewCollector()
		collectorErr = metrics.Registry.Register(collector)
	})
	return collector, collectorErr
}

// SetupWithManager registers the Resource Governor controller (a second controller for
// SQLInstanceSet, named resourcegovernor) and its metrics collector.
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.SQL == nil {
		r.SQL = TDS{}
	}
	if r.APIReader == nil {
		r.APIReader = mgr.GetAPIReader()
	}
	if r.Recorder == nil {
		r.Recorder = mgr.GetEventRecorder("resourcegovernor-controller")
	}
	if r.Metrics == nil {
		c, err := sharedCollector()
		if err != nil {
			return err
		}
		r.Metrics = c
	}
	toSet := handler.EnqueueRequestsFromMapFunc(func(_ context.Context, obj client.Object) []reconcile.Request {
		g, ok := obj.(*sqlv1alpha1.SQLDatabaseGroup)
		if !ok {
			return nil
		}
		return []reconcile.Request{{NamespacedName: types.NamespacedName{Name: g.Spec.InstanceSet, Namespace: g.Namespace}}}
	})
	return ctrl.NewControllerManagedBy(mgr).
		For(&sqlv1alpha1.SQLInstanceSet{}, builder.WithPredicates(setChanged())).
		Named("resourcegovernor").
		Watches(&sqlv1alpha1.SQLDatabaseGroup{}, toSet, builder.WithPredicates(groupChanged())).
		Complete(r)
}
