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

package move

import (
	"context"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/group"
)

// SetupWithManager registers the controller. Moves are watched through the manager's cache; the
// instance set, groups, Secrets (by name only) and Leases are read from the API server. A finished
// statement requeues its move at once; a change of a group requeues the move that names it.
func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.Sources != nil {
		r.setSources(r.Sources, "", "")
	} else if err := mgr.Add(&allowlistLoader{r: r}); err != nil {
		return err
	}
	if r.SQL == nil {
		r.SQL = TDS{}
	}
	if r.APIReader == nil {
		r.APIReader = mgr.GetAPIReader()
	}
	if r.Client == nil {
		r.Client = mgr.GetClient()
	}
	if r.Recorder == nil {
		r.Recorder = mgr.GetEventRecorder("sqldatabasemove-controller")
	}
	done := make(chan event.GenericEvent, 128)
	if r.Runner == nil {
		r.Runner = &Runner{}
	}
	r.Runner.Done = func(key string) {
		nsName, _, _ := strings.Cut(key, "@")
		ns, name, ok := strings.Cut(nsName, "/")
		if !ok {
			return
		}
		select {
		case done <- event.GenericEvent{Object: &sqlv1alpha1.SQLDatabaseMove{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name}}}:
		default: // the periodic requeue picks it up
		}
	}
	groupToMove := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, obj client.Object) []reconcile.Request {
		list := &sqlv1alpha1.SQLDatabaseMoveList{}
		if err := mgr.GetClient().List(ctx, list, client.InNamespace(obj.GetNamespace())); err != nil {
			return nil
		}
		var out []reconcile.Request
		for _, m := range list.Items {
			if m.Spec.Group.Name == obj.GetName() {
				out = append(out, reconcile.Request{NamespacedName: types.NamespacedName{Name: m.Name, Namespace: m.Namespace}})
			}
		}
		return out
	})
	return ctrl.NewControllerManagedBy(mgr).
		For(&sqlv1alpha1.SQLDatabaseMove{}).
		Named("sqldatabasemove").
		// SQLOP-33: a group's own observation (lastObserved, lastHardenedLSN), rewritten by every group
		// pass, does not queue its moves; any other change of the group does. A cutover waiting on
		// its group polls by its own requeue (stepGroup: 5 s), not by group events.
		Watches(&sqlv1alpha1.SQLDatabaseGroup{}, groupToMove, builder.WithPredicates(group.IgnoreObservationOnly())).
		WatchesRawSource(source.Channel(done, &handler.EnqueueRequestForObject{})).
		Complete(r)
}
