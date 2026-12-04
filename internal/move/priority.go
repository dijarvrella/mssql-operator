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

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/priorityqueue"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
)

// Scheduling of moves (SQLOP-33). The controller's queue is controller-runtime's priority queue
// (the default since v0.22): of the items that are due, the highest priority is handed to the next
// free worker. A move whose tenant is (or is about to be) stopped, a cutover or a rollback, is
// queued with PriorityUrgent by every path that queues it (its own events, the group it names, a
// finished statement, its own requeue); every other move with the default 0 (initial list: -100).
// So a cutover step never waits behind the Following moves' polls.

// PriorityUrgent is the queue priority of an Urgent move.
const PriorityUrgent = 100

// Urgent says whether the move is in or about to start the part of its life the customer waits
// for: a requested or running cutover, a requested or running rollback. Finished moves (CutOver,
// RolledBack, Finalized) are not urgent.
func Urgent(mv *sqlv1alpha1.SQLDatabaseMove) bool {
	if mv == nil {
		return false
	}
	switch mv.Status.Phase {
	case PhaseCutOver, PhaseRolledBack, PhaseFinalized:
		return false
	case PhaseCuttingOver, PhaseRollingBack:
		return true
	}
	return mv.Spec.Cutover.Requested || mv.Spec.Rollback.Requested || mv.Status.Cutover != nil || mv.Status.Rollback != nil
}

// priorityOf is the queue priority of the move after a pass.
func priorityOf(mv *sqlv1alpha1.SQLDatabaseMove) int {
	if Urgent(mv) {
		return PriorityUrgent
	}
	return 0
}

type queue = workqueue.TypedRateLimitingInterface[reconcile.Request]

// enqueue adds req, with PriorityUrgent when urgent and a priority queue is in use; otherwise as
// the event handler's queue does by default.
func enqueue(q queue, req reconcile.Request, urgent bool) {
	if urgent {
		if pq, ok := q.(priorityqueue.PriorityQueue[reconcile.Request]); ok {
			pq.AddWithOpts(priorityqueue.AddOpts{Priority: ptr.To(PriorityUrgent)}, req)
			return
		}
	}
	q.Add(req)
}

func requestOf(o client.Object) reconcile.Request {
	return reconcile.Request{NamespacedName: types.NamespacedName{Namespace: o.GetNamespace(), Name: o.GetName()}}
}

// moveEvents queues the move of a move event, urgent moves first.
func moveEvents() handler.EventHandler {
	add := func(o client.Object, q queue) {
		mv, _ := o.(*sqlv1alpha1.SQLDatabaseMove)
		enqueue(q, requestOf(o), Urgent(mv))
	}
	return handler.Funcs{
		CreateFunc: func(_ context.Context, e event.CreateEvent, q queue) { add(e.Object, q) },
		UpdateFunc: func(_ context.Context, e event.UpdateEvent, q queue) { add(e.ObjectNew, q) },
		DeleteFunc: func(_ context.Context, e event.DeleteEvent, q queue) { add(e.Object, q) },
		GenericFunc: func(_ context.Context, e event.GenericEvent, q queue) {
			add(e.Object, q)
		},
	}
}

// byKeyEvents queues the move a generic event names by key only (a finished statement), with the
// priority of the move as the cache holds it.
func byKeyEvents(rd client.Reader) handler.EventHandler {
	return handler.Funcs{
		GenericFunc: func(ctx context.Context, e event.GenericEvent, q queue) {
			mv := &sqlv1alpha1.SQLDatabaseMove{}
			urgent := rd.Get(ctx, types.NamespacedName{Namespace: e.Object.GetNamespace(), Name: e.Object.GetName()}, mv) == nil && Urgent(mv)
			enqueue(q, requestOf(e.Object), urgent)
		},
	}
}

// groupEvents queues the moves that name the group of a group event, urgent moves first.
func groupEvents(rd client.Reader) handler.EventHandler {
	add := func(ctx context.Context, o client.Object, q queue) {
		list := &sqlv1alpha1.SQLDatabaseMoveList{}
		if err := rd.List(ctx, list, client.InNamespace(o.GetNamespace())); err != nil {
			return
		}
		for i := range list.Items {
			if m := &list.Items[i]; m.Spec.Group.Name == o.GetName() {
				enqueue(q, requestOf(m), Urgent(m))
			}
		}
	}
	return handler.Funcs{
		CreateFunc:  func(ctx context.Context, e event.CreateEvent, q queue) { add(ctx, e.Object, q) },
		UpdateFunc:  func(ctx context.Context, e event.UpdateEvent, q queue) { add(ctx, e.ObjectNew, q) },
		DeleteFunc:  func(ctx context.Context, e event.DeleteEvent, q queue) { add(ctx, e.Object, q) },
		GenericFunc: func(ctx context.Context, e event.GenericEvent, q queue) { add(ctx, e.Object, q) },
	}
}
