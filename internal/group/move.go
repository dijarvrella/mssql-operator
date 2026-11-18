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
	"maps"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

// Planned move steps (design 3.5). Each step is recorded before it runs.
const (
	StepEmptyEndpoint = "EmptyEndpoint"
	StepOffline       = "OldPrimaryOffline"
	StepPromote       = "Promote"
	StepOldSecondary  = "OldToSecondary"
	StepResume        = "Resume"
)

// ReasonMoveAborted marks a planned move that was aborted; it is not retried by itself: the request
// annotations are removed and the coordinator does not ask again until a person re-requests.
const ReasonMoveAborted = "Aborted"

// offlineTimeout bounds how long the old primary may take to leave the PRIMARY role after OFFLINE.
const offlineTimeout = 60 * time.Second

// moveRequest returns the requested target ("" none) and the reason, from the annotations.
func moveRequest(st *state) (string, string) {
	g := st.g
	if to := g.Annotations[AnnotationMovePrimaryTo]; to != "" && to != g.Status.Primary {
		return to, "requested by annotation " + AnnotationMovePrimaryTo
	}
	if off := g.Annotations[AnnotationMovePrimaryOff]; off != "" && off == g.Status.Primary {
		// Prefer the preferred primary, then any synchronized secondary.
		sec := st.secondaryStates()
		if p := g.Spec.Placement.PreferredPrimary; p != off && synchronized(sec[p]) {
			return p, "member " + off + " is being restarted"
		}
		for _, m := range st.members {
			if m != off && synchronized(sec[m]) {
				return m, "member " + off + " is being restarted"
			}
		}
		return "-", "no synchronized secondary to move the primary of member " + off + " to"
	}
	return "", ""
}

func (r *Reconciler) clearMoveAnnotations(ctx context.Context, st *state) error {
	g := st.g
	keys := []string{}
	if _, ok := g.Annotations[AnnotationMovePrimaryTo]; ok {
		keys = append(keys, AnnotationMovePrimaryTo)
	}
	if off, ok := g.Annotations[AnnotationMovePrimaryOff]; ok && off != g.Status.Primary {
		keys = append(keys, AnnotationMovePrimaryOff)
	}
	return r.dropAnnotations(ctx, st, keys...)
}

// dropAnnotations removes annotations and carries the new resourceVersion into st.orig and st.g,
// so the status patches that follow keep their optimistic lock without a false conflict.
func (r *Reconciler) dropAnnotations(ctx context.Context, st *state, keys ...string) error {
	if len(keys) == 0 {
		return nil
	}
	g := st.g
	cp := g.DeepCopy()
	for _, k := range keys {
		delete(cp.Annotations, k)
	}
	if err := r.Patch(ctx, cp, client.MergeFrom(g)); err != nil {
		return err
	}
	for _, o := range []*sqlv1alpha1.SQLDatabaseGroup{st.orig, st.g} {
		o.Annotations = maps.Clone(cp.Annotations)
		o.ResourceVersion = cp.ResourceVersion
	}
	return nil
}

// maybeStartMove starts a planned move when one is requested and allowed.
func (r *Reconciler) maybeStartMove(ctx context.Context, st *state) (time.Duration, error) {
	g := st.g
	to, why := moveRequest(st)
	if to == "" {
		// An aborted move stays visible until the next request (a person re-requests it).
		if c := findCond(g, CondMove); c == nil || c.Reason != ReasonMoveAborted {
			setCond(g, CondMove, metav1.ConditionFalse, "None", "")
		}
		return 0, r.clearMoveAnnotations(ctx, st)
	}
	refuse := func(msg string) (time.Duration, error) {
		prev := metav1.Condition{}
		if c := findCond(g, CondMove); c != nil {
			prev = *c
		}
		if prev.Message != msg {
			r.event(g, corev1.EventTypeWarning, "MoveRefused", msg)
		}
		setCond(g, CondMove, metav1.ConditionFalse, "Refused", msg)
		return 30 * time.Second, nil
	}
	if !st.set.Spec.Failover.PlannedMoves {
		return refuse("planned moves are disabled (SQLInstanceSet spec.failover.plannedMoves=false): " + why)
	}
	if to == "-" {
		return refuse(why)
	}
	if !contains(st.members, to) {
		return refuse(fmt.Sprintf("member %s is not a placement member", to))
	}
	old := g.Status.Primary
	sec := st.secondaryStates()
	if !synchronized(sec[to]) {
		return refuse(fmt.Sprintf("member %s is not a connected, SYNCHRONIZED secondary", to))
	}
	if g.Status.RequiredSynchronizedSecondaries < 1 {
		return refuse("REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT is 0: a planned move needs at least 1")
	}
	oldSeq, toSeq := "", ""
	if s := st.snaps[old]; s != nil && s.Groups[st.ag] != nil {
		oldSeq = s.Groups[st.ag].Sequence
	}
	if s := st.snaps[to]; s != nil && s.Groups[st.ag] != nil {
		toSeq = s.Groups[st.ag].Sequence
	}
	if oldSeq == "" || oldSeq != toSeq {
		return refuse(fmt.Sprintf("sequence numbers differ (old primary %q, target %q); not moving", oldSeq, toSeq))
	}
	if err := r.bump(ctx, st, sqlv1alpha1.GroupTransition{Kind: KindPlannedMove, From: old, To: to, Step: StepEmptyEndpoint, Reason: why}); err != nil {
		return 0, err
	}
	setCond(g, CondMove, metav1.ConditionTrue, "Started", fmt.Sprintf("%s -> %s: %s", old, to, why))
	r.event(g, corev1.EventTypeNormal, "PlannedMoveStarted", fmt.Sprintf("%s -> %s: %s", old, to, why))
	return time.Second, nil
}

func contains(list []string, s string) bool { return slices.Contains(list, s) }

func findCond(g *sqlv1alpha1.SQLDatabaseGroup, typ string) *metav1.Condition {
	for i := range g.Status.Conditions {
		if g.Status.Conditions[i].Type == typ {
			return &g.Status.Conditions[i]
		}
	}
	return nil
}

// continueMove runs the next step of a recorded planned move. Every step is recorded before it
// runs and checked against what the members report before the next one.
func (r *Reconciler) continueMove(ctx context.Context, st *state) (time.Duration, error) {
	g := st.g
	t := *g.Status.Transition
	roles := st.localRoles()
	next := func(step string) error {
		t.Step = step
		return r.persistTransition(ctx, st, &t)
	}
	abort := func(msg string) (time.Duration, error) {
		r.event(g, corev1.EventTypeWarning, "PlannedMoveAborted", msg)
		setCond(g, CondMove, metav1.ConditionFalse, ReasonMoveAborted, msg)
		if err := r.persistTransition(ctx, st, nil); err != nil {
			return 0, err
		}
		// Never retry by itself: every attempt empties the endpoint. Drop both request annotations.
		var keys []string
		for _, k := range []string{AnnotationMovePrimaryTo, AnnotationMovePrimaryOff} {
			if _, ok := g.Annotations[k]; ok {
				keys = append(keys, k)
			}
		}
		if err := r.dropAnnotations(ctx, st, keys...); err != nil {
			return 0, err
		}
		return r.block(st, "PlannedMoveAborted", msg)
	}
	switch t.Step {
	case StepEmptyEndpoint:
		if err := r.setEndpoint(ctx, st, ""); err != nil {
			return 0, err
		}
		if err := next(StepOffline); err != nil {
			return 0, err
		}
		if err := r.exec(ctx, st, t.From, OfflineSQL(st.ag)); err != nil {
			return abort(fmt.Sprintf("OFFLINE on %s failed: %s; no role changed, the endpoint returns to %s", t.From, err, t.From))
		}
		return time.Second, nil
	case StepOffline:
		switch roles[t.From] {
		case rolePRIMARY:
			if t.StartedAt != nil && r.now().Sub(t.StartedAt.Time) > offlineTimeout {
				return abort(fmt.Sprintf("%s is still PRIMARY %s after OFFLINE; nothing promoted", t.From, offlineTimeout))
			}
			return 2 * time.Second, nil
		case roleRESOLVING, roleSECONDARY:
		default:
			return 2 * time.Second, nil // not observed this round
		}
		if err := next(StepPromote); err != nil {
			return 0, err
		}
		if err := r.exec(ctx, st, t.To, ForceFailoverSQL(st.ag)); err != nil {
			msg := fmt.Sprintf("FORCE_FAILOVER on %s failed: %s; %s is OFFLINE (RESOLVING) and nobody is primary: a person must decide", t.To, err, t.From)
			r.event(g, corev1.EventTypeWarning, "PlannedMoveStalled", msg)
			return r.block(st, "PlannedMoveStalled", msg)
		}
		return time.Second, nil
	case StepPromote:
		if roles[t.To] != rolePRIMARY {
			return 2 * time.Second, nil
		}
		if err := next(StepOldSecondary); err != nil {
			return 0, err
		}
		for _, m := range st.members {
			if m == t.To || roles[m] != roleRESOLVING {
				continue
			}
			if err := r.exec(ctx, st, m, SetRoleSecondarySQL(st.ag)); err != nil {
				return 10 * time.Second, nil // retried on the next pass; still in StepOldSecondary
			}
		}
		return time.Second, nil
	case StepOldSecondary:
		for _, m := range st.members {
			if m != t.To && roles[m] == roleRESOLVING {
				if err := r.exec(ctx, st, m, SetRoleSecondarySQL(st.ag)); err != nil {
					return 10 * time.Second, nil
				}
				return 2 * time.Second, nil
			}
		}
		if err := next(StepResume); err != nil {
			return 0, err
		}
		for _, m := range st.members {
			if m != t.To {
				_ = r.exec(ctx, st, m, ResumeSQL(g.Spec.DatabaseName))
			}
		}
		return time.Second, nil
	case StepResume:
		g.Status.Primary, g.Status.PrimaryPod = t.To, instanceset.PodName(st.set, t.To)
		if err := r.persistTransition(ctx, st, nil); err != nil {
			return 0, err
		}
		setCond(g, CondMove, metav1.ConditionFalse, "Done", fmt.Sprintf("%s -> %s", t.From, t.To))
		r.event(g, corev1.EventTypeNormal, "PlannedMoveDone", fmt.Sprintf("%s -> %s", t.From, t.To))
		return time.Second, r.clearMoveAnnotations(ctx, st)
	}
	return abort("unknown planned move step " + t.Step)
}
