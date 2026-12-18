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

// A slow member's copies in asynchronous commit (SQLOP-50 SC-15, design 19 mitigation). The
// slow-member detector (SQLOP-48, #82) names a member whose log disk is slow; every commit of a
// group led elsewhere waits for that member's synchronous copy (HADR_SYNC_COMMIT). With
// --slow-member-async=on the operator switches that copy to ASYNCHRONOUS_COMMIT, only in a group
// where enough other synchronous copies are SYNCHRONIZED to keep REQUIRED (no acknowledged write
// then depends on the slow copy), and switches it back once the detector says the member is
// Healthy. report (the first step) only says what it would do; off (the default) does nothing.
// Copies a person switched are never touched: only the copies listed in the group's
// async-by-operator annotation, which is written before the statement, are switched back.

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

// --slow-member-async modes.
const (
	SlowAsyncOff    = "off"
	SlowAsyncReport = "report"
	SlowAsyncOn     = "on"
)

const (
	// CondSlowCopyAsync reports the slow-member mitigation of the group: what it switched, keeps
	// switched, or (report mode) would switch.
	CondSlowCopyAsync = "SlowCopyAsync"
	// AnnotationAsyncByOperator lists the members (comma-separated) whose copy of this group the
	// operator switched to ASYNCHRONOUS_COMMIT because they were Slow. Written before the
	// statement; an entry is removed once the copy reads synchronous again. Only these copies are
	// ever switched back by the operator.
	AnnotationAsyncByOperator = sqlv1alpha1.KeyPrefix + "async-by-operator"
	// reasonSlowCopyReport: report mode, what the operator would do.
	reasonSlowCopyReport = "ReportOnly"
)

// AvailabilityModeSQL sets one replica's availability mode (on the primary).
func AvailabilityModeSQL(agName, server, mode string) string {
	return externalCluster + fmt.Sprintf("ALTER AVAILABILITY GROUP %s MODIFY REPLICA ON %s WITH (AVAILABILITY_MODE = %s);",
		quoteName(agName), quoteString(server), mode)
}

// ValidSlowAsyncMode says whether s is a value of --slow-member-async.
func ValidSlowAsyncMode(s string) bool {
	return s == SlowAsyncOff || s == SlowAsyncReport || s == SlowAsyncOn
}

func asyncByOperator(g *sqlv1alpha1.SQLDatabaseGroup) []string {
	v := g.Annotations[AnnotationAsyncByOperator]
	if v == "" {
		return nil
	}
	return strings.Split(v, ",")
}

// slowCopyAction is the one change a pass makes (or, in report mode, would make).
type slowCopyAction struct {
	member, server, mode, why string
}

// replicaOptions runs the steady-state replica settings: SESSION_TIMEOUT, then the slow-member
// availability mode. done=true ends the pass (one changing step per pass).
func (r *Reconciler) replicaOptions(ctx context.Context, st *state) (time.Duration, bool, error) {
	if d, done := r.syncSessionTimeout(ctx, st); done {
		return d, true, nil
	}
	return r.syncSlowCopyMode(ctx, st)
}

// slowCopyPlan is what one pass found: the change to make (nil none) and the notes for status.
type slowCopyPlan struct {
	act   *slowCopyAction
	notes []string
}

// syncSlowCopyMode runs in steady state only (drive returns earlier during a transition), on the
// observed primary. done=true when a statement was sent or a record was written.
func (r *Reconciler) syncSlowCopyMode(ctx context.Context, st *state) (time.Duration, bool, error) {
	g := st.g
	mode := nz(r.SlowMemberAsync, SlowAsyncOff)
	recorded := asyncByOperator(g)
	if mode == SlowAsyncOff && len(recorded) == 0 {
		return 0, false, nil
	}
	prim := g.Status.Primary
	snap := st.snaps[prim]
	if prim == "" || snap == nil || snap.Groups[st.ag] == nil || snap.Groups[st.ag].LocalRole != rolePRIMARY {
		return 0, false, nil // not observed on its primary: nothing judged, the condition stays
	}
	gi := snap.Groups[st.ag]
	if keep := st.liveAsyncRecords(gi, recorded); len(keep) != len(recorded) {
		return time.Second, true, r.setAsyncRecord(ctx, st, keep)
	}
	p := st.planSlowCopy(gi, recorded)
	busy := st.copyChange() != nil || len(moveAnnotationKeys(g)) > 0
	switch {
	case p.act == nil:
		r.slowCopyCondition(st, recorded, p.notes, "")
		return 0, false, nil
	case busy:
		r.slowCopyCondition(st, recorded, append(p.notes, fmt.Sprintf("waits for the open copy change or move request: %s %s (%s)", p.act.member, p.act.mode, p.act.why)), "")
		return 0, false, nil
	case mode == SlowAsyncOff:
		r.slowCopyCondition(st, recorded, append(p.notes, fmt.Sprintf("--slow-member-async is off: %s would be set %s (%s)", p.act.member, p.act.mode, p.act.why)), "")
		return 0, false, nil
	case mode == SlowAsyncReport:
		r.slowCopyCondition(st, recorded, p.notes, fmt.Sprintf("report only (--slow-member-async=report): would set the copy on %s to %s on %s: %s", p.act.member, p.act.mode, prim, p.act.why))
		return 0, false, nil
	}
	return r.applySlowCopy(ctx, st, p, recorded)
}

// liveAsyncRecords drops the records the operator no longer needs: the copy reads synchronous
// again (switched back, by the operator or a person), it is the primary now, or it left the
// placement.
func (st *state) liveAsyncRecords(gi *GroupInfo, recorded []string) []string {
	keep := []string{}
	for _, m := range recorded {
		ri, ok := gi.Replicas[instanceset.PodName(st.set, m)]
		if m == st.g.Status.Primary || !contains(st.members, m) || (ok && ri.Mode == modeSync) {
			continue
		}
		keep = append(keep, m)
	}
	return keep
}

// planSlowCopy finds the first change: a Slow member's synchronous copy to asynchronous (only with
// enough other synchronous copies SYNCHRONIZED for REQUIRED), or a recorded copy back to
// synchronous once its member is Healthy.
func (st *state) planSlowCopy(gi *GroupInfo, recorded []string) slowCopyPlan {
	prim := st.g.Status.Primary
	view := func(m string) (ReplicaInfo, bool) {
		ri, ok := gi.Replicas[instanceset.PodName(st.set, m)]
		return ri, ok
	}
	var p slowCopyPlan
	for _, m := range st.members {
		ri, ok := view(m)
		if m == prim || !ok {
			continue
		}
		v := memberVerdict(st.set, m)
		ours := slices.Contains(recorded, m)
		var act *slowCopyAction
		switch {
		case !ours && v == verdictSlow && ri.Mode == modeSync:
			var others []string
			for _, o := range st.members {
				if oi, ok := view(o); ok && o != prim && o != m && promotable(oi) {
					others = append(others, o)
				}
			}
			if need := max(1, int(Required(st.g))); len(others) < need {
				p.notes = append(p.notes, fmt.Sprintf("%s is Slow but stays synchronous: only %d other synchronous copy SYNCHRONIZED (%s), REQUIRED needs %d",
					m, len(others), nz(strings.Join(others, ", "), "none"), need))
				continue
			}
			act = &slowCopyAction{member: m, mode: modeAsync, why: fmt.Sprintf(
				"%s is Slow (status.memberHealth); commits on %s wait for its copy, and %s stay synchronous and SYNCHRONIZED", m, prim, strings.Join(others, ", "))}
		case ours && ri.Mode == modeAsync && v == verdictHealthy:
			act = &slowCopyAction{member: m, mode: modeSync, why: fmt.Sprintf("%s is Healthy again (status.memberHealth)", m)}
		case ours && ri.Mode == modeAsync:
			p.notes = append(p.notes, fmt.Sprintf("the operator keeps %s asynchronous while it is %s", m, nz(v, "not judged by the detector")))
		}
		if act != nil && p.act == nil {
			act.server = nz(ri.Server, instanceset.PodName(st.set, m))
			p.act = act
		}
	}
	return p
}

// applySlowCopy makes the planned change (--slow-member-async=on): the record first, then the
// statement on the primary.
func (r *Reconciler) applySlowCopy(ctx context.Context, st *state, p slowCopyPlan, recorded []string) (time.Duration, bool, error) {
	g, act, prim := st.g, p.act, st.g.Status.Primary
	if act.mode == modeAsync {
		// recorded before the statement: a stop between the two leaves a record of a copy that
		// is still synchronous, which the next pass removes
		rec := append(slices.Clone(recorded), act.member)
		if err := r.setAsyncRecord(ctx, st, rec); err != nil {
			return 0, true, err
		}
		recorded = rec
	}
	if err := r.exec(ctx, st, prim, AvailabilityModeSQL(st.ag, act.server, act.mode)); err != nil {
		msg := fmt.Sprintf("setting the copy on %s to %s on %s failed: %v; retried on the next pass", act.member, act.mode, prim, err)
		r.event(g, corev1.EventTypeWarning, "SlowCopyAsyncFailed", msg)
		r.slowCopyCondition(st, recorded, p.notes, msg)
		return 30 * time.Second, true, nil
	}
	msg := fmt.Sprintf("set the copy on %s to %s on %s: %s", act.member, act.mode, prim, act.why)
	r.event(g, corev1.EventTypeNormal, "SlowCopyAsync", msg)
	r.slowCopyCondition(st, recorded, p.notes, msg+"; confirmed on the next read")
	return 2 * time.Second, true, nil
}

// slowCopyCondition writes CondSlowCopyAsync; a group that never had it and has nothing to say
// does not get it.
func (r *Reconciler) slowCopyCondition(st *state, recorded, notes []string, head string) {
	g := st.g
	var parts []string
	if head != "" {
		parts = append(parts, head)
	}
	if len(recorded) > 0 {
		parts = append(parts, "switched to asynchronous by the operator (slow member): "+strings.Join(recorded, ", ")+
			"; switched back once Healthy (--slow-member-async=on)")
	}
	parts = append(parts, notes...)
	if len(parts) == 0 {
		if findCond(g, CondSlowCopyAsync) != nil {
			setCond(g, CondSlowCopyAsync, metav1.ConditionFalse, "None", "")
		}
		return
	}
	msg := strings.Join(parts, ". ")
	reason := "KeptAsynchronous"
	switch {
	case strings.HasPrefix(head, "report only"):
		reason = reasonSlowCopyReport
	case head != "":
		reason = "Switching"
	case len(recorded) == 0:
		reason = "NotSwitched"
	}
	if prev := findCond(st.orig, CondSlowCopyAsync); (prev == nil || prev.Message != msg) && reason == reasonSlowCopyReport {
		r.event(g, corev1.EventTypeNormal, "SlowCopyAsyncReport", msg)
	}
	setCond(g, CondSlowCopyAsync, metav1.ConditionTrue, reason, msg)
}

// setAsyncRecord writes the async-by-operator annotation (sorted, "" removes it) with the
// optimistic lock.
func (r *Reconciler) setAsyncRecord(ctx context.Context, st *state, members []string) error {
	g := st.g
	members = slices.Clone(members)
	slices.Sort(members)
	members = slices.Compact(members)
	cp := g.DeepCopy()
	if len(members) == 0 {
		delete(cp.Annotations, AnnotationAsyncByOperator)
	} else {
		if cp.Annotations == nil {
			cp.Annotations = map[string]string{}
		}
		cp.Annotations[AnnotationAsyncByOperator] = strings.Join(members, ",")
	}
	decide(ctx)
	if err := r.Patch(ctx, cp, client.MergeFromWithOptions(g, client.MergeFromWithOptimisticLock{})); err != nil {
		return err
	}
	for _, o := range []*sqlv1alpha1.SQLDatabaseGroup{st.orig, st.g} {
		o.Annotations = maps.Clone(cp.Annotations)
		o.ResourceVersion = cp.ResourceVersion
	}
	return nil
}
