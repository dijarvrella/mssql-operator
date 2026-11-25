//go:build sqlserver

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
	"slices"
	"strconv"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
	"github.com/dijarvrella/mssql-operator/internal/sqltest"
)

// TestSQLServerCopyMoves runs the operator's own copy changes (docs/design/18-scale-out.md 5.3,
// 5.4) against three real SQL Server instances with a ledger writer that follows the published
// address: AddCopy (2 -> 3 copies), RemoveCopy (3 -> 2), MoveCopy with the operator stopped right
// after recording AddReplica and RemoveSource (T32: a new process continues from the recorded
// step), a MoveCopy of the group switched to seeding mode Manual (the target is still seeded
// automatically and set back to MANUAL once settled; dev 2026-11-25), and a MoveCopy taken back by
// the abort annotation. After every reconcile it reads the
// primary: the replicas it defines never fall below the copies before the change, and
// REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT stays 1. At the end no acknowledged write is missing.
func TestSQLServerCopyMoves(t *testing.T) {
	e := sqltest.Load(t)
	ins := e.Need(t, 3)
	const database = "OMS_ItestCopy"
	ag := DefaultAGName(database)
	k := e.NewCase(t, "T31/T32 copy changes (AddCopy, RemoveCopy, MoveCopy with operator stops, abort) under a writer", ag, database, false)
	if !e.Enterprise() {
		k.Stop("copy changes need Enterprise (basic groups hold 2 replicas)")
	}
	if k8sClient == nil {
		k.Stop("KUBEBUILDER_ASSETS not set: the operator-driven test needs the envtest API server")
	}
	ctx := context.Background()
	cleanupGroup(e.Instances, ag, database)
	t.Cleanup(func() { cleanupGroup(e.Instances, ag, database) })
	configureEndpoints(t, e.Instances)
	createDatabase(t, ins[0], database, 100)

	ns := e.Namespace
	pw := ins[0].Conn().Password
	if err := k8sClient.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}); err != nil && !apierrors.IsAlreadyExists(err) {
		k.Stop("namespace: " + err.Error())
	}
	if err := k8sClient.Create(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "sa", Namespace: ns},
		Data: map[string][]byte{"password": []byte(pw)}}); err != nil && !apierrors.IsAlreadyExists(err) {
		k.Stop("secret: " + err.Error())
	}
	set := itestSet(e, ins)
	settle := int32(5)
	// the runner's disk is shared with other jobs and may be fuller than the default 75 %: only the
	// free-space margin applies here (the percent rule is covered by the envtest)
	set.Spec.Rebalance = &sqlv1alpha1.RebalanceSpec{SettleSeconds: &settle, MaxDataVolumePercent: 100}
	if err := k8sClient.Create(ctx, set); err != nil {
		k.Stop("instance set: " + err.Error())
	}
	t.Cleanup(func() { _ = k8sClient.Delete(context.Background(), set) })
	for _, in := range ins {
		set.Status.Members = append(set.Status.Members, sqlv1alpha1.MemberStatus{Name: in.Member, PodIP: in.Conn().Host, Ready: true, Reachable: true, Configured: true})
	}
	if err := k8sClient.Status().Update(ctx, set); err != nil {
		k.Stop("instance set status: " + err.Error())
	}
	a, b, c := ins[0].Member, ins[1].Member, ins[2].Member
	g := &sqlv1alpha1.SQLDatabaseGroup{
		ObjectMeta: metav1.ObjectMeta{Name: "cm", Namespace: ns},
		Spec: sqlv1alpha1.SQLDatabaseGroupSpec{InstanceSet: set.Name, DatabaseName: database,
			Placement: sqlv1alpha1.GroupPlacement{PreferredPrimary: a, Members: []string{a, b}}},
	}
	if err := k8sClient.Create(ctx, g); err != nil {
		k.Stop("group: " + err.Error())
	}
	key := types.NamespacedName{Name: "cm", Namespace: ns}
	t.Cleanup(func() {
		cur := &sqlv1alpha1.SQLDatabaseGroup{}
		if k8sClient.Get(context.Background(), key, cur) == nil {
			cur.Finalizers = nil
			_ = k8sClient.Update(context.Background(), cur)
			_ = k8sClient.Delete(context.Background(), cur)
		}
	})
	pool := &Pool{}
	byHost := map[string]string{}
	for _, in := range ins {
		byHost[in.Conn().Host] = in.Member
	}
	rec := &recordingExec{inner: pool, k: k, byHost: byHost, ins: ins}
	newR := func() *Reconciler {
		return &Reconciler{Client: k8sClient, Snapshots: &SnapshotCache{Observer: pool, TTL: 100 * time.Millisecond},
			Exec: rec, Query: pool, Recorder: caseRecorder{k}, AllowCopyMoves: true}
	}
	r := newR()
	get := func() *sqlv1alpha1.SQLDatabaseGroup {
		cur := &sqlv1alpha1.SQLDatabaseGroup{}
		if err := k8sClient.Get(ctx, key, cur); err != nil {
			k.Stop("get group: " + err.Error())
		}
		return cur
	}
	update := func(mut func(*sqlv1alpha1.SQLDatabaseGroup)) {
		for range 5 {
			cur := get()
			mut(cur)
			if err := k8sClient.Update(ctx, cur); err == nil {
				return
			} else if !apierrors.IsConflict(err) {
				k.Stop("update group: " + err.Error())
			}
		}
		k.Stop("update group: conflicts")
	}
	// the primary's own view after every reconcile: replicas defined and REQUIRED
	minReplicas, minRequired, watching := 99, int32(99), false
	watch := func() {
		cur := get()
		if cur.Status.Primary == "" {
			return
		}
		snap, err := pool.Snapshot(ctx, tgt(e.Member(cur.Status.Primary)))
		if err != nil || snap.Groups[ag] == nil || snap.Groups[ag].LocalRole != rolePRIMARY {
			return
		}
		if watching {
			minReplicas = min(minReplicas, len(snap.Groups[ag].Replicas))
			minRequired = min(minRequired, snap.Groups[ag].Required)
		}
	}
	steps := []string{}
	drive := func(what string, timeout time.Duration, during func(*sqlv1alpha1.SQLDatabaseGroup), done func(*sqlv1alpha1.SQLDatabaseGroup) bool) {
		start := time.Now()
		last := ""
		for {
			if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key}); err != nil {
				k.Note("reconcile error (retried): %v", err)
			}
			watch()
			cur := get()
			label := fmt.Sprintf("phase %s primary %s", cur.Status.Phase, cur.Status.Primary)
			if p := cur.Status.Placement; p != nil {
				label += fmt.Sprintf(" placement %v", p.Members)
				if p.Change != nil {
					label += fmt.Sprintf(" change %s %s->%s step %s (generation %d)", p.Change.Kind, p.Change.From, p.Change.To, p.Change.Step, p.Change.Generation)
					if len(steps) == 0 || steps[len(steps)-1] != p.Change.Step {
						steps = append(steps, p.Change.Step)
					}
				}
			}
			if label != last {
				k.Step(what+": "+label, ins...)
				last = label
			}
			if bc := cond(cur, CondBlocked); bc != nil && bc.Status == metav1.ConditionTrue {
				k.Stop(fmt.Sprintf("%s: group Blocked %s: %s", what, bc.Reason, bc.Message))
			}
			if done(cur) {
				k.Number(what+": duration", "%s", time.Since(start).Round(100*time.Millisecond))
				return
			}
			if time.Since(start) > timeout {
				k.Stop(fmt.Sprintf("%s: not done after %s; %s", what, timeout, label))
			}
			if during != nil {
				during(cur)
			}
			time.Sleep(500 * time.Millisecond)
		}
	}
	placementIs := func(want ...string) func(*sqlv1alpha1.SQLDatabaseGroup) bool {
		slices.Sort(want)
		return func(cur *sqlv1alpha1.SQLDatabaseGroup) bool {
			p := cur.Status.Placement
			return p != nil && p.Change == nil && slices.Equal(p.Members, want) && cur.Status.Phase == PhaseHealthy
		}
	}
	request := func(kind, from, to string) {
		update(func(cur *sqlv1alpha1.SQLDatabaseGroup) {
			if cur.Annotations == nil {
				cur.Annotations = map[string]string{}
			}
			cur.Annotations[sqlv1alpha1.AnnotationPlacementRequest] = CopyRequest(kind, from, to, "itest-"+strconv.FormatInt(time.Now().UnixNano(), 10))
		})
	}
	clean := func(m string) {
		snap, err := pool.Snapshot(ctx, tgt(e.Member(m)))
		if err != nil {
			k.Stop("read " + m + ": " + err.Error())
		}
		if snap.Groups[ag] != nil {
			k.Failf("%s still has the availability group %s", m, ag)
		}
		if _, ok := snap.Databases[database]; ok {
			k.Failf("%s still has a copy of %s", m, database)
		}
	}
	checkLayer := func(what string, floor int) {
		if minReplicas < floor || minRequired < 1 {
			k.Failf("%s: the primary defined %d replicas at the lowest (floor %d), REQUIRED lowest %d", what, minReplicas, floor, minRequired)
		}
		k.Number(what+": fewest replicas defined on the primary", "%d", minReplicas)
		minReplicas, minRequired = 99, 99
	}

	drive("bootstrap on two members", 5*time.Minute, nil, placementIs(a, b))
	update(func(cur *sqlv1alpha1.SQLDatabaseGroup) { cur.Spec.Placement.Members = nil }) // managed from here on

	resolve := func() (sqltest.Conn, bool) {
		es := &discoveryv1.EndpointSlice{}
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: EndpointSliceName(g), Namespace: ns}, es); err != nil {
			return sqltest.Conn{}, false
		}
		for _, ep := range es.Endpoints {
			for _, ad := range ep.Addresses {
				return sqltest.Conn{Host: ad, Port: SQLPort, User: "sa", Password: pw}, true
			}
		}
		return sqltest.Conn{}, false
	}
	w := sqltest.NewWriter(database, 0, resolve)
	w.Start()
	defer w.Stop()
	k.BeforeFinish = func() {
		k.Number("writer: acknowledged writes", "%d", len(w.Acks()))
		k.Number("writer: failed attempts", "%d", len(w.Failures()))
		k.Number("copy change steps seen", "%v", steps)
	}
	watching = true

	request(sqlv1alpha1.CopyChangeAdd, "", c)
	drive("AddCopy to "+c, 10*time.Minute, nil, placementIs(a, b, c))
	checkLayer("AddCopy", 2)

	request(sqlv1alpha1.CopyChangeRemove, c, "")
	drive("RemoveCopy from "+c, 5*time.Minute, nil, placementIs(a, b))
	checkLayer("RemoveCopy", 2)
	clean(c)

	// MoveCopy b -> c; the operator stops right after recording AddReplica, and again after
	// RemoveSource; each time a new process (fresh caches) continues.
	stops := []string{sqlv1alpha1.CopyStepAddReplica, sqlv1alpha1.CopyStepRemoveSource}
	var arm func()
	arm = func() {
		if len(stops) == 0 {
			return
		}
		point := "copy:" + stops[0]
		r.crashAt = func(p string) bool {
			if p != point {
				return false
			}
			k.Note("operator stopped right after recording %s", p)
			stops = stops[1:]
			r = newR()
			arm()
			return true
		}
	}
	arm()
	request(sqlv1alpha1.CopyChangeMove, b, c)
	drive("MoveCopy "+b+" -> "+c+" with two operator stops", 10*time.Minute, nil, placementIs(a, c))
	checkLayer("MoveCopy", 2)
	if len(stops) != 0 {
		k.Failf("the operator stops at %v were not reached", stops)
	}
	clean(b)
	for _, kind := range []string{kAdd, kRemove} {
		n := 0
		for _, s := range rec.records() {
			if s.Kind == kind && s.Member == a {
				n++
			}
		}
		k.Number("statements "+kind+" on the primary (whole case)", "%d", n)
	}

	// dev 2026-11-25: a group created by a SQLDatabaseMove has seeding mode Manual, and its copy
	// move added the target with SEEDING_MODE = MANUAL and waited for a restored copy nobody makes.
	// The group is switched to Manual here: MoveCopy c -> b must seed b automatically (nothing is
	// restored on b) and leave b's replica on MANUAL, the group's mode, once it settled.
	update(func(cur *sqlv1alpha1.SQLDatabaseGroup) { cur.Spec.Seeding.Mode = sqlv1alpha1.SeedingManual })
	request(sqlv1alpha1.CopyChangeMove, c, b)
	drive("MoveCopy "+c+" -> "+b+" of a Manual-mode group", 10*time.Minute, nil, placementIs(a, b))
	checkLayer("MoveCopy of a Manual-mode group", 2)
	clean(c)
	bPod := instanceset.PodName(set, b)
	rows, err := pool.Query(ctx, tgt(e.Member(get().Status.Primary)), sqltest.SeedingModesSQL, ag)
	if err != nil {
		k.Failf("seeding modes on the primary: %v", err)
	}
	modes := map[string]string{}
	for _, row := range rows {
		if len(row) >= 2 {
			modes[row[0]] = row[1]
		}
	}
	k.Number("seeding modes after the Manual-mode MoveCopy", "%v", modes)
	if modes[bPod] != "MANUAL" {
		k.Failf("the new copy %s is on seeding mode %q after the change, want MANUAL (the group's mode)", bPod, modes[bPod])
	}
	joinDB := 0
	for _, s := range rec.records() {
		if s.Kind == kJoinDB && s.Member == b {
			joinDB++
		}
	}
	if joinDB != 0 {
		k.Failf("SET HADR AVAILABILITY GROUP sent to %s (manual seeding path) %d times; the copy change seeds automatically", b, joinDB)
	}

	// MoveCopy b -> c, taken back by the abort annotation once the target is being joined.
	request(sqlv1alpha1.CopyChangeMove, b, c)
	aborted := false
	drive("MoveCopy "+b+" -> "+c+" aborted", 10*time.Minute, func(cur *sqlv1alpha1.SQLDatabaseGroup) {
		p := cur.Status.Placement
		if aborted || p == nil || p.Change == nil || (p.Change.Step != sqlv1alpha1.CopyStepJoin && p.Change.Step != sqlv1alpha1.CopyStepSeeding && p.Change.Step != sqlv1alpha1.CopyStepSettle) {
			return
		}
		gen := strconv.FormatInt(p.Change.Generation, 10)
		update(func(x *sqlv1alpha1.SQLDatabaseGroup) {
			if x.Annotations == nil {
				x.Annotations = map[string]string{}
			}
			x.Annotations[sqlv1alpha1.AnnotationAbortCopyMove] = gen
		})
		aborted = true
		k.Note("abort requested at step %s", p.Change.Step)
	}, func(cur *sqlv1alpha1.SQLDatabaseGroup) bool {
		cc := cond(cur, sqlv1alpha1.ConditionCopyMove)
		return placementIs(a, b)(cur) && cc != nil && cc.Reason == "RolledBack"
	})
	checkLayer("aborted MoveCopy", 2)
	clean(c)

	w.Stop()
	prim := e.Member(get().Status.Primary)
	missing, _, err := sqltest.Missing(prim.Conn(), database, w.Acks())
	if err != nil || len(missing) > 0 {
		k.Failf("final ledger check on %s: missing %v (%v)", prim.Member, missing, err)
	}
	k.Number("acknowledged writes", "%d", len(w.Acks()))
	k.Number("lost acknowledged writes", "%d", len(missing))
	if !t.Failed() {
		k.Pass("AddCopy, RemoveCopy, MoveCopy (two operator stops), MoveCopy of a Manual-mode group (seeded automatically) and an aborted MoveCopy driven by the controller; replicas never below the copies before each change, REQUIRED stayed 1, no acknowledged write lost")
	}
}
