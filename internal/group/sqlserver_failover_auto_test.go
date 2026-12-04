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
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/sqltest"
)

// failoverOutageLimit is the design target (03-correctness 3.6a): the first acknowledged write after
// the primary is lost, through the address the operator publishes, within 60 s.
const failoverOutageLimit = 60 * time.Second

// TestSQLServerOperatorAutomaticFailover runs the operator's own group controller with
// --allow-automatic-failover only against three real SQL Servers, a ledger writer connecting to
// the address the operator publishes, and two failures of the primary:
//
//	A. the primary container is killed (SIGKILL, a pod deleted with grace 0: its pod IP is gone
//	   from the instance set's status), then started again after the promotion (a new pod);
//	B. the new primary's SQL process is killed and restarted in place (same member, it returns
//	   RESOLVING; the dev crusters-test incident).
//
// Pass: each time a SYNCHRONIZED secondary is promoted and the writer's first acknowledged write
// after the failure comes within failoverOutageLimit; the old primary rejoins as a SYNCHRONIZED
// secondary (Healthy, transition closed); 0 acknowledged writes missing on the final primary; the
// operator never sends a non-forced FAILOVER.
func TestSQLServerOperatorAutomaticFailover(t *testing.T) {
	e := sqltest.Load(t)
	ins := e.Need(t, 3)[:3]
	if !e.Enterprise() {
		t.Skip("automatic failover is built for Enterprise three-replica groups")
	}
	const database = "OMS_ItestAutoFO"
	ag := DefaultAGName(database)
	k := e.NewCase(t, "SQLOP-6 automatic failover: primary killed, then restarted in place (three replicas, writer through the EndpointSlice)", ag, database, false)
	if k8sClient == nil {
		k.Stop("KUBEBUILDER_ASSETS not set: the operator-driven test needs the envtest API server")
	}
	ctx := context.Background()
	cleanupGroup(e.Instances, ag, database)
	t.Cleanup(func() {
		for _, in := range ins {
			in.Heal(t)
		}
		cleanupGroup(e.Instances, ag, database)
	})
	configureEndpoints(t, e.Instances)
	createDatabase(t, ins[0], database, 20)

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
	if err := k8sClient.Create(ctx, set); err != nil && !apierrors.IsAlreadyExists(err) {
		k.Stop("instance set: " + err.Error())
	}
	t.Cleanup(func() { _ = k8sClient.Delete(context.Background(), set) })
	setKey := types.NamespacedName{Name: set.Name, Namespace: ns}
	// setIP writes a member's pod IP into the instance set's status ("" = no pod), as the instance
	// set controller would.
	setIP := func(member, ip string) {
		for range 5 {
			cur := &sqlv1alpha1.SQLInstanceSet{}
			if err := k8sClient.Get(ctx, setKey, cur); err != nil {
				k.Stop("get instance set: " + err.Error())
			}
			var ms []sqlv1alpha1.MemberStatus
			for _, in := range ins {
				m := sqlv1alpha1.MemberStatus{Name: in.Member, Ready: true, Reachable: true, Configured: true}
				for _, old := range cur.Status.Members {
					if old.Name == in.Member {
						m.PodIP = old.PodIP
					}
				}
				if len(cur.Status.Members) == 0 {
					m.PodIP = in.Conn().Host
				}
				if in.Member == member {
					m.PodIP = ip
					m.Ready, m.Reachable = ip != "", ip != ""
				}
				ms = append(ms, m)
			}
			cur.Status.Members = ms
			if err := k8sClient.Status().Update(ctx, cur); err == nil {
				return
			}
		}
		k.Stop("instance set status update kept conflicting")
	}
	setIP("", "")
	g := &sqlv1alpha1.SQLDatabaseGroup{
		ObjectMeta: metav1.ObjectMeta{Name: "autofo", Namespace: ns},
		Spec: sqlv1alpha1.SQLDatabaseGroupSpec{InstanceSet: set.Name, DatabaseName: database,
			Placement: sqlv1alpha1.GroupPlacement{PreferredPrimary: ins[0].Member}},
	}
	if err := k8sClient.Create(ctx, g); err != nil {
		k.Stop("group: " + err.Error())
	}
	key := types.NamespacedName{Name: g.Name, Namespace: ns}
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
	refreshHosts := func() {
		for _, in := range ins {
			byHost[in.Conn().Host] = in.Member
		}
	}
	refreshHosts()
	rec := &recordingExec{inner: pool, k: k, byHost: byHost, ins: ins}
	// Only --allow-automatic-failover: no planned moves, no steady-state resync or rejoin flags.
	r := &Reconciler{Client: k8sClient, Snapshots: &SnapshotCache{Observer: pool, TTL: 100 * time.Millisecond},
		Exec: rec, Query: pool, Recorder: caseRecorder{k}, AllowAutomaticFailover: true}
	get := func() *sqlv1alpha1.SQLDatabaseGroup {
		cur := &sqlv1alpha1.SQLDatabaseGroup{}
		if err := k8sClient.Get(ctx, key, cur); err != nil {
			k.Stop("get group: " + err.Error())
		}
		return cur
	}
	label := func(cur *sqlv1alpha1.SQLDatabaseGroup) string {
		s := fmt.Sprintf("phase %s primary %s generation %d", cur.Status.Phase, cur.Status.Primary, cur.Status.Generation)
		if tr := cur.Status.Transition; tr != nil {
			s += fmt.Sprintf("; %s %s->%s step %s", tr.Kind, tr.From, tr.To, tr.Step)
		}
		if c := cond(cur, CondAutomaticFailover); c != nil {
			s += fmt.Sprintf("; AutomaticFailover %s/%s", c.Status, c.Reason)
		}
		if c := cond(cur, CondBlocked); c != nil && c.Status == metav1.ConditionTrue {
			s += "; Blocked " + c.Reason
		}
		return s
	}
	drive := func(what string, timeout time.Duration, done func(*sqlv1alpha1.SQLDatabaseGroup) bool) time.Duration {
		start := time.Now()
		last := ""
		for {
			refreshHosts()
			if _, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key}); err != nil {
				k.Note("reconcile error (retried): %v", err)
			}
			cur := get()
			if l := label(cur); l != last {
				k.Step(what+": "+l, ins...)
				last = l
			}
			if done(cur) {
				return time.Since(start)
			}
			if time.Since(start) > timeout {
				blocked := ""
				if c := cond(cur, CondBlocked); c != nil && c.Status == metav1.ConditionTrue {
					blocked = " Blocked: " + c.Message
				}
				if c := cond(cur, CondAutomaticFailover); c != nil {
					blocked += " AutomaticFailover: " + c.Message
				}
				k.Stop(fmt.Sprintf("%s: not done after %s; %s.%s", what, timeout, label(cur), blocked))
			}
			time.Sleep(500 * time.Millisecond)
		}
	}
	healthy := func(cur *sqlv1alpha1.SQLDatabaseGroup) bool {
		return cur.Status.Phase == PhaseHealthy && cur.Status.Transition == nil && cur.Status.RequiredSynchronizedSecondaries == 1
	}
	resolve := func() (sqltest.Conn, bool) {
		es := &discoveryv1.EndpointSlice{}
		if err := k8sClient.Get(ctx, types.NamespacedName{Name: EndpointSliceName(g), Namespace: ns}, es); err != nil {
			return sqltest.Conn{}, false
		}
		for _, ep := range es.Endpoints {
			for _, a := range ep.Addresses {
				return sqltest.Conn{Host: a, Port: SQLPort, User: "sa", Password: pw}, true
			}
		}
		return sqltest.Conn{}, false
	}

	took := drive("bootstrap and joins", 8*time.Minute, healthy)
	k.Number("bootstrap+joins to Healthy", "%s", took.Round(time.Second))
	w := sqltest.NewWriter(database, 0, resolve)
	w.Start()
	defer w.Stop()
	time.Sleep(5 * time.Second)
	if len(w.Acks()) == 0 {
		k.Stop("the writer has no acknowledged write through the published address before the failures")
	}

	// firstAckOn is the first acknowledged write after t0 on host (zero when none yet): a write
	// that was in flight on the old primary when the failure was injected does not count.
	firstAckOn := func(t0 time.Time, host string) time.Time {
		for _, a := range w.Acks() {
			if a.At.After(t0) && a.Host == host {
				return a.At
			}
		}
		return time.Time{}
	}
	failCase := func(name string, inject func(old *sqltest.Instance), recover func(old *sqltest.Instance)) {
		cur := get()
		oldName := cur.Status.Primary
		old := e.Member(oldName)
		gen := cur.Status.Generation
		k.Step(name+": before the failure (primary "+oldName+")", ins...)
		t0 := time.Now()
		inject(old)
		k.Note("%s: failure injected on %s at %s", name, oldName, t0.UTC().Format(time.RFC3339Nano))
		promoted := drive(name+": automatic promotion", 3*time.Minute, func(c *sqlv1alpha1.SQLDatabaseGroup) bool {
			return c.Status.Generation > gen && c.Status.Primary != "" && c.Status.Primary != oldName
		})
		cur = get()
		k.Number(name+": failure to new primary recorded ("+oldName+" -> "+cur.Status.Primary+")", "%s", promoted.Round(100*time.Millisecond))
		newHost := e.Member(cur.Status.Primary).Conn().Host
		var ack time.Time
		drive(name+": first acknowledged write on the new primary", failoverOutageLimit+30*time.Second, func(*sqlv1alpha1.SQLDatabaseGroup) bool {
			ack = firstAckOn(t0, newHost)
			return !ack.IsZero()
		})
		outage := ack.Sub(t0)
		gap := w.OutageIn(t0.Add(-2*time.Second), ack)
		k.Number(name+": failure to first acknowledged write on the new primary (write outage)", "%s", outage.Round(100*time.Millisecond))
		k.Number(name+": longest gap between acknowledged writes around the failure", "%s (%d failed attempts)", gap.MaxGap.Round(100*time.Millisecond), gap.Failed)
		if outage > failoverOutageLimit {
			k.Failf("%s: write outage %s exceeds the target %s", name, outage.Round(100*time.Millisecond), failoverOutageLimit)
		}
		recover(old)
		refreshHosts()
		back := drive(name+": old primary rejoins, Healthy", 6*time.Minute, func(c *sqlv1alpha1.SQLDatabaseGroup) bool {
			if !healthy(c) {
				return false
			}
			ok, _ := synced(e, e.Member(c.Status.Primary), ag, otherThan(ins, c.Status.Primary)...)()
			return ok
		})
		k.Number(name+": recovery of "+oldName+" to Healthy (every replica SYNCHRONIZED)", "%s", back.Round(time.Second))
		if role := e.Role(old, ag); role != roleSECONDARY {
			k.Failf("%s: old primary %s role %q after rejoin, want SECONDARY", name, oldName, role)
		}
	}

	failCase("A primary killed (pod deleted)", func(old *sqltest.Instance) {
		if err := old.Kill(); err != nil {
			k.Stop("kill: " + err.Error())
		}
		setIP(old.Member, "") // the pod is gone: no pod IP
	}, func(old *sqltest.Instance) {
		if err := old.Start(); err != nil {
			k.Stop("start: " + err.Error())
		}
		if err := old.WaitReady(3 * time.Minute); err != nil {
			k.Stop("old primary not ready: " + err.Error())
		}
		setIP(old.Member, old.Conn().Host) // the new pod
	})

	failCase("B SQL process restarted in place", func(old *sqltest.Instance) {
		// SIGKILL and start at once: the same member comes back RESOLVING (EXTERNAL never promotes
		// itself), as on dev on 2026-11-28 (crusters-test, no primary for 36 h).
		if err := old.Kill(); err != nil {
			k.Stop("kill: " + err.Error())
		}
		if err := old.Start(); err != nil {
			k.Stop("start: " + err.Error())
		}
		setIP(old.Member, old.Conn().Host)
	}, func(old *sqltest.Instance) {
		if err := old.WaitReady(3 * time.Minute); err != nil {
			k.Stop("restarted primary not ready: " + err.Error())
		}
		setIP(old.Member, old.Conn().Host)
	})

	time.Sleep(3 * time.Second)
	w.Stop()
	final := e.Member(get().Status.Primary)
	acks := w.Acks()
	missing, unacked, err := sqltest.Missing(final.Conn(), database, acks)
	if err != nil {
		k.Failf("ledger check on %s: %s", final.Member, sqltest.Describe(err))
	}
	k.Number("writer: acknowledged writes", "%d", len(acks))
	k.Number("writer: acknowledged writes missing on the final primary", "%d", len(missing))
	k.Number("writer: rows present that were never acknowledged", "%d", unacked)
	if len(missing) > 0 {
		k.Failf("LOST WRITES: %d acknowledged writes missing on %s (first ids %v)", len(missing), final.Member, missing[:min(len(missing), 10)])
	}
	var nonForced, forces []string
	for _, s := range rec.records() {
		if s.NonForced {
			nonForced = append(nonForced, s.Member)
		}
		if s.Kind == kForce {
			forces = append(forces, fmt.Sprintf("%s@%s(%s)", s.Member, s.At.UTC().Format("15:04:05.000"), nz(s.Err, "ok")))
		}
	}
	k.Number("operator FORCE_FAILOVER statements", "%s", strings.Join(forces, " "))
	if len(nonForced) > 0 {
		k.Failf("the operator sent a non-forced FAILOVER on %v", nonForced)
	}
	if !t.Failed() {
		k.Pass(fmt.Sprintf("two automatic failovers (kill, restart in place), each writable within %s, old primary rejoined SYNCHRONIZED, 0 of %d acknowledged writes lost", failoverOutageLimit, len(acks)))
	}
}

// otherThan returns the instances other than member m.
func otherThan(ins []*sqltest.Instance, m string) []*sqltest.Instance {
	var out []*sqltest.Instance
	for _, in := range ins {
		if in.Member != m {
			out = append(out, in)
		}
	}
	return out
}
