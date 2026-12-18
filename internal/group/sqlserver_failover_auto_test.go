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
	"sort"
	"strings"
	"sync"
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

// failoverOutageLimit is the design target (03-correctness 3.6a): the first acknowledged write after
// the primary is lost, through the address the operator publishes, within 60 s.
const failoverOutageLimit = 60 * time.Second

// autoFailoverGroups is how many groups share the primary member (each with its own writer).
const autoFailoverGroups = 3

// autoExec records the operator's statements; safe for the concurrent group loops.
type autoExec struct {
	inner  Executor
	k      *sqltest.Case
	mu     sync.Mutex
	byHost map[string]string
	log    []stmtRecord
}

func (x *autoExec) setHost(host, member string) {
	x.mu.Lock()
	defer x.mu.Unlock()
	x.byHost[host] = member
}

func (x *autoExec) Exec(ctx context.Context, t instanceset.Target, batch string) error {
	start := time.Now()
	err := x.inner.Exec(ctx, t, batch)
	d := time.Since(start)
	k := kind(batch)
	nonForced := strings.Contains(batch, " FAILOVER;") && !strings.Contains(batch, "FORCE_FAILOVER")
	x.mu.Lock()
	member := x.byHost[t.Host]
	x.log = append(x.log, stmtRecord{Member: member, Kind: k, At: start, Took: d, Err: errText(err), NonForced: nonForced})
	x.mu.Unlock()
	x.k.Env.Report.Statement(x.k.T, x.k.ID, member, "operator: "+k, d, err)
	return err
}

func (x *autoExec) records() []stmtRecord {
	x.mu.Lock()
	defer x.mu.Unlock()
	return append([]stmtRecord(nil), x.log...)
}

// TestSQLServerOperatorAutomaticFailover runs the operator's own group controller with
// --allow-automatic-failover only, the production snapshot cache (TTL 5 s, 3 concurrent reads,
// member-check grace 60 s) and the controller's scheduling (each group reconciled again after its
// RequeueAfter, 4 groups at once, instance set changes requeue every group) against three real SQL
// Servers. Three groups share the same primary member, each with a ledger writer connecting to the
// address the operator publishes. Failures of the primary member, in order:
//
//	A. container killed, pod IP removed (a pod deleted with grace 0), started again later;
//	B. SQL process killed and restarted in place (it returns RESOLVING);
//	C. container killed with the pod IP kept (a node lost: no RST, dials time out), started later;
//	D. a short hang (paused 3 s): no failover;
//	E. the primary cut from its peers only (the operator still reaches it): no failover; recorded;
//	G. with the copy that would win the tie switched to ASYNCHRONOUS_COMMIT moments before the
//	   primary is killed (the status still calls it promotable): the synchronous copy is promoted,
//	   never the asynchronous one (production since 2026-12-15 has one asynchronous copy per group);
//	   what that leaves the group with is recorded; run before F;
//	F. a long hang (paused until every group failed over): failover; the old primary returns still
//	   believing it is PRIMARY and is demoted (OFFLINE, then SET ROLE only if it holds nothing
//	   beyond the fork).
//
// Pass: every failover within failoverOutageLimit per group (first acknowledged write on the new
// primary), no failover on D and E, every group Healthy again (or, after F, waiting for a person
// with StaleHoldsBeyondFork, recorded), 0 acknowledged writes missing on any group, never two
// PRIMARY replicas accepting writes, never a non-forced FAILOVER.
func TestSQLServerOperatorAutomaticFailover(t *testing.T) {
	e := sqltest.Load(t)
	ins := e.Need(t, 3)[:3]
	if !e.Enterprise() {
		t.Skip("automatic failover is built for Enterprise three-replica groups")
	}
	type grp struct {
		name, database, ag string
		key                types.NamespacedName
		w                  *sqltest.Writer
	}
	groups := make([]*grp, 0, autoFailoverGroups)
	for i := range autoFailoverGroups {
		db := fmt.Sprintf("OMS_ItestAutoFO%d", i+1)
		groups = append(groups, &grp{name: fmt.Sprintf("autofo%d", i+1), database: db, ag: DefaultAGName(db)})
	}
	k := e.NewCase(t, "SQLOP-6 automatic failover: kill, restart in place, kill with IP kept, hangs, partition (three groups, three writers, production cache and scheduling)", groups[0].ag, groups[0].database, false)
	if k8sClient == nil {
		k.Stop("KUBEBUILDER_ASSETS not set: the operator-driven test needs the envtest API server")
	}
	ctx, stopLoops := context.WithCancel(context.Background())
	defer stopLoops()
	for _, gr := range groups {
		cleanupGroup(e.Instances, gr.ag, gr.database)
	}
	t.Cleanup(func() {
		for _, in := range ins {
			in.Heal(t)
		}
		for _, gr := range groups {
			cleanupGroup(e.Instances, gr.ag, gr.database)
		}
	})
	configureEndpoints(t, e.Instances)
	for _, gr := range groups {
		createDatabase(t, ins[0], gr.database, 20)
	}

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
	set.Spec.Failover.AutomaticOptIn = true
	if err := k8sClient.Create(ctx, set); err != nil && !apierrors.IsAlreadyExists(err) {
		k.Stop("instance set: " + err.Error())
	}
	t.Cleanup(func() { _ = k8sClient.Delete(context.Background(), set) })
	setKey := types.NamespacedName{Name: set.Name, Namespace: ns}

	pool := &Pool{}
	rec := &autoExec{inner: pool, k: k, byHost: map[string]string{}}
	hostOf := map[string]string{} // member -> pod IP, main goroutine only
	for _, in := range ins {
		h := in.Conn().Host
		hostOf[in.Member] = h
		rec.setHost(h, in.Member)
	}
	// Only --allow-automatic-failover: no planned moves, no steady-state resync or rejoin flags.
	r := &Reconciler{Client: k8sClient, Snapshots: &SnapshotCache{Observer: pool, TTL: 5 * time.Second, MaxConcurrent: 3, Grace: 60 * time.Second},
		Exec: rec, Query: pool, Recorder: caseRecorder{k}, AllowAutomaticFailover: true}

	// The controller's scheduling: one loop per group honouring RequeueAfter, at most 4 reconciles
	// at once, and a kick (an instance set pod IP change requeues every group, setChangeConcernsGroups).
	sem := make(chan struct{}, 4)
	kicks := make([]chan struct{}, len(groups))
	var loops sync.WaitGroup
	startLoop := func(i int, key types.NamespacedName) {
		kicks[i] = make(chan struct{}, 1)
		loops.Add(1)
		go func() {
			defer loops.Done()
			for ctx.Err() == nil {
				sem <- struct{}{}
				res, err := r.Reconcile(ctx, ctrl.Request{NamespacedName: key})
				<-sem
				d := res.RequeueAfter
				if err != nil {
					if ctx.Err() == nil {
						k.Note("%s: reconcile error (retried): %v", key.Name, err)
					}
					d = time.Second
				}
				if d <= 0 {
					d = 10 * time.Second
				}
				select {
				case <-ctx.Done():
				case <-time.After(d):
				case <-kicks[i]:
				}
			}
		}()
	}
	defer loops.Wait()
	defer stopLoops()
	// The failover watch runs as in the operator (failoverwatch.go): it queues a group whose primary
	// looks lost. Without it a Healthy group is looked at every 30 s only.
	r.failWatch = newFailoverWatch(pool, r.Snapshots.Invalidate)
	r.failWatch.wake = func(key types.NamespacedName) {
		for i, gr := range groups {
			if gr.name == key.Name && kicks[i] != nil {
				select {
				case kicks[i] <- struct{}{}:
				default:
				}
			}
		}
	}
	kickAll := func() {
		for _, c := range kicks {
			select {
			case c <- struct{}{}:
			default:
			}
		}
	}
	// setIP writes a member's pod IP into the instance set's status ("" = no pod), as the instance
	// set controller would, and requeues every group.
	setIP := func(member, ip string) {
		for range 5 {
			cur := &sqlv1alpha1.SQLInstanceSet{}
			if err := k8sClient.Get(ctx, setKey, cur); err != nil {
				k.Stop("get instance set: " + err.Error())
			}
			var ms []sqlv1alpha1.MemberStatus
			for _, in := range ins {
				m := sqlv1alpha1.MemberStatus{Name: in.Member, Ready: true, Reachable: true, Configured: true, PodIP: hostOf[in.Member]}
				if in.Member == member {
					m.PodIP = ip
					m.Ready, m.Reachable = ip != "", ip != ""
				}
				ms = append(ms, m)
			}
			cur.Status.Members = ms
			if err := k8sClient.Status().Update(ctx, cur); err == nil {
				if ip != "" {
					hostOf[member] = ip
					rec.setHost(ip, member)
				}
				kickAll()
				return
			}
		}
		k.Stop("instance set status update kept conflicting")
	}
	setIP("", "")

	for i, gr := range groups {
		g := &sqlv1alpha1.SQLDatabaseGroup{
			ObjectMeta: metav1.ObjectMeta{Name: gr.name, Namespace: ns},
			Spec: sqlv1alpha1.SQLDatabaseGroupSpec{InstanceSet: set.Name, DatabaseName: gr.database,
				Placement: sqlv1alpha1.GroupPlacement{PreferredPrimary: ins[0].Member}},
		}
		if err := k8sClient.Create(ctx, g); err != nil {
			k.Stop("group: " + err.Error())
		}
		gr.key = types.NamespacedName{Name: g.Name, Namespace: ns}
		key := gr.key
		t.Cleanup(func() {
			cur := &sqlv1alpha1.SQLDatabaseGroup{}
			if k8sClient.Get(context.Background(), key, cur) == nil {
				cur.Finalizers = nil
				_ = k8sClient.Update(context.Background(), cur)
				_ = k8sClient.Delete(context.Background(), cur)
			}
		})
		startLoop(i, gr.key)
	}
	loops.Add(1)
	go func() {
		defer loops.Done()
		r.failWatch.run(ctx)
	}()

	get := func(gr *grp) *sqlv1alpha1.SQLDatabaseGroup {
		cur := &sqlv1alpha1.SQLDatabaseGroup{}
		if err := k8sClient.Get(context.Background(), gr.key, cur); err != nil {
			k.Stop("get group: " + err.Error())
		}
		return cur
	}
	label := func(cur *sqlv1alpha1.SQLDatabaseGroup) string {
		s := fmt.Sprintf("%s: phase %s primary %s generation %d", cur.Name, cur.Status.Phase, cur.Status.Primary, cur.Status.Generation)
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
	// waitAll polls every group until done holds for each (the loops reconcile meanwhile) and
	// returns, per group, how long it took.
	waitAll := func(what string, timeout time.Duration, done func(*sqlv1alpha1.SQLDatabaseGroup) bool) map[string]time.Duration {
		start := time.Now()
		took := map[string]time.Duration{}
		last := map[string]string{}
		for {
			for _, gr := range groups {
				if _, ok := took[gr.name]; ok {
					continue
				}
				cur := get(gr)
				if l := label(cur); l != last[gr.name] {
					k.Note("%s: %s", what, l)
					last[gr.name] = l
				}
				if done(cur) {
					took[gr.name] = time.Since(start)
				}
			}
			if len(took) == len(groups) {
				k.Step(what+": done", ins...)
				return took
			}
			if time.Since(start) > timeout {
				var open []string
				for _, gr := range groups {
					if _, ok := took[gr.name]; !ok {
						cur := get(gr)
						msg := label(cur)
						if c := cond(cur, CondBlocked); c != nil && c.Status == metav1.ConditionTrue {
							msg += " Blocked: " + c.Message
						}
						if c := cond(cur, CondAutomaticFailover); c != nil {
							msg += " AutomaticFailover: " + c.Message
						}
						open = append(open, msg)
					}
				}
				k.Stop(fmt.Sprintf("%s: not done after %s: %s", what, timeout, strings.Join(open, " | ")))
			}
			time.Sleep(500 * time.Millisecond)
		}
	}
	healthy := func(cur *sqlv1alpha1.SQLDatabaseGroup) bool {
		if cur.Status.Phase != PhaseHealthy || cur.Status.Transition != nil || cur.Status.RequiredSynchronizedSecondaries != 1 || e.Member(cur.Status.Primary) == nil {
			return false
		}
		ok, _ := synced(e, e.Member(cur.Status.Primary), AGName(cur), otherThan(ins, cur.Status.Primary)...)()
		return ok
	}
	resolve := func(gr *grp) func() (sqltest.Conn, bool) {
		return func() (sqltest.Conn, bool) {
			es := &discoveryv1.EndpointSlice{}
			slice := EndpointSliceName(&sqlv1alpha1.SQLDatabaseGroup{ObjectMeta: metav1.ObjectMeta{Name: gr.name, Namespace: ns}})
			if err := k8sClient.Get(context.Background(), types.NamespacedName{Name: slice, Namespace: ns}, es); err != nil {
				return sqltest.Conn{}, false
			}
			for _, ep := range es.Endpoints {
				for _, a := range ep.Addresses {
					return sqltest.Conn{Host: a, Port: SQLPort, User: "sa", Password: pw}, true
				}
			}
			return sqltest.Conn{}, false
		}
	}

	took := waitAll("bootstrap and joins", 12*time.Minute, healthy)
	for n, d := range took {
		k.Number("bootstrap+joins to Healthy: "+n, "%s", d.Round(time.Second))
	}
	for _, gr := range groups {
		gr.w = sqltest.NewWriter(gr.database, 0, resolve(gr))
		gr.w.Start()
		defer gr.w.Stop()
	}
	time.Sleep(5 * time.Second)
	for _, gr := range groups {
		if len(gr.w.Acks()) == 0 {
			k.Stop(gr.name + ": the writer has no acknowledged write through the published address before the failures")
		}
	}

	// firstAckOn is the first acknowledged write after t0 on host (zero when none yet): a write
	// that was in flight on the old primary when the failure was injected does not count.
	firstAckOn := func(w *sqltest.Writer, t0 time.Time, host string) time.Time {
		for _, a := range w.Acks() {
			if a.At.After(t0) && a.Host == host {
				return a.At
			}
		}
		return time.Time{}
	}
	forcesSince := func(t0 time.Time) int {
		n := 0
		for _, s := range rec.records() {
			if s.Kind == kForce && s.At.After(t0) {
				n++
			}
		}
		return n
	}
	primaryMember := func() string {
		p := get(groups[0]).Status.Primary
		for _, gr := range groups[1:] {
			if q := get(gr).Status.Primary; q != p {
				k.Note("the groups' primaries differ (%s: %s, %s: %s); the case fails over the first group's", groups[0].name, p, gr.name, q)
			}
		}
		return p
	}
	stopped := false // a case ended waiting for a person: the later cases cannot run

	// failoverCase injects a failure of the shared primary member and requires every group to fail
	// over within the target; recover brings the member back; staleHoldOK accepts a group waiting
	// for a person with StaleHoldsBeyondFork afterwards (recorded, ends the run of cases).
	failoverCase := func(name string, inject, recover func(old *sqltest.Instance), staleHoldOK bool) {
		oldName := primaryMember()
		old := e.Member(oldName)
		gens := map[string]int64{}
		for _, gr := range groups {
			gens[gr.name] = get(gr).Status.Generation
		}
		k.Step(name+": before the failure (primary "+oldName+")", ins...)
		// Where the seconds go (first group): sampled every 250 ms from the injection on.
		var tlMu sync.Mutex
		tl := map[string]time.Time{}
		mark := func(what string, at time.Time) {
			tlMu.Lock()
			defer tlMu.Unlock()
			if _, ok := tl[what]; !ok {
				tl[what] = at
			}
		}
		g0, ag0 := groups[0], AGName(get(groups[0]))
		survivors := otherThan(ins, oldName)
		tlStop := make(chan struct{})
		tlDone := make(chan struct{})
		t0 := time.Now()
		go func() {
			defer close(tlDone)
			for {
				select {
				case <-tlStop:
					return
				case <-time.After(250 * time.Millisecond):
				}
				now := time.Now()
				lost := 0
				for _, sv := range survivors {
					if l := e.Observe(sv, ag0, "").Local(); l.Connected == connDISCONNECTED || l.Role == roleRESOLVING {
						lost++
					}
				}
				if lost == len(survivors) {
					mark("survivors report DISCONNECTED", now)
				}
				cur := &sqlv1alpha1.SQLDatabaseGroup{} // not get(): no t.Fatal off the test goroutine
				if k8sClient.Get(context.Background(), g0.key, cur) != nil {
					continue
				}
				if c := cond(cur, CondFailoverSuspect); c != nil && c.Status == metav1.ConditionTrue {
					mark("operator sees the trigger (FailoverSuspect)", now)
				}
				if cur.Status.Generation > gens[g0.name] {
					mark("decision recorded (generation + 1)", now)
				}
				if cur.Status.Primary != "" && cur.Status.Primary != oldName {
					mark("new primary recorded", now)
				}
			}
		}()
		inject(old)
		k.Note("%s: failure injected on %s at %s", name, oldName, t0.UTC().Format(time.RFC3339Nano))
		promoted := waitAll(name+": automatic promotion", 3*time.Minute, func(c *sqlv1alpha1.SQLDatabaseGroup) bool {
			// status.primary moves to the target once it is observed PRIMARY (Resynchronize)
			return c.Status.Generation > gens[c.Name] && c.Status.Primary != "" && c.Status.Primary != oldName
		})
		var worst time.Duration
		// failures are reported after the timeline below: Failf ends the case, and a failing case
		// is the one whose breakdown matters most
		var outageFails []string
		for _, gr := range groups {
			cur := get(gr)
			k.Number(fmt.Sprintf("%s: %s failure to new primary recorded (%s -> %s)", name, gr.name, oldName, cur.Status.Primary), "%s", promoted[gr.name].Round(100*time.Millisecond))
			newHost := hostOf[cur.Status.Primary]
			var ack time.Time
			deadline := time.Now().Add(failoverOutageLimit + 30*time.Second)
			for time.Now().Before(deadline) {
				if ack = firstAckOn(gr.w, t0, newHost); !ack.IsZero() {
					break
				}
				time.Sleep(200 * time.Millisecond)
			}
			if ack.IsZero() {
				outageFails = append(outageFails, fmt.Sprintf("%s: %s: no acknowledged write on the new primary %s within %s", name, gr.name, cur.Status.Primary, failoverOutageLimit+30*time.Second))
				continue
			}
			outage := ack.Sub(t0)
			worst = max(worst, outage)
			gap := gr.w.OutageIn(t0.Add(-2*time.Second), ack)
			k.Number(fmt.Sprintf("%s: %s failure to first acknowledged write on the new primary (write outage)", name, gr.name), "%s", outage.Round(100*time.Millisecond))
			k.Number(fmt.Sprintf("%s: %s longest gap between acknowledged writes around the failure", name, gr.name), "%s (%d failed attempts)", gap.MaxGap.Round(100*time.Millisecond), gap.Failed)
			if outage > failoverOutageLimit {
				outageFails = append(outageFails, fmt.Sprintf("%s: %s: write outage %s exceeds the target %s", name, gr.name, outage.Round(100*time.Millisecond), failoverOutageLimit))
			}
		}
		k.Number(name+": slowest group's write outage", "%s", worst.Round(100*time.Millisecond))
		close(tlStop)
		<-tlDone
		for _, r := range rec.records() {
			if !r.At.After(t0) || r.Member == oldName {
				continue
			}
			switch r.Kind {
			case kForce:
				mark("FORCE_FAILOVER sent", r.At)
			case kSetRole:
				mark("SET ROLE sent to a survivor", r.At)
			case kResume:
				mark("RESUME sent to a survivor", r.At)
			}
		}
		if ack := firstAckOn(g0.w, t0, hostOf[get(g0).Status.Primary]); !ack.IsZero() {
			mark("first acknowledged write ("+g0.name+")", ack)
		}
		type tlEntry struct {
			what string
			at   time.Duration
		}
		var entries []tlEntry
		for w, at := range tl {
			entries = append(entries, tlEntry{w, at.Sub(t0)})
		}
		sort.Slice(entries, func(i, j int) bool { return entries[i].at < entries[j].at })
		var parts []string
		for _, en := range entries {
			parts = append(parts, fmt.Sprintf("+%s %s", en.at.Round(100*time.Millisecond), en.what))
		}
		k.Number(name+": where the seconds go ("+g0.name+"; FORCE/SET ROLE/RESUME: first of any group)", "%s", strings.Join(parts, "; "))
		for _, f := range outageFails {
			k.Failf("%s", f)
		}
		recover(old)
		waitAll(name+": old primary back, every group Healthy (or waiting for a person)", 6*time.Minute, func(c *sqlv1alpha1.SQLDatabaseGroup) bool {
			if b := cond(c, CondBlocked); staleHoldOK && b != nil && b.Status == metav1.ConditionTrue && b.Reason == reasonStaleHoldsBeyondFork {
				return true
			}
			return healthy(c)
		})
		for _, gr := range groups {
			cur := get(gr)
			if b := cond(cur, CondBlocked); b != nil && b.Status == metav1.ConditionTrue && b.Reason == reasonStaleHoldsBeyondFork {
				k.Number(name+": "+gr.name+" outcome", "waiting for a person: %s", b.Message)
				stopped = true
				continue
			}
			if role := e.Role(old, AGName(cur)); role != roleSECONDARY {
				k.Failf("%s: %s: old primary %s role %q after rejoin, want SECONDARY", name, gr.name, oldName, role)
			}
		}
	}
	// noFailoverCase injects a failure that must not fail over; window is how long it is watched.
	noFailoverCase := func(name string, window time.Duration, inject, recover func(old *sqltest.Instance)) {
		oldName := primaryMember()
		old := e.Member(oldName)
		gens := map[string]int64{}
		for _, gr := range groups {
			gens[gr.name] = get(gr).Status.Generation
		}
		t0 := time.Now()
		inject(old)
		k.Note("%s: injected on %s at %s", name, oldName, t0.UTC().Format(time.RFC3339Nano))
		for time.Since(t0) < window {
			time.Sleep(time.Second)
		}
		recover(old)
		t1 := time.Now()
		waitAll(name+": every group Healthy", 6*time.Minute, healthy)
		for _, gr := range groups {
			cur := get(gr)
			if cur.Status.Primary != oldName || cur.Status.Generation != gens[gr.name] {
				k.Failf("%s: %s failed over (primary %s generation %d, was %s %d)", name, gr.name, cur.Status.Primary, cur.Status.Generation, oldName, gens[gr.name])
			}
			gap := gr.w.OutageIn(t0.Add(-2*time.Second), time.Now())
			k.Number(fmt.Sprintf("%s: %s longest gap between acknowledged writes", name, gr.name), "%s (%d failed attempts)", gap.MaxGap.Round(100*time.Millisecond), gap.Failed)
		}
		k.Number(name+": recovery after the fault ended", "%s", time.Since(t1).Round(time.Second))
		if n := forcesSince(t0); n > 0 {
			k.Failf("%s: %d FORCE_FAILOVER sent", name, n)
		}
	}

	// asyncCase is case G. The writers pause around the kill so both copies stand at the same LSN:
	// the choice is then the tie-break, which prefers the copy that is made asynchronous.
	asyncCase := func() {
		const name = "G one copy asynchronous"
		oldName := primaryMember()
		old := e.Member(oldName)
		others := otherThan(ins, oldName)
		async, syn := others[0], others[1]
		if syn.Member == ins[0].Member || (async.Member != ins[0].Member && syn.Member < async.Member) {
			async, syn = syn, async // ins[0] is the preferred primary; else the first name wins
		}
		mode := func(m *sqltest.Instance, mode string) string {
			return externalCluster + fmt.Sprintf("ALTER AVAILABILITY GROUP %%s MODIFY REPLICA ON %s WITH (AVAILABILITY_MODE = %s);", quoteString(e.Observe(m, groups[0].ag, "").Local().Server), mode)
		}
		toAsync, toSync := mode(async, modeAsync), mode(async, "SYNCHRONOUS_COMMIT")
		modes := func(in *sqltest.Instance, gr *grp) string {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			var s string
			err := sqltest.QueryRow(ctx, in.Conn(), "master", fmt.Sprintf(`SELECT (SELECT STRING_AGG(CONCAT(ar.replica_server_name, N'=', ar.availability_mode_desc), N', ')
 FROM sys.availability_replicas ar JOIN sys.availability_groups ag ON ag.group_id = ar.group_id WHERE ag.name = %s)
 + N'; own is_failover_ready=' + ISNULL((SELECT MAX(CAST(cs.is_failover_ready AS nvarchar(5))) FROM sys.dm_hadr_database_replica_cluster_states cs
 JOIN sys.dm_hadr_availability_replica_states rs ON rs.replica_id = cs.replica_id AND rs.is_local = 1 WHERE cs.database_name = %s), N'NULL')`, quoteString(gr.ag), quoteString(gr.database)), &s)
			if err != nil {
				return sqltest.Describe(err)
			}
			return s
		}
		gens := map[string]int64{}
		for _, gr := range groups {
			gr.w.Stop()
		}
		time.Sleep(2 * time.Second)
		for _, gr := range groups {
			gens[gr.name] = get(gr).Status.Generation
			k.Must(old, "a person makes the copy on "+async.Member+" asynchronous", fmt.Sprintf(toAsync, quoteName(gr.ag)))
		}
		for _, gr := range groups {
			flag := ""
			for _, rs := range get(gr).Status.Replicas {
				flag += fmt.Sprintf(" %s=%v", rs.Member, rs.Promotable)
			}
			k.Note("%s: %s promotable in status right before the kill:%s; %s says %s", name, gr.name, flag, async.Member, modes(async, gr))
		}
		t0 := time.Now()
		if err := old.Kill(); err != nil {
			k.Stop("kill: " + err.Error())
		}
		// Nothing synchronous is left besides the target: promoting it would leave its database closed
		// (run 50152671653: 318 s, until the old primary was back), so every group refuses at once.
		refused := waitAll(name+": failover refused", time.Minute, func(c *sqlv1alpha1.SQLDatabaseGroup) bool {
			fc := cond(c, CondAutomaticFailover)
			return fc != nil && fc.Reason == failoverNeedsPerson && strings.Contains(fc.Message, modeAsync)
		})
		time.Sleep(5 * time.Second)
		for _, gr := range groups {
			k.Number(name+": "+gr.name+" failure to the refusal", "%s", refused[gr.name].Round(100*time.Millisecond))
		}
		if n := forcesSince(t0); n > 0 {
			k.Failf("%s: %d FORCE_FAILOVER sent with only an asynchronous copy besides the target", name, n)
		}
		for _, gr := range groups {
			gr.w.Start()
		}
		if err := old.Start(); err != nil {
			k.Stop("start: " + err.Error())
		}
		if err := old.WaitReady(3 * time.Minute); err != nil {
			k.Stop("old primary not ready: " + err.Error())
		}
		setIP(old.Member, old.Conn().Host)
		t1 := time.Now()
		// The old primary answers (RESOLVING): it is the other synchronous copy, so the synchronous
		// copy is promoted and writes come back.
		waitAll(name+": promotion after the old primary answered", 2*time.Minute, func(c *sqlv1alpha1.SQLDatabaseGroup) bool {
			return c.Status.Generation > gens[c.Name] && c.Status.Primary != "" && c.Status.Primary != oldName
		})
		for _, gr := range groups {
			if p := get(gr).Status.Primary; p != syn.Member {
				k.Failf("%s: %s promoted %s, want the synchronous copy on %s", name, gr.name, p, syn.Member)
			}
			var ack time.Time
			for ack.IsZero() && time.Since(t1) < 90*time.Second {
				time.Sleep(200 * time.Millisecond)
				ack = firstAckOn(gr.w, t1, hostOf[syn.Member])
			}
			if ack.IsZero() {
				k.Failf("%s: %s: no acknowledged write within 90 s of the old primary answering", name, gr.name)
				continue
			}
			k.Number(name+": "+gr.name+" old primary answers to first acknowledged write on "+syn.Member, "%s", ack.Sub(t1).Round(100*time.Millisecond))
			k.Number(name+": "+gr.name+" after the failover, "+async.Member+" says", "%s", modes(async, gr))
		}
		for _, s := range rec.records() {
			if s.Kind == kForce && s.At.After(t0) && s.Member == async.Member {
				k.Failf("%s: FORCE_FAILOVER sent to the asynchronous copy on %s", name, async.Member)
			}
		}
		for _, gr := range groups {
			if err := k.Run(syn, "a person makes the copy on "+async.Member+" synchronous again", fmt.Sprintf(toSync, quoteName(gr.ag))); err != nil {
				k.Failf("%s: %s", name, sqltest.Describe(err))
			}
		}
		waitAll(name+": every copy synchronous again, every group Healthy", 6*time.Minute, healthy)
	}

	failoverCase("A primary killed, pod deleted", func(old *sqltest.Instance) {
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
	}, false)

	failoverCase("B SQL process restarted in place", func(old *sqltest.Instance) {
		// SIGKILL and start at once: the same member comes back RESOLVING (EXTERNAL never promotes
		// itself), as on dev on 2026-11-28 (crusters-test, no primary for 36 h).
		if err := old.Kill(); err != nil {
			k.Stop("kill: " + err.Error())
		}
		if err := old.Start(); err != nil {
			k.Stop("start: " + err.Error())
		}
	}, func(old *sqltest.Instance) {
		if err := old.WaitReady(3 * time.Minute); err != nil {
			k.Stop("restarted primary not ready: " + err.Error())
		}
		setIP(old.Member, old.Conn().Host)
	}, false)

	failoverCase("C primary killed, pod IP kept (node lost)", func(old *sqltest.Instance) {
		if err := old.Kill(); err != nil {
			k.Stop("kill: " + err.Error())
		}
		// the instance set status keeps the old pod IP: every check of it dials into nothing
	}, func(old *sqltest.Instance) {
		if err := old.Start(); err != nil {
			k.Stop("start: " + err.Error())
		}
		if err := old.WaitReady(3 * time.Minute); err != nil {
			k.Stop("old primary not ready: " + err.Error())
		}
		setIP(old.Member, old.Conn().Host)
	}, false)

	noFailoverCase("D primary hangs 3 s", 3*time.Second, func(old *sqltest.Instance) {
		if err := old.Pause(); err != nil {
			k.Stop("pause: " + err.Error())
		}
	}, func(old *sqltest.Instance) {
		if err := old.Unpause(); err != nil {
			k.Stop("unpause: " + err.Error())
		}
	})

	// E: cut from its peers, reachable by the operator (it still reads PRIMARY). Not a lost
	// primary by design 3.6a: it cannot commit (REQUIRED = 1) and nothing is promoted; the
	// writers' outage lasts as long as the partition (recorded).
	noFailoverCase("E primary cut from its peers for 30 s (operator still reaches it)", 30*time.Second, func(old *sqltest.Instance) {
		if err := old.Disconnect(); err != nil {
			k.Stop("disconnect: " + err.Error())
		}
	}, func(old *sqltest.Instance) {
		if err := old.Connect(); err != nil {
			k.Stop("connect: " + err.Error())
		}
	})

	asyncCase()

	failoverCase("F primary hangs until every group failed over, then returns", func(old *sqltest.Instance) {
		if err := old.Pause(); err != nil {
			k.Stop("pause: " + err.Error())
		}
	}, func(old *sqltest.Instance) {
		// the failover is done by now; the old primary thaws still believing it is PRIMARY
		if err := old.Unpause(); err != nil {
			k.Stop("unpause: " + err.Error())
		}
	}, true)

	time.Sleep(3 * time.Second)
	for _, gr := range groups {
		gr.w.Stop()
	}
	stopLoops()
	total := 0
	for _, gr := range groups {
		cur := get(gr)
		final := e.Member(cur.Status.Primary)
		acks := gr.w.Acks()
		total += len(acks)
		missing, unacked, err := sqltest.Missing(final.Conn(), gr.database, acks)
		if err != nil {
			k.Failf("%s: ledger check on %s: %s", gr.name, final.Member, sqltest.Describe(err))
		}
		k.Number(gr.name+" writer: acknowledged writes", "%d", len(acks))
		k.Number(gr.name+" writer: acknowledged writes missing on the final primary", "%d", len(missing))
		k.Number(gr.name+" writer: rows present that were never acknowledged", "%d", unacked)
		if len(missing) > 0 {
			k.Failf("LOST WRITES: %s: %d acknowledged writes missing on %s (first ids %v)", gr.name, len(missing), final.Member, missing[:min(len(missing), 10)])
		}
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
	sort.Strings(forces)
	k.Number("operator FORCE_FAILOVER statements", "%d: %s", len(forces), strings.Join(forces, " "))
	if len(nonForced) > 0 {
		k.Failf("the operator sent a non-forced FAILOVER on %v", nonForced)
	}
	if !t.Failed() {
		outcome := "every group Healthy again"
		if stopped {
			outcome = "after F at least one group waits for a person (StaleHoldsBeyondFork, recorded)"
		}
		k.Pass(fmt.Sprintf("%d groups: four failovers each (kill, restart in place, kill with IP kept, long hang) within %s, no failover on a 3 s hang or a peer partition, %s, 0 of %d acknowledged writes lost",
			len(groups), failoverOutageLimit, outcome, total))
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
