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
	"slices"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/controller/priorityqueue"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

// The failover watch (SQLOP-6, design 3.6a "Detection"). A Healthy group is reconciled every 30 s;
// with that alone a primary that dies without its pod IP changing (a node lost, a hang) is noticed
// up to 30 s late. The watch asks every member that holds a group with automatic failover active,
// every failoverWatchEvery, one small question on its own connection: the local role and connected
// state of each group. When the answers look like a failover trigger it queues the group at once,
// ahead of routine work. It decides nothing and sends nothing: the pass it wakes reads the members
// itself, and the trigger, confirmation, target choice and fresh reads are unchanged.

const (
	failoverWatchEvery = 2 * time.Second
	// failoverProbeBound bounds one probe; a probe still open after failoverProbeSilent, or one
	// that failed, makes the recorded primary "not answering" for the watch.
	failoverProbeBound  = 2 * time.Second
	failoverProbeSilent = 2500 * time.Millisecond
	// failoverProbeFresh: the peers' answers are used for this long.
	failoverProbeFresh = 6 * time.Second
	// failoverWakeEvery: while a group still looks lost it is queued again this often (its own
	// passes follow each other every 2 s).
	failoverWakeEvery = 10 * time.Second
	// failoverQueuePriority puts a group that lost its primary ahead of routine passes.
	failoverQueuePriority = 100
)

// LocalRole is a member's own view of one availability group.
type LocalRole struct{ Role, Connected string }

// RoleProber reads a member's own role and connected state for every availability group.
type RoleProber interface {
	Roles(ctx context.Context, t instanceset.Target) (map[string]LocalRole, error)
}

// rolesSQL is the watch's probe (DMVs of the local replica only).
const rolesSQL = checkSessionSQL + `SELECT ag.name, ISNULL(rs.role_desc, N''), ISNULL(rs.connected_state_desc, N'')
FROM sys.availability_groups ag
JOIN sys.dm_hadr_availability_replica_states rs ON rs.group_id = ag.group_id AND rs.is_local = 1;`

// Roles implements RoleProber on the group pool, not on the member check's connection: a slow
// check does not delay it.
func (p *Pool) Roles(ctx context.Context, t instanceset.Target) (map[string]LocalRole, error) {
	rows, err := p.QueryWithin(ctx, t, failoverProbeBound, rolesSQL)
	if err != nil {
		return nil, err
	}
	out := make(map[string]LocalRole, len(rows))
	for _, r := range rows {
		out[r[0]] = LocalRole{Role: r[1], Connected: r[2]}
	}
	return out, nil
}

type watchedGroup struct {
	ag, primary string
	members     map[string]instanceset.Target // with a pod IP only
	count       int                           // members of the placement, with or without one
	lost        bool
	woken       time.Time
	cancels     map[*context.CancelCauseFunc]struct{}
}

type hostProbe struct {
	started  time.Time // of the probe in progress (zero: none)
	answered time.Time // last answer
	failed   bool      // the last finished probe failed
	roles    map[string]LocalRole
}

// failoverWatch holds what the last pass of each group told it (no API reads of its own) and the
// last answer of each member.
type failoverWatch struct {
	prober RoleProber
	// wake queues a group; invalidate drops a member's cached snapshot (the woken pass must not
	// read what the member said before the loss).
	wake       func(types.NamespacedName)
	invalidate func(host string)
	now        func() time.Time

	mu     sync.Mutex
	groups map[types.NamespacedName]*watchedGroup
	hosts  map[string]*hostProbe
}

func newFailoverWatch(p RoleProber, invalidate func(string)) *failoverWatch {
	return &failoverWatch{prober: p, invalidate: invalidate, now: time.Now,
		groups: map[types.NamespacedName]*watchedGroup{}, hosts: map[string]*hostProbe{}}
}

// set records the group as its pass sees it.
func (w *failoverWatch) set(k types.NamespacedName, ag, primary string, count int, members map[string]instanceset.Target) {
	if w == nil {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	g := w.groups[k]
	if g == nil || g.ag != ag || g.primary != primary || !maps.Equal(g.members, members) {
		n := &watchedGroup{cancels: map[*context.CancelCauseFunc]struct{}{}}
		if g != nil {
			n.cancels = g.cancels
		}
		g = n
		w.groups[k] = g
	}
	g.ag, g.primary, g.count, g.members = ag, primary, count, maps.Clone(members)
}

// forget stops watching the group (deleted, automatic failover off, or a transition running).
func (w *failoverWatch) forget(k types.NamespacedName) {
	if w == nil {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	delete(w.groups, k)
}

// isLost says whether the group's primary looks lost to the watch now.
func (w *failoverWatch) isLost(k types.NamespacedName) bool {
	if w == nil {
		return false
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	g := w.groups[k]
	return g != nil && g.lost
}

// untilLost returns a context that ends when the group's primary begins to look lost, so a pass
// that is reading a hung primary does not sit out the read's 10-15 s.
func (w *failoverWatch) untilLost(ctx context.Context, k types.NamespacedName) (context.Context, func()) {
	if w == nil {
		return ctx, func() {}
	}
	rctx, cancel := context.WithCancelCause(ctx)
	end := func() { cancel(nil) }
	w.mu.Lock()
	defer w.mu.Unlock()
	g := w.groups[k]
	if g == nil {
		return rctx, end
	}
	if g.lost {
		cancel(errNotWaitedFor)
		return rctx, end
	}
	g.cancels[&cancel] = struct{}{}
	return rctx, func() {
		w.mu.Lock()
		delete(g.cancels, &cancel)
		w.mu.Unlock()
		end()
	}
}

// run probes until ctx ends.
func (w *failoverWatch) run(ctx context.Context) {
	tick := time.NewTicker(failoverWatchEvery)
	defer tick.Stop()
	for {
		w.probe(ctx)
		w.evaluate()
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

// probe starts one probe per member that holds a watched group and has none running.
func (w *failoverWatch) probe(ctx context.Context) {
	w.mu.Lock()
	defer w.mu.Unlock()
	want := map[string]instanceset.Target{}
	for _, g := range w.groups {
		for _, t := range g.members {
			want[t.Host] = t
		}
	}
	for h, p := range w.hosts {
		if _, ok := want[h]; !ok && p.started.IsZero() {
			delete(w.hosts, h)
		}
	}
	for h, t := range want {
		p := w.hosts[h]
		if p == nil {
			p = &hostProbe{}
			w.hosts[h] = p
		}
		if !p.started.IsZero() {
			continue
		}
		p.started = w.now()
		go func() {
			pctx, cancel := context.WithTimeout(ctx, failoverProbeBound)
			defer cancel()
			roles, err := w.prober.Roles(pctx, t)
			w.mu.Lock()
			p.started = time.Time{}
			p.failed = err != nil
			if err == nil {
				p.answered, p.roles = w.now(), roles
			}
			w.mu.Unlock()
			w.evaluate()
		}()
	}
}

// looksLost mirrors failoverTrigger on the probes: the recorded primary does not answer (or
// answers RESOLVING/SECONDARY) and every other member answered just now and reports itself
// RESOLVING or DISCONNECTED (w.mu held).
func (w *failoverWatch) looksLost(g *watchedGroup) bool {
	now := w.now()
	if g.count < 2 {
		return false
	}
	peers := 0
	for m, t := range g.members {
		if m == g.primary {
			continue
		}
		p := w.hosts[t.Host]
		if p == nil || p.failed || now.Sub(p.answered) > failoverProbeFresh {
			return false
		}
		r, ok := p.roles[g.ag]
		if !ok || r.Role == rolePRIMARY || r.Connected == connCONNECTED || (r.Role != roleRESOLVING && r.Connected != connDISCONNECTED) {
			return false
		}
		peers++
	}
	if peers != g.count-1 {
		return false
	}
	t, ok := g.members[g.primary]
	if !ok {
		return true // no pod
	}
	p := w.hosts[t.Host]
	if p == nil {
		return false
	}
	if p.failed || (!p.started.IsZero() && now.Sub(p.started) > failoverProbeSilent) {
		return true
	}
	r, ok := p.roles[g.ag]
	return ok && (r.Role == roleRESOLVING || r.Role == roleSECONDARY)
}

// evaluate wakes the groups whose primary begins to look lost (and, every failoverWakeEvery, those
// that still do).
func (w *failoverWatch) evaluate() {
	w.mu.Lock()
	now := w.now()
	var wake []types.NamespacedName
	stale := map[string]bool{}
	for k, g := range w.groups {
		if !w.looksLost(g) {
			g.lost = false
			continue
		}
		if !g.lost {
			g.lost = true
			for _, t := range g.members {
				stale[t.Host] = true
			}
			for c := range g.cancels {
				(*c)(errNotWaitedFor)
			}
			clear(g.cancels)
		} else if now.Sub(g.woken) < failoverWakeEvery {
			continue
		}
		g.woken = now
		wake = append(wake, k)
	}
	w.mu.Unlock()
	for h := range stale {
		w.invalidate(h)
	}
	for _, k := range wake {
		w.wake(k)
	}
}

// watchFailover tells the watch what this pass knows about the group: watched while automatic
// failover is active for it, it has a primary on record and no transition runs.
func (r *Reconciler) watchFailover(st *state) {
	if r.failWatch == nil {
		return
	}
	k := st.key()
	reason, _ := r.failoverGate(st)
	if reason != "" || st.g.Status.Primary == "" || st.g.Status.AvailabilityGroupName == "" || st.g.Status.Transition != nil {
		r.failWatch.forget(k)
		return
	}
	members := map[string]instanceset.Target{}
	for m, t := range st.targets {
		if slices.Contains(st.members, m) {
			members[m] = t
		}
	}
	r.failWatch.set(k, st.ag, st.g.Status.Primary, len(st.members), members)
}

// requeuePriority is the queue priority of the group's next pass: ahead of routine passes while its
// primary looks lost or a failover runs, back to 0 afterwards (a request keeps its priority
// otherwise). nil while automatic failover is not active for it.
func (r *Reconciler) requeuePriority(st *state) *int {
	if reason, _ := r.failoverGate(st); reason != "" {
		return nil
	}
	p := 0
	t := st.g.Status.Transition
	if (t != nil && t.Kind == KindFailover) || (t == nil && r.failWatch.isLost(st.key())) {
		p = failoverQueuePriority
	}
	return &p
}

// startFailoverWatch is a controller source: it starts with the controller (on the leader only).
func (r *Reconciler) startFailoverWatch(ctx context.Context, q workqueue.TypedRateLimitingInterface[reconcile.Request]) error {
	prio := failoverQueuePriority
	r.failWatch.wake = func(k types.NamespacedName) {
		req := reconcile.Request{NamespacedName: k}
		if pq, ok := q.(priorityqueue.PriorityQueue[reconcile.Request]); ok {
			pq.AddWithOpts(priorityqueue.AddOpts{Priority: &prio}, req)
			return
		}
		q.Add(req)
	}
	go r.failWatch.run(ctx)
	return nil
}
