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

// SQLOP-50 (issue #90), area failover-roles: role changes during planned moves and outside them.
// What this file adds, by catalog scenario:
//   - SC-42/SC-43: a PRIMARY that the move did not make ends the move with nothing more sent, at
//     every step, and only once the members that may hold the other claim answer (otherPrimary).
//   - SC-26/SC-35/SC-36/SC-38/SC-45: a primary question (two PRIMARY, nobody PRIMARY, an unread
//     member during a move) is looked at again every few seconds instead of once a minute, a
//     member's role or epoch change enqueues its groups (roleWatch), and after an abort that
//     followed a sent OFFLINE the group is re-read for a while (a late OFFLINE).
//   - SC-31/SC-32: the waits of a move step that lead to a Blocked state are measured from the
//     first pass of this process on that step, so a leader change does not use them up.
//   - SC-34/SC-78: every statement is fenced by the leader lease (LeaseFence), and a statement
//     resent by a move is preceded by a locked status write, so a second or stale instance
//     conflicts instead of sending it again.

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
)

// errNotSent marks an exec error for a statement that never left the operator (no address, or
// fenced): it cannot have taken effect.
var errNotSent = errors.New("statement not sent")

// blockedRecheck is when a group Blocked on a primary question runs again.
const blockedRecheck = 5 * time.Second

// reasonPrimaryClaimedMidMove: a member the move did not make primary reports PRIMARY while a
// member that may hold the other claim (the source, or the target of a sent FORCE) cannot be read.
const reasonPrimaryClaimedMidMove = "PrimaryClaimedDuringMove"

// fastRecheckReasons are the Blocked reasons of a primary question: the address is withdrawn or
// nobody is primary, and the answer can change as soon as a member answers again. They are
// re-evaluated every blockedRecheck (block). StaleDemotionStalled is not: its retries are bounded
// on purpose (staleStalledRetryEvery).
var fastRecheckReasons = map[string]bool{
	reasonTwoPrimaries:          true,
	"PrimaryClaimedElsewhere":   true,
	"NoPrimary":                 true,
	"OldPrimaryUnobserved":      true,
	"TargetBehind":              true,
	"PlannedMoveStalled":        true,
	"PlannedMoveAborted":        true,
	reasonPrimaryClaimedMidMove: true,
}

// moveResendEvery bounds how often this process sends the same move statement (OFFLINE, FORCE) to the
// same member while it waits for it to take effect.
const moveResendEvery = 10 * time.Second

// abortRecheck is how long a group is re-read every blockedRecheck after a move aborted with
// OFFLINE recorded (and possibly still running on the server): a late OFFLINE is seen within
// seconds, not at the next 30 s pass (SC-35).
const abortRecheck = offlineTimeout + 30*time.Second

// staleStalledRetryEvery bounds SET ROLE on a stale primary once its retries are used up (SC-58:
// 41104 at most once per 10 minutes).
const staleStalledRetryEvery = 10 * time.Minute

// roleMemoryForget: entries older than this are dropped.
const roleMemoryForget = time.Hour

var fencedStatements = prometheus.NewCounter(prometheus.CounterOpts{
	Name: "sqlop_group_statements_fenced_total",
	Help: "SQL statements the group controller did not send because this process does not hold the leader lease (SQLOP-50).",
})

func init() {
	metrics.Registry.MustRegister(fencedStatements)
}

// roleMemory is per-process memory: when this process first worked on a move step, when it last
// sent a move statement to a member, and until when a group is re-read soon.
type roleMemory struct {
	mu       sync.Mutex
	stepSeen map[string]time.Time
	sent     map[string]time.Time
	recheck  map[string]time.Time
}

func (m *roleMemory) forget(now time.Time) {
	for _, mp := range []map[string]time.Time{m.stepSeen, m.sent, m.recheck} {
		for k, t := range mp {
			if now.Sub(t) > roleMemoryForget {
				delete(mp, k)
			}
		}
	}
}

func groupKey(st *state) string { return st.g.Namespace + "/" + st.g.Name }

func stepKey(st *state, t *sqlv1alpha1.GroupTransition) string {
	at := ""
	if t.StepStartedAt != nil {
		at = t.StepStartedAt.UTC().Format(time.RFC3339Nano)
	}
	return fmt.Sprintf("%s/%d/%s/%s", groupKey(st), t.Generation, t.Step, at)
}

// waitAge is the age a move step's waits are judged by: the step's age, but at most the time
// since this process first worked on the step. A leader change (or an operator scaled to 0) does
// not use the wait up: the new leader reads the members itself before it blocks (SC-31, SC-32).
// Aborts that put the address back keep the step's own age (mv.age).
func (r *Reconciler) waitAge(st *state, t *sqlv1alpha1.GroupTransition) time.Duration {
	age := r.stepAge(t)
	now := r.now()
	m := &r.roles
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.stepSeen == nil {
		m.stepSeen = map[string]time.Time{}
	}
	k := stepKey(st, t)
	first, ok := m.stepSeen[k]
	if !ok {
		m.forget(now)
		first = now
		m.stepSeen[k] = now
	}
	return min(age, now.Sub(first))
}

// stepRecorded notes that this process recorded the current step itself: its waits count from now.
func (r *Reconciler) stepRecorded(st *state) {
	t := st.g.Status.Transition
	if t == nil {
		return
	}
	m := &r.roles
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.stepSeen == nil {
		m.stepSeen = map[string]time.Time{}
	}
	m.stepSeen[stepKey(st, t)] = r.now()
}

func sentKey(st *state, t *sqlv1alpha1.GroupTransition, what, member string) string {
	return fmt.Sprintf("%s/%d/%s/%s", groupKey(st), t.Generation, what, member)
}

// sentRecently: this process sent what to member for this move less than moveResendEvery ago.
func (r *Reconciler) sentRecently(st *state, t *sqlv1alpha1.GroupTransition, what, member string) bool {
	m := &r.roles
	m.mu.Lock()
	defer m.mu.Unlock()
	at, ok := m.sent[sentKey(st, t, what, member)]
	return ok && r.now().Sub(at) < moveResendEvery
}

func (r *Reconciler) noteSent(st *state, t *sqlv1alpha1.GroupTransition, what, member string) {
	m := &r.roles
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.sent == nil {
		m.sent = map[string]time.Time{}
	}
	m.sent[sentKey(st, t, what, member)] = r.now()
}

// fenced: this process may not act (Fence refused); the pass decides nothing: no statement, no
// address, no status (SQLOP-50 SC-34).
func (r *Reconciler) fenced(ctx context.Context, st *state) bool {
	if r.Fence == nil {
		return false
	}
	if err := r.Fence(ctx); err != nil {
		r.statusNotWritten(st, "fenced")
		return true
	}
	return false
}

// passRequeue is the requeue of a pass that wrote its status: what drive asked for, else 30 s
// healthy and 10 s otherwise, and at most blockedRecheck inside a recheck window.
func (r *Reconciler) passRequeue(st *state, requeue time.Duration) time.Duration {
	if requeue == 0 {
		requeue = 30 * time.Second
		if st.g.Status.Phase != PhaseHealthy {
			requeue = 10 * time.Second
		}
	}
	if d := r.recheckDue(st); d > 0 && d < requeue {
		requeue = d
	}
	return requeue
}

// recheckFor re-reads the group every blockedRecheck for d from now.
func (r *Reconciler) recheckFor(st *state, d time.Duration) {
	m := &r.roles
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.recheck == nil {
		m.recheck = map[string]time.Time{}
	}
	m.recheck[groupKey(st)] = r.now().Add(d)
}

// recheckDue is blockedRecheck while the group is in a recheck window, else 0.
func (r *Reconciler) recheckDue(st *state) time.Duration {
	if st == nil || st.g == nil {
		return 0
	}
	m := &r.roles
	m.mu.Lock()
	defer m.mu.Unlock()
	until, ok := m.recheck[groupKey(st)]
	if !ok {
		return 0
	}
	if !r.now().Before(until) {
		delete(m.recheck, groupKey(st))
		return 0
	}
	return blockedRecheck
}

// resendWrite records, with the optimistic lock, that a move statement is about to be sent again
// (an observation in the transition): a second operator instance, or a former leader that resumed
// after a pause, conflicts here and sends nothing (SC-34, SC-78).
func (r *Reconciler) resendWrite(ctx context.Context, st *state, t *sqlv1alpha1.GroupTransition, label string) error {
	st.observe(t, label, r.now())
	return r.persistTransition(ctx, st, t)
}

// promotingStep: the move is at or past its promoting statement (FORCE recorded).
func promotingStep(step string) bool {
	return step == StepPromote || step == StepOldSecondary || step == StepResync || step == StepResume
}

// otherPrimary ends the move when exactly one member reports PRIMARY and the move did not make it
// (before the promoting statement: neither the source nor the target; from it on: not the target).
// Nothing more is sent for the move. When a member that may hold the other claim (the source, or
// the target that FORCE may have reached) cannot be read, the move is not ended: the address stays
// withdrawn and the group is Blocked until every member involved answers (SC-42). ok=false when no
// such PRIMARY is observed.
func (r *Reconciler) otherPrimary(ctx context.Context, st *state, t *sqlv1alpha1.GroupTransition) (time.Duration, bool, error) {
	prims := st.primaries()
	if len(prims) != 1 {
		return 0, false, nil
	}
	p := prims[0]
	late := promotingStep(t.Step)
	if p == t.To || (!late && p == t.From) {
		return 0, false, nil
	}
	var unread []string
	for _, m := range []string{t.From, t.To} {
		if m != p && st.snaps[m] == nil {
			unread = append(unread, m)
		}
	}
	if len(unread) > 0 {
		sent := "OFFLINE was recorded for " + t.From
		if late {
			sent = "FORCE_FAILOVER_ALLOW_DATA_LOSS was recorded for " + t.To + " and may have taken effect"
		}
		d, err := r.block(st, reasonPrimaryClaimedMidMove, fmt.Sprintf(
			"member %s reports PRIMARY for %s while the planned move %s -> %s is at step %s (%s), and %s cannot be read: it may be PRIMARY too. "+
				"The client address stays withdrawn and nothing is sent until %s answers. %s",
			p, st.ag, t.From, t.To, t.Step, sent, strings.Join(unread, ", "), strings.Join(unread, ", "), manualRecovery(st, "")))
		return d, true, err
	}
	d, err := r.endMove(ctx, st, p, ReasonMoveAborted, fmt.Sprintf(
		"member %s is PRIMARY instead of the target %s (made primary outside the move, at step %s); the move %s -> %s ended without completing and sent nothing more",
		p, t.To, t.Step, t.From, t.To), true)
	return d, true, err
}

// lastObservation returns the time of the latest transition observation whose label starts with
// label (zero when none).
func lastObservation(t *sqlv1alpha1.GroupTransition, label string) time.Time {
	for _, o := range slices.Backward(t.Observations) {
		ts, rest, ok := strings.Cut(o, " ")
		if !ok {
			continue
		}
		if _, l, ok := strings.Cut(rest, ": "); ok && strings.HasPrefix(l, label) {
			if at, err := time.Parse(time.RFC3339, ts); err == nil {
				return at
			}
		}
	}
	return time.Time{}
}

// fenceReuse: a lease check that passed is reused for this long (wall clock). Another instance
// can take the lease only after it was not renewed for the lease duration (15 s), so a check
// younger than this still holds; a process frozen for longer checks again on thaw.
const fenceReuse = 2 * time.Second

// LeaseFence returns a Fence that lets a statement through only while the leader lease
// namespace/name is held by this process (holder identity "<hostname>_<uuid>", as
// controller-runtime's leader election writes it) and has not expired. A process that was frozen
// after it decided, and resumed after another instance took the lease, sends nothing.
func LeaseFence(reader client.Reader, namespace, name, hostname string, now func() time.Time) func(context.Context) error {
	if now == nil {
		now = time.Now
	}
	var mu sync.Mutex
	var lastOK time.Time
	return func(ctx context.Context) error {
		mu.Lock()
		defer mu.Unlock()
		if !lastOK.IsZero() && time.Since(lastOK) < fenceReuse && time.Since(lastOK) >= 0 {
			return nil
		}
		err := leaseHeld(ctx, reader, namespace, name, hostname, now)
		if err == nil {
			lastOK = time.Now()
		}
		return err
	}
}

func leaseHeld(ctx context.Context, reader client.Reader, namespace, name, hostname string, now func() time.Time) error {
	l := &coordinationv1.Lease{}
	if err := reader.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, l); err != nil {
		return fmt.Errorf("the leader lease %s/%s cannot be read: %w", namespace, name, err)
	}
	holder := ""
	if l.Spec.HolderIdentity != nil {
		holder = *l.Spec.HolderIdentity
	}
	if !strings.HasPrefix(holder, hostname+"_") {
		return fmt.Errorf("this process (%s) does not hold the leader lease %s/%s (holder %q)", hostname, namespace, name, holder)
	}
	if l.Spec.RenewTime == nil || l.Spec.LeaseDurationSeconds == nil {
		return fmt.Errorf("the leader lease %s/%s has no renew time", namespace, name)
	}
	if exp := l.Spec.RenewTime.Add(time.Duration(*l.Spec.LeaseDurationSeconds) * time.Second); now().After(exp) {
		return fmt.Errorf("the leader lease %s/%s expired at %s", namespace, name, exp.UTC().Format(time.RFC3339))
	}
	return nil
}

// LeaseNamespace is the namespace controller-runtime's leader election uses when none is
// configured: the service account's namespace ("" when not running in a pod).
func LeaseNamespace() string {
	b, err := os.ReadFile("/var/run/secrets/kubernetes.io/serviceaccount/namespace")
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(b))
}

// roleWatch enqueues the groups of an availability group as soon as any member's snapshot (read by
// any pass or the background check) shows a different role or sequence number for it than the
// last one seen on that member: a FAILOVER or FORCE_FAILOVER run by hand, a late OFFLINE, a
// returned old primary. A healthy group otherwise runs only every 30 s (SC-26: two PRIMARY
// were noticed 30-60 s late). It reads only the snapshot cache (no SQL) and a failed check does
// not count as a change.
type roleWatch struct {
	cache  *SnapshotCache
	reader client.Reader
	every  time.Duration
	out    chan event.GenericEvent
	// seen: host -> availability group -> "role/sequence"
	seen map[string]map[string]string
}

// NeedLeaderElection: only the leader acts on what it enqueues.
func (w *roleWatch) NeedLeaderElection() bool { return true }

func (w *roleWatch) Start(ctx context.Context) error {
	every := w.every
	if every <= 0 {
		every = 2 * time.Second
	}
	tk := time.NewTicker(every)
	defer tk.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-tk.C:
			w.enqueue(ctx, w.changed())
		}
	}
}

// changed returns the availability groups whose role or sequence number changed on a member
// since the last call (none on the first sight of a member).
func (w *roleWatch) changed() []string {
	c := w.cache
	c.mu.Lock()
	entries := maps.Clone(c.entries)
	c.mu.Unlock()
	if w.seen == nil {
		w.seen = map[string]map[string]string{}
	}
	out := map[string]bool{}
	for host, e := range entries {
		if !e.mu.TryLock() { // a read in progress (synchronous mode): the next tick
			continue
		}
		snap := e.snap
		e.mu.Unlock()
		if snap == nil {
			continue
		}
		prev, known := w.seen[host]
		now := map[string]string{}
		for ag, gi := range snap.Groups {
			if gi == nil {
				continue
			}
			now[ag] = gi.LocalRole + "/" + gi.Sequence
			if known && prev[ag] != now[ag] {
				out[ag] = true
			}
		}
		for ag := range prev {
			if _, ok := now[ag]; !ok && known {
				out[ag] = true
			}
		}
		w.seen[host] = now
	}
	ags := make([]string, 0, len(out))
	for ag := range out {
		ags = append(ags, ag)
	}
	slices.Sort(ags)
	return ags
}

func (w *roleWatch) enqueue(ctx context.Context, ags []string) {
	if len(ags) == 0 {
		return
	}
	list := &sqlv1alpha1.SQLDatabaseGroupList{}
	if err := w.reader.List(ctx, list); err != nil {
		return
	}
	for i := range list.Items {
		g := &list.Items[i]
		if !slices.Contains(ags, AGName(g)) {
			continue
		}
		select {
		case w.out <- event.GenericEvent{Object: g}:
		default: // full: the periodic requeue covers it
		}
	}
}
