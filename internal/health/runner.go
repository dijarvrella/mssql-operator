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

package health

import (
	"context"
	"fmt"
	"maps"
	"math"
	"runtime/debug"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

const (
	// DefaultInterval is how often every member is read; windowIntervals of them are one window.
	DefaultInterval = 10 * time.Second
	windowIntervals = 6
	// maxGap: a reading is compared only with the one directly before it. Across a missed reading
	// the counters hold whatever the member did while it did not answer.
	maxGap = 15 * time.Second
	// copiesMaxAge: how long the last known copies stand in for a failed read of them.
	copiesMaxAge = 5 * time.Minute
	// statusRefresh: without a change the status is rewritten with fresh numbers this often (each
	// write wakes the set's controller).
	statusRefresh = 5 * time.Minute
	// windowsMaxAge: after an operator restart older windows are not continued.
	windowsMaxAge = 2 * time.Minute
)

// Reasons of the set's conditions, besides the verdicts and the window reasons.
const (
	reasonNotMeasured = "NotMeasured"
	// Excluded: the member is being seeded or restored onto.
	excludedSeeding = "Seeding"
	excludedCopy    = "CopyChange"
)

var log = ctrl.Log.WithName("health")

// Runner reads every member of every set with spec.slowMember.detection=Report each Interval and
// judges it once per window. It runs on the leader only, on its own timer.
type Runner struct {
	// Reader reads from the API server, Client from the cache; Client writes set status.
	Reader   client.Reader
	Client   client.Client
	Recorder events.EventRecorder
	// SQL reads a member; nil = a Pool.
	SQL       Reader
	Interval  time.Duration
	Now       func() time.Time
	Collector *Collector

	sets map[[2]string]*setState // used by Pass only, which is never run twice at once
}

type setState struct {
	members  map[string]*memberState
	tier     TierTrack
	password string
	tick     int
	dirty    bool
	written  time.Time
}

// NeedLeaderElection implements manager.LeaderElectionRunnable: one detector per cluster.
func (r *Runner) NeedLeaderElection() bool { return true }

func (r *Runner) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

// Start implements manager.Runnable.
func (r *Runner) Start(ctx context.Context) error {
	interval := r.Interval
	if interval <= 0 {
		interval = DefaultInterval
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		safely("pass", func() { r.Pass(ctx) })
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
	}
}

// Pass reads the members of every set once, sets in parallel.
func (r *Runner) Pass(ctx context.Context) {
	if r.SQL == nil {
		r.SQL = &Pool{}
	}
	if r.Collector == nil {
		r.Collector = DefaultCollector
	}
	if r.sets == nil {
		r.sets = map[[2]string]*setState{}
	}
	list := &sqlv1alpha1.SQLInstanceSetList{}
	if err := r.Client.List(ctx, list); err != nil {
		log.Info("Listing SQLInstanceSets failed", "error", err.Error())
		return
	}
	keep, hosts := map[[2]string]bool{}, map[string]bool{}
	var wg sync.WaitGroup
	for i := range list.Items {
		set := &list.Items[i]
		key := [2]string{set.Namespace, set.Name}
		if !set.DeletionTimestamp.IsZero() {
			continue
		}
		if s := set.Spec.SlowMember; s == nil || s.Detection != sqlv1alpha1.SlowMemberDetectionReport {
			if err := r.clear(ctx, set); err != nil {
				log.Info("Clearing status.memberHealth failed", "set", set.Namespace+"/"+set.Name, "error", err.Error())
			}
			continue
		}
		keep[key] = true
		for _, ms := range set.Status.Members {
			hosts[ms.PodIP] = true
		}
		st := r.sets[key]
		if st == nil {
			st = restore(set, r.now())
			r.sets[key] = st
		}
		wg.Go(func() { safely("set "+set.Namespace+"/"+set.Name, func() { r.passSet(ctx, set, st) }) })
	}
	wg.Wait()
	maps.DeleteFunc(r.sets, func(k [2]string, _ *setState) bool { return !keep[k] })
	r.Collector.keep(keep)
	if p, ok := r.SQL.(*Pool); ok {
		p.Forget(hosts)
	}
}

// clear removes what the detector wrote to a set it no longer judges.
func (r *Runner) clear(ctx context.Context, set *sqlv1alpha1.SQLInstanceSet) error {
	has := func(t string) bool { return apimeta.FindStatusCondition(set.Status.Conditions, t) != nil }
	if len(set.Status.MemberHealth) == 0 && !has(sqlv1alpha1.ConditionMemberSlow) && !has(sqlv1alpha1.ConditionCommitPathReduced) {
		return nil
	}
	set = set.DeepCopy()
	orig := set.DeepCopy()
	set.Status.MemberHealth = nil
	apimeta.RemoveStatusCondition(&set.Status.Conditions, sqlv1alpha1.ConditionMemberSlow)
	apimeta.RemoveStatusCondition(&set.Status.Conditions, sqlv1alpha1.ConditionCommitPathReduced)
	return r.Client.Status().Patch(ctx, set, client.MergeFromWithOptions(orig, client.MergeFromWithOptimisticLock{}))
}

// restore continues from the status an earlier operator process wrote: the verdicts, and the windows
// when they are recent.
func restore(set *sqlv1alpha1.SQLInstanceSet, now time.Time) *setState {
	st := &setState{members: map[string]*memberState{}}
	for _, h := range set.Status.MemberHealth {
		t := &Track{Verdict: Verdict(h.Verdict), Since: h.Since.Time, WasSlow: h.Before == string(Slow)}
		if !slices.Contains(Verdicts, t.Verdict) {
			continue
		}
		if h.WindowAt != nil && now.Sub(h.WindowAt.Time) <= windowsMaxAge {
			t.Windows = []Kind(h.Windows)
		}
		st.members[h.Name] = &memberState{track: t}
	}
	if c := apimeta.FindStatusCondition(set.Status.Conditions, sqlv1alpha1.ConditionMemberSlow); c != nil && c.Status == metav1.ConditionTrue && c.Reason == ReasonTier {
		st.tier = TierTrack{Slow: true, Since: c.LastTransitionTime.Time, lastBad: now}
	}
	return st
}

func configOf(s *sqlv1alpha1.SlowMemberSpec) Config {
	c := DefaultConfig()
	set := func(to *float64, v int32) {
		if v > 0 {
			*to = float64(v)
		}
	}
	set(&c.LogWriteFloorMs, s.LogWriteFloorMs)
	set(&c.PeerRatio, s.PeerRatio)
	set(&c.CommitWaitMs, s.CommitWaitMs)
	set(&c.BusyRatio, s.BusyRatio)
	set(&c.TierLogWriteMs, s.TierLogWriteMs)
	if s.SlowWindows > 0 {
		c.SlowWindows = int(s.SlowWindows)
	}
	if s.HealthyFor != nil {
		c.HealthyFor = s.HealthyFor.Duration
	}
	return c
}

func (r *Runner) passSet(ctx context.Context, set *sqlv1alpha1.SQLInstanceSet, st *setState) {
	key := set.Namespace + "/" + set.Name
	first := st.tick%windowIntervals == 0
	if first || st.password == "" {
		// Once a minute: a rotated password is picked up within a window.
		ref, sec := set.Spec.SAPasswordSecretRef, &corev1.Secret{}
		if err := r.Reader.Get(ctx, types.NamespacedName{Name: ref.Name, Namespace: set.Namespace}, sec); err != nil {
			log.Info("Reading the sa Secret failed", "set", key, "error", err.Error())
		} else {
			st.password = string(sec.Data[ref.Key])
		}
	}
	hosts := map[string]string{}
	for _, m := range instanceset.EffectiveMembers(set) {
		switch instanceset.PhaseOf(set, m.Name) {
		case sqlv1alpha1.MemberDraining, sqlv1alpha1.MemberDrained:
			continue // leaving: its copies are moving off
		}
		if instanceset.IsJoining(set, m.Name) {
			continue
		}
		hosts[m.Name] = ""
		for _, ms := range set.Status.Members {
			if ms.Name == m.Name {
				hosts[m.Name] = ms.PodIP
			}
		}
	}
	maps.DeleteFunc(st.members, func(m string, _ *memberState) bool { _, ok := hosts[m]; return !ok })
	for m := range hosts {
		if st.members[m] == nil {
			st.members[m] = &memberState{track: NewTrack(r.now())}
		}
	}
	r.read(ctx, set, st, hosts, first)
	st.tick++
	if st.tick%windowIntervals == 0 {
		r.closeWindow(ctx, set, st)
	}
	if st.dirty || r.now().Sub(st.written) >= statusRefresh && st.tick >= windowIntervals {
		if err := r.apply(ctx, set, st); err != nil {
			log.Info("Writing status.memberHealth failed", "set", key, "error", err.Error())
		}
	}
}

// read reads every member once, all at the same time: a member that hangs costs readCap, not a turn.
func (r *Runner) read(ctx context.Context, set *sqlv1alpha1.SQLInstanceSet, st *setState, hosts map[string]string, copies bool) {
	type result struct {
		c      *Counters
		copies []Copy
	}
	// The time the reads start: a member that hangs must not stretch the others' intervals.
	now := r.now()
	var mu sync.Mutex
	var wg sync.WaitGroup
	got := map[string]result{}
	for m, ip := range hosts {
		if ip == "" || st.password == "" {
			continue
		}
		wg.Go(func() {
			defer func() {
				if p := recover(); p != nil {
					panics.Inc()
					log.Error(nil, "Reading a member panicked", "member", m, "panic", fmt.Sprint(p), "stack", string(debug.Stack()))
				}
			}()
			t := instanceset.Target{Host: ip, Port: instanceset.SQLPort, User: "sa", Password: st.password}
			var res result
			var err error
			if res.c, err = r.SQL.Counters(ctx, t); err == nil && copies {
				res.copies, err = r.SQL.Copies(ctx, t)
			}
			if err != nil {
				readFailures.WithLabelValues(set.Namespace, set.Name, m).Inc()
				log.V(1).Info("Reading a member failed", "set", set.Namespace+"/"+set.Name, "member", m, "error", err.Error())
			}
			mu.Lock()
			got[m] = res
			mu.Unlock()
		})
	}
	wg.Wait()
	cur, late := map[string]Interval{}, map[string]Interval{}
	for m, ms := range st.members {
		res := got[m]
		if res.copies != nil {
			ms.copies, ms.copiesAt = res.copies, now
		} else if now.Sub(ms.copiesAt) > copiesMaxAge {
			// A member that cannot be read for long: its groups may have failed over elsewhere.
			// Its old copies must not count any more (asynchronous copies, synchronized standbys).
			ms.copies = nil
		}
		d, ok := ms.reading(hosts[m], res.c, now, maxGap)
		on, known := st.syncOn(set, m, now)
		iv := Interval{Valid: ok && ms.excluded == "" && known, LogWriteMs: d.secondary.ms(), LogWrites: d.secondary.Writes,
			CommitWaitMs: d.commit.ms(), CommitWaits: d.commit.N, SyncOn: on}
		cur[m] = iv
		// A wait is counted when it ends, which can be just after the interval of the slow write.
		l := iv
		l.Valid, l.LogWriteMs, l.LogWrites = iv.Valid && ms.prev.Valid, ms.prev.LogWriteMs, ms.prev.LogWrites
		late[m] = l
		ms.prev = iv
	}
	hit := map[string]bool{}
	fast := configOf(set.Spec.SlowMember).TierLogWriteMs
	for _, m := range append(stalled(cur, fast), stalled(late, fast)...) {
		hit[m] = true
	}
	for m := range hit {
		if st.members[m].stalls.Add(now) {
			log.Info("A member's log disk stalled", "set", set.Namespace+"/"+set.Name, "member", m)
		}
	}
}

// safely runs f and logs a panic instead of passing it on: the detector only reports, and a fault in
// it must not stop the operator's other controllers, which share the process.
func safely(what string, f func()) {
	defer func() {
		if p := recover(); p != nil {
			panics.Inc()
			log.Error(nil, "Slow-member detection panicked; it carries on with the next pass", "in", what,
				"panic", fmt.Sprint(p), "stack", string(debug.Stack()))
		}
	}()
	f()
}

// syncOn lists the members holding a connected synchronous copy of one of m's primaries.
func (st *setState) syncOn(set *sqlv1alpha1.SQLInstanceSet, m string, now time.Time) ([]string, bool) {
	ms := st.members[m]
	if ms.copiesAt.IsZero() || now.Sub(ms.copiesAt) > copiesMaxAge {
		return nil, false
	}
	var out []string
	for _, c := range ms.copies {
		for o := range st.members {
			if c.Server == instanceset.PodName(set, o) && c.Mode == modeSync && c.Connected == "CONNECTED" && !slices.Contains(out, o) {
				out = append(out, o)
			}
		}
	}
	return out, true
}

const (
	modeSync  = "SYNCHRONOUS_COMMIT"
	modeAsync = "ASYNCHRONOUS_COMMIT"
)

// asyncOn counts the copies in asynchronous commit by server.
func (st *setState) asyncOn() map[string]int {
	out := map[string]int{}
	for _, ms := range st.members {
		for _, c := range ms.copies {
			if c.Mode == modeAsync {
				out[c.Server]++
			}
		}
	}
	return out
}

// syncStandbys counts each group's synchronous copies that are SYNCHRONIZED.
func (st *setState) syncStandbys() map[string]int {
	out := map[string]int{}
	for _, ms := range st.members {
		for _, c := range ms.copies {
			n := out[c.Group]
			if c.Mode == modeSync && c.Connected == "CONNECTED" && c.State == "SYNCHRONIZED" && !c.Suspended {
				n++
			}
			out[c.Group] = n
		}
	}
	return out
}

// excluded returns the members that are being seeded or restored onto: the target of a copy change
// that is adding its copy, and every member with a valid seeding slot (groups and database moves both
// take one before they send data).
func (r *Runner) excluded(ctx context.Context, set *sqlv1alpha1.SQLInstanceSet) (map[string]string, error) {
	out := map[string]string{}
	leases := &coordinationv1.LeaseList{}
	if err := r.Reader.List(ctx, leases, client.InNamespace(set.Namespace), client.MatchingLabels{sqlv1alpha1.LabelSeedSlot: "true"}); err != nil {
		return nil, err
	}
	now := r.now()
	for _, l := range leases.Items {
		s := l.Spec
		if s.RenewTime == nil || s.LeaseDurationSeconds == nil || now.After(s.RenewTime.Add(time.Duration(*s.LeaseDurationSeconds)*time.Second)) {
			continue
		}
		out[l.Labels[sqlv1alpha1.LabelMember]] = excludedSeeding
	}
	groups := &sqlv1alpha1.SQLDatabaseGroupList{}
	if err := r.Client.List(ctx, groups, client.InNamespace(set.Namespace)); err != nil {
		return nil, err
	}
	for _, g := range groups.Items {
		if g.Spec.InstanceSet != set.Name || g.Status.Placement == nil || g.Status.Placement.Change == nil {
			continue
		}
		switch c := g.Status.Placement.Change; c.Step {
		case sqlv1alpha1.CopyStepAddReplica, sqlv1alpha1.CopyStepJoin, sqlv1alpha1.CopyStepSeeding, sqlv1alpha1.CopyStepSettle:
			out[c.To] = excludedCopy
		}
	}
	return out, nil
}

// closeWindow judges the window that just ended.
func (r *Runner) closeWindow(ctx context.Context, set *sqlv1alpha1.SQLInstanceSet, st *setState) {
	now, cfg := r.now(), configOf(set.Spec.SlowMember)
	excluded, err := r.excluded(ctx, set)
	if err != nil {
		// Not knowing who is being seeded is no reason to call a seeded member slow.
		log.Info("Reading the seeding slots failed; this window is not judged", "set", set.Namespace+"/"+set.Name, "error", err.Error())
	}
	in := map[string]Input{}
	for m, ms := range st.members {
		why := excluded[m]
		if err != nil {
			why = reasonNotMeasured
		}
		i := Input{Missing: ms.missing, Excluded: why, LogWriteMs: ms.open.secondary.ms(), LogWrites: ms.open.secondary.Writes,
			WorkWrites: ms.open.work.Writes, WorkBytes: ms.open.work.Bytes, CommitWaitMs: ms.open.commit.ms(), CommitWaits: ms.open.commit.N}
		if why == "" {
			i.Excluded = ms.excluded // a seed that ended within this window
		}
		ms.excluded = why
		i.SyncOn, i.SyncKnown = st.syncOn(set, m, now)
		in[m] = i
	}
	windows, tier := Judge(cfg, in)
	bad := 0
	for m, ms := range st.members {
		was := ms.track.Verdict
		ms.track.Add(cfg, windows[m].Kind, now)
		ms.window, ms.closed, ms.windowAt = windows[m], ms.open, now
		ms.open, ms.missing = sums{}, 0
		if v := ms.track.Verdict; v == Slow || v == Suspect {
			bad++
		}
		if ms.track.Verdict != was {
			st.dirty = true
			r.verdictEvent(set, m, ms)
		}
		n := ms.stalls.Count(now)
		if repeated := n >= stallRepeated; repeated != ms.stallsReported {
			ms.stallsReported, st.dirty = repeated, true
			if repeated {
				r.event(set, corev1.EventTypeWarning, "MemberStalls", fmt.Sprintf(
					"member %s: its log disk stalled for seconds %d times in the last hour while the other members' log writes stayed fast, and commits elsewhere waited. Its one-minute averages may look healthy. Nothing was changed", m, n))
			}
		}
	}
	wasTier := st.tier.Slow
	st.tier.Add(cfg, tier, bad >= 2, now)
	if st.tier.Slow != wasTier {
		st.dirty = true
		if st.tier.Slow {
			r.event(set, corev1.EventTypeWarning, "TierSlow", "log writes are slow on the whole set, or on several members at once; no single member is at fault. Nothing was changed")
		}
	}
	r.Collector.set(set.Namespace, set.Name, metricsOf(set, st))
}

func (r *Runner) verdictEvent(set *sqlv1alpha1.SQLInstanceSet, m string, ms *memberState) {
	switch ms.track.Verdict {
	case Slow:
		r.event(set, corev1.EventTypeWarning, "MemberSlow", describe(m, ms)+". Nothing was changed")
	case Suspect:
		r.event(set, corev1.EventTypeNormal, "MemberSuspect", describe(m, ms))
	case Recovering:
		r.event(set, corev1.EventTypeNormal, "MemberRecovering", "member "+m+": five windows in a row without a slow disk")
	case Healthy:
		r.event(set, corev1.EventTypeNormal, "MemberHealthy", "member "+m+": its log disk is as fast as the others'")
	}
}

func (r *Runner) event(set *sqlv1alpha1.SQLInstanceSet, kind, reason, note string) {
	log.Info(note, "set", set.Namespace+"/"+set.Name, "reason", reason)
	if r.Recorder != nil {
		r.Recorder.Eventf(set, nil, kind, reason, "SlowMemberDetection", "%s", note)
	}
}

// describe says what the member's last window showed.
func describe(m string, ms *memberState) string {
	w := ms.window
	s := fmt.Sprintf("member %s: %s ms per log write, the others %s ms (%sx), %d of the last %d windows slow",
		m, dec(w.LogWriteMs), dec(w.PeerMedianMs), dec(w.Ratio), ms.track.SlowWindows(), len(ms.track.last()))
	if len(w.ImplicatedBy) > 0 {
		hosts := make([]string, 0, len(w.ImplicatedBy))
		for _, h := range slices.Sorted(maps.Keys(w.ImplicatedBy)) {
			hosts = append(hosts, fmt.Sprintf("%s %.0f ms", h, w.ImplicatedBy[h]))
		}
		s += "; commits that wait for it: " + strings.Join(hosts, ", ")
	}
	return s
}

// dec is a number for status: one decimal.
func dec(v float64) string { return strconv.FormatFloat(v, 'f', 1, 64) }

func healthStatus(set *sqlv1alpha1.SQLInstanceSet, st *setState) []sqlv1alpha1.MemberHealthStatus {
	async := st.asyncOn()
	out := make([]sqlv1alpha1.MemberHealthStatus, 0, len(st.members))
	for _, m := range slices.Sorted(maps.Keys(st.members)) {
		ms := st.members[m]
		w := ms.window
		h := sqlv1alpha1.MemberHealthStatus{Name: m, Verdict: string(ms.track.Verdict), Since: metav1.NewTime(ms.track.Since).Rfc3339Copy(),
			Windows: ms.track.String(), Reason: w.Reason,
			Stalls: count32(len(ms.stalls.starts)), AsyncCopies: count32(async[instanceset.PodName(set, m)])}
		if ms.track.Verdict == Unknown && ms.track.WasSlow {
			h.Before = string(Slow)
		}
		if !ms.windowAt.IsZero() {
			at := metav1.NewTime(ms.windowAt).Rfc3339Copy()
			h.WindowAt = &at
		}
		if ms.closed.secondary.Writes > 0 {
			h.LogWriteMs = dec(w.LogWriteMs)
		}
		if w.Ratio > 0 {
			h.PeerMedianMs, h.Ratio = dec(w.PeerMedianMs), dec(w.Ratio)
		}
		if ms.closed.logWait.N > 0 {
			h.WriteLogMs = dec(ms.closed.logWait.ms())
		}
		for host, wait := range w.ImplicatedBy {
			if h.CommitWaitMs == nil {
				h.CommitWaitMs = map[string]int64{}
			}
			h.CommitWaitMs[host] = int64(math.Round(wait))
		}
		out = append(out, h)
	}
	return out
}

func count32(n int) int32 { return int32(min(n, math.MaxInt32)) } //nolint:gosec // bounded above, never negative

func slowCondition(st *setState) metav1.Condition {
	c := metav1.Condition{Type: sqlv1alpha1.ConditionMemberSlow, Status: metav1.ConditionFalse, Reason: string(Healthy),
		Message: "no member's log disk is slow against the others"}
	by := map[Verdict][]string{}
	for _, m := range slices.Sorted(maps.Keys(st.members)) {
		v := st.members[m].track.Verdict
		by[v] = append(by[v], describe(m, st.members[m]))
	}
	switch {
	case st.tier.Slow:
		c.Status, c.Reason = metav1.ConditionTrue, ReasonTier
		c.Message = "log writes are slow on the whole set, or on several members at once; no single member is at fault. " +
			strings.Join(slices.Concat(by[Slow], by[Suspect], by[Recovering], by[Healthy]), ". ")
	case len(by[Slow]) > 0:
		c.Status, c.Reason = metav1.ConditionTrue, string(Slow)
		c.Message = strings.Join(by[Slow], ". ") + ". Reported only: the operator does not act on it"
	case len(by[Suspect]) > 0:
		c.Reason, c.Message = string(Suspect), strings.Join(by[Suspect], ". ")
	case len(by[Recovering]) > 0:
		c.Reason, c.Message = string(Recovering), strings.Join(by[Recovering], ". ")
	case len(by[Healthy]) == 0:
		c.Reason, c.Message = reasonNotMeasured, "no member could be judged"
	}
	return c
}

func commitPathCondition(set *sqlv1alpha1.SQLInstanceSet, st *setState) (metav1.Condition, bool) {
	c := metav1.Condition{Type: sqlv1alpha1.ConditionCommitPathReduced}
	for _, ms := range st.members {
		if ms.copiesAt.IsZero() {
			return c, false // not every member's primaries are known yet
		}
	}
	async := st.asyncOn()
	if len(async) == 0 {
		c.Status, c.Reason, c.Message = metav1.ConditionFalse, "AllSynchronous", "every copy is in synchronous commit"
		return c, true
	}
	var on []string
	for _, m := range slices.Sorted(maps.Keys(st.members)) {
		if n := async[instanceset.PodName(set, m)]; n > 0 {
			on = append(on, fmt.Sprintf("%d on %s", n, m))
		}
	}
	c.Status, c.Reason = metav1.ConditionTrue, "AsynchronousCopies"
	c.Message = "copies in asynchronous commit: " + strings.Join(on, ", ") + ". The operator did not switch them and does not switch them back"
	return c, true
}

// apply writes the set's status. It reads the set again first: the cached copy may be stale.
func (r *Runner) apply(ctx context.Context, listed *sqlv1alpha1.SQLInstanceSet, st *setState) error {
	set := &sqlv1alpha1.SQLInstanceSet{}
	if err := r.Reader.Get(ctx, client.ObjectKeyFromObject(listed), set); err != nil {
		return err
	}
	orig := set.DeepCopy()
	set.Status.MemberHealth = healthStatus(set, st)
	conds := []metav1.Condition{slowCondition(st)}
	if c, ok := commitPathCondition(set, st); ok {
		conds = append(conds, c)
	}
	for _, c := range conds {
		c.ObservedGeneration = set.Generation
		apimeta.SetStatusCondition(&set.Status.Conditions, c)
	}
	if !equality.Semantic.DeepEqual(orig.Status, set.Status) {
		if err := r.Client.Status().Patch(ctx, set, client.MergeFromWithOptions(orig, client.MergeFromWithOptimisticLock{})); err != nil {
			return err
		}
	}
	st.dirty, st.written = false, r.now()
	return nil
}
