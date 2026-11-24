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

package capacity

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	corev1 "k8s.io/api/core/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

// DefaultInterval is how often every member is sampled.
const DefaultInterval = time.Minute

// sampleParallel bounds the members of a set sampled at once: a member that accepted the
// connection and hangs costs at most readCap, so 16 members with some hung still finish a pass in
// about a minute (4 rounds of 15 s), well inside the 3 min MaxGap.
const sampleParallel = 4

// maxEventNote keeps an event's note under the 1 KB events.k8s.io accepts.
const maxEventNote = 900

// messageRefresh: a condition whose status and reason did not change is rewritten with fresh
// numbers at most this often (each status write of the set wakes its controller).
const messageRefresh = 10 * time.Minute

var log = ctrl.Log.WithName("capacity")

// Runner samples every member of every SQLInstanceSet each Interval, keeps the window in memory
// and writes the set's condition ScaleOutRecommended. It runs on the leader only and takes no
// action unless AllowAutomaticScaleOut is set.
type Runner struct {
	// Reader reads the sets and the sa Secrets from the API server; Client writes set status and
	// (when AllowAutomaticScaleOut is set) appends a member to spec.members.
	Reader   client.Reader
	Client   client.Client
	Recorder events.EventRecorder
	// SQL samples a member; nil = a Pool (one kept connection per member).
	SQL                    Sampler
	Interval               time.Duration
	Now                    func() time.Time
	Collector              *Collector
	AllowAutomaticScaleOut bool

	mu      sync.Mutex
	windows map[string]*Window
	written map[string]time.Time
}

// NeedLeaderElection implements manager.LeaderElectionRunnable: one sampler per cluster.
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
		r.Pass(ctx)
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
	}
}

// Pass samples every set once.
func (r *Runner) Pass(ctx context.Context) {
	if r.SQL == nil {
		r.SQL = &Pool{}
	}
	if r.Collector == nil {
		r.Collector = DefaultCollector
	}
	list := &sqlv1alpha1.SQLInstanceSetList{}
	if err := r.Reader.List(ctx, list); err != nil {
		log.Info("Listing SQLInstanceSets failed", "error", err.Error())
		return
	}
	keep := map[[2]string]bool{}
	hosts := map[string]bool{}
	for i := range list.Items {
		set := &list.Items[i]
		if !set.DeletionTimestamp.IsZero() {
			continue
		}
		keep[[2]string{set.Namespace, set.Name}] = true
		for _, ms := range set.Status.Members {
			hosts[ms.PodIP] = true
		}
		r.passSet(ctx, set)
	}
	r.Collector.Keep(keep)
	r.mu.Lock()
	for k := range r.windows {
		ns, name, _ := strings.Cut(k, "/")
		if !keep[[2]string{ns, name}] {
			delete(r.windows, k)
			delete(r.written, k)
		}
	}
	r.mu.Unlock()
	if p, ok := r.SQL.(*Pool); ok {
		p.Forget(hosts)
	}
}

func (r *Runner) window(key string) *Window {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.windows == nil {
		r.windows = map[string]*Window{}
	}
	if r.written == nil {
		r.written = map[string]time.Time{}
	}
	w, ok := r.windows[key]
	if !ok {
		w = &Window{}
		r.windows[key] = w
	}
	return w
}

// sampled reports whether a member is sampled: it has a pod IP and is neither Joining
// (instanceset.IsJoining: a member without status counts as Joining) nor leaving (Draining,
// Drained). Those are a scale event, not capacity.
func sampled(set *sqlv1alpha1.SQLInstanceSet, ms sqlv1alpha1.MemberStatus) bool {
	if instanceset.IsJoining(set, ms.Name) {
		return false
	}
	switch ms.Phase {
	case sqlv1alpha1.MemberDraining, sqlv1alpha1.MemberDrained:
		return false
	}
	return ms.PodIP != ""
}

func (r *Runner) passSet(ctx context.Context, set *sqlv1alpha1.SQLInstanceSet) {
	key := set.Namespace + "/" + set.Name
	ref := set.Spec.SAPasswordSecretRef
	sec := &corev1.Secret{}
	if err := r.Reader.Get(ctx, types.NamespacedName{Name: ref.Name, Namespace: set.Namespace}, sec); err != nil {
		log.Info("Reading the sa Secret failed; the set is not sampled", "set", key, "error", err.Error())
		// Say so on the set: a True condition left as it was would claim a measurement that stopped.
		res := Result{Reason: ReasonNotMeasured, Message: "the members are not sampled: reading the sa Secret " + ref.Name + " failed"}
		applied, applyErr := r.apply(ctx, set, key, res)
		if applyErr != nil {
			log.Info("Writing condition ScaleOutRecommended failed", "set", key, "error", applyErr.Error())
		}
		r.Collector.Set(set.Namespace, set.Name, Tick{}, applied)
		return
	}
	pw := string(sec.Data[ref.Key])
	w := r.window(key)
	status := map[string]sqlv1alpha1.MemberStatus{}
	for _, ms := range set.Status.Members {
		status[ms.Name] = ms
	}
	tick := Tick{At: r.now(), Members: map[string]Measure{}}
	// The set's members as the instance-set controller serves them (#52): an invalid or not yet
	// accepted spec keeps the last valid list.
	type job struct {
		m     sqlv1alpha1.InstanceSetMember
		ip    string
		raw   *Raw
		err   error
		limit float64
	}
	var jobs []*job
	effective := map[string]bool{}
	for _, m := range instanceset.EffectiveMembers(set) {
		effective[m.Name] = true
		ms, ok := status[m.Name]
		if !ok || !sampled(set, ms) {
			continue
		}
		tick.Expected = append(tick.Expected, m.Name)
		j := &job{m: m, ip: ms.PodIP}
		if q, ok := instanceset.EffectiveResources(set, m).Limits[corev1.ResourceCPU]; ok {
			j.limit = float64(q.MilliValue()) / 1000
		}
		jobs = append(jobs, j)
	}
	// Sample in parallel (a few at a time), measure in order: Window is not safe for concurrent use.
	sem := make(chan struct{}, sampleParallel)
	var wg sync.WaitGroup
	for _, j := range jobs {
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer func() { <-sem; wg.Done() }()
			j.raw, j.err = r.SQL.Sample(ctx, instanceset.Target{Host: j.ip, Port: instanceset.SQLPort, User: "sa", Password: pw})
		}()
	}
	wg.Wait()
	for _, j := range jobs {
		if j.err != nil {
			sampleFailures.WithLabelValues(set.Namespace, set.Name, j.m.Name).Inc()
			log.Info("Capacity sample failed", "set", key, "member", j.m.Name, "error", j.err.Error())
			continue
		}
		tick.Members[j.m.Name] = w.Measure(j.m.Name, j.ip, *j.raw, j.limit)
	}
	w.Prune(effective)
	w.Add(tick)
	groups := &sqlv1alpha1.SQLDatabaseGroupList{}
	if err := r.Reader.List(ctx, groups, client.InNamespace(set.Namespace)); err != nil {
		log.Info("Listing SQLDatabaseGroups failed; the layout is judged from the condition only", "set", key, "error", err.Error())
		groups = nil
	}
	res := Decide(InputsFor(set, groups, w.Ticks, r.now()))
	applied, err := r.apply(ctx, set, key, res)
	if err != nil {
		log.Info("Writing condition ScaleOutRecommended failed", "set", key, "error", err.Error())
	}
	r.Collector.Set(set.Namespace, set.Name, tick, applied)
}

// InputsFor builds the decision's inputs from a set, its groups and its window.
func InputsFor(set *sqlv1alpha1.SQLInstanceSet, groups *sqlv1alpha1.SQLDatabaseGroupList, ticks []Tick, now time.Time) Inputs {
	effective := instanceset.EffectiveMembers(set)
	in := Inputs{Now: now, Ticks: ticks, RecordedCopies: recordedCopies(set, groups)}
	for _, m := range effective {
		// A Drained member is on its way out of spec.members and does not count against maxMembers.
		if instanceset.PhaseOf(set, m.Name) != sqlv1alpha1.MemberDrained {
			in.Members++
		}
	}
	if s := set.Spec.ScaleOut; s != nil {
		in.MaxMembers = s.MaxMembers
	}
	if rb := set.Spec.Rebalance; rb != nil {
		in.MaxCopiesPerMember, in.MaxDataVolumePercent = rb.MaxCopiesPerMember, rb.MaxDataVolumePercent
		in.PlannerCanAct = rb.Enabled
	}
	if c := apimeta.FindStatusCondition(set.Status.Conditions, sqlv1alpha1.ConditionRebalanceOff); c != nil && c.Status == metav1.ConditionTrue {
		in.PlannerCanAct = false
	}
	if c := apimeta.FindStatusCondition(set.Status.Conditions, sqlv1alpha1.ConditionLayoutUneven); c != nil && c.Status == metav1.ConditionTrue {
		in.LayoutUneven = true
	}
	inStatus := map[string]bool{}
	for _, ms := range set.Status.Members {
		inStatus[ms.Name] = true
		if ms.ActiveSince != nil && ms.ActiveSince.After(in.LastScaleEvent) {
			in.LastScaleEvent = ms.ActiveSince.Time
		}
		switch ms.Phase {
		case sqlv1alpha1.MemberJoining, sqlv1alpha1.MemberDraining:
			in.ScaleInProgress = "member " + ms.Name + " is " + string(ms.Phase)
		}
	}
	for _, rm := range set.Status.RemovedMembers {
		if rm.RemovedAt.After(in.LastScaleEvent) {
			in.LastScaleEvent = rm.RemovedAt.Time
		}
	}
	for _, m := range effective {
		if !inStatus[m.Name] && in.ScaleInProgress == "" {
			in.ScaleInProgress = "member " + m.Name + " is in spec.members but has no status yet"
		}
	}
	return in
}

// recordedCopies counts, per serving member of the set (#52 ServingMembers: not Joining) that is
// not leaving (Draining, Drained: their copies are moving off), the copies the set's groups have
// recorded in status.placement (#55). nil when no group of the set
// has a recorded placement (the layout is then judged from the condition LayoutUneven only).
func recordedCopies(set *sqlv1alpha1.SQLInstanceSet, groups *sqlv1alpha1.SQLDatabaseGroupList) map[string]int {
	if groups == nil {
		return nil
	}
	serving := instanceset.ServingMembers(set)
	out := map[string]int{}
	for _, m := range serving {
		switch instanceset.PhaseOf(set, m) {
		case sqlv1alpha1.MemberDraining, sqlv1alpha1.MemberDrained:
			continue
		}
		out[m] = 0
	}
	recorded := false
	for _, g := range groups.Items {
		if g.Spec.InstanceSet != set.Name || g.Status.Placement == nil || len(g.Status.Placement.Members) == 0 {
			continue
		}
		recorded = true
		for _, m := range g.Status.Placement.Members {
			if _, ok := out[m]; ok {
				out[m]++
			}
		}
	}
	if !recorded {
		return nil
	}
	return out
}

// apply writes the condition when its status or reason changed, or its numbers are older than
// messageRefresh, emits a Warning event when it turns True, and appends a member when
// AllowAutomaticScaleOut is set. It reads the set again first: the pass sampled for up to a
// minute, and the copy listed at its start may be stale. Returns the effective result (keeping
// True/Reason when KeepPrevious preserves an existing recommendation).
func (r *Runner) apply(ctx context.Context, listed *sqlv1alpha1.SQLInstanceSet, key string, res Result) (Result, error) {
	status := metav1.ConditionFalse
	if res.Recommended {
		status = metav1.ConditionTrue
	}
	set := &sqlv1alpha1.SQLInstanceSet{}
	if err := r.Reader.Get(ctx, client.ObjectKeyFromObject(listed), set); err != nil {
		return res, err
	}
	prev := apimeta.FindStatusCondition(set.Status.Conditions, sqlv1alpha1.ConditionScaleOutRecommended)
	effective := res
	if res.KeepPrevious && prev != nil && prev.Status == metav1.ConditionTrue {
		// Too short a window to judge or no answer: keep True and the rule reason so no second
		// Warning event fires when the rule holds again, while still keeping the gauge at 1 and
		// refreshing stale numbers or noting that sampling paused after messageRefresh.
		status = metav1.ConditionTrue
		effective = Result{
			Recommended:  true,
			Reason:       prev.Reason,
			Message:      keptTrueMessage(prev.Message, res.Message),
			KeepPrevious: true,
		}
	}
	changed := prev == nil || prev.Status != status || prev.Reason != effective.Reason
	// Read before SetStatusCondition: prev points into the slice it updates in place.
	wasTrue := prev != nil && prev.Status == metav1.ConditionTrue
	r.mu.Lock()
	if r.written == nil {
		r.written = map[string]time.Time{}
	}
	last := r.written[key]
	r.mu.Unlock()
	if !changed && (prev.Message == effective.Message || r.now().Sub(last) < messageRefresh) {
		r.scaleOut(ctx, set, key, effective, false)
		return effective, nil
	}
	orig := set.DeepCopy()
	apimeta.SetStatusCondition(&set.Status.Conditions, metav1.Condition{Type: sqlv1alpha1.ConditionScaleOutRecommended, Status: status,
		Reason: effective.Reason, Message: effective.Message, ObservedGeneration: set.Generation})
	if err := r.Client.Status().Patch(ctx, set, client.MergeFromWithOptions(orig, client.MergeFromWithOptimisticLock{})); err != nil {
		return effective, err
	}
	r.mu.Lock()
	r.written[key] = r.now()
	r.mu.Unlock()
	if effective.Recommended && !wasTrue {
		log.Info("Scale-out recommended", "set", key, "rule", effective.Reason)
		if r.Recorder != nil {
			r.Recorder.Eventf(set, nil, corev1.EventTypeWarning, sqlv1alpha1.ConditionScaleOutRecommended, "Capacity", "%s", eventNote(effective))
		}
	}
	r.scaleOut(ctx, set, key, effective, effective.Recommended && !wasTrue)
	return effective, nil
}

const keptNowSeparator = " Now: "

// keptTrueMessage keeps the original rule summary of a preserved True condition while replacing
// the trailing headroom text with either the current sample numbers or a clear notice that no
// recent sample arrived.
func keptTrueMessage(prevMsg, resMsg string) string {
	prefix := trimKeptSuffix(prevMsg)
	if measured, nowPart, ok := strings.Cut(resMsg, keptNowSeparator); ok {
		return prefix + " (" + measured + ")" + keptNowSeparator + nowPart
	}
	return prefix + " (no recent sample of the members; previous recommendation kept until measured again.)"
}

func trimKeptSuffix(s string) string {
	cut := len(s)
	for _, sep := range []string{" (measured for ", " (no recent sample of the members", keptNowSeparator} {
		if idx := strings.Index(s, sep); idx >= 0 && idx < cut {
			cut = idx
		}
	}
	return strings.TrimSpace(s[:cut])
}

func (r *Runner) scaleOut(ctx context.Context, set *sqlv1alpha1.SQLInstanceSet, key string, res Result, onTransition bool) {
	if !r.AllowAutomaticScaleOut || !res.Recommended || res.KeepPrevious || !set.DeletionTimestamp.IsZero() {
		return
	}
	if set.Spec.Placement == nil {
		log.Info("Automatic scale-out skipped: set has no spec.placement", "set", key, "rule", res.Reason)
		if onTransition && r.Recorder != nil {
			r.Recorder.Eventf(set, nil, corev1.EventTypeNormal, "ScaleOutSkipped", "Capacity",
				"automatic scale-out skipped: spec.placement is unset (pinned members need a nodeSelector)")
		}
		return
	}
	valid := apimeta.FindStatusCondition(set.Status.Conditions, instanceset.CondValid)
	if valid == nil || valid.Status != metav1.ConditionTrue || valid.ObservedGeneration != set.Generation {
		log.Info("Automatic scale-out waiting: set spec generation is not Valid yet", "set", key, "generation", set.Generation)
		return
	}
	if set.Status.Rollout != nil {
		log.Info("Automatic scale-out waiting: rollout in progress", "set", key, "member", set.Status.Rollout.Member)
		return
	}
	if why := scaleBlockedOnSet(set, r.now()); why != "" {
		log.Info("Automatic scale-out skipped on fresh read", "set", key, "reason", why)
		return
	}
	name, ok := nextMemberName(set)
	if !ok {
		log.Info("Automatic scale-out skipped: no unused member name available", "set", key)
		return
	}
	orig := set.DeepCopy()
	set.Spec.Members = append(set.Spec.Members, sqlv1alpha1.InstanceSetMember{Name: name})
	if err := r.Client.Patch(ctx, set, client.MergeFromWithOptions(orig, client.MergeFromWithOptimisticLock{})); err != nil {
		log.Info("Automatic scale-out patch failed", "set", key, "member", name, "error", err.Error())
		return
	}
	maxM := min(int(instanceset.MaxMembersOf(set)), instanceset.MaxMembers)
	log.Info("Automatic scale-out appended member", "set", key, "member", name, "rule", res.Reason,
		"members", len(set.Spec.Members), "maxMembers", maxM)
	if r.Recorder != nil {
		r.Recorder.Eventf(set, nil, corev1.EventTypeNormal, "ScaleOutTriggered", "Capacity",
			"%s held; appended member %s to spec.members (%d -> %d, maxMembers %d)",
			res.Reason, name, len(orig.Spec.Members), len(set.Spec.Members), maxM)
	}
}

func scaleBlockedOnSet(set *sqlv1alpha1.SQLInstanceSet, now time.Time) string {
	inStatus := map[string]bool{}
	var lastScale time.Time
	nonDrained := 0
	for _, ms := range set.Status.Members {
		inStatus[ms.Name] = true
		if ms.ActiveSince != nil && ms.ActiveSince.After(lastScale) {
			lastScale = ms.ActiveSince.Time
		}
		if ms.Phase == sqlv1alpha1.MemberJoining || ms.Phase == sqlv1alpha1.MemberDraining {
			return "scale in progress"
		}
	}
	for _, rm := range set.Status.RemovedMembers {
		if rm.RemovedAt.After(lastScale) {
			lastScale = rm.RemovedAt.Time
		}
	}
	for _, m := range set.Spec.Members {
		if !inStatus[m.Name] {
			return "member without status"
		}
		if instanceset.PhaseOf(set, m.Name) != sqlv1alpha1.MemberDrained {
			nonDrained++
		}
	}
	if !lastScale.IsZero() && now.Before(lastScale.Add(CoolDown)) {
		return "cool-down"
	}
	maxM := min(int(instanceset.MaxMembersOf(set)), instanceset.MaxMembers)
	if nonDrained >= maxM || len(set.Spec.Members) >= maxM {
		return "at maxMembers"
	}
	return ""
}

// nextMemberName returns the next unused permanent member name after the last member (d after c),
// never reusing a name from spec.members or status.removedMembers.
func nextMemberName(set *sqlv1alpha1.SQLInstanceSet) (string, bool) {
	used := map[string]bool{}
	for _, m := range set.Spec.Members {
		used[m.Name] = true
	}
	for _, rm := range set.Status.RemovedMembers {
		used[rm.Name] = true
	}
	if n := len(set.Spec.Members); n > 0 {
		last := set.Spec.Members[n-1].Name
		if len(last) == 1 && last[0] >= 'a' && last[0] <= 'z' {
			for ch := last[0] + 1; ch <= 'z'; ch++ {
				cand := string(ch)
				if !used[cand] {
					return cand, true
				}
			}
		}
	}
	for ch := byte('a'); ch <= 'z'; ch++ {
		cand := string(ch)
		if !used[cand] {
			return cand, true
		}
	}
	for i := 1; i <= 99; i++ {
		cand := fmt.Sprintf("m%d", i)
		if !used[cand] {
			return cand, true
		}
	}
	return "", false
}

// eventNote is the rule and its short reason, cut to maxEventNote bytes: the full numbers are on
// the condition.
func eventNote(res Result) string {
	note := res.Reason
	if res.Finding != nil {
		note = describe(res.Finding)
	}
	note += "; scale-out recommended, see condition ScaleOutRecommended"
	if len(note) <= maxEventNote {
		return note
	}
	cut := maxEventNote - len("...")
	for cut > 0 && !utf8.RuneStart(note[cut]) {
		cut--
	}
	return note[:cut] + "..."
}
