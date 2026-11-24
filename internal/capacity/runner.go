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
	"github.com/dijarvrella/mssql-operator/internal/placement"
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
// action on the recommendation.
type Runner struct {
	// Reader reads the sets and the sa Secrets from the API server; Client writes set status.
	Reader   client.Reader
	Client   client.Client
	Recorder events.EventRecorder
	// SQL samples a member; nil = a Pool (one kept connection per member).
	SQL       Sampler
	Interval  time.Duration
	Now       func() time.Time
	Collector *Collector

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
		if err := r.apply(ctx, set, key, res); err != nil {
			log.Info("Writing condition ScaleOutRecommended failed", "set", key, "error", err.Error())
		}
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
	r.Collector.Set(set.Namespace, set.Name, tick, res)
	if err := r.apply(ctx, set, key, res); err != nil {
		log.Info("Writing condition ScaleOutRecommended failed", "set", key, "error", err.Error())
	}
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
		// The planner writes the gate that holds it as LayoutUneven's reason (a member not Active
		// and healthy, a rollout, a database move): held, it cannot act, so the layout does not hold
		// a capacity rule back (re-review of #54).
		if placement.Holds(c.Reason) {
			in.PlannerCanAct = false
		}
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
// messageRefresh, and emits a Warning event when it turns True. It reads the set again first: the
// pass sampled for up to a minute, and the copy listed at its start may be stale.
func (r *Runner) apply(ctx context.Context, listed *sqlv1alpha1.SQLInstanceSet, key string, res Result) error {
	status := metav1.ConditionFalse
	if res.Recommended {
		status = metav1.ConditionTrue
	}
	set := &sqlv1alpha1.SQLInstanceSet{}
	if err := r.Reader.Get(ctx, client.ObjectKeyFromObject(listed), set); err != nil {
		return err
	}
	prev := apimeta.FindStatusCondition(set.Status.Conditions, sqlv1alpha1.ConditionScaleOutRecommended)
	if res.KeepPrevious && prev != nil && prev.Status == metav1.ConditionTrue {
		// Too short a window to judge: keep the recommendation rather than flip it to False and
		// send its event again once the window is long enough.
		return nil
	}
	changed := prev == nil || prev.Status != status || prev.Reason != res.Reason
	// Read before SetStatusCondition: prev points into the slice it updates in place.
	wasTrue := prev != nil && prev.Status == metav1.ConditionTrue
	r.mu.Lock()
	if r.written == nil {
		r.written = map[string]time.Time{}
	}
	last := r.written[key]
	r.mu.Unlock()
	if !changed && (prev.Message == res.Message || r.now().Sub(last) < messageRefresh) {
		return nil
	}
	orig := set.DeepCopy()
	apimeta.SetStatusCondition(&set.Status.Conditions, metav1.Condition{Type: sqlv1alpha1.ConditionScaleOutRecommended, Status: status,
		Reason: res.Reason, Message: res.Message, ObservedGeneration: set.Generation})
	if err := r.Client.Status().Patch(ctx, set, client.MergeFromWithOptions(orig, client.MergeFromWithOptimisticLock{})); err != nil {
		return err
	}
	r.mu.Lock()
	r.written[key] = r.now()
	r.mu.Unlock()
	if res.Recommended && !wasTrue {
		log.Info("Scale-out recommended", "set", key, "rule", res.Reason)
		if r.Recorder != nil {
			r.Recorder.Eventf(set, nil, corev1.EventTypeWarning, sqlv1alpha1.ConditionScaleOutRecommended, "Capacity", "%s", eventNote(res))
		}
	}
	return nil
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
