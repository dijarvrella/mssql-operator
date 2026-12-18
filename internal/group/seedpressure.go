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
	"strings"
	"sync"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

// Seeding back-pressure on the target of a copy change (SQLOP-24, #63; design 18, 5.3a).
//
// Dev 2026-11-25: the 5th copy move onto a new member d (10.6 GB) saturated d's data disk; d stopped
// answering the member check and every group with a synchronous copy on d stalled its commits for
// 46-71 s (a secondary hardens the log before the primary's commit returns). The 10 min "target
// unhealthy" rule was far too slow for that. Now, while a copy change is at Join or Seeding, the
// target T is watched, every pass, with reads bounded by seedReadBound each:
//
//   - commit signals, read on T itself: T's member check fails, or the average log write on T over
//     the last seedPressureSample is above seedLogWriteMs (SeedPressureSQL, deltas of
//     sys.dm_io_virtual_file_stats over log files: what a group with a synchronous copy on T waits
//     for at commit). For seedCommitAbort: the way back; a check that fails for seedTargetSilent
//     too;
//   - load signals: T's check answers in more than seedCheckSlow, T's average I/O is above
//     seedIOMs, or the average HADR_SYNC_COMMIT wait is above seedCommitWaitMs on a member that is
//     the primary of a group with a replica on T (CommitWaitSQL). That wait is the member's total
//     over all its primaries, so it cannot be attributed to T alone (a slow secondary elsewhere
//     shows the same): a load signal, for seedPressureAbort, and a way back caused by it alone is
//     recorded with SeedCommitWaitAbortPrefix and is not counted against T;
//   - any pressure "pauses" T: the condition says so and no other seed starts onto it (seedGate,
//     seedingSlot). SQL Server cannot pause an automatic seed, only cancel it: the way back sends
//     REMOVE REPLICA ON T on the primary. A pass is not held for such a T (Reconcile), so the way
//     back does not wait for the member-check grace;
//   - a way back for pressure measured on T (SeedPressureAbortPrefix) is counted against T in its
//     seed-pressure Lease (SeedPressureLeaseName). The planner keeps every group off T for 6 h
//     after one, and for good after the second: LayoutUneven names T until a person sizes its
//     volume and deletes the Lease (design 18, 5.3a);
//   - one seed onto a target at a time: a copy change does not send ADD REPLICA while another seed
//     onto T is open (another group's change at AddReplica, Join or Seeding, or another group's
//     valid seeding slot on it), nor within seedCooldown of the last seed onto it ending (kept in
//     this process). Its JOIN then takes T's seeding slot only when no other group holds one
//     (seedingSlot), which closes the race of two changes passing the gate at once.
const (
	seedPressureSample = 10 * time.Second
	seedCommitAbort    = 30 * time.Second
	seedPressureAbort  = 90 * time.Second
	seedTargetSilent   = 30 * time.Second
	seedCooldown       = 5 * time.Minute
	seedCheckSlow      = 5 * time.Second
	seedLogWriteMs     = 200
	seedCommitWaitMs   = 200
	seedIOMs           = 1000
	seedMinIOs         = 20
	seedMinWaits       = 5
	// seedReadBound bounds each pressure read: a hung member must not slow the pass (Pool.Query's
	// own bound is 30 s).
	seedReadBound = 3 * time.Second
	// seedSampleStale: a previous sample older than this is not compared (one interval over hours
	// would average a long quiet time with the last seconds).
	seedSampleStale = 3 * seedPressureSample
	// seedPressureFresh: a pressure reading older than this does not keep other seeds off.
	seedPressureFresh = 2 * time.Minute
)

// Prefixes of a way back taken for seeding back-pressure (status.placement.lastAbort.reason):
// measured on the target (counted against it), or only the unattributed commit waits (not counted).
const (
	SeedPressureAbortPrefix   = "seeding back-pressure: "
	SeedCommitWaitAbortPrefix = "seeding stopped for commit waits: "
)

// Seed-pressure record of a member: a Lease per set member (no holder; only its annotations are
// used) that counts the ways back taken for pressure measured on it. Read by the planner; a person
// deletes it to reset (design 18, 5.3a).
const (
	LabelSeedPressure                = sqlv1alpha1.KeyPrefix + "seed-pressure"
	AnnotationSeedPressureAborts     = sqlv1alpha1.KeyPrefix + "seed-pressure-aborts"
	AnnotationSeedPressureLast       = sqlv1alpha1.KeyPrefix + "seed-pressure-last"
	AnnotationSeedPressureLastChange = sqlv1alpha1.KeyPrefix + "seed-pressure-last-change"
	AnnotationSeedPressureLastReason = sqlv1alpha1.KeyPrefix + "seed-pressure-last-reason"
	seedPressureReasonMax            = 512
)

// SeedPressureLeaseName is the seed-pressure record of member of set.
func SeedPressureLeaseName(set, member string) string {
	return "sqlop-seedpressure-" + set + "-" + member
}

// SeedPressureSQL reads, on a member, the cumulative I/O of all its database files: log write
// stall (ms) and log writes, and all reads and writes' stall (ms) and count. Deltas between two
// reads give the average latencies of the interval.
const SeedPressureSQL = `SET NOCOUNT ON; SET DEADLOCK_PRIORITY LOW; SET LOCK_TIMEOUT 2000;
SELECT CAST(ISNULL(SUM(CASE WHEN mf.type = 1 THEN f.io_stall_write_ms ELSE 0 END), 0) AS bigint),
       CAST(ISNULL(SUM(CASE WHEN mf.type = 1 THEN f.num_of_writes ELSE 0 END), 0) AS bigint),
       CAST(ISNULL(SUM(f.io_stall_read_ms + f.io_stall_write_ms), 0) AS bigint),
       CAST(ISNULL(SUM(f.num_of_reads + f.num_of_writes), 0) AS bigint)
FROM sys.dm_io_virtual_file_stats(NULL, NULL) f
JOIN sys.master_files mf ON mf.database_id = f.database_id AND mf.file_id = f.file_id;`

// CommitWaitSQL reads, on a member, the cumulative HADR_SYNC_COMMIT wait (ms) and waits: the time
// commits of its primary replicas waited for their synchronous secondaries.
const CommitWaitSQL = `SET NOCOUNT ON; SET DEADLOCK_PRIORITY LOW; SET LOCK_TIMEOUT 2000;
SELECT CAST(ISNULL(SUM(wait_time_ms), 0) AS bigint), CAST(ISNULL(SUM(waiting_tasks_count), 0) AS bigint)
FROM sys.dm_os_wait_stats WHERE wait_type = N'HADR_SYNC_COMMIT';`

// BoundedQuerier is a Querier whose calls can be bounded tighter than its default.
type BoundedQuerier interface {
	QueryWithin(ctx context.Context, t instanceset.Target, bound time.Duration, batch string, args ...any) ([][]string, error)
}

// queryWithin runs a read bounded by bound (also on its per-read cap when the Querier supports it).
func (r *Reconciler) queryWithin(ctx context.Context, t instanceset.Target, bound time.Duration, batch string) ([][]string, error) {
	if bq, ok := r.Query.(BoundedQuerier); ok {
		return bq.QueryWithin(ctx, t, bound, batch)
	}
	ctx, cancel := context.WithTimeout(ctx, bound)
	defer cancel()
	return r.Query.Query(ctx, t, batch)
}

type ioSample struct {
	logStall, logWrites, allStall, allIOs int64
	at                                    time.Time
}

type waitSample struct {
	ms, n int64
	at    time.Time
}

// targetPressure is what this process knows about one member: as the target of seeds (I/O samples,
// pressure runs, the end of its last seed) and as a primary host (commit wait samples).
type targetPressure struct {
	last ioSample
	// logWhy / ioWhy: the I/O verdicts of the last sample interval ("" = none); commitWhy: the
	// commit waits on the set's members in the last interval.
	logWhy, ioWhy, commitWhy string
	sampled                  time.Time
	// since / commitSince start the current run of any pressure / of commit pressure (zero =
	// none); why is the last reason, at the last evaluation.
	since, commitSince time.Time
	why                string
	at                 time.Time
	// seedEnd: the last seed onto the member ended (cool-down).
	seedEnd time.Time
	// wait: the last HADR_SYNC_COMMIT sample of this member.
	wait waitSample
}

func (r *Reconciler) pressureOf(key string) *targetPressure {
	if r.pressure == nil {
		r.pressure = map[string]*targetPressure{}
	}
	p, ok := r.pressure[key]
	if !ok {
		p = &targetPressure{}
		r.pressure[key] = p
	}
	return p
}

func parseInts(rows [][]string, n int) ([]int64, bool) {
	if len(rows) != 1 || len(rows[0]) != n {
		return nil, false
	}
	out := make([]int64, n)
	for i, s := range rows[0] {
		v, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			return nil, false
		}
		out[i] = v
	}
	return out, true
}

// ioVerdict compares two I/O samples: the log and the all-files verdicts ("" = no pressure, or too
// few I/Os in the interval to say).
func ioVerdict(a, b ioSample) (logWhy, ioWhy string) {
	if a.at.IsZero() || b.logWrites < a.logWrites || b.allIOs < a.allIOs || b.at.Sub(a.at) > seedSampleStale {
		return "", "" // first sample, counters restarted (SQL Server restarted), or too old to compare
	}
	if n := b.logWrites - a.logWrites; n >= seedMinIOs {
		if avg := (b.logStall - a.logStall) / n; avg > seedLogWriteMs {
			logWhy = fmt.Sprintf("log writes average %d ms (over %d ms; commits of every group with a synchronous copy there wait for them)", avg, seedLogWriteMs)
		}
	}
	if n := b.allIOs - a.allIOs; n >= seedMinIOs {
		if avg := (b.allStall - a.allStall) / n; avg > seedIOMs {
			ioWhy = fmt.Sprintf("I/O averages %d ms (over %d ms)", avg, seedIOMs)
		}
	}
	return logWhy, ioWhy
}

// commitHosts are the members (other than t) that hold the primary of a group of the set with a
// replica on t, the seeding group excluded (its replica on t is not synchronized yet).
func (r *Reconciler) commitHosts(ctx context.Context, st *state, t string) ([]string, error) {
	groups := &sqlv1alpha1.SQLDatabaseGroupList{}
	if err := r.reader().List(ctx, groups, client.InNamespace(st.g.Namespace)); err != nil {
		return nil, err
	}
	var out []string
	for i := range groups.Items {
		o := &groups.Items[i]
		p := o.Status.Placement
		if o.Name == st.g.Name || o.Spec.InstanceSet != st.set.Name || p == nil || o.Status.Primary == "" || o.Status.Primary == t {
			continue
		}
		if slices.Contains(p.Members, t) && !slices.Contains(out, o.Status.Primary) {
			out = append(out, o.Status.Primary)
		}
	}
	slices.Sort(out)
	return out, nil
}

// sampleCommitWaits reads HADR_SYNC_COMMIT, in parallel and each bounded, on the members that hold
// a primary of a group with a replica on t, and returns those whose commits waited on average more
// than seedCommitWaitMs since their last sample.
func (r *Reconciler) sampleCommitWaits(ctx context.Context, st *state, t string, now time.Time) string {
	hosts, err := r.commitHosts(ctx, st, t)
	if err != nil || len(hosts) == 0 || st.pw == "" {
		return ""
	}
	ips := map[string]string{}
	for _, ms := range st.set.Status.Members {
		ips[ms.Name] = ms.PodIP
	}
	found := make([]string, len(hosts))
	var wg sync.WaitGroup
	for i, m := range hosts {
		if ips[m] == "" {
			continue
		}
		wg.Add(1)
		go func(i int, m string, tg instanceset.Target) {
			defer wg.Done()
			rows, err := r.queryWithin(ctx, tg, seedReadBound, CommitWaitSQL)
			if err != nil {
				return
			}
			v, ok := parseInts(rows, 2)
			if !ok {
				return
			}
			s := waitSample{ms: v[0], n: v[1], at: now}
			r.pressureMu.Lock()
			p := r.pressureOf(st.memberID(m))
			prev := p.wait
			p.wait = s
			r.pressureMu.Unlock()
			if prev.at.IsZero() || s.n < prev.n || s.ms < prev.ms || s.at.Sub(prev.at) > seedSampleStale {
				return
			}
			if n := s.n - prev.n; n >= seedMinWaits {
				if avg := (s.ms - prev.ms) / n; avg > seedCommitWaitMs {
					found[i] = fmt.Sprintf("commits on %s (primary of a group with a copy on %s) wait %d ms on average for synchronous secondaries (over %d ms)", m, t, avg, seedCommitWaitMs)
				}
			}
		}(i, m, instanceset.Target{Host: ips[m], Port: SQLPort, User: "sa", Password: st.pw})
	}
	wg.Wait()
	var out []string
	for _, f := range found {
		if f != "" {
			out = append(out, f)
		}
	}
	return strings.Join(out, ", ")
}

// pressureReading is one evaluation of a seed's target.
type pressureReading struct {
	// anyFor / commitFor: how long any pressure / commit pressure has lasted (0 = none now).
	anyFor, commitFor time.Duration
	why               string
	// local: some signal now is measured on the target itself (not only commit waits elsewhere).
	local bool
}

// seedPressure evaluates the target t of a seed: its member check every pass and, at most every
// seedPressureSample, its file I/O and the commit waits of the set's members.
func (r *Reconciler) seedPressure(ctx context.Context, st *state, t string) pressureReading {
	now := r.now()
	var commit, load []string
	if r.Snapshots != nil {
		failing, failingFor, elapsed, known := r.Snapshots.CheckState(st.memberID(t), st.podIP[t])
		switch {
		case !known:
		case failing:
			commit = append(commit, fmt.Sprintf("its member check fails (for %s)", failingFor.Round(time.Second)))
		case elapsed > seedCheckSlow:
			load = append(load, fmt.Sprintf("its member check took %s (over %s)", elapsed.Round(100*time.Millisecond), seedCheckSlow))
		}
	}
	r.pressureMu.Lock()
	p := r.pressureOf(st.memberID(t))
	due := p.sampled.IsZero() || now.Sub(p.sampled) >= seedPressureSample
	if due {
		p.sampled = now
	}
	r.pressureMu.Unlock()
	if due && r.Query != nil {
		if tg, ok := st.targets[t]; ok {
			if rows, err := r.queryWithin(ctx, tg, seedReadBound, SeedPressureSQL); err == nil {
				if v, ok := parseInts(rows, 4); ok {
					s := ioSample{logStall: v[0], logWrites: v[1], allStall: v[2], allIOs: v[3], at: now}
					r.pressureMu.Lock()
					p.logWhy, p.ioWhy = ioVerdict(p.last, s)
					p.last = s
					r.pressureMu.Unlock()
				}
			}
		}
		cw := r.sampleCommitWaits(ctx, st, t, now)
		r.pressureMu.Lock()
		p.commitWhy = cw
		r.pressureMu.Unlock()
	}
	r.pressureMu.Lock()
	defer r.pressureMu.Unlock()
	if p.logWhy != "" {
		commit = append(commit, p.logWhy)
	}
	if p.ioWhy != "" {
		load = append(load, p.ioWhy)
	}
	local := len(commit)+len(load) > 0
	if p.commitWhy != "" {
		load = append(load, p.commitWhy)
	}
	p.at = now
	run := func(since *time.Time, on bool) time.Duration {
		if !on {
			*since = time.Time{}
			return 0
		}
		if since.IsZero() {
			*since = now
		}
		// a run that started this pass still counts (a tiny positive duration)
		return max(now.Sub(*since), time.Nanosecond)
	}
	all := slices.Concat(commit, load)
	rd := pressureReading{commitFor: run(&p.commitSince, len(commit) > 0), anyFor: run(&p.since, len(all) > 0)}
	p.why = strings.Join(all, "; ")
	rd.why, rd.local = p.why, local
	return rd
}

// seedPressureCause: the way back for a copy change at Join or Seeding whose target does not
// answer its member check for seedTargetSilent, shows commit pressure for seedCommitAbort, or any
// pressure for seedPressureAbort. Pressure below that is reported on the change's condition (the
// target is paused: no other seed starts onto it). "" = carry on. A cause starts with
// SeedPressureAbortPrefix.
func (r *Reconciler) seedPressureCause(ctx context.Context, st *state, c *sqlv1alpha1.GroupCopyChange) string {
	t := c.To
	if r.Snapshots != nil {
		if failing, d, _, known := r.Snapshots.CheckState(st.memberID(t), st.podIP[t]); known && failing && d >= seedTargetSilent {
			return SeedPressureAbortPrefix + fmt.Sprintf("the target %s has not answered the member check for %s while seeding: the seed is cancelled before the groups with a synchronous copy on %s stall longer", t, d.Round(time.Second), t)
		}
	}
	rd := r.seedPressure(ctx, st, t)
	switch {
	case rd.commitFor >= seedCommitAbort:
		return SeedPressureAbortPrefix + fmt.Sprintf("commits stall while seeding onto %s, for %s (%s): the seed is cancelled to protect the groups with a synchronous copy on %s", t, rd.commitFor.Round(time.Second), rd.why, t)
	case rd.anyFor >= seedPressureAbort && rd.local:
		return SeedPressureAbortPrefix + fmt.Sprintf("the target %s is under pressure for %s while seeding (%s): the seed is cancelled", t, rd.anyFor.Round(time.Second), rd.why)
	case rd.anyFor >= seedPressureAbort:
		return SeedCommitWaitAbortPrefix + fmt.Sprintf("commits wait for %s while seeding onto %s (%s); the wait is not attributed to %s alone, so it is not counted against it", rd.anyFor.Round(time.Second), t, rd.why, t)
	case rd.anyFor > 0:
		st.seedPaused = fmt.Sprintf("%s is under pressure (%s) for %s: no other seed starts onto it; the way back is taken after %s of slow log writes on %s or %s of any pressure", t, rd.why, rd.anyFor.Round(time.Second), seedCommitAbort, t, seedPressureAbort)
	}
	return ""
}

// underPressure: this process saw t under pressure in the last seedPressureFresh ("" = no).
func (r *Reconciler) underPressure(st *state, t string) string {
	r.pressureMu.Lock()
	defer r.pressureMu.Unlock()
	p := r.pressureOf(st.memberID(t))
	if !p.since.IsZero() && r.now().Sub(p.at) < seedPressureFresh {
		return p.why
	}
	return ""
}

// heldSeedTargetSilent: the group's copy change seeds onto (or rolls back from) a target whose member
// check has failed for seedTargetSilent, and every held member is that target. Such a pass is not
// held (the way back must not wait for the member-check grace).
func (r *Reconciler) heldSeedTargetSilent(st *state) bool {
	c := st.copyChange()
	if c == nil || c.To == "" || r.Snapshots == nil || len(st.held) == 0 {
		return false
	}
	switch c.Step {
	case sqlv1alpha1.CopyStepJoin, sqlv1alpha1.CopyStepSeeding, sqlv1alpha1.CopyStepAbortRemoveTarget,
		sqlv1alpha1.CopyStepAbortDetachTarget, sqlv1alpha1.CopyStepAbortDropTargetCopy:
	default:
		return false
	}
	for _, m := range st.held {
		if m != c.To {
			return false
		}
	}
	failing, d, _, known := r.Snapshots.CheckState(st.memberID(c.To), st.podIP[c.To])
	return known && failing && d >= seedTargetSilent
}

// markSeedEnd starts the cool-down of the target t: a seed onto it ended (Settle, or the way back).
func (r *Reconciler) markSeedEnd(st *state, t string) {
	r.pressureMu.Lock()
	defer r.pressureMu.Unlock()
	r.pressureOf(st.memberID(t)).seedEnd = r.now()
}

// seedGate says why no seed may start onto t now ("" = it may): the target is under pressure, in
// its cool-down, or another seed onto it is open (another group's copy change at AddReplica, Join
// or Seeding, or another group's valid seeding slot on it).
func (r *Reconciler) seedGate(ctx context.Context, st *state, t string) (string, error) {
	now := r.now()
	if why := r.underPressure(st, t); why != "" {
		return fmt.Sprintf("%s is under pressure (%s)", t, why), nil
	}
	r.pressureMu.Lock()
	end := r.pressureOf(st.memberID(t)).seedEnd
	r.pressureMu.Unlock()
	if !end.IsZero() && now.Sub(end) < seedCooldown {
		return fmt.Sprintf("the last seed onto %s ended %s ago; the next starts after a cool-down of %s", t, now.Sub(end).Round(time.Second), seedCooldown), nil
	}
	groups := &sqlv1alpha1.SQLDatabaseGroupList{}
	if err := r.reader().List(ctx, groups, client.InNamespace(st.g.Namespace)); err != nil {
		return "", err
	}
	for i := range groups.Items {
		o := &groups.Items[i]
		if o.Name == st.g.Name || o.Spec.InstanceSet != st.set.Name || o.Status.Placement == nil || o.Status.Placement.Change == nil {
			continue
		}
		oc := o.Status.Placement.Change
		switch oc.Step {
		case sqlv1alpha1.CopyStepAddReplica, sqlv1alpha1.CopyStepJoin, sqlv1alpha1.CopyStepSeeding:
			if oc.To == t {
				return fmt.Sprintf("a copy of %s is seeding onto %s (step %s); one seed onto a member at a time", o.Name, t, oc.Step), nil
			}
		}
	}
	if who, name, err := r.otherSlotHolder(ctx, st, t); err != nil || who != "" {
		if err != nil {
			return "", err
		}
		return fmt.Sprintf("%s holds seeding slot %s on %s; one seed onto a member at a time", who, name, t), nil
	}
	return "", nil
}

// otherSlotHolder returns another group holding a valid seeding slot of the set on member m (its
// name and the Lease), or "".
func (r *Reconciler) otherSlotHolder(ctx context.Context, st *state, m string) (string, string, error) {
	leases := &coordinationv1.LeaseList{}
	if err := r.reader().List(ctx, leases, client.InNamespace(st.g.Namespace), client.MatchingLabels{labelMember: m, labelSeedSlot: "true"}); err != nil {
		return "", "", err
	}
	prefix := strings.TrimSuffix(SeedSlotLeaseName(st.set.Name, m, 0), "0")
	for i := range leases.Items {
		l := &leases.Items[i]
		if !strings.HasPrefix(l.Name, prefix) || !r.leaseValid(l) || l.Spec.HolderIdentity == nil || *l.Spec.HolderIdentity == st.g.Name {
			continue
		}
		return *l.Spec.HolderIdentity, l.Name, nil
	}
	return "", "", nil
}

// countPressureAbort adds a way back for pressure measured on t to t's seed-pressure Lease (once per
// change: the change's group and generation are kept, so a retried pass does not count twice).
func (r *Reconciler) countPressureAbort(ctx context.Context, st *state, c *sqlv1alpha1.GroupCopyChange, why string) error {
	name := SeedPressureLeaseName(st.set.Name, c.To)
	key := st.g.Name + "@" + strconv.FormatInt(c.Generation, 10)
	if len(why) > seedPressureReasonMax {
		why = why[:seedPressureReasonMax]
	}
	now := r.now().UTC().Format(time.RFC3339)
	l := &coordinationv1.Lease{}
	err := r.reader().Get(ctx, types.NamespacedName{Name: name, Namespace: st.g.Namespace}, l)
	switch {
	case apierrors.IsNotFound(err):
		l = &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: st.g.Namespace,
			Labels: map[string]string{LabelSeedPressure: "true", labelMember: c.To},
			Annotations: map[string]string{AnnotationSeedPressureAborts: "1", AnnotationSeedPressureLast: now,
				AnnotationSeedPressureLastChange: key, AnnotationSeedPressureLastReason: why}}}
		decide(ctx) // a write decided from the snapshots: never from a stale view (SQLOP-33)
		return r.Create(ctx, l)
	case err != nil:
		return err
	}
	if l.Annotations[AnnotationSeedPressureLastChange] == key {
		return nil
	}
	n, _ := strconv.Atoi(l.Annotations[AnnotationSeedPressureAborts])
	if l.Annotations == nil {
		l.Annotations = map[string]string{}
	}
	l.Annotations[AnnotationSeedPressureAborts] = strconv.Itoa(n + 1)
	l.Annotations[AnnotationSeedPressureLast] = now
	l.Annotations[AnnotationSeedPressureLastChange] = key
	l.Annotations[AnnotationSeedPressureLastReason] = why
	decide(ctx) // a write decided from the snapshots: never from a stale view (SQLOP-33)
	return r.Update(ctx, l)
}

// SeedPressureRecord is a member's count of ways back for pressure measured on it, the last one's
// time, and its Lease.
type SeedPressureRecord struct {
	Aborts int
	Last   time.Time
	Lease  string
}

// ReadSeedPressure reads the seed-pressure records of the set's members (by member name).
func ReadSeedPressure(ctx context.Context, rd client.Reader, set *sqlv1alpha1.SQLInstanceSet) (map[string]SeedPressureRecord, error) {
	leases := &coordinationv1.LeaseList{}
	if err := rd.List(ctx, leases, client.InNamespace(set.Namespace), client.MatchingLabels{LabelSeedPressure: "true"}); err != nil {
		return nil, err
	}
	out := map[string]SeedPressureRecord{}
	for i := range leases.Items {
		l := &leases.Items[i]
		m := l.Labels[labelMember]
		if m == "" || l.Name != SeedPressureLeaseName(set.Name, m) {
			continue
		}
		n, _ := strconv.Atoi(l.Annotations[AnnotationSeedPressureAborts])
		last, _ := time.Parse(time.RFC3339, l.Annotations[AnnotationSeedPressureLast])
		out[m] = SeedPressureRecord{Aborts: n, Last: last, Lease: l.Name}
	}
	return out, nil
}
