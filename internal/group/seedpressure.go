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
	"strconv"
	"strings"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
)

// Seeding back-pressure on the target of a copy change (SQLOP-24, #63; design 18, 5.3a).
//
// Dev 2026-11-25: the 5th copy move onto a new member d (10.6 GB) saturated d's data disk; d stopped
// answering the member check and every group with a synchronous copy on d stalled its commits for
// 46-71 s (a secondary hardens the log before the primary's commit returns). The 10 min "target
// unhealthy" rule was far too slow for that. Now, while a copy change is at Join or Seeding:
//
//   - the target is watched: its member check (failing, or slower than seedCheckSlow) and, every
//     seedPressureSample, the I/O stall of its files (SeedPressureSQL, deltas of
//     sys.dm_io_virtual_file_stats): the average log write above seedLogWriteMs or the average I/O
//     above seedIOMs is pressure. The log write latency on the target is what every group with a
//     synchronous copy there waits for at commit (HADR_SYNC_COMMIT on its primary), so it is the
//     signal that protects the other groups first; it is read on the target itself, one query, so
//     no other group's primary has to be read;
//   - pressure "pauses" the target: no other copy change starts a seed onto it (seedGate) and the
//     condition says so. SQL Server cannot pause an automatic seed, only cancel it;
//   - pressure that lasts seedPressureAbort, or a target whose member check fails for
//     seedTargetSilent, takes the way back (REMOVE REPLICA ON T on the primary cancels the seed);
//     a pass is not held for such a target (Reconcile), so the way back is not delayed by the
//     member-check grace;
//   - one seed onto a target at a time: a copy change does not send ADD REPLICA while another seed
//     onto the target is open (another group's change at AddReplica, Join or Seeding, or another
//     group's valid seeding slot on it), nor within seedCooldown of the last seed onto it ending
//     (Settle reached or the way back taken; kept in this process: after a restart there is no
//     cool-down, only the other rules).
const (
	seedPressureSample = 10 * time.Second
	seedPressureAbort  = 90 * time.Second
	seedTargetSilent   = 30 * time.Second
	seedCooldown       = 5 * time.Minute
	seedCheckSlow      = 5 * time.Second
	seedLogWriteMs     = 200
	seedIOMs           = 1000
	seedMinIOs         = 20
	// seedPressureFresh: a pressure reading older than this does not keep other seeds off.
	seedPressureFresh = 2 * time.Minute
)

// SeedPressureSQL reads, on a member, the cumulative I/O of all its database files: log write
// stall (ms) and log writes, and all reads and writes' stall (ms) and count. Deltas between two
// reads give the average latencies of the interval.
const SeedPressureSQL = `SET NOCOUNT ON; SET LOCK_TIMEOUT 2000;
SELECT CAST(ISNULL(SUM(CASE WHEN mf.type = 1 THEN f.io_stall_write_ms ELSE 0 END), 0) AS bigint),
       CAST(ISNULL(SUM(CASE WHEN mf.type = 1 THEN f.num_of_writes ELSE 0 END), 0) AS bigint),
       CAST(ISNULL(SUM(f.io_stall_read_ms + f.io_stall_write_ms), 0) AS bigint),
       CAST(ISNULL(SUM(f.num_of_reads + f.num_of_writes), 0) AS bigint)
FROM sys.dm_io_virtual_file_stats(NULL, NULL) f
JOIN sys.master_files mf ON mf.database_id = f.database_id AND mf.file_id = f.file_id;`

type ioSample struct {
	logStall, logWrites, allStall, allIOs int64
	at                                    time.Time
}

// targetPressure is what this process knows about one member as the target of seeds.
type targetPressure struct {
	last ioSample
	// ioWhy is the I/O verdict of the last sample interval ("" = no I/O pressure).
	ioWhy string
	// since starts the current run of pressure (zero = none); why is its last reason, at the last
	// evaluation.
	since time.Time
	why   string
	at    time.Time
	// seedEnd: the last seed onto the member ended (cool-down).
	seedEnd time.Time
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

func parseSample(rows [][]string, at time.Time) (ioSample, bool) {
	if len(rows) != 1 || len(rows[0]) != 4 {
		return ioSample{}, false
	}
	var v [4]int64
	for i, s := range rows[0] {
		n, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			return ioSample{}, false
		}
		v[i] = n
	}
	return ioSample{logStall: v[0], logWrites: v[1], allStall: v[2], allIOs: v[3], at: at}, true
}

// ioVerdict compares two samples: "" when the interval shows no pressure (or too few I/Os to say).
func ioVerdict(a, b ioSample) string {
	if a.at.IsZero() || b.logWrites < a.logWrites || b.allIOs < a.allIOs {
		return "" // first sample, or the counters restarted (SQL Server restarted)
	}
	var out []string
	if n := b.logWrites - a.logWrites; n >= seedMinIOs {
		if avg := (b.logStall - a.logStall) / n; avg > seedLogWriteMs {
			out = append(out, fmt.Sprintf("log writes average %d ms (over %d ms; commits of every group with a synchronous copy there wait for them)", avg, seedLogWriteMs))
		}
	}
	if n := b.allIOs - a.allIOs; n >= seedMinIOs {
		if avg := (b.allStall - a.allStall) / n; avg > seedIOMs {
			out = append(out, fmt.Sprintf("I/O averages %d ms (over %d ms)", avg, seedIOMs))
		}
	}
	return strings.Join(out, ", ")
}

// seedPressure evaluates the target t of a seed: its member check and, at most every
// seedPressureSample, its file I/O. It returns how long the target has been under pressure (0 =
// not now) and why.
func (r *Reconciler) seedPressure(ctx context.Context, st *state, t string) (time.Duration, string) {
	now := r.now()
	var why []string
	if r.Snapshots != nil {
		failing, failingFor, elapsed, known := r.Snapshots.CheckState(st.memberID(t), st.podIP[t])
		switch {
		case !known:
		case failing:
			why = append(why, fmt.Sprintf("its member check fails (for %s)", failingFor.Round(time.Second)))
		case elapsed > seedCheckSlow:
			why = append(why, fmt.Sprintf("its member check took %s (over %s)", elapsed.Round(100*time.Millisecond), seedCheckSlow))
		}
	}
	r.pressureMu.Lock()
	p := r.pressureOf(st.memberID(t))
	sampleDue := p.last.at.IsZero() || now.Sub(p.last.at) >= seedPressureSample
	r.pressureMu.Unlock()
	if sampleDue && r.Query != nil {
		if tg, ok := st.targets[t]; ok {
			if rows, err := r.Query.Query(ctx, tg, SeedPressureSQL); err == nil {
				if s, ok := parseSample(rows, now); ok {
					r.pressureMu.Lock()
					p.ioWhy = ioVerdict(p.last, s)
					p.last = s
					r.pressureMu.Unlock()
				}
			}
		}
	}
	r.pressureMu.Lock()
	defer r.pressureMu.Unlock()
	if p.ioWhy != "" {
		why = append(why, p.ioWhy)
	}
	p.at = now
	if len(why) == 0 {
		p.since, p.why = time.Time{}, ""
		return 0, ""
	}
	if p.since.IsZero() {
		p.since = now
	}
	p.why = strings.Join(why, "; ")
	// a run that started this pass still counts as pressure (a tiny positive duration)
	return max(now.Sub(p.since), time.Nanosecond), p.why
}

// seedPressureCause: the way back for a copy change at Join or Seeding whose target does not
// answer its member check for seedTargetSilent, or is under pressure for seedPressureAbort.
// Pressure below that is reported on the change's condition (the target is paused: no other seed
// starts onto it). "" = carry on.
func (r *Reconciler) seedPressureCause(ctx context.Context, st *state, c *sqlv1alpha1.GroupCopyChange) string {
	t := c.To
	if r.Snapshots != nil {
		if failing, d, _, known := r.Snapshots.CheckState(st.memberID(t), st.podIP[t]); known && failing && d >= seedTargetSilent {
			return fmt.Sprintf("the target %s has not answered the member check for %s while seeding: the seed is cancelled before the groups with a synchronous copy on %s stall longer", t, d.Round(time.Second), t)
		}
	}
	d, why := r.seedPressure(ctx, st, t)
	if d >= seedPressureAbort {
		return fmt.Sprintf("the target %s is under pressure for %s while seeding (%s): the seed is cancelled to protect the groups with a synchronous copy on %s", t, d.Round(time.Second), why, t)
	}
	if d > 0 {
		st.seedPaused = fmt.Sprintf("%s is under pressure (%s) for %s: no other seed starts onto it; the way back is taken at %s", t, why, d.Round(time.Second), seedPressureAbort)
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
	r.pressureMu.Lock()
	p := r.pressureOf(st.memberID(t))
	pressured, why, at, end := !p.since.IsZero(), p.why, p.at, p.seedEnd
	r.pressureMu.Unlock()
	if pressured && now.Sub(at) < seedPressureFresh {
		return fmt.Sprintf("%s is under pressure (%s)", t, why), nil
	}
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
	leases := &coordinationv1.LeaseList{}
	if err := r.reader().List(ctx, leases, client.InNamespace(st.g.Namespace), client.MatchingLabels{labelMember: t, labelSeedSlot: "true"}); err != nil {
		return "", err
	}
	prefix := strings.TrimSuffix(SeedSlotLeaseName(st.set.Name, t, 0), "0")
	for i := range leases.Items {
		l := &leases.Items[i]
		if !strings.HasPrefix(l.Name, prefix) || !r.leaseValid(l) || l.Spec.HolderIdentity == nil || *l.Spec.HolderIdentity == st.g.Name {
			continue
		}
		return fmt.Sprintf("%s holds seeding slot %s on %s; one seed onto a member at a time", *l.Spec.HolderIdentity, l.Name, t), nil
	}
	return "", nil
}
