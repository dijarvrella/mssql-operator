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
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

// The re-synchronization ladder after a forced promotion, for every other replica (the old primary
// first). On real SQL Server (runs 44231864816, 44233465469) a replica that stayed SECONDARY during
// FORCE_FAILOVER stays SUSPEND_FROM_PARTNER on the new primary; what resumes it is
// SET (ROLE = SECONDARY) on that replica, a WAIT of about 5 s, then RESUME on it (SYNCHRONIZED in
// 5.6 s); the same two statements back to back did nothing in 46 s (two runs), and waiting alone,
// RESUME on the new primary, RESUME alone and an endpoint restart did nothing either. Microsoft's
// "Essential tasks after a forced failover" only says every secondary database is suspended and must
// be resumed on each secondary. Rungs, each judged from the new primary's view:
//  1. SET ROLE, wait resumeWaits[round] (a persisted step with its own start time and a requeue,
//     never a sleep in a reconcile), RESUME, verify for verifyWindow; rounds with waits 5, 10, 20 s;
//  2. re-seed: REMOVE REPLICA on the primary, drop the group and the database copy on the replica,
//     ADD REPLICA, JOIN, automatic seeding (15.8 s for 5 MB in the runs; scales with the size).
//     Destructive to that replica's copy only, guarded (startRejoin).
//
// The old primary (RESOLVING after OFFLINE) also gets an immediate RESUME after its SET ROLE: on it
// the two statements back to back worked in every run (OFFLINE to the first write 1.3-5.5 s), and
// with REQUIRED 1 the write outage lasts until one secondary is SYNCHRONIZED. The other replicas
// start their ladder once the old primary is SYNCHRONIZED (or cannot be worked on), while clients
// are already back. The move is Done only on the exit condition; an exhausted ladder is not Done.
const (
	RungSetRole      = "SetRoleWait"
	RungResume       = "ResumeVerify"
	RungRejoinRemove = "RejoinRemoveReplica"
	RungRejoinDrop   = "RejoinDropCopy"
	RungRejoinAdd    = "RejoinAddReplica"
	RungRejoinJoin   = "RejoinJoin"
	RungRejoinSeed   = "RejoinSeeding"
)

// ResumeWait is the wait between SET (ROLE = SECONDARY) and RESUME on a replica (first round).
const ResumeWait = 5 * time.Second

// resumeWaits are the waits of the SET ROLE / wait / RESUME rounds before the re-seed rung.
var resumeWaits = []time.Duration{ResumeWait, 2 * ResumeWait, 4 * ResumeWait}

const (
	// verifyWindow is how long the primary's view is checked after a RESUME before the next round.
	verifyWindow      = 5 * time.Second
	rejoinStepTimeout = 2 * time.Minute
	// Expected automatic seeding time: a fixed part plus the size at an assumed rate. An estimate
	// for the condition and the bound (3x + 5 min), not a measurement on the target network.
	seedFixedTime = 30 * time.Second
	seedRateMBps  = 50
)

// DefaultReseedMaxSize is the size up to which a replica is re-seeded automatically.
var DefaultReseedMaxSize = resource.MustParse("10Gi")

func expectedSeedTime(sizeMB int64) time.Duration {
	return seedFixedTime + time.Duration(sizeMB/seedRateMBps)*time.Second
}

func isRejoin(rung string) bool { return strings.HasPrefix(rung, "Rejoin") }

func inRounds(rung string) bool { return rung == RungSetRole || rung == RungResume }

type ladderResult struct {
	notes       []string
	progress    bool          // some replica is still on a rung the operator acts on
	seeding     bool          // a re-seed is running (seeding slot and seed Lease are kept)
	sent        bool          // a statement was sent in this pass
	next        time.Duration // when the ladder needs the next pass (0 = default)
	blockReason string        // a named Blocked state: a person must act
	blockMsg    string
}

func (lr *ladderResult) after(d time.Duration) {
	if d < time.Second {
		d = time.Second
	}
	if lr.next == 0 || d < lr.next {
		lr.next = d
	}
}

func (lr *ladderResult) block(reason, msg string) {
	if lr.blockReason == "" {
		lr.blockReason, lr.blockMsg = reason, msg
	}
}

// resync is the common step after promotion: Done only when, on the new primary, every other
// replica is connected, SYNCHRONIZED and not suspended; meanwhile the ladder runs per replica.
func (r *Reconciler) resync(ctx context.Context, st *state, t *sqlv1alpha1.GroupTransition, age time.Duration) (time.Duration, error) {
	g := st.g
	from, to := t.From, t.To
	if st.localRoles()[to] != rolePRIMARY {
		return 2 * time.Second, nil // not observed this pass; moveStep's guards handle another primary
	}
	missing := st.resyncExit(to)
	if missing == "" {
		return r.endMove(ctx, st, to, "Done", fmt.Sprintf("%s -> %s; every replica SYNCHRONIZED on %s; %s", from, to, to, t.Evidence), false)
	}
	lr, err := r.ladder(ctx, st, t)
	if err != nil {
		return 0, err
	}
	if err := r.persistTransition(ctx, st, t); err != nil {
		return 0, err
	}
	if lr.sent {
		// Read the members again: the address decision of this reconcile (msg 988 until one
		// secondary is SYNCHRONIZED) and the exit condition use the state after the statements.
		r.refresh(ctx, st)
		if missing = st.resyncExit(to); missing == "" {
			return r.endMove(ctx, st, to, "Done", fmt.Sprintf("%s -> %s; every replica SYNCHRONIZED on %s; %s", from, to, to, t.Evidence), false)
		}
	}
	if lr.seeding {
		if err := r.syncSeeding(ctx, st); err != nil {
			return 0, err
		}
	}
	if lr.blockReason != "" {
		setCond(g, CondMove, metav1.ConditionTrue, "ResyncBlocked", fmt.Sprintf("%s -> %s promoted; not Done: %s", from, to, lr.blockMsg))
		return r.block(st, lr.blockReason, lr.blockMsg)
	}
	if lr.progress || age <= resyncTimeout {
		setCond(g, CondMove, metav1.ConditionTrue, "Resynchronizing", fmt.Sprintf("%s -> %s promoted; waiting for: %s; %s", from, to, missing, strings.Join(lr.notes, "; ")))
		if lr.next > 0 {
			return lr.next, nil
		}
		return 2 * time.Second, nil
	}
	setCond(g, CondMove, metav1.ConditionTrue, "ResyncPending", fmt.Sprintf(
		"%s -> %s promoted %s ago but not every replica is SYNCHRONIZED as seen from %s: %s. The move is not Done. %s. "+
			"A person checks those members: SET (ROLE = SECONDARY) on the replica, then ALTER DATABASE %s SET HADR RESUME "+
			"(SET ROLE, wait about 5 s, then RESUME: back to back or RESUME alone does nothing); if it stays "+
			"suspended, re-seed it (REMOVE REPLICA, drop its copy, ADD REPLICA, JOIN); verify on %s",
		from, to, age.Round(time.Second), to, missing, strings.Join(lr.notes, "; "), quoteName(g.Spec.DatabaseName), to))
	return 30 * time.Second, nil
}

// ladder advances each replica that is not synchronized on the new primary by at most one rung
// per pass, the old primary first; t.Remedies is updated in place (persisted by the caller).
func (r *Reconciler) ladder(ctx context.Context, st *state, t *sqlv1alpha1.GroupTransition) (*ladderResult, error) {
	lr := &ladderResult{}
	from, to := t.From, t.To
	order := []string{}
	if from != to && contains(st.members, from) {
		order = append(order, from)
	}
	for _, m := range st.members {
		if m != to && m != from {
			order = append(order, m)
		}
	}
	holdOthers := false
	for _, m := range order {
		ri, seen := st.followerState(to, m)
		idx := slices.IndexFunc(t.Remedies, func(x sqlv1alpha1.ReplicaRemedy) bool { return x.Member == m })
		if seen && synchronized(ri) {
			if idx >= 0 {
				lr.notes = append(lr.notes, m+": SYNCHRONIZED after "+t.Remedies[idx].Rung)
				t.Remedies = slices.Delete(t.Remedies, idx, idx+1)
			}
			continue
		}
		if idx >= 0 && isRejoin(t.Remedies[idx].Rung) {
			r.rejoinStep(ctx, st, t, idx, lr)
			continue
		}
		if st.snaps[m] == nil || !seen || ri.Connected != connCONNECTED {
			lr.notes = append(lr.notes, fmt.Sprintf("%s: not reachable (observed %v, seen by %s %v, %s); nothing is sent to it", m, st.snaps[m] != nil, to, seen, ri.Connected))
			continue
		}
		if holdOthers {
			lr.notes = append(lr.notes, m+": waits until the old primary is SYNCHRONIZED")
			continue
		}
		if err := r.rung(ctx, st, t, m, idx, lr); err != nil {
			return nil, err
		}
		if m == from {
			// The old primary's rounds end the write outage; the others follow. Once it reaches
			// the re-seed rung (or cannot be worked on) the others are not held any longer.
			if i := slices.IndexFunc(t.Remedies, func(x sqlv1alpha1.ReplicaRemedy) bool { return x.Member == m }); i >= 0 {
				holdOthers = inRounds(t.Remedies[i].Rung)
			}
		}
	}
	return lr, nil
}

// rung runs the SET ROLE / wait / RESUME rounds of one replica, then the re-seed gate.
func (r *Reconciler) rung(ctx context.Context, st *state, t *sqlv1alpha1.GroupTransition, m string, idx int, lr *ladderResult) error {
	now := metav1.NewTime(r.now())
	db := st.g.Spec.DatabaseName
	if idx < 0 {
		t.Remedies = append(t.Remedies, sqlv1alpha1.ReplicaRemedy{Member: m, Rung: RungSetRole})
		idx = len(t.Remedies) - 1
	}
	rem := &t.Remedies[idx]
	lr.progress = true
	setRole := func() {
		rem.Rung, rem.RungStartedAt = RungSetRole, &now
		err := lr.exec(ctx, r, st, m, SetRoleSecondarySQL(st.ag))
		note := fmt.Sprintf("%s: SET ROLE (round %d/%d)%s; RESUME after %s", m, rem.Attempts+1, len(resumeWaits), errNote(err), resumeWaits[rem.Attempts])
		if err == nil && m == t.From {
			// the old primary: back to back works there (and ends the write outage sooner)
			note += "; immediate RESUME" + errNote(lr.exec(ctx, r, st, m, ResumeSQL(db)))
		}
		if err != nil {
			rem.RungStartedAt = nil // refused (41104 shortly after OFFLINE): SET ROLE again next pass
		}
		lr.notes = append(lr.notes, note)
		lr.after(resumeWaits[rem.Attempts])
	}
	if rem.RungStartedAt == nil {
		setRole()
		return nil
	}
	rungAge := r.now().Sub(rem.RungStartedAt.Time)
	switch rem.Rung {
	case RungSetRole:
		if wait := resumeWaits[rem.Attempts]; rungAge < wait {
			lr.after(wait - rungAge)
			lr.notes = append(lr.notes, fmt.Sprintf("%s: waiting %s after SET ROLE before RESUME", m, (wait-rungAge).Round(time.Second)))
			return nil
		}
		rem.Rung, rem.RungStartedAt = RungResume, &now
		lr.notes = append(lr.notes, m+": RESUME after the wait"+errNote(lr.exec(ctx, r, st, m, ResumeSQL(db))))
		lr.after(time.Second)
	case RungResume:
		if rungAge < verifyWindow {
			lr.after(time.Second)
			return nil
		}
		if rem.Attempts+1 < int32(len(resumeWaits)) {
			rem.Attempts++
			setRole()
			return nil
		}
		return r.startRejoin(ctx, st, t, idx, lr)
	}
	return nil
}

// exec sends a statement and notes that the members must be read again.
func (lr *ladderResult) exec(ctx context.Context, r *Reconciler, st *state, member, batch string) error {
	lr.sent = true
	return r.exec(ctx, st, member, batch)
}

func errNote(err error) string {
	if err == nil {
		return ""
	}
	return " (" + err.Error() + ")"
}

// reseedMaxBytes is spec.resync.reseedMaxSize, 10Gi when unset, 0 = never automatically.
func reseedMaxBytes(g *sqlv1alpha1.SQLDatabaseGroup) int64 {
	if q := g.Spec.Resync.ReseedMaxSize; q != nil {
		return q.Value()
	}
	return DefaultReseedMaxSize.Value()
}

// reseedManualText is what a person runs to re-seed member m by hand.
func reseedManualText(st *state, to, m string) string {
	ctxSQL := strings.ReplaceAll(externalCluster, "\n", " ")
	return fmt.Sprintf("to re-seed %[1]s by hand: on %[2]s %[3]sALTER AVAILABILITY GROUP %[4]s REMOVE REPLICA ON N'%[5]s'; "+
		"on %[1]s DROP AVAILABILITY GROUP %[4]s; DROP DATABASE %[6]s (only that replica's copy, never the primary's); "+
		"on %[2]s ALTER AVAILABILITY GROUP %[4]s ADD REPLICA ON N'%[5]s' WITH (ENDPOINT_URL = N'%[7]s', AVAILABILITY_MODE = SYNCHRONOUS_COMMIT, FAILOVER_MODE = EXTERNAL, SEEDING_MODE = AUTOMATIC); "+
		"on %[1]s %[3]sALTER AVAILABILITY GROUP %[4]s JOIN WITH (CLUSTER_TYPE = EXTERNAL); ALTER AVAILABILITY GROUP %[4]s GRANT CREATE ANY DATABASE; "+
		"then wait until %[2]s shows it SYNCHRONIZED",
		m, to, ctxSQL, quoteName(st.ag), instanceset.PodName(st.set, m), quoteName(st.g.Spec.DatabaseName), instanceset.EndpointURL(st.set, m))
}

// startRejoin checks the re-seed guards and, when they hold, records the rung and the new
// generation (persisted before the statement) and sends REMOVE REPLICA on the primary. Guards:
// the switch and size threshold; automatic seeding; one replica at a time; the primary PRIMARY and
// writable; the replica observed, not PRIMARY and not synchronized on the primary (so never the
// last synchronized secondary); a seeding slot of the member (no seed while the backup holds its
// Lease).
func (r *Reconciler) startRejoin(ctx context.Context, st *state, t *sqlv1alpha1.GroupTransition, idx int, lr *ladderResult) error {
	g := st.g
	to, m := t.To, t.Remedies[idx].Member
	var sizeMB int64
	if s := st.snaps[to]; s != nil {
		sizeMB = s.Databases[g.Spec.DatabaseName].SizeMB
	}
	expect := expectedSeedTime(sizeMB)
	sizeText := fmt.Sprintf("database %s is %d MB on %s, expected seeding time about %s", g.Spec.DatabaseName, sizeMB, to, expect.Round(time.Second))
	manual := reseedManualText(st, to, m)
	stuck := fmt.Sprintf("%s stays suspended or NOT SYNCHRONIZING on %s after %d rounds of SET ROLE, wait, RESUME", m, to, len(resumeWaits))
	maxB := reseedMaxBytes(g)
	switch {
	case seedingMode(g) != sqlv1alpha1.SeedingAutomatic:
		lr.block("ResyncNeedsReseed", fmt.Sprintf("%s; seeding mode is Manual, so the operator does not re-seed; %s; %s", stuck, sizeText, manual))
		return nil
	case maxB == 0:
		lr.block("ResyncNeedsReseed", fmt.Sprintf("%s; automatic re-seeding is off (spec.resync.reseedMaxSize = 0); %s; %s", stuck, sizeText, manual))
		return nil
	case sizeMB <= 0:
		lr.block("ResyncNeedsReseed", fmt.Sprintf("%s; the database size on %s cannot be read, so the operator does not re-seed; %s", stuck, to, manual))
		return nil
	case sizeMB*1024*1024 > maxB:
		lr.block("ResyncNeedsReseed", fmt.Sprintf("%s; %s, above spec.resync.reseedMaxSize (%s), so the operator does not re-seed; %s", stuck, sizeText, resource.NewQuantity(maxB, resource.BinarySI).String(), manual))
		return nil
	}
	for _, o := range t.Remedies {
		if o.Member != m && isRejoin(o.Rung) {
			lr.notes = append(lr.notes, fmt.Sprintf("%s: re-seed waits, %s is being re-seeded (one replica at a time)", m, o.Member))
			return nil
		}
	}
	if !st.acceptsWrites(to) {
		for _, o := range t.Remedies {
			if o.Member != m && inRounds(o.Rung) {
				lr.notes = append(lr.notes, fmt.Sprintf("%s: re-seed waits; %s does not accept writes yet and %s is still in its SET ROLE / wait / RESUME rounds", m, to, o.Member))
				return nil
			}
		}
		lr.progress = false
		lr.block("ResyncNeedsReseed", fmt.Sprintf("%s; %s does not accept writes now (no synchronized secondary for REQUIRED), and a replica is re-seeded only from a writable primary; %s; %s", stuck, to, sizeText, manual))
		return nil
	}
	if ri, ok := st.followerState(to, m); !ok || synchronized(ri) || st.snaps[m] == nil || st.localRoles()[m] == rolePRIMARY {
		lr.notes = append(lr.notes, m+": re-seed not started (not observed, synchronized, or PRIMARY)")
		return nil
	}
	if wait, why, err := r.seedingSlot(ctx, st, m); err != nil {
		return err
	} else if wait {
		lr.notes = append(lr.notes, m+": re-seed waits: "+why)
		return nil
	}
	now := metav1.NewTime(r.now())
	t.Remedies[idx].Rung, t.Remedies[idx].Attempts, t.Remedies[idx].RungStartedAt = RungRejoinRemove, 0, &now
	startedAt := t.StartedAt
	if err := r.bump(ctx, st, *t); err != nil { // membership change: new generation, persisted first
		return err
	}
	*t = *st.g.Status.Transition.DeepCopy()
	t.StartedAt = startedAt
	msg := fmt.Sprintf("%s; re-seeding it: REMOVE REPLICA, drop its copy, ADD REPLICA, JOIN; %s", stuck, sizeText)
	r.event(g, corev1.EventTypeWarning, "ReplicaReseed", msg)
	lr.notes = append(lr.notes, m+": "+msg+errNote(lr.exec(ctx, r, st, to, RemoveReplicaSQL(st.ag, instanceset.PodName(st.set, m)))))
	lr.progress = true
	return nil
}

// rejoinStep advances a running re-seed by one sub-step, each judged from what the members report.
func (r *Reconciler) rejoinStep(ctx context.Context, st *state, t *sqlv1alpha1.GroupTransition, idx int, lr *ladderResult) {
	g := st.g
	rem := &t.Remedies[idx]
	to, m := t.To, rem.Member
	pod := instanceset.PodName(st.set, m)
	now := metav1.NewTime(r.now())
	rungAge := r.now().Sub(rem.RungStartedAt.Time)
	advance := func(rung string) { rem.Rung, rem.Attempts, rem.RungStartedAt = rung, 0, &now }
	_, seen := st.followerState(to, m)
	ms := st.snaps[m]
	var sizeMB int64
	if s := st.snaps[to]; s != nil {
		sizeMB = s.Databases[g.Spec.DatabaseName].SizeMB
	}
	lr.progress = true
	if rem.Rung != RungRejoinSeed && rungAge > rejoinStepTimeout {
		lr.block("ResyncReseedStalled", fmt.Sprintf("re-seed of %s: step %s not in effect after %s; nothing more is sent; %s", m, rem.Rung, rejoinStepTimeout, reseedManualText(st, to, m)))
		return
	}
	switch rem.Rung {
	case RungRejoinRemove:
		if seen {
			lr.notes = append(lr.notes, m+": REMOVE REPLICA resent"+errNote(lr.exec(ctx, r, st, to, RemoveReplicaSQL(st.ag, pod))))
			return
		}
		if ms == nil || st.localRoles()[m] == rolePRIMARY {
			lr.notes = append(lr.notes, m+": removed from the group; waiting to observe it before dropping its copy")
			return
		}
		advance(RungRejoinDrop)
		lr.notes = append(lr.notes, m+": dropping its group and database copy"+errNote(lr.exec(ctx, r, st, m, DropCopySQL(st.ag, g.Spec.DatabaseName))))
	case RungRejoinDrop:
		if ms == nil {
			lr.notes = append(lr.notes, m+": not observed")
			return
		}
		if st.localRoles()[m] == rolePRIMARY {
			lr.block("ResyncReseedStalled", m+" reports PRIMARY during its re-seed; nothing is dropped; a person checks it")
			return
		}
		if _, hasDB := ms.Databases[g.Spec.DatabaseName]; ms.Groups[st.ag] != nil || hasDB {
			lr.notes = append(lr.notes, m+": drop resent"+errNote(lr.exec(ctx, r, st, m, DropCopySQL(st.ag, g.Spec.DatabaseName))))
			return
		}
		advance(RungRejoinAdd)
		def := ReplicaDef{ServerName: pod, EndpointURL: instanceset.EndpointURL(st.set, m)}
		lr.notes = append(lr.notes, m+": ADD REPLICA"+errNote(lr.exec(ctx, r, st, to, AddReplicaSQL(st.ag, string(seedingMode(g)), g.Spec.ReadableSecondary, def))))
	case RungRejoinAdd:
		if !seen {
			def := ReplicaDef{ServerName: pod, EndpointURL: instanceset.EndpointURL(st.set, m)}
			lr.notes = append(lr.notes, m+": ADD REPLICA resent"+errNote(lr.exec(ctx, r, st, to, AddReplicaSQL(st.ag, string(seedingMode(g)), g.Spec.ReadableSecondary, def))))
			return
		}
		advance(RungRejoinJoin)
		lr.notes = append(lr.notes, m+": JOIN"+errNote(lr.exec(ctx, r, st, m, JoinSQL(st.ag))))
	case RungRejoinJoin:
		lr.seeding = true
		if ms == nil || ms.Groups[st.ag] == nil {
			lr.notes = append(lr.notes, m+": JOIN resent"+errNote(lr.exec(ctx, r, st, m, JoinSQL(st.ag))))
			return
		}
		advance(RungRejoinSeed)
		lr.notes = append(lr.notes, m+": joined, seeding")
	case RungRejoinSeed:
		lr.seeding = true
		bound := 3*expectedSeedTime(sizeMB) + 5*time.Minute
		if rungAge > bound {
			lr.block("ResyncReseedStalled", fmt.Sprintf("re-seed of %s: not SYNCHRONIZED on %s %s after JOIN (bound %s for %d MB); %s", m, to, rungAge.Round(time.Second), bound, sizeMB, reseedManualText(st, to, m)))
			return
		}
		lr.notes = append(lr.notes, fmt.Sprintf("%s: seeding %d MB, running %s, expected about %s", m, sizeMB, rungAge.Round(time.Second), expectedSeedTime(sizeMB).Round(time.Second)))
	}
}
