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
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

// KindDemoteStale is the recovery of a returned old primary: an isolated replica came back still
// believing it is PRIMARY while the operator's recorded primary (promoted under a higher epoch) is
// PRIMARY too.
const KindDemoteStale = "DemoteStale"

// Steps of KindDemoteStale (design 3.7, as built from the SQLOP-8 findings).
const (
	StepStaleOffline = "StaleOffline"
	StepStaleSetRole = "StaleSetRole"
	StepStaleResync  = "StaleResync"
)

// staleSetRoleTimeout bounds the SET ROLE retries on the returned old primary: it is refused with
// 41104 for some seconds after OFFLINE (on real SQL Server: refused 2 s after OFFLINE, accepted
// 16 s after).
const staleSetRoleTimeout = 2 * time.Minute

// epoch is the availability group epoch: the high 32 bits of sequence_number (SQLOP-8 findings:
// 4294967308 = 1:12 before FORCE_FAILOVER, 8589934593 = 2:1 after). ok=false when unreadable.
func epoch(seq string) (uint64, bool) {
	n, err := strconv.ParseUint(seq, 10, 64)
	if err != nil {
		return 0, false
	}
	return n >> 32, true
}

// legitimatePrimary is the member the recorded generation names as the primary: the recorded
// primary, or, while a planned move is past its promoting statement (persisted before it was sent),
// the move's target.
func (st *state) legitimatePrimary() string {
	if t := st.g.Status.Transition; t != nil && t.Kind == KindPlannedMove &&
		(t.Step == StepPromote || t.Step == StepOldSecondary) {
		return t.To
	}
	return st.g.Status.Primary
}

// stalePrimary returns the stale member and the legitimate one when exactly two members report
// PRIMARY and the recorded generation proves which one is legitimate: the one the operator
// promoted (generation > 0) is one of them and its epoch is higher than the other's. Otherwise "".
func (st *state) stalePrimary(prims []string) (string, string) {
	g := st.g
	rec := st.legitimatePrimary()
	if g.Status.Generation == 0 || rec == "" || !contains(prims, rec) || len(prims) != 2 {
		return "", ""
	}
	seqOf := func(m string) (uint64, bool) {
		if s := st.snaps[m]; s != nil && s.Groups[st.ag] != nil {
			return epoch(s.Groups[st.ag].Sequence)
		}
		return 0, false
	}
	recEpoch, ok := seqOf(rec)
	if !ok {
		return "", ""
	}
	for _, p := range prims {
		if p == rec {
			continue
		}
		e, ok := seqOf(p)
		if !ok || e >= recEpoch {
			return "", ""
		}
		return p, rec
	}
	return "", ""
}

// startDemoteStale records the recovery (generation + 1, persisted before the statement, with the
// legitimate primary recorded), then takes the returned old primary OFFLINE. A planned move whose
// promotion left the old primary PRIMARY (a FAILOVER that did not demote, as in the 2026-10-01
// incident; a person can still run FAILOVER by hand) ends here: its target is the legitimate primary.
func (r *Reconciler) startDemoteStale(ctx context.Context, st *state, stale, legit string) (time.Duration, error) {
	g := st.g
	if t := g.Status.Transition; t != nil && t.Kind == KindPlannedMove {
		msg := fmt.Sprintf("%s -> %s: %s was promoted (higher epoch) but %s still reports PRIMARY; the client address is withdrawn, the move ends and %s is demoted by the returned-primary recovery", t.From, t.To, t.To, stale, stale)
		setCond(g, CondMove, metav1.ConditionFalse, "OldPrimaryNotDemoted", msg)
		r.event(g, corev1.EventTypeWarning, "PlannedMoveOldPrimaryNotDemoted", msg)
	}
	g.Status.Primary, g.Status.PrimaryPod = legit, instanceset.PodName(st.set, legit)
	if err := r.bump(ctx, st, sqlv1alpha1.GroupTransition{Kind: KindDemoteStale, From: stale, To: legit, Step: StepStaleOffline,
		Reason: "returned old primary under a lower epoch"}); err != nil {
		return 0, err
	}
	if err := r.clearMoveAnnotations(ctx, st); err != nil {
		return 0, err
	}
	r.event(g, corev1.EventTypeWarning, "StalePrimaryReturned", fmt.Sprintf("%s reports PRIMARY under an older epoch than %s (the legitimate primary); taking %s OFFLINE", stale, legit, stale))
	_ = r.exec(ctx, st, stale, OfflineSQL(st.ag))
	return 2 * time.Second, nil
}

// continueDemoteStale: OFFLINE took effect -> SET ROLE (retried through 41104) -> the
// re-synchronization ladder (wait, RESUME, verify, rounds, guarded re-seed) -> verified
// SYNCHRONIZED from the legitimate primary. Every step is persisted before its statement and judged
// from the members' observed state.
func (r *Reconciler) continueDemoteStale(ctx context.Context, st *state) (time.Duration, error) {
	g := st.g
	t := *g.Status.Transition
	stale, prim := t.From, t.To
	roles := st.localRoles()
	age := r.stepAge(&t)
	next := func(step string) error {
		t.Step = step
		t.StepStartedAt = nil
		return r.persistTransition(ctx, st, &t)
	}
	done := func(msg string) (time.Duration, error) {
		r.event(g, corev1.EventTypeNormal, "StalePrimaryDemoted", msg)
		return time.Second, r.persistTransition(ctx, st, nil)
	}
	if roles[prim] != rolePRIMARY {
		if _, ok := st.snaps[prim]; ok {
			return r.block(st, "StaleDemotionStalled", fmt.Sprintf("the recorded primary %s no longer reports PRIMARY while %s is being demoted; nothing more is sent. %s", prim, stale, manualRecovery(st, "")))
		}
		return 5 * time.Second, nil
	}
	switch t.Step {
	case StepStaleOffline:
		switch roles[stale] {
		case rolePRIMARY:
			if age > offlineTimeout {
				return r.block(st, "StaleDemotionStalled", fmt.Sprintf("%s is still PRIMARY %s after OFFLINE; the client address stays withdrawn. %s", stale, offlineTimeout, manualRecovery(st, prim)))
			}
			_ = r.exec(ctx, st, stale, OfflineSQL(st.ag))
			return 2 * time.Second, nil
		case "":
			if _, ok := st.snaps[stale]; ok {
				return done(stale + " no longer holds the group")
			}
			return 5 * time.Second, nil
		}
		if err := next(StepStaleSetRole); err != nil {
			return 0, err
		}
		return time.Second, nil
	case StepStaleSetRole:
		if _, ok := st.snaps[stale]; !ok {
			return 5 * time.Second, nil
		}
		if roles[stale] == rolePRIMARY {
			return r.block(st, "StaleDemotionStalled", stale+" reports PRIMARY again after OFFLINE; nothing more is sent. "+manualRecovery(st, prim))
		}
		if err := r.exec(ctx, st, stale, SetRoleSecondarySQL(st.ag)); err != nil {
			if age > staleSetRoleTimeout {
				return r.block(st, "StaleDemotionStalled", fmt.Sprintf("SET ROLE = SECONDARY on %s still refused after %s (%s). %s", stale, staleSetRoleTimeout, err, manualRecovery(st, prim)))
			}
			setCond(g, CondJoinWaiting, metav1.ConditionTrue, "StaleSetRoleRetry", fmt.Sprintf("SET ROLE = SECONDARY on %s refused for now (%s); retried until %s after OFFLINE", stale, err, staleSetRoleTimeout))
			return 3 * time.Second, nil
		}
		// SET ROLE accepted: an immediate RESUME (back to back worked on a returned old primary,
		// 16 s after OFFLINE), then the ladder: wait, RESUME, verify, rounds, re-seed (ladder.go).
		now := metav1.NewTime(r.now())
		t.Remedies = []sqlv1alpha1.ReplicaRemedy{{Member: stale, Rung: RungSetRole, RungStartedAt: &now}}
		if err := next(StepStaleResync); err != nil {
			return 0, err
		}
		_ = r.exec(ctx, st, stale, ResumeSQL(g.Spec.DatabaseName))
		return ResumeWait, nil
	case StepStaleResync:
		ri, ok := st.followerState(prim, stale)
		if ok && synchronized(ri) {
			return done(fmt.Sprintf("%s demoted and SYNCHRONIZED again as seen from %s", stale, prim))
		}
		lr := &ladderResult{}
		idx := slices.IndexFunc(t.Remedies, func(x sqlv1alpha1.ReplicaRemedy) bool { return x.Member == stale })
		var err error
		switch {
		case !ok || st.snaps[stale] == nil || ri.Connected != connCONNECTED:
			lr.notes = append(lr.notes, stale+": not reachable from "+prim)
		case idx >= 0 && isRejoin(t.Remedies[idx].Rung):
			r.rejoinStep(ctx, st, &t, idx, lr)
		default:
			err = r.rung(ctx, st, &t, stale, idx, lr)
		}
		if err != nil {
			return 0, err
		}
		if err := r.persistTransition(ctx, st, &t); err != nil {
			return 0, err
		}
		if lr.seeding {
			if err := r.syncSeeding(ctx, st); err != nil {
				return 0, err
			}
		}
		if lr.sent {
			r.refresh(ctx, st)
			if ri, ok := st.followerState(prim, stale); ok && synchronized(ri) {
				return done(fmt.Sprintf("%s demoted and SYNCHRONIZED again as seen from %s", stale, prim))
			}
		}
		if lr.blockReason != "" {
			return r.block(st, lr.blockReason, lr.blockMsg)
		}
		if lr.progress || age <= resyncTimeout {
			setCond(g, CondJoinWaiting, metav1.ConditionTrue, "StaleResync", strings.Join(lr.notes, "; "))
			if lr.next > 0 {
				return lr.next, nil
			}
			return 2 * time.Second, nil
		}
		setCond(g, CondJoinWaiting, metav1.ConditionTrue, "StaleResyncPending", fmt.Sprintf(
			"%s is SECONDARY again but %s does not show it SYNCHRONIZED (%s/%s suspended=%v): %s; a person checks it: SET (ROLE = SECONDARY), wait about 5 s, then ALTER DATABASE %s SET HADR RESUME on %s",
			stale, prim, ri.Connected, ri.SyncState, ri.Suspended, strings.Join(lr.notes, "; "), quoteName(g.Spec.DatabaseName), stale))
		return 30 * time.Second, nil
	}
	return r.block(st, "StaleDemotionStalled", "unknown step "+t.Step+"; "+manualRecovery(st, prim))
}

// stalePrimaryText is the part of the TwoPrimaries message that says what a person does.
func stalePrimaryText(st *state, prims []string) string {
	epochs := make([]string, 0, len(prims))
	for _, p := range prims {
		e := "unreadable"
		if s := st.snaps[p]; s != nil && s.Groups[st.ag] != nil {
			if n, ok := epoch(s.Groups[st.ag].Sequence); ok {
				e = strconv.FormatUint(n, 10)
			}
		}
		epochs = append(epochs, p+" epoch "+e)
	}
	return fmt.Sprintf("Members %s all report PRIMARY (%s) and the recorded generation does not prove which one is legitimate "+
		"(a non-forced FAILOVER run by hand can leave two PRIMARY replicas: SQLOP-8 run 44233465469). "+
		"A person decides which one keeps the writes (normally the higher epoch); on the other: %sALTER AVAILABILITY GROUP %s OFFLINE; wait about 20 s "+
		"(SET ROLE is refused with 41104 for some seconds after OFFLINE: retry), then SET (ROLE = SECONDARY), wait about 5 s, then "+
		"ALTER DATABASE %s SET HADR RESUME (back to back, RESUME does nothing); verify on the remaining primary that it is CONNECTED, SYNCHRONIZED and not suspended",
		strings.Join(prims, ", "), strings.Join(epochs, ", "), strings.ReplaceAll(externalCluster, "\n", " "), quoteName(st.ag), quoteName(st.g.Spec.DatabaseName))
}
