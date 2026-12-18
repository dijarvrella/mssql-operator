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
	"crypto/sha256"
	"encoding/hex"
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

// Steps of KindDemoteStale: OFFLINE on the stale primary; SET (ROLE = SECONDARY) retried with
// backoff (41104 is expected for some seconds: refused 2 s after OFFLINE, accepted 16 s after in
// the harness, an observation window, not a measured minimum), preferably once the legitimate
// primary shows the stale member CONNECTED, bounded; RESUME; verify from the legitimate primary.
const (
	StepStaleOffline = "StaleOffline"
	StepStaleSetRole = "StaleSetRole"
	StepStaleResync  = "StaleResync"
)

// staleSetRoleTimeout bounds the SET ROLE retries after OFFLINE took effect.
const staleSetRoleTimeout = 60 * time.Second

// staleConnectGrace: SET ROLE is tried without the CONNECTED gate after this long.
const staleConnectGrace = 20 * time.Second

// staleBackoff is the next retry of SET ROLE: 2 s, then 4 s, then 8 s.
func staleBackoff(age time.Duration) time.Duration {
	switch {
	case age < 10*time.Second:
		return 2 * time.Second
	case age < 30*time.Second:
		return 4 * time.Second
	}
	return 8 * time.Second
}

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
	// Before OFFLINE: where the stale primary's own log stands against the fork point (review item
	// 8). OFFLINE stops acknowledgements and destroys nothing; SET ROLE later discards what it
	// hardened beyond the fork, so it is automatic only when it provably holds nothing beyond.
	staleLSN, staleEOL := "", ""
	if s := st.snaps[stale]; s != nil && s.Groups[st.ag] != nil {
		l := s.Groups[st.ag].Local()
		staleLSN, staleEOL = l.LastHardened, l.EndOfLog
	}
	beyond := "unknown"
	switch {
	case staleLSN == "" || g.Status.ForkLSN == "":
	case CompareLSN(staleLSN, g.Status.ForkLSN) > 0:
		beyond = "yes"
	default:
		beyond = "no"
	}
	observed := metav1.NewTime(r.now())
	st.historyEnd(stale, "") // keeps a fork already recorded by the move that replaced it
	st.historyStart(legit)
	if err := r.bump(ctx, st, sqlv1alpha1.GroupTransition{Kind: KindDemoteStale, From: stale, To: legit, Step: StepStaleOffline,
		Reason: "returned old primary under a lower epoch", StaleBeyondFork: beyond, StaleLSN: staleLSN, StaleObservedAt: &observed,
		Evidence: fmt.Sprintf("before OFFLINE: stale %s last_hardened_lsn=%s end_of_log_lsn=%s; fork (the promoted copy before FORCE) %s", stale, nz(staleLSN, "NULL"), nz(staleEOL, "NULL"), nz(g.Status.ForkLSN, "unknown"))}); err != nil {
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
		return 2 * time.Second, nil
	case StepStaleSetRole:
		return r.staleSetRole(ctx, st, &t, age, next)
	case StepStaleResync:
		ri, ok := st.followerState(prim, stale)
		if ok && synchronized(ri) {
			return done(fmt.Sprintf("%s demoted and SYNCHRONIZED again as seen from %s", stale, prim))
		}
		// the ladder's attempts (wait, unguarded RESUME, verify from the legitimate primary, longer
		// waits); once they are used up, normal operation's ladder takes over (rejoin, reporting)
		lr := &ladderResult{}
		if i := st.remedyIndex(stale); i >= 0 && inAttempts(g.Status.Resync[i].Rung) && st.snaps[stale] != nil {
			if err := r.rounds(ctx, st, prim, stale, lr); err != nil {
				return 0, err
			}
			if i := st.remedyIndex(stale); i >= 0 && inAttempts(g.Status.Resync[i].Rung) {
				if lr.next > 0 {
					return lr.next, nil
				}
				return 2 * time.Second, nil
			}
		}
		return done(fmt.Sprintf("%s demoted (SECONDARY); not SYNCHRONIZED yet on %s (%s): handed to the re-synchronization ladder",
			stale, prim, ri.view()))
	}
	return r.block(st, "StaleDemotionStalled", "unknown step "+t.Step+"; "+manualRecovery(st, prim))
}

// staleSetRole: the fork check and the recorded decision (before the statement), then SET ROLE
// retried through 41104, then the ladder's first attempt.
func (r *Reconciler) staleSetRole(ctx context.Context, st *state, tp *sqlv1alpha1.GroupTransition, age time.Duration, next func(string) error) (time.Duration, error) {
	g := st.g
	t := tp
	stale, prim := t.From, t.To
	roles := st.localRoles()
	if _, ok := st.snaps[stale]; !ok {
		return 5 * time.Second, nil
	}
	if roles[stale] == rolePRIMARY {
		return r.block(st, "StaleDemotionStalled", stale+" reports PRIMARY again after OFFLINE; nothing more is sent. "+manualRecovery(st, prim))
	}
	if t.StaleBeyondFork != "no" {
		if t.StaleDecisionID == "" {
			// published with the evidence; only this exact value is ever honoured
			t.StaleDecisionID = staleDecisionID(stale, t.Generation, g.Status.ForkLSN, t.StaleLSN, t.StaleObservedAt)
			if err := r.persistTransition(ctx, st, t); err != nil {
				return 0, err
			}
		}
		honoured := g.Status.StaleDecisionID != "" && g.Status.StaleDecisionID == t.StaleDecisionID
		if !honoured && g.Annotations[AnnotationDiscardStaleWrites] != t.StaleDecisionID {
			return r.block(st, reasonStaleHoldsBeyondFork, fmt.Sprintf(
				"%s is OFFLINE (it acknowledges nothing) but it %s log beyond the fork: %s. SET (ROLE = SECONDARY) would discard it, so nothing more is sent. "+
					"A person saves what is needed from %s, then records the decision by annotating this group %s=%s (this id names the member, generation %d, fork LSN %s, its last_hardened_lsn %s read at %s; any other value is refused); the operator then sends SET ROLE and the gated RESUME",
				stale, map[string]string{"yes": "holds", "unknown": "may hold (the positions cannot be read)"}[t.StaleBeyondFork], t.Evidence, stale,
				AnnotationDiscardStaleWrites, t.StaleDecisionID, t.Generation, nz(g.Status.ForkLSN, "unknown"), nz(t.StaleLSN, "NULL"), timeText(t.StaleObservedAt)))
		}
		if !honoured {
			if r.crashAt != nil && r.crashAt("beforeStaleDecisionSaved") {
				return time.Second, nil
			}
			// review point 2: the honoured decision (id, value, time, positions) is written with
			// the locked status write BEFORE the SET ROLE, with the step; after a crash the next
			// pass finds it and sends the SET ROLE, and the annotation is never "refused" for it
			g.Status.StaleDecisionID = t.StaleDecisionID
			g.Status.StaleDecision = fmt.Sprintf("%s=%s honoured at %s: SET ROLE on %s discards what it held beyond the fork; %s",
				AnnotationDiscardStaleWrites, t.StaleDecisionID, r.now().UTC().Format(time.RFC3339), stale, t.Evidence)
			if err := r.persistTransition(ctx, st, t); err != nil {
				return 0, err
			}
			r.event(g, corev1.EventTypeWarning, "StaleWritesDiscarded", g.Status.StaleDecision)
			if r.crashAt != nil && r.crashAt("afterStaleDecisionSaved") {
				return time.Second, nil
			}
		}
	}
	if ri, ok := st.followerState(prim, stale); (!ok || ri.Connected != connCONNECTED) && age < staleConnectGrace {
		setCond(g, CondJoinWaiting, metav1.ConditionTrue, "StaleSetRoleWait", fmt.Sprintf("waiting for %s to show %s CONNECTED before SET ROLE (at most %s)", prim, stale, staleConnectGrace))
		return 2 * time.Second, nil
	}
	if last := lastObservation(t, staleStalledLabel); age > staleSetRoleTimeout && !last.IsZero() && r.now().Sub(last) < staleStalledRetryEvery {
		// the retries are used up: SET ROLE is tried again at most once per staleStalledRetryEvery
		// (SQLOP-50 SC-58: the Blocked condition was cleared by the next pass, which sent SET ROLE
		// again, about one 41104 a minute for as long as it lasted)
		return r.block(st, "StaleDemotionStalled", fmt.Sprintf(
			"SET ROLE = SECONDARY on %s was refused for %s after OFFLINE took effect (last refusal at %s); it is tried again at most once every %s. %s. %s",
			stale, staleSetRoleTimeout, last.UTC().Format(time.RFC3339), staleStalledRetryEvery, sequenceText(st, []string{stale, prim}), manualRecovery(st, prim)))
	}
	if err := r.exec(ctx, st, stale, SetRoleSecondarySQL(st.ag)); err != nil {
		if age > staleSetRoleTimeout {
			if err := r.resendWrite(ctx, st, t, staleStalledLabel+" ("+err.Error()+")"); err != nil {
				return 0, err
			}
			return r.block(st, "StaleDemotionStalled", fmt.Sprintf("SET ROLE = SECONDARY on %s still refused %s after OFFLINE took effect (%s); it is tried again at most once every %s. %s. %s",
				stale, staleSetRoleTimeout, err, staleStalledRetryEvery, sequenceText(st, []string{stale, prim}), manualRecovery(st, prim)))
		}
		setCond(g, CondJoinWaiting, metav1.ConditionTrue, "StaleSetRoleRetry", fmt.Sprintf("SET ROLE = SECONDARY on %s refused for now (%s); retried with backoff for %s", stale, err, staleSetRoleTimeout))
		return staleBackoff(age), nil
	}
	if r.crashAt != nil && r.crashAt("afterStaleSetRole") {
		return time.Second, nil
	}
	// SET ROLE accepted: the ladder's attempt 1 awaits the end of recovery and the primary's
	// suspension before its RESUME (run 44246701128), saved with the step.
	now := metav1.NewTime(r.now())
	if i := st.remedyIndex(stale); i >= 0 {
		g.Status.Resync = slices.Delete(g.Status.Resync, i, i+1)
	}
	g.Status.Resync = append(g.Status.Resync, sqlv1alpha1.ReplicaRemedy{Member: stale, Rung: RungAwait, RungStartedAt: &now})
	if err := next(StepStaleResync); err != nil {
		return 0, err
	}
	if _, ok := g.Annotations[AnnotationDiscardStaleWrites]; ok {
		if err := r.dropAnnotations(ctx, st, AnnotationDiscardStaleWrites); err != nil { // used
			return 0, err
		}
	}
	return time.Second, nil
}

// staleStalledLabel marks, in the DemoteStale transition's observations, a SET ROLE whose
// retries were used up.
const staleStalledLabel = "SET ROLE stalled"

// sequenceText reads, for each member, its epoch, its full sequence_number and its own
// last_hardened_lsn / end_of_log_lsn: which copy holds more log (SQLOP-50 SC-26, SC-44, SC-58).
func sequenceText(st *state, ms []string) string {
	parts := make([]string, 0, len(ms))
	for _, p := range ms {
		s := st.snaps[p]
		if s == nil || s.Groups[st.ag] == nil {
			parts = append(parts, p+" unreadable")
			continue
		}
		gi := s.Groups[st.ag]
		e := "unreadable"
		if n, ok := epoch(gi.Sequence); ok {
			e = strconv.FormatUint(n, 10)
		}
		l := gi.Local()
		parts = append(parts, fmt.Sprintf("%s epoch %s (sequence_number %s, last_hardened_lsn %s, end_of_log_lsn %s)",
			p, e, nz(gi.Sequence, sqlNULL), nz(l.LastHardened, sqlNULL), nz(l.EndOfLog, sqlNULL)))
	}
	return strings.Join(parts, "; ")
}

// stalePrimaryText is the part of the TwoPrimaries message that says what a person does.
func stalePrimaryText(st *state, prims []string) string {
	epochs := []string{sequenceText(st, prims)}
	return fmt.Sprintf("Members %s all report PRIMARY (%s) and the recorded generation does not prove which one is legitimate "+
		"(a non-forced FAILOVER run by hand can leave two PRIMARY replicas: SQLOP-8 run 44233465469). "+
		"A person decides which one keeps the writes (normally the higher epoch); on the other: %sALTER AVAILABILITY GROUP %s OFFLINE; wait about 16 s "+
		"(SET ROLE is refused with 41104 for some seconds after OFFLINE: retry), then SET (ROLE = SECONDARY), wait until its recovery completed and the remaining primary shows it suspended, then "+
		"ALTER DATABASE %s SET HADR RESUME (back to back, RESUME does nothing); verify on the remaining primary that it is CONNECTED, SYNCHRONIZED and not suspended",
		strings.Join(prims, ", "), strings.Join(epochs, ", "), strings.ReplaceAll(externalCluster, "\n", " "), quoteName(st.ag), quoteName(st.g.Spec.DatabaseName))
}

// reasonStaleHoldsBeyondFork: a returned stale primary holds (or may hold) log beyond the fork.
const reasonStaleHoldsBeyondFork = "StaleHoldsBeyondFork"

// staleDecisionID binds a discard-stale-writes decision to one event: the member, the DemoteStale
// transition's generation, the fork LSN, the stale primary's last_hardened_lsn and when it was read.
func staleDecisionID(member string, generation int64, forkLSN, staleLSN string, observed *metav1.Time) string {
	sum := sha256.Sum256(fmt.Appendf(nil, "%s|%d|%s|%s|%s", member, generation, forkLSN, staleLSN, timeText(observed)))
	return hex.EncodeToString(sum[:8])
}

func timeText(t *metav1.Time) string {
	if t == nil {
		return "unknown"
	}
	return t.UTC().Format(time.RFC3339)
}

// checkDiscardAnnotation refuses (and removes) a discard-stale-writes annotation that does not
// quote the published decision id of a StaleHoldsBeyondFork recorded now: set in advance, left
// over, or wrong, it is never honoured later. true when the annotation was removed.
func (r *Reconciler) checkDiscardAnnotation(ctx context.Context, st *state) (bool, error) {
	g := st.g
	v, ok := g.Annotations[AnnotationDiscardStaleWrites]
	if !ok {
		return false, nil
	}
	t := g.Status.Transition
	if t != nil && t.Kind == KindDemoteStale && t.Step == StepStaleSetRole && t.StaleBeyondFork != "no" && t.StaleDecisionID != "" && v == t.StaleDecisionID {
		return false, nil // the published id of the decision pending now: honoured by the step
	}
	if v != "" && v == g.Status.StaleDecisionID {
		// a decision already honoured (recorded before its SET ROLE): the annotation is used up,
		// removed without calling it refused
		r.event(g, corev1.EventTypeNormal, "StaleDecisionAnnotationRemoved", fmt.Sprintf("annotation %s=%s removed: that decision was honoured (%s)", AnnotationDiscardStaleWrites, v, g.Status.StaleDecision))
		return true, r.dropAnnotations(ctx, st, AnnotationDiscardStaleWrites)
	}
	why := "no StaleHoldsBeyondFork decision is pending"
	if t != nil && t.Kind == KindDemoteStale && t.StaleDecisionID != "" {
		why = "it does not match the published decision id " + t.StaleDecisionID
	}
	msg := fmt.Sprintf("annotation %s=%q refused and removed at %s: %s; it is never honoured later", AnnotationDiscardStaleWrites, v, r.now().UTC().Format(time.RFC3339), why)
	setCond(g, CondStaleDecisionRefused, metav1.ConditionTrue, "Refused", msg)
	r.event(g, corev1.EventTypeWarning, "StaleDecisionRefused", msg)
	return true, r.dropAnnotations(ctx, st, AnnotationDiscardStaleWrites)
}
