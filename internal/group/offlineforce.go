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
	"time"

	corev1 "k8s.io/api/core/v1"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
)

// The planned move's statement sequence is OFFLINE on the old primary, the LSN check, then
// FORCE_FAILOVER_ALLOW_DATA_LOSS on the target (SQLOP-8 T01: ran on real SQL Server and lost
// nothing). A non-forced FAILOVER was tested and rejected: on a fully SYNCHRONIZED, healthy
// three-replica EXTERNAL group it once demoted the old primary (run 44231864816, TR4) and once left
// two PRIMARY replicas (run 44233465469, RS-F1), with nothing in the DMVs beforehand to tell the two
// apart (docs/design/03-correctness.md 3.5).

// moveRun is one step of a recorded planned move.
type moveRun struct {
	ctx context.Context
	r   *Reconciler
	st  *state
	t   *sqlv1alpha1.GroupTransition
	age time.Duration
	// wait is the age the step's waits are judged by (waitAge): at most the time since this
	// process first worked on the step (SQLOP-50 SC-31/SC-32)
	wait    time.Duration
	roles   map[string]string
	allowed bool
	gateMsg string
}

// next records the next step (persisted before its statement is sent).
func (mv *moveRun) next(ctx context.Context, step string) error {
	mv.t.Step = step
	mv.t.StepStartedAt = nil
	mv.st.observe(mv.t, "step recorded", mv.r.now())
	if err := mv.r.persistTransition(ctx, mv.st, mv.t); err != nil {
		return err
	}
	mv.r.stepRecorded(mv.st)
	return nil
}

// abort ends the move with the old primary; only used while nothing changed roles (before any
// statement, or with the old primary observed PRIMARY). The address is put back on the old primary
// first, in the same pass, and recorded with the cleared transition (SQLOP-49: an abort that left
// the slice empty stranded the group, prod 2026-12-18). A process stop between the two finds the
// move still recorded and aborts again.
func (mv *moveRun) abort(msg string) (time.Duration, error) {
	if mv.t.Step == StepOffline {
		// OFFLINE was recorded and may still run on the server (a slow log, a blocking session):
		// the group is re-read every few seconds for a while, so a late OFFLINE is seen at once
		// (SQLOP-50 SC-35)
		mv.r.recheckFor(mv.st, abortRecheck)
	}
	if err := mv.r.restoreAddress(mv.ctx, mv.st, mv.t.From); err != nil {
		return 0, err
	}
	if mv.r.crashAt != nil && mv.r.crashAt("move:addressRestored") {
		mv.st.crashed = true
		return 0, nil
	}
	if _, err := mv.r.endMove(mv.ctx, mv.st, mv.t.From, ReasonMoveAborted, msg, true); err != nil || mv.st.crashed {
		return 0, err
	}
	if mv.r.crashAt != nil && mv.r.crashAt("move:abortRecorded") {
		mv.st.crashed = true
		return 0, nil
	}
	return mv.r.block(mv.st, "PlannedMoveAborted", msg)
}

// offlineBegin records OFFLINE (with the candidates and the evidence) and sends it.
func offlineBegin(ctx context.Context, mv *moveRun) (time.Duration, error) {
	st, t := mv.st, mv.t
	t.Candidates = st.candidates(t.From, t.To)
	t.Evidence = "before OFFLINE (primary's view of last_hardened_lsn): " + st.primaryViewLSNs(t.From)
	if err := mv.next(ctx, StepOffline); err != nil {
		return 0, err
	}
	mv.r.event(st.g, corev1.EventTypeNormal, "PlannedMoveOffline", t.Evidence)
	_ = mv.r.exec(ctx, st, t.From, OfflineSQL(st.ag))
	mv.r.noteSent(st, t, "OFFLINE", t.From)
	return time.Second, nil
}

// offlineForceStep runs the steps from OFFLINE to the target observed PRIMARY; ok=false when the
// step is not one of them.
func offlineForceStep(ctx context.Context, mv *moveRun) (time.Duration, bool, error) {
	r, st, t := mv.r, mv.st, mv.t
	from, to := t.From, t.To
	next := func(step string) error { return mv.next(ctx, step) }
	switch t.Step {
	case StepOffline:
		switch mv.roles[from] {
		case rolePRIMARY:
			// OFFLINE not in effect (or not sent: a restart between record and send). Nothing
			// changed roles, so aborting is safe; otherwise check the target again and resend.
			if !mv.allowed {
				d, err := mv.abort(mv.gateMsg)
				return d, true, err
			}
			if mv.age > offlineTimeout {
				d, err := mv.abort(fmt.Sprintf("%s is still PRIMARY %s after OFFLINE was recorded; nothing was promoted, the address returns to %s", from, offlineTimeout, from))
				return d, true, err
			}
			if msg := st.targetReady(from, to); msg != "" {
				d, err := mv.abort("check before OFFLINE failed: " + msg + "; " + from + " is still PRIMARY, nothing was promoted")
				return d, true, err
			}
			if r.sentRecently(st, t, "OFFLINE", from) {
				return 2 * time.Second, true, nil
			}
			t.Candidates = st.candidates(from, to)
			// a locked write before the statement: a second instance or a resumed former leader
			// conflicts here instead of sending it too (SQLOP-50 SC-34, SC-78)
			if err := r.resendWrite(ctx, st, t, "OFFLINE resent to "+from+" (still PRIMARY)"); err != nil {
				return 0, true, err
			}
			_ = r.exec(ctx, st, from, OfflineSQL(st.ag))
			r.noteSent(st, t, "OFFLINE", from)
			return 2 * time.Second, true, nil
		case roleRESOLVING, roleSECONDARY:
			d, err := r.promote(ctx, st, t, mv.wait, next)
			return d, true, err
		default:
			if mv.wait > offlineTimeout {
				// no age in the text: a message that changes every pass rewrote the status and
				// emitted an Event on every pass (SQLOP-50 SC-69)
				d, err := r.block(st, "OldPrimaryUnobserved", fmt.Sprintf(
					"OFFLINE was recorded for %s on %s at %s and %s can no longer be read, so it is not known whether OFFLINE took effect; nothing is promoted until %s answers. %s",
					st.ag, from, timeText(t.StepStartedAt), from, from, manualRecovery(st, "")))
				return d, true, err
			}
			return 5 * time.Second, true, nil
		}
	case StepPromote:
		if mv.roles[to] == rolePRIMARY {
			if err := next(StepOldSecondary); err != nil {
				return 0, true, err
			}
			d, err := r.enterResync(ctx, st, to)
			return d, true, err
		}
		if mv.wait > offlineTimeout {
			d, err := r.block(st, "PlannedMoveStalled", fmt.Sprintf(
				"FORCE_FAILOVER_ALLOW_DATA_LOSS was recorded for %s at %s and %s is not PRIMARY (observed %q); OFFLINE was sent to %s; nothing more is sent, and the move goes on once %s reports PRIMARY. %s",
				to, timeText(t.StepStartedAt), to, nz(mv.roles[to], "unobserved"), from, to, manualRecovery(st, to)))
			return d, true, err
		}
		// Not PRIMARY yet: check the LSNs again and resend (FORCE on a non-primary replica). A new
		// leader that finds the step recorded (the FORCE sent or not) gets its own wait before it
		// blocks (SQLOP-50 SC-31).
		d, err := r.promote(ctx, st, t, mv.wait, nil)
		return d, true, err
	case StepOldSecondary:
		d, err := r.enterResync(ctx, st, to)
		return d, true, err
	}
	return 0, false, nil
}
