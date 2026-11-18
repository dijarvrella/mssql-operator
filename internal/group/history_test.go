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

// Review of PR #32, point 3 gap: a primary change the operator did not see (a manual failover A -> B
// and back while it was down or Blocked) must not leave the history counted as complete.

import (
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
)

// Unit: an epoch change no operator step explains clears primaryHistoryKnown, records why and when,
// and observation never sets it back.
func TestUnexplainedEpochChangeLosesTheHistory(t *testing.T) {
	st := unitState(t)
	st.g.Status.PrimaryHistoryKnown = true
	st.g.Status.SequenceNumber = "4294967297" // epoch 1
	at := time.Date(2026, 11, 18, 3, 0, 0, 0, time.UTC)
	st.epochWatch("12884901889", at) // epoch 3, same recorded primary: A -> B -> A unseen
	if st.g.Status.PrimaryHistoryKnown || !strings.Contains(st.g.Status.PrimaryHistoryLost, "epoch 1 -> 3") || !strings.Contains(st.g.Status.PrimaryHistoryLost, "2026-11-18T03:00:00Z") {
		t.Fatalf("history no longer known, with why and when: %v %q", st.g.Status.PrimaryHistoryKnown, st.g.Status.PrimaryHistoryLost)
	}
	st.observePrimary()
	if st.g.Status.PrimaryHistoryKnown {
		t.Fatalf("observation never sets it back")
	}
	if known, _, _ := st.memberHistory("a"); known {
		t.Fatalf("every member may have been primary now")
	}
	if ok, _ := accept4326ByPosition("1100", "900", false, false, ""); ok {
		t.Fatalf("4326 by position is refused with the history lost")
	}
}

// Unit (review of PR #33, point a): only the operator's own promotion, persisted as sent without an
// error, explains an epoch change, and only of exactly one epoch, to the member it promoted. An
// open transition of any other kind, a promotion whose statement failed, a jump of two, a new
// generation, or another member PRIMARY under the new epoch all lose the history.
func TestOnlyTheSentPromotionExplainsOneEpoch(t *testing.T) {
	const e1, e2, e3 = "4294967297", "8589934593", "12884901889" // epochs 1, 2, 3
	one := int64(1)
	for _, c := range []struct {
		name     string
		kind     string
		sent     *int64
		primary  string // member observed PRIMARY under the new epoch
		seq      string
		generate bool
		keep     bool
	}{
		{"promotion sent, +1, the target", KindPlannedMove, &one, "c", e2, false, true},
		{"promotion sent, +2", KindPlannedMove, &one, "c", e3, false, false},
		{"promotion recorded, statement failed", KindPlannedMove, nil, "c", e2, false, false},
		{"promotion sent, another member primary", KindPlannedMove, &one, "a", e2, false, false},
		{"a Join transition open", KindJoin, nil, "c", e2, false, false},
		{"a RequiredChange transition open", KindRequiredChange, nil, "c", e2, false, false},
		{"a new generation only", "", nil, "c", e2, true, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			st := unitState(t) // b is the recorded primary
			st.g.Status.Primary = "b"
			st.g.Status.PrimaryHistoryKnown = true
			st.g.Status.SequenceNumber = e1
			if c.kind != "" {
				st.g.Status.Transition = &sqlv1alpha1.GroupTransition{Kind: c.kind, From: "b", To: "c", Step: StepResync, PromoteSentEpoch: c.sent}
				st.orig.Status.Transition = st.g.Status.Transition.DeepCopy()
			}
			if c.generate {
				st.g.Status.Generation++
			}
			gi := st.snaps[c.primary].Groups[st.ag]
			gi.LocalRole, gi.Sequence = rolePRIMARY, c.seq
			st.epochWatch(c.seq, time.Now())
			if st.g.Status.PrimaryHistoryKnown != c.keep {
				t.Fatalf("history known %v, want %v (%q)", st.g.Status.PrimaryHistoryKnown, c.keep, st.g.Status.PrimaryHistoryLost)
			}
		})
	}
}

// Envtest (review of PR #33, point a): a manual failover b -> a and back to b while a planned move
// b -> c sits Blocked (b unreadable after OFFLINE, nothing promoted): the open transition does not
// explain it; the history is lost.
func TestFailoverAndBackDuringBlockedMove(t *testing.T) {
	h := newHarness(t, "")
	h.r.StepsPerReconcile = 1 // observe each step of the move
	ag := h.healthyThree()
	h.setPlannedMoves()
	h.annotate(AnnotationMovePrimaryTo, "c")
	h.reconcileN("g", 2) // start + OFFLINE
	if tr := h.group("g").Status.Transition; tr == nil || tr.Step != StepOffline {
		t.Fatalf("setup: OFFLINE recorded: %+v", tr)
	}
	h.down(ipB, true)
	h.now = h.now.Add(10 * offlineTimeout)
	h.reconcileN("g", 5)
	g := h.group("g")
	if !blocked(g, "OldPrimaryUnobserved") || g.Status.Transition == nil {
		t.Fatalf("setup: the move sits Blocked with its transition: %+v %+v", g.Status.Transition, cond(g, CondBlocked))
	}
	if !g.Status.PrimaryHistoryKnown {
		t.Fatalf("setup: the history is still known: %q", g.Status.PrimaryHistoryLost)
	}
	b := h.fake.byHost[ipB]
	h.fake.mu.Lock()
	b.down = false
	b.ags[ag].role = rolePRIMARY
	b.ags[ag].seq += 2 << 32 // b -> a (epoch +1) and back a -> b (epoch +1) by hand
	h.fake.mu.Unlock()
	h.reconcile("g")
	g = h.group("g")
	if g.Status.PrimaryHistoryKnown || g.Status.PrimaryHistoryLost == "" {
		t.Fatalf("a Blocked move does not explain a manual failover and back: %v %q", g.Status.PrimaryHistoryKnown, g.Status.PrimaryHistoryLost)
	}
}

// Envtest (review of PR #33, point b): the first pass after a restart with a jump of two epochs
// already drives with the history lost (the check runs before drive, not only in summarize).
func TestFirstPassAfterRestartSeesTheLostHistory(t *testing.T) {
	h := newHarness(t, "")
	ag := h.healthyThree()
	if !h.group("g").Status.PrimaryHistoryKnown {
		t.Fatalf("setup: a group this version created has a known history")
	}
	// the operator restarts: a new reconciler with empty caches; meanwhile b -> a -> b by hand
	h.cache = &SnapshotCache{Observer: h.fake, TTL: time.Nanosecond, Now: func() time.Time { return time.Now() }}
	h.r = &Reconciler{Client: k8sClient, Snapshots: h.cache, Exec: h.fake, Query: h.fake, Recorder: h.rec, Now: h.r.Now, ResyncSettle: h.r.ResyncSettle}
	h.fake.byHost[ipB].ags[ag].seq += 2 << 32
	seen := []bool{}
	h.r.beforeDrive = func(st *state) { seen = append(seen, st.g.Status.PrimaryHistoryKnown) }
	h.reconcile("g")
	if len(seen) != 1 || seen[0] {
		t.Fatalf("drive in the first pass must see the history lost: %v", seen)
	}
	if g := h.group("g"); g.Status.PrimaryHistoryKnown || !strings.Contains(g.Status.PrimaryHistoryLost, "epoch") {
		t.Fatalf("history lost, with why: %v %q", g.Status.PrimaryHistoryKnown, g.Status.PrimaryHistoryLost)
	}
}

// Envtest: a manual failover b -> a and back to b while the operator was down: only the epoch
// shows it; the history is lost.
func TestFailoverAndBackWhileOperatorDown(t *testing.T) {
	h := newHarness(t, "")
	ag := h.healthyThree()
	if g := h.group("g"); !g.Status.PrimaryHistoryKnown {
		t.Fatalf("setup: a group this version created has a known history")
	}
	h.fake.byHost[ipB].ags[ag].seq += 2 << 32 // b -> a (epoch +1), a -> b (epoch +1), unseen
	h.reconcileN("g", 2)
	g := h.group("g")
	if g.Status.PrimaryHistoryKnown || g.Status.PrimaryHistoryLost == "" {
		t.Fatalf("history lost: %v %q", g.Status.PrimaryHistoryKnown, g.Status.PrimaryHistoryLost)
	}
	if c := cond(g, CondEpochChanged); c == nil || c.Status != metav1.ConditionTrue {
		t.Fatalf("EpochChanged: %+v", c)
	}
}

// Envtest: the same while the operator sat Blocked on PrimaryClaimedElsewhere (the recorded primary b
// unreadable, a PRIMARY), then b back as PRIMARY: a was primary meanwhile; the history is lost.
func TestFailoverAndBackWhileBlocked(t *testing.T) {
	h := newHarness(t, "")
	ag := h.healthyThree()
	b, a := h.fake.byHost[ipB], h.fake.byHost[ipA]
	b.down = true
	a.ags[ag].role, a.ags[ag].seq = rolePRIMARY, b.ags[ag].seq+1<<32
	h.reconcileN("g", 2)
	if c := cond(h.group("g"), CondBlocked); c == nil || c.Reason != "PrimaryClaimedElsewhere" {
		t.Fatalf("setup: Blocked PrimaryClaimedElsewhere: %+v", c)
	}
	a.ags[ag].role = roleSECONDARY
	b.down = false
	b.ags[ag].seq = a.ags[ag].seq + 1<<32 // failed back to b
	h.reconcileN("g", 2)
	g := h.group("g")
	if g.Status.PrimaryHistoryKnown || g.Status.PrimaryHistoryLost == "" {
		t.Fatalf("a was primary while the operator was Blocked: history lost: %v %q", g.Status.PrimaryHistoryKnown, g.Status.PrimaryHistoryLost)
	}
}
