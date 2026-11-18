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
)

// Unit: an epoch change no operator step explains clears primaryHistoryKnown, records why and when,
// and observation never sets it back.
func TestUnexplainedEpochChangeLosesTheHistory(t *testing.T) {
	st := unitState(t)
	st.g.Status.PrimaryHistoryKnown = true
	st.orig.Status.SequenceNumber = "4294967297" // epoch 1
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

// Unit: the operator's own step (a transition, or a generation it bumped this pass) explains an
// epoch change and keeps the history.
func TestOwnStepKeepsTheHistory(t *testing.T) {
	st := unitState(t)
	st.g.Status.PrimaryHistoryKnown = true
	st.orig.Status.SequenceNumber = "4294967297"
	st.g.Status.Generation = st.startGeneration + 1
	st.epochWatch("8589934593", time.Now())
	if !st.g.Status.PrimaryHistoryKnown {
		t.Fatalf("an epoch change of the operator's own step keeps the history")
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
