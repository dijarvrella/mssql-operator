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

// Run 44284994153 (T01 on real SQL Server, operator code bf0f346): after the operator's FORCE on b,
// b showed a and c SUSPEND_FROM_PARTNER and the operator sent nothing for two minutes, then ended
// WritesRefused. b's automatic seeding view kept open rows toward a and c; the snapshot read any open
// row as "seeding to that replica", and the ladder sends nothing to a replica it believes is seeding.

import (
	"strings"
	"testing"
	"time"
)

// The fake keeps a stale open seeding row on the new primary toward the old secondaries after FORCE
// (the worst case: its state still reads SEEDING). The move must resynchronize them anyway and end
// Done with writes accepted, never WritesRefused on a belief alone.
func TestStaleSeedingRowAfterForceDoesNotStallTheMove(t *testing.T) {
	for _, state := range []string{"SEEDING", "CHECK_IF_SEEDING_NEEDED"} {
		t.Run(state, func(t *testing.T) {
			h := newHarness(t, "")
			h.tick = 3 * time.Second
			ag := h.healthyThree()
			h.setPlannedMoves()
			h.fake.staleSeedingAfterForce, h.fake.staleSeedingState = true, state
			h.annotate(AnnotationMovePrimaryTo, "c")
			h.reconcileN("g", 60)
			g := h.group("g")
			if c := cond(g, CondMove); c == nil || c.Reason != "Done" {
				t.Fatalf("the move ends Done, not on a seeding belief: %+v %+v", c, cond(g, CondBlocked))
			}
			for _, ip := range []string{ipA, ipB} {
				if countOf(h.fake.kinds(ip), kSetRole) == 0 || countOf(h.fake.kinds(ip), kResume) == 0 {
					t.Fatalf("%s gets SET ROLE and RESUME: %v", ip, h.fake.kinds(ip))
				}
			}
			if err := h.fake.tryWrite(ag); err != nil {
				t.Fatalf("writes accepted: %v", err)
			}
			if c := cond(g, CondBlocked); c != nil && strings.Contains(c.Reason, ReasonWritesRefused) {
				t.Fatalf("never WritesRefused: %+v", c)
			}
		})
	}
}

// Unit: "seeding" means a running seeding toward the member's CURRENT incarnation: an open row in a
// running state that started after the operator last joined it; a row in another state, or one from
// before the last join, is not.
func TestSeedingNowIsTheCurrentIncarnation(t *testing.T) {
	st := unitState(t) // b is the primary
	joined := time.Date(2026, 11, 18, 10, 0, 0, 0, time.UTC)
	st.recordJoin("a", joined)
	gi := st.snaps["b"].Groups[st.ag]
	pod := func(m string) string { return podOf(st, m) }
	for _, c := range []struct {
		name string
		row  *SeedingInfo
		want bool
	}{
		{"no row", nil, false},
		{"running, after the join", &SeedingInfo{State: "SEEDING", StartUTC: joined.Add(time.Second)}, true},
		{"waiting state", &SeedingInfo{State: "CHECK_IF_SEEDING_NEEDED", StartUTC: joined.Add(time.Second)}, false},
		{"running, an earlier incarnation", &SeedingInfo{State: "SEEDING", StartUTC: joined.Add(-time.Hour)}, false},
	} {
		gi.Seeding = map[string]SeedingInfo{}
		if c.row != nil {
			gi.Seeding[pod("a")] = *c.row
		}
		if got := st.seedingNow("b", "a"); got != c.want {
			t.Errorf("%s: %v, want %v", c.name, got, c.want)
		}
	}
}

// Unit: after the operator's own promotion, a seeding belief is not kept beyond the distrust bound
// for a replica the primary shows SUSPEND_FROM_PARTNER, nor for the move's RESOLVING old primary.
func TestSeedingBeliefIsDistrustedAfterOwnPromotion(t *testing.T) {
	st := unitState(t)
	gi := st.snaps["b"].Groups[st.ag]
	gi.Seeding = map[string]SeedingInfo{podOf(st, "c"): {State: "SEEDING", StartUTC: time.Now()}}
	ri := gi.Replicas[podOf(st, "c")]
	ri.Suspended, ri.SuspendReason, ri.SyncState = true, suspendFromPartner, syncNOT
	gi.Replicas[podOf(st, "c")] = ri
	if rc, _ := st.replicaCase("b", "c", "a", false); rc != rcSeeding {
		t.Fatalf("within the bound the belief holds: %d", rc)
	}
	if rc, _ := st.replicaCase("b", "c", "a", true); rc != rcSuspended {
		t.Fatalf("after the bound a SUSPEND_FROM_PARTNER replica goes to the gated path: %d", rc)
	}
}

func podOf(st *state, m string) string { return st.snaps[m].Groups[st.ag].Local().Server }
