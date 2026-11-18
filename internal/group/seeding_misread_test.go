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
