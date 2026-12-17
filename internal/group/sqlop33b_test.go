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
	"testing"
	"time"
)

// SQLOP-33: the third copy (SYNCHRONIZED on the primary, so it is compared after OFFLINE) does not
// answer its check. Sending OFFLINE then would leave the group without a primary and without an
// address until that copy answers: nothing may be sent.
func TestEnvSQLOP33MoveWaitsForAnUnreadableCandidate(t *testing.T) {
	h := newHarness(t, "")
	h.tick = 3 * time.Second
	h.healthyThree()
	h.setPlannedMoves()
	h.fake.mu.Lock()
	h.fake.byHost[ipA].contended = true
	h.fake.mu.Unlock()
	h.annotate(AnnotationMovePrimaryTo, "c")
	h.reconcileN("g", 40)
	g := h.group("g")
	t.Logf("phase %s primary %s endpoint %q transition %+v", g.Status.Phase, g.Status.Primary, g.Status.EndpointTarget, g.Status.Transition)
	t.Logf("blocked %+v", cond(g, CondBlocked))
	if n := countOf(h.fake.kinds(ipB), kOffline); n != 0 {
		t.Fatalf("OFFLINE sent %d time(s) while candidate a cannot be read", n)
	}
	h.fake.mu.Lock()
	h.fake.byHost[ipA].contended = false
	h.fake.mu.Unlock()
	h.reconcileN("g", 40)
	if g = h.group("g"); g.Status.Primary != "c" || g.Status.Transition != nil {
		t.Fatalf("the request is kept and runs once a answers: primary %s, transition %+v", g.Status.Primary, g.Status.Transition)
	}
}
