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
	"strings"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

func TestPromotableNeedsSynchronousMode(t *testing.T) {
	ri := ReplicaInfo{Role: roleSECONDARY, Connected: connCONNECTED, SyncState: stateSYNCED, Mode: modeSync}
	if !promotable(ri) {
		t.Fatal("a SYNCHRONIZED synchronous copy is promotable")
	}
	for _, mode := range []string{modeAsync, ""} {
		ri.Mode = mode
		if promotable(ri) {
			t.Errorf("mode %q must not be promotable, whatever the copy's state says", mode)
		}
	}
	if !strings.Contains(SnapshotSQL, "ar.availability_mode_desc") {
		t.Error("the member check does not read the availability mode")
	}
}

func TestCommitPathVerdicts(t *testing.T) {
	for name, c := range map[string]struct {
		cp               commitPath
		covered, healthy bool
	}{
		"no async copy":                    {commitPath{synced: []string{"a", "c"}, required: 1}, false, false},
		"async, standby synchronized":      {commitPath{async: []string{"b"}, synced: []string{"c"}, required: 1}, true, true},
		"async suspended":                  {commitPath{async: []string{"b"}, lagging: []string{"b"}, synced: []string{"c"}, required: 1}, true, false},
		"async, standby behind":            {commitPath{async: []string{"b"}, behind: 1, required: 1}, false, false},
		"async, one standby of two behind": {commitPath{async: []string{"b"}, synced: []string{"c"}, behind: 1, required: 1}, false, false},
		"all async, REQUIRED 0":            {commitPath{async: []string{"b", "c"}}, false, false},
		"fewer than REQUIRED":              {commitPath{async: []string{"b"}, synced: []string{"c"}, required: 2}, false, false},
	} {
		if c.cp.covered() != c.covered || c.cp.healthy() != c.healthy {
			t.Errorf("%s: covered=%v healthy=%v", name, c.cp.covered(), c.cp.healthy())
		}
	}
}

func replicaOf(t *testing.T, g *sqlv1alpha1.SQLDatabaseGroup, m string) sqlv1alpha1.GroupReplicaStatus {
	t.Helper()
	for _, rs := range g.Status.Replicas {
		if rs.Member == m {
			return rs
		}
	}
	t.Fatalf("no replica %s in %+v", m, g.Status.Replicas)
	return sqlv1alpha1.GroupReplicaStatus{}
}

// 2026-12-15: 58 copies on the slow member were made asynchronous by hand and 81 groups then showed
// "Seeding", Protected=False. The group is served, has a synchronized standby and is not seeding.
func TestEnvAsyncCopyIsNotSeeding(t *testing.T) {
	h := newHarness(t, "")
	h.healthyThree() // primary b
	srvA, srvC := instanceset.PodName(h.set, "a"), instanceset.PodName(h.set, "c")
	sent := len(h.fake.all())
	if g := h.group("g"); cond(g, CondCommitPathReduced) != nil || replicaOf(t, g, "a").AvailabilityMode != modeSync {
		t.Fatalf("a group without an asynchronous copy has no CommitPathReduced: %+v", g.Status)
	}

	h.fake.setAsync(srvA, true)
	h.reconcileN("g", 3)
	g := h.group("g")
	if g.Status.Phase != PhaseHealthy {
		t.Fatalf("phase %s", g.Status.Phase)
	}
	if c := cond(g, CondProtected); c == nil || c.Status != metav1.ConditionTrue || c.Reason != ReasonSynchronizedWithAsyncCopy {
		t.Fatalf("Protected %+v", c)
	}
	if c := cond(g, CondCommitPathReduced); c == nil || c.Status != metav1.ConditionTrue || !strings.Contains(c.Message, "the copy on a is") || !strings.Contains(c.Message, "losing one more stops writes") {
		t.Fatalf("CommitPathReduced %+v", c)
	}
	if rs := replicaOf(t, g, "a"); rs.Promotable || rs.AvailabilityMode != modeAsync || !strings.Contains(rs.PrimaryView, "asynchronous") {
		t.Fatalf("the asynchronous copy %+v", rs)
	}
	if rs := replicaOf(t, g, "c"); !rs.Promotable || rs.AvailabilityMode != modeSync {
		t.Fatalf("the synchronous copy %+v", rs)
	}

	// The asynchronous copy is cut off: acknowledged writes are still on c, but the group is not Healthy.
	h.fake.disconnect[srvA] = true
	h.reconcileN("g", 2)
	g = h.group("g")
	if c := cond(g, CondProtected); g.Status.Phase == PhaseHealthy || c.Status != metav1.ConditionTrue {
		t.Fatalf("phase %s Protected %+v", g.Status.Phase, c)
	}
	if c := cond(g, CondCommitPathReduced); !strings.Contains(c.Message, "Not receiving the log: a") {
		t.Fatalf("CommitPathReduced %+v", c)
	}
	delete(h.fake.disconnect, srvA)

	// The only synchronous standby is lost: not protected, writes refused.
	h.fake.disconnect[srvC] = true
	h.reconcileN("g", 2)
	g = h.group("g")
	if c := cond(g, CondProtected); g.Status.Phase == PhaseHealthy || c.Status != metav1.ConditionFalse || !strings.Contains(c.Message, "a (CONNECTED/SYNCHRONIZING suspended=false asynchronous)") {
		t.Fatalf("phase %s Protected %+v", g.Status.Phase, c)
	}
	if c := cond(g, CondCommitPathReduced); !strings.Contains(c.Message, "writes are refused") {
		t.Fatalf("CommitPathReduced %+v", c)
	}
	delete(h.fake.disconnect, srvC)

	// Synchronous again.
	h.fake.setAsync(srvA, false)
	h.reconcileN("g", 3)
	g = h.group("g")
	if c := cond(g, CondCommitPathReduced); c.Status != metav1.ConditionFalse || !replicaOf(t, g, "a").Promotable || g.Status.Phase != PhaseHealthy {
		t.Fatalf("back to synchronous: %+v %+v", c, g.Status)
	}
	if got := h.fake.all()[sent:]; len(got) != 0 {
		t.Fatalf("status only, but statements were sent: %v", got)
	}
}

// Both standbys asynchronous: nothing holds an acknowledged write besides the primary.
func TestEnvAllCopiesAsyncIsNotProtected(t *testing.T) {
	h := newHarness(t, "")
	h.healthyThree()
	h.fake.setAsync(instanceset.PodName(h.set, "a"), true)
	h.fake.setAsync(instanceset.PodName(h.set, "c"), true)
	h.reconcileN("g", 2)
	g := h.group("g")
	if c := cond(g, CondProtected); g.Status.Phase == PhaseHealthy || c.Status != metav1.ConditionFalse {
		t.Fatalf("phase %s Protected %+v", g.Status.Phase, c)
	}
	for _, m := range []string{"a", "c"} {
		if replicaOf(t, g, m).Promotable {
			t.Errorf("%s promotable", m)
		}
	}
}

// A planned move that ended degraded stays so while a copy is asynchronous: only the status text
// changes here, not which moves are allowed (that is the next step of design 19).
func TestEnvAsyncCopyKeepsResyncIncomplete(t *testing.T) {
	h := newHarness(t, "")
	h.healthyThree()
	h.fake.setAsync(instanceset.PodName(h.set, "a"), true)
	g := h.group("g")
	setCond(g, CondResyncIncomplete, metav1.ConditionTrue, "MoveEndedDegraded", "a: SYNCHRONIZING")
	if err := k8sClient.Status().Update(t.Context(), g); err != nil {
		t.Fatal(err)
	}
	h.reconcileN("g", 2)
	if c := cond(h.group("g"), CondResyncIncomplete); c == nil || c.Status != metav1.ConditionTrue {
		t.Fatalf("ResyncIncomplete %+v", c)
	}
}
