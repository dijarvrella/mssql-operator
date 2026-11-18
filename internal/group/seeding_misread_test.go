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
// WritesRefused: the snapshot read any open automatic seeding row as "seeding to that replica".
// Run 44308245665 (n = 1 run, 3 moves) showed what those rows are: at every FORCE SQL Server opens
// NEW rows toward the other replicas, in CHECK_IF_SEEDING_NEEDED or CATCHUP, and one stayed open
// past Done. "Being seeded" is decided by what the replica is (seedClassOf), not by the row.

import (
	"context"
	"strings"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Rows open at FORCE toward the joined replicas (new rows in each observed state, an unknown state,
// and a row left over from the replica's own seeding) never stall the move: SET ROLE goes out at
// once (well within the 10-second backstop), the move ends Done with writes accepted, status says
// "not being seeded", and no seeding slot or seed Lease is held after it.
func TestRowsOpenedAtForceDoNotStallTheMove(t *testing.T) {
	for _, c := range []struct {
		name, state string
		leftover    bool
	}{
		{"new CHECK_IF_SEEDING_NEEDED", "CHECK_IF_SEEDING_NEEDED", false},
		{"new CATCHUP", "CATCHUP", false},
		{"new SEEDING", "SEEDING", false},
		{"new unknown state", "SOME_FUTURE_STATE", false},
		{"leftover CHECK_IF_SEEDING_NEEDED", "CHECK_IF_SEEDING_NEEDED", true},
	} {
		t.Run(c.name, func(t *testing.T) {
			h := newHarness(t, "")
			h.tick = 3 * time.Second
			ag := h.healthyThree()
			h.setPlannedMoves()
			h.fake.staleSeedingAfterForce, h.fake.staleSeedingState, h.fake.staleSeedingLeftover = true, c.state, c.leftover
			var forceAt, setRoleAt time.Time
			h.fake.onExec = func(_, kind string) {
				switch {
				case kind == kForce && forceAt.IsZero():
					forceAt = h.now
				case kind == kSetRole && setRoleAt.IsZero() && !forceAt.IsZero():
					setRoleAt = h.now
				}
			}
			h.annotate(AnnotationMovePrimaryTo, "c")
			sawDone := false
			var seeding []string
			for range 60 {
				h.reconcile("g")
				g := h.group("g")
				if cd := cond(g, CondMove); cd != nil && cd.Reason == "Done" {
					sawDone = true
				}
				for _, r := range g.Status.Replicas {
					if r.Seeding != "" {
						seeding = append(seeding, r.Member+": "+r.Seeding)
					}
				}
			}
			g := h.group("g")
			if !sawDone || g.Status.Transition != nil || g.Status.Primary != "c" {
				t.Fatalf("the move ends Done: done=%v primary=%s %+v %+v %+v",
					sawDone, g.Status.Primary, g.Status.Transition, cond(g, CondMove), cond(g, CondBlocked))
			}
			if cd := cond(g, CondMove); cd != nil && cd.Reason == ReasonWritesRefused {
				t.Fatalf("never WritesRefused: %+v", cd)
			}
			for _, ip := range []string{ipA, ipB} {
				if countOf(h.fake.kinds(ip), kSetRole) == 0 || countOf(h.fake.kinds(ip), kResume) == 0 {
					t.Fatalf("%s gets SET ROLE and RESUME: %v", ip, h.fake.kinds(ip))
				}
			}
			if forceAt.IsZero() || setRoleAt.IsZero() || setRoleAt.Sub(forceAt) >= distrustSeedingAfter {
				t.Fatalf("SET ROLE at once after FORCE, not after the backstop: FORCE %v, first SET ROLE %v", forceAt, setRoleAt)
			}
			if err := h.fake.tryWrite(ag); err != nil {
				t.Fatalf("writes accepted: %v", err)
			}
			if len(seeding) == 0 {
				t.Fatalf("status must report the open rows")
			}
			for _, s := range seeding {
				if !strings.Contains(s, "not being seeded (database joined)") {
					t.Fatalf("status must not call a joined replica seeded: %s", s)
				}
			}
			h.assertNoSeedHold(t)
		})
	}
}

// assertNoSeedHold: the group holds neither a seeding slot nor the seed Lease.
func (h *harness) assertNoSeedHold(t *testing.T) {
	t.Helper()
	g := h.group("g")
	if err := k8sClient.Get(context.Background(), types.NamespacedName{Name: SeedLeaseName(g), Namespace: h.ns}, &coordinationv1.Lease{}); !apierrors.IsNotFound(err) {
		t.Fatalf("no seed Lease (log backups run): %v", err)
	}
	if n := h.slots("g", ""); n != 0 {
		t.Fatalf("no seeding slot held: %d", n)
	}
}

// slots counts the seeding slot Leases the group holds (of one member when member != "").
func (h *harness) slots(group, member string) int {
	h.t.Helper()
	labels := client.MatchingLabels{LabelGroup: group, labelSeedSlot: "true"}
	if member != "" {
		labels[labelMember] = member
	}
	list := &coordinationv1.LeaseList{}
	if err := k8sClient.List(context.Background(), list, client.InNamespace(h.ns), labels); err != nil {
		h.t.Fatal(err)
	}
	return len(list.Items)
}

// A genuine seed whose row is in CHECK_IF_SEEDING_NEEDED, CATCHUP, SEEDING or an unknown state, its
// database not joined on either view, keeps its seeding slot and the seed Lease past the join grace,
// is reported "being seeded", and gets no SET ROLE / RESUME (automatic resync on).
func TestGenuineSeedKeepsSlotAndLeasePastTheGrace(t *testing.T) {
	for _, state := range []string{"CHECK_IF_SEEDING_NEEDED", "CATCHUP", "SEEDING", "SOME_FUTURE_STATE"} {
		t.Run(state, func(t *testing.T) {
			h := newHarness(t, "")
			h.r.AllowAutomaticResync = true
			h.fake.addDB(ipB, stateONLINE)
			h.fake.seedDone, h.fake.seedState = false, state
			h.newGroup("g", "b", nil)
			h.reconcileN("g", 8)
			if !strings.Contains(strings.Join(h.fake.kinds(ipA), ","), kJoin) || !strings.Contains(strings.Join(h.fake.kinds(ipC), ","), kJoin) {
				t.Fatalf("setup: a and c joined: %v", h.fake.all())
			}
			h.now = h.now.Add(2 * seedJoinGrace)
			h.reconcileN("g", 3)
			g := h.group("g")
			if err := k8sClient.Get(context.Background(), types.NamespacedName{Name: SeedLeaseName(g), Namespace: h.ns}, &coordinationv1.Lease{}); err != nil {
				t.Fatalf("the seed Lease is held past the join grace: %v", err)
			}
			for _, m := range []string{"a", "c"} {
				if h.slots("g", m) != 1 {
					t.Fatalf("%s keeps its seeding slot past the join grace", m)
				}
			}
			for _, ip := range []string{ipA, ipC} {
				if countOf(h.fake.kinds(ip), kSetRole)+countOf(h.fake.kinds(ip), kResume) != 0 {
					t.Fatalf("nothing is sent to a replica being seeded: %v", h.fake.kinds(ip))
				}
			}
			for _, r := range g.Status.Replicas {
				if r.Member != "b" && !strings.HasPrefix(r.Seeding, "being seeded") {
					t.Fatalf("status of %s: %q", r.Member, r.Seeding)
				}
			}
			h.fake.seedDone = true
			h.reconcileN("g", 4)
			h.assertNoSeedHold(t)
		})
	}
}

// Unit: the definition, decided by what the replica is.
func TestBeingSeededIsDecidedByTheReplica(t *testing.T) {
	joined := time.Date(2026, 11, 18, 10, 0, 0, 0, time.UTC)
	notJoinedOwn := func(st *state) {
		gi := st.snaps["a"].Groups[st.ag]
		l := gi.Replicas[podOf(st, "a")]
		l.SyncState = ""
		gi.Replicas[podOf(st, "a")] = l
		delete(st.snaps["a"].Databases, db)
	}
	restoringOwn := func(st *state) {
		notJoinedOwn(st)
		st.snaps["a"].Databases[db] = DatabaseInfo{Name: db, State: stateRESTORING}
	}
	initializingOwn := func(st *state) {
		gi := st.snaps["a"].Groups[st.ag]
		l := gi.Replicas[podOf(st, "a")]
		l.SyncState = syncINITIALIZING
		gi.Replicas[podOf(st, "a")] = l
		st.snaps["a"].Databases[db] = DatabaseInfo{Name: db, State: stateRESTORING, InGroup: true}
	}
	notSyncRestoringOwn := func(st *state) {
		gi := st.snaps["a"].Groups[st.ag]
		l := gi.Replicas[podOf(st, "a")]
		l.SyncState = syncNOT
		gi.Replicas[podOf(st, "a")] = l
		st.snaps["a"].Databases[db] = DatabaseInfo{Name: db, State: stateRESTORING, InGroup: true}
	}
	joinedOwn := func(st *state) {
		gi := st.snaps["a"].Groups[st.ag]
		l := gi.Replicas[podOf(st, "a")]
		l.SyncState = syncNOT
		gi.Replicas[podOf(st, "a")] = l
		st.snaps["a"].Databases[db] = DatabaseInfo{Name: db, State: stateONLINE, InGroup: true}
	}
	primaryNot := func(st *state) {
		gi := st.snaps["b"].Groups[st.ag]
		gi.Replicas[podOf(st, "a")] = ReplicaInfo{Server: podOf(st, "a"), Role: roleSECONDARY, Connected: connCONNECTED, SyncState: syncNOT, LastHardened: "0"}
	}
	primaryAbsent := func(st *state) { delete(st.snaps["b"].Groups[st.ag].Replicas, podOf(st, "a")) }
	primarySuspended := func(st *state) {
		gi := st.snaps["b"].Groups[st.ag]
		gi.Replicas[podOf(st, "a")] = ReplicaInfo{Server: podOf(st, "a"), Role: roleSECONDARY, Connected: connCONNECTED, SyncState: syncNOT,
			Suspended: true, SuspendReason: suspendFromPartner, LastHardened: "0"}
	}
	for _, c := range []struct {
		name  string
		row   *SeedingInfo
		setup []func(*state)
		want  seedClass
	}{
		{"no row", nil, []func(*state){notJoinedOwn, primaryAbsent}, seedNo},
		{"SEEDING, not joined", &SeedingInfo{"SEEDING", joined.Add(time.Second)}, []func(*state){notJoinedOwn, primaryAbsent}, seedYes},
		{"CHECK_IF_SEEDING_NEEDED, not joined", &SeedingInfo{"CHECK_IF_SEEDING_NEEDED", joined.Add(time.Second)}, []func(*state){notJoinedOwn, primaryNot}, seedYes},
		{"CATCHUP, RESTORING not in group", &SeedingInfo{"CATCHUP", joined.Add(time.Second)}, []func(*state){restoringOwn, primaryNot}, seedYes},
		{"own row INITIALIZING, primary not joined: being seeded", &SeedingInfo{"SEEDING", joined.Add(time.Second)}, []func(*state){initializingOwn, primaryNot}, seedYes},
		{"own row INITIALIZING, primary joined (suspended): unclear, held", &SeedingInfo{"SEEDING", joined.Add(time.Second)}, []func(*state){initializingOwn, primarySuspended}, seedUnclear},
		{"own row INITIALIZING, primary joined (hardened LSN): unclear, held", &SeedingInfo{"CATCHUP", joined.Add(time.Second)}, []func(*state){initializingOwn, func(st *state) {
			gi := st.snaps["b"].Groups[st.ag]
			gi.Replicas[podOf(st, "a")] = ReplicaInfo{Server: podOf(st, "a"), Role: roleSECONDARY, Connected: connCONNECTED, SyncState: syncNOT, LastHardened: "58000000558400001"}
		}}, seedUnclear},
		{"own row NOT SYNCHRONIZING, RESTORING in group, primary not joined: being seeded (observed)", &SeedingInfo{"SEEDING", joined.Add(time.Second)}, []func(*state){notSyncRestoringOwn, primaryNot}, seedYes},
		{"own row NOT SYNCHRONIZING, RESTORING in group, primary suspended: joined after a FORCE", &SeedingInfo{"CHECK_IF_SEEDING_NEEDED", joined.Add(time.Hour)}, []func(*state){notSyncRestoringOwn, primarySuspended}, seedNo},
		{"unknown state, not joined", &SeedingInfo{"SOME_FUTURE_STATE", joined.Add(time.Second)}, []func(*state){notJoinedOwn, primaryNot}, seedYes},
		{"empty state, not joined", &SeedingInfo{"", joined.Add(time.Second)}, []func(*state){notJoinedOwn, primaryNot}, seedYes},
		{"CHECK_IF_SEEDING_NEEDED after FORCE, joined", &SeedingInfo{"CHECK_IF_SEEDING_NEEDED", joined.Add(time.Hour)}, []func(*state){joinedOwn, primarySuspended}, seedNo},
		{"SEEDING, joined", &SeedingInfo{"SEEDING", joined.Add(time.Hour)}, []func(*state){joinedOwn, primarySuspended}, seedNo},
		{"views disagree (own joined, primary not)", &SeedingInfo{"CATCHUP", joined.Add(time.Second)}, []func(*state){joinedOwn, primaryNot}, seedUnclear},
		{"views disagree (own not joined, primary suspended)", &SeedingInfo{"CATCHUP", joined.Add(time.Second)}, []func(*state){notJoinedOwn, primarySuspended}, seedUnclear},
		{"member unreadable", &SeedingInfo{"SEEDING", joined.Add(time.Second)}, []func(*state){primaryNot, func(st *state) { st.snaps["a"] = nil }}, seedUnclear},
		{"an earlier incarnation", &SeedingInfo{"SEEDING", joined.Add(-time.Hour)}, []func(*state){notJoinedOwn, primaryNot}, seedNo},
		{"terminal state", &SeedingInfo{"COMPLETED", joined.Add(time.Second)}, []func(*state){notJoinedOwn, primaryNot}, seedNo},
	} {
		t.Run(c.name, func(t *testing.T) {
			st := unitState(t) // b is the primary
			st.g.Status.Primary = "b"
			st.snaps["a"].NowUTC = joined
			st.recordJoin("a")
			gi := st.snaps["b"].Groups[st.ag]
			gi.Seeding = map[string]SeedingInfo{}
			if c.row != nil {
				gi.Seeding[podOf(st, "a")] = *c.row
			}
			for _, f := range c.setup {
				f(st)
			}
			got, why := st.seedClassOf("b", "a")
			if got != c.want {
				t.Fatalf("class %d, want %d (%s)", got, c.want, why)
			}
			seeding, ok := st.seedingMembers(nil, joined.Add(24*time.Hour))
			if hold := got != seedNo; !ok || seeding["a"] != hold {
				t.Fatalf("slots and the seed Lease hold=%v for class %d: %v", seeding["a"], got, seeding)
			}
		})
	}
}

// Unit: a member whose own row is INITIALIZING is never sent anything by the ladder, whether the
// primary shows it not joined (being seeded) or joined (unclear), also after the backstop when the
// primary does not show it CONNECTED with SUSPEND_FROM_PARTNER.
func TestInitializingMemberGetsNothing(t *testing.T) {
	for _, primaryJoined := range []bool{false, true} {
		st := unitState(t)
		st.g.Status.Primary = "b"
		gi := st.snaps["b"].Groups[st.ag]
		gi.Seeding = map[string]SeedingInfo{podOf(st, "a"): {State: "SEEDING", StartUTC: time.Now()}}
		ri := ReplicaInfo{Server: podOf(st, "a"), Role: roleSECONDARY, Connected: connCONNECTED, SyncState: syncNOT, LastHardened: "0"}
		want := rcSeeding
		if primaryJoined {
			ri.LastHardened = "58000000558400001" // joined on the primary's view: unclear
			want = rcSeedUnclear
		}
		gi.Replicas[podOf(st, "a")] = ri
		own := st.snaps["a"].Groups[st.ag]
		l := own.Replicas[podOf(st, "a")]
		l.SyncState = syncINITIALIZING
		own.Replicas[podOf(st, "a")] = l
		st.snaps["a"].Databases[db] = DatabaseInfo{Name: db, State: stateRESTORING, InGroup: true}
		for _, distrust := range []bool{false, true} {
			if rc, _ := st.replicaCase("b", "a", "c", distrust); rc != want {
				t.Fatalf("primary joined=%v distrust=%v: case %d, want %d (nothing sent)", primaryJoined, distrust, rc, want)
			}
		}
		if seeding, _ := st.seedingMembers(nil, time.Now().Add(time.Hour)); !seeding["a"] {
			t.Fatalf("primary joined=%v: the slot and the seed Lease hold", primaryJoined)
		}
	}
}

// Unit: the join time comes from the member's own clock; without it there is no time filter.
func TestJoinTimeIsTheMembersClock(t *testing.T) {
	st := unitState(t)
	at := time.Date(2026, 11, 18, 10, 0, 0, 0, time.UTC)
	st.snaps["a"].NowUTC = at
	st.recordJoin("a")
	if j := st.lastJoin("a"); j == nil || !j.At.Time.Equal(at) {
		t.Fatalf("join time from the member: %+v", j)
	}
	st.snaps["a"].NowUTC = time.Time{}
	st.recordJoin("a")
	if j := st.lastJoin("a"); j != nil {
		t.Fatalf("an unreadable member clock removes the record (no time filter): %+v", j)
	}
	if len(st.events) != 1 || st.events[0][1] != "JoinTimeUnknown" {
		t.Fatalf("an unknown join time is visible as an event: %v", st.events)
	}
	st.snaps["b"].Groups[st.ag].Seeding = map[string]SeedingInfo{podOf(st, "a"): {State: "SEEDING", StartUTC: at}}
	st.g.Status.Primary = "b"
	if got := st.seedingStatus("b", "a"); !strings.Contains(got, "join time unknown") {
		t.Fatalf("status says the join time is unknown: %q", got)
	}
}

// Unit (ladder): after the operator's own promotion a JOINED member the primary shows CONNECTED and
// SUSPEND_FROM_PARTNER goes to the gated path at once, open row or not; an unclassifiable member
// waits for the 10-second backstop.
func TestJoinedSuspendedMemberIsActionableAtOnce(t *testing.T) {
	st := unitState(t)
	gi := st.snaps["b"].Groups[st.ag]
	gi.Seeding = map[string]SeedingInfo{podOf(st, "c"): {State: "CHECK_IF_SEEDING_NEEDED", StartUTC: time.Now()}}
	ri := gi.Replicas[podOf(st, "c")]
	ri.Suspended, ri.SuspendReason, ri.SyncState = true, suspendFromPartner, syncNOT
	gi.Replicas[podOf(st, "c")] = ri
	own := st.snaps["c"].Groups[st.ag]
	l := own.Replicas[podOf(st, "c")]
	l.SyncState = syncNOT
	own.Replicas[podOf(st, "c")] = l
	st.snaps["c"].Databases[db] = DatabaseInfo{Name: db, State: stateONLINE, InGroup: true}
	if rc, _ := st.replicaCase("b", "c", "a", false); rc != rcSuspended {
		t.Fatalf("a joined SUSPEND_FROM_PARTNER member is actionable at once: %d", rc)
	}
	st.snaps["c"].Databases[db] = DatabaseInfo{Name: db, State: stateRESTORING} // views disagree
	l.SyncState = ""
	own.Replicas[podOf(st, "c")] = l
	if rc, _ := st.replicaCase("b", "c", "a", false); rc != rcSeedUnclear {
		t.Fatalf("unclassified: nothing this pass: %d", rc)
	}
	if rc, _ := st.replicaCase("b", "c", "a", true); rc != rcSuspended {
		t.Fatalf("after the backstop the gated path: %d", rc)
	}
}

func podOf(st *state, m string) string { return st.snaps[m].Groups[st.ag].Local().Server }
