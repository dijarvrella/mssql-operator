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

package move

// Regression tests for the fifth and sixth review rounds of PR #25. No envtest: a fake client and the fake
// SQL side, with the clock in the test's hands.

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/group"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

const r5Group = "oms-skoolkraft-ag"

type r5env struct {
	t   *testing.T
	r   *Reconciler
	st  *state
	f   *fakeSQL
	kc  client.Client
	now time.Time
}

// newR5 sets up a move whose RECOVER was sent to b, with the source RESTORING after the move's
// tail (last LSN 200). The members have no copies yet; each test places them.
func newR5(t *testing.T) *r5env {
	t.Helper()
	sch := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(sch)
	_ = sqlv1alpha1.AddToScheme(sch)
	kc := fake.NewClientBuilder().WithScheme(sch).Build()
	e := &r5env{t: t, kc: kc, now: time.Now().UTC().Truncate(time.Second)}
	e.f = newFakeSQL(func() time.Time { return e.now })
	src := e.f.host(srcHost)
	src.dbs[tdb] = &fakeDB{state: stateRESTORING, family: "fam-1", created: e.now.Add(-48 * time.Hour)}
	tailURL := diskPfx + "OMS_SkoolKraft_tail_x_1.trn"
	src.history = append(src.history, BackupSet{UUID: "u-tail", Type: TypeLog, FirstLSN: "100", LastLSN: "200", FamilyGUID: "fam-1",
		Finished: e.now.Add(-24 * time.Hour), Devices: []string{tailURL}, Host: srcHost})
	srv, broker := e.f.ident(srcHost)
	mv := &sqlv1alpha1.SQLDatabaseMove{ObjectMeta: metav1.ObjectMeta{Name: "m", Namespace: "sqlop", UID: "uid-r5"}}
	mv.Spec.DatabaseName, mv.Spec.Group.Name, mv.Spec.Source.Endpoint = tdb, groupName, "oms-ag"
	mv.Spec.Rollback.Requested, mv.Spec.Rollback.AllowSourceRecovery = true, true
	mv.Status.SourceFamilyGUID = "fam-1"
	mv.Status.SourceIdentity = &sqlv1alpha1.MoveSourceIdentity{Endpoint: "oms-ag", Address: net.JoinHostPort(srcHost, "1433"), Server: srv, BrokerGUID: broker, FamilyGUID: "fam-1"}
	mv.Status.Cutover = &sqlv1alpha1.MoveCutoverStatus{PreferredPrimary: "b", Members: []string{"a", "b", "c"}, RecoverSentTo: "b", TailURL: tailURL,
		Tail: &sqlv1alpha1.MoveBackupRef{Type: TypeLog, Devices: []string{tailURL}, FirstLSN: "100", LastLSN: "200"}}
	e.r = &Reconciler{Client: kc, APIReader: kc, SQL: e.f, Runner: &Runner{}}
	set := &sqlv1alpha1.SQLInstanceSet{ObjectMeta: metav1.ObjectMeta{Name: "set", Namespace: "sqlop"}}
	e.st = &state{mv: mv, set: set, members: []string{"a", "b", "c"}, now: e.now,
		targets:  map[string]Target{"a": {Host: ipA}, "b": {Host: ipB}, "c": {Host: ipC}},
		endpoint: SourceEndpoint{Name: "oms-ag", Host: srcHost, Port: 1433},
		source:   Target{Host: srcHost, Port: 1433}}
	cm, err := e.r.newLedger(mv, recordOf(mv))
	if err != nil {
		t.Fatal(err)
	}
	if err := kc.Create(context.Background(), cm); err != nil {
		t.Fatal(err)
	}
	return e
}

func (e *r5env) tick(d time.Duration) {
	e.now = e.now.Add(d)
	e.st.now = e.now
}

// copyAt places a copy of the database on host, restored up to last.
func (e *r5env) copyAt(host, name, state, ag, role, last string) *fakeDB {
	d := &fakeDB{state: state, group: ag, role: role, family: "fam-1", created: e.now.Add(-time.Hour)}
	d.applied = []fakeBackup{{BackupSet: BackupSet{Type: TypeLog, LastLSN: last, FamilyGUID: "fam-1"}}}
	e.f.mu.Lock()
	e.f.host(host).dbs[name] = d
	e.f.mu.Unlock()
	return d
}

// tookTailFromB is the state after the way back removed the database from the new group on b and
// took b's tail WITH NORECOVERY at 200 (b RESTORING at that tail).
func (e *r5env) tookTailFromB() {
	e.copyAt(ipB, tdb, stateRESTORING, "", "", "150")
	e.f.mu.Lock()
	e.f.host(ipB).history = append(e.f.host(ipB).history, BackupSet{Type: TypeLog, FirstLSN: "150", LastLSN: "200", FamilyGUID: "fam-1", Host: ipB})
	e.f.mu.Unlock()
	e.st.mv.Status.Rollback = &sqlv1alpha1.MoveRollbackStatus{Path: PathAfterRecovery, Step: RStepRecoverSource, StartedAt: mt(e.now.Add(-10 * time.Minute)),
		NewTierPrimary: "b", NewTierTail: &sqlv1alpha1.MoveBackupRef{Type: TypeLog, FirstLSN: "150", LastLSN: "200"}, SourceAt: &sqlv1alpha1.MoveBackupRef{Type: TypeLog, LastLSN: "200"}}
}

func (e *r5env) quiet() string {
	e.t.Helper()
	e.st.rec = nil
	q, err := e.r.newTierQuiet(context.Background(), e.st)
	if err != nil {
		e.t.Fatal(err)
	}
	return q
}

func (e *r5env) obs(m string) sqlv1alpha1.MoveMemberObservation {
	for _, o := range e.st.mv.Status.WayBackObservations {
		if o.Member == m {
			return o
		}
	}
	e.t.Fatalf("no observation of %s", m)
	return sqlv1alpha1.MoveMemberObservation{}
}

// Item 1: a RESTORING copy outside any group at a position "not beyond" the bound is no longer
// proven by that position; only the move's own recorded reading of its hardened position in the
// group, taken before its own REMOVE, proves it, and only when that reading is in the record.
func TestR5RestoringOutsideIsNotProvenByPosition(t *testing.T) {
	e := newR5(t)
	e.tookTailFromB()
	e.copyAt(ipA, tdb, stateRESTORING, "", "", "150")
	e.copyAt(ipC, tdb, stateRESTORING, "", "", "150")
	q := e.quiet()
	if q == "" || !strings.Contains(q, "not proven by the position its instance reports") {
		t.Fatalf("a former secondary at 150 (bound 200) was proven by its reported position: %q", q)
	}
	if !strings.Contains(e.obs("b").Proof, "new-tier tail") {
		t.Fatalf("the tail member was not proven: %+v", e.obs("b"))
	}
	// The move's own readings, taken as SECONDARY before its REMOVE, but not yet in the record.
	rb := e.st.mv.Status.Rollback
	removeAt := e.now.Add(-9 * time.Minute)
	rb.NewGroupRemoval = &sqlv1alpha1.MoveGroupRemoval{Group: r5Group, Primary: "b", SentAt: metav1.NewTime(removeAt), DoneAt: mt(removeAt)}
	rb.HardenedReadings = []sqlv1alpha1.MoveHardenedReading{
		{Member: "a", Group: r5Group, Role: roleSECONDARY, LSN: "180", At: metav1.NewTime(removeAt), PrimarySync: synchronized},
		{Member: "c", Group: r5Group, Role: roleSECONDARY, LSN: "180", At: metav1.NewTime(removeAt), PrimarySync: synchronized},
	}
	if q := e.quiet(); !strings.Contains(q, "not in the operator's record") {
		t.Fatalf("a reading missing from the record proved a copy: %q", q)
	}
	if err := e.r.writeLedger(context.Background(), e.st.mv, ""); err != nil {
		t.Fatal(err)
	}
	if q := e.quiet(); q != "" {
		t.Fatalf("recorded readings at or below the bound did not prove the copies: %q", q)
	}
	if p := e.obs("a").Proof; !strings.Contains(p, "hardened 180 as SECONDARY") {
		t.Fatalf("proof %q", p)
	}
	// The status's readings edited after they were recorded: a mismatch with the record, and no proof.
	_, rec, _ := e.r.readLedger(context.Background(), e.st.mv)
	rb.HardenedReadings[0].LSN = "170"
	if d := ledgerDiff(rec, recordOf(e.st.mv)); !strings.Contains(d, "hardenedReadings") {
		t.Fatalf("diff %q", d)
	}
	if q := e.quiet(); !strings.Contains(q, "not in the operator's record") {
		t.Fatalf("an edited reading was accepted: %q", q)
	}
	// Recorded readings beyond what was shipped, or taken as PRIMARY, prove nothing.
	e2 := newR5(t)
	e2.tookTailFromB()
	e2.copyAt(ipA, tdb, stateRESTORING, "", "", "150")
	e2.copyAt(ipC, tdb, stateRESTORING, "", "", "150")
	rb2 := e2.st.mv.Status.Rollback
	rb2.NewGroupRemoval = &sqlv1alpha1.MoveGroupRemoval{Group: r5Group, Primary: "b", SentAt: metav1.NewTime(removeAt), DoneAt: mt(removeAt)}
	rb2.HardenedReadings = []sqlv1alpha1.MoveHardenedReading{
		{Member: "a", Group: r5Group, Role: roleSECONDARY, LSN: "250", At: metav1.NewTime(removeAt), PrimarySync: synchronized},
		{Member: "c", Group: r5Group, Role: rolePRIMARY, LSN: "180", At: metav1.NewTime(removeAt), PrimarySync: synchronized},
	}
	if err := e2.r.writeLedger(context.Background(), e2.st.mv, ""); err != nil {
		t.Fatal(err)
	}
	q = e2.quiet()
	if !strings.Contains(q, "it hardened 250 in the group, beyond 200") || !strings.Contains(q, "is not a SECONDARY's reading") {
		t.Fatalf("bad readings proved copies: %q", q)
	}
	if !strings.Contains(proofHelp(), "readable and declarable, not proven") || strings.Contains(proofHelp(), "so they are RESTORING") {
		t.Fatalf("proofHelp still says SET HADR OFF makes a copy provable: %s", proofHelp())
	}
}

// Item 2: "no copy" is decided by name and by backup family; a renamed copy blocks; a member on
// which the move once saw a copy and that now reports none needs a person's confirmation (detached
// files are invisible); a member that never held a copy in this move's record is proven.
func TestR5NoCopyByFamilyAndVanishedCopies(t *testing.T) {
	e := newR5(t)
	e.tookTailFromB()
	e.copyAt(ipA, "OMS_SkoolKraft_old", stateONLINE, "", "", "150") // renamed copy of the family
	e.st.mv.Status.MembersSeenWithCopy = []string{"a", "b", "c"}    // c held a copy; now none
	q := e.quiet()
	if !strings.Contains(q, "a: no copy by name; other databases of the source's backup family on it (a renamed copy): OMS_SkoolKraft_old") || !strings.Contains(q, "renamed copy") {
		t.Fatalf("a renamed copy did not block: %q", q)
	}
	if !strings.Contains(q, "does not see a detached copy") || e.obs("c").Proof != "" {
		t.Fatalf("a vanished copy was proven: %q %+v", q, e.obs("c"))
	}
	// c never held a copy in this move's record: proven.
	e.st.mv.Status.MembersSeenWithCopy = []string{"a", "b"}
	e.quiet()
	if p := e.obs("c").Proof; !strings.Contains(p, "never saw a copy") {
		t.Fatalf("proof %q", p)
	}
	// c held one: a person's statement quoting the observation confirms it is gone.
	e.st.mv.Status.MembersSeenWithCopy = []string{"a", "b", "c"}
	e.quiet()
	id := e.obs("c").StateID
	e.st.mv.Spec.Rollback.LostMembers = []sqlv1alpha1.MoveLostMember{{Member: "c", By: "wave owner", Reason: "checked the volume: no detached files", StateID: id}}
	e.quiet()
	if p := e.obs("c").Proof; !strings.HasPrefix(p, "declared lost") {
		t.Fatalf("the confirmation for c was not honoured: %q", p)
	}
}

// Item 3: a statement for an unreadable member is honoured only after the minimum unreadable
// period and when its pod is not running (or the person states it is prevented from restarting);
// the member's last readable observation is kept and recorded; when the member answers again the
// statement lapses.
func TestR5UnreadableStatement(t *testing.T) {
	ctx := context.Background()
	e := newR5(t)
	e.tookTailFromB()
	e.st.mv.Status.MembersSeenWithCopy = []string{"b", "c"} // a never held a copy: proven
	e.copyAt(ipC, tdb, stateONLINE, r5Group, roleSECONDARY, "150")
	e.quiet()
	readable := e.obs("c").StateID
	if readable == "" {
		t.Fatal("c not observed")
	}
	e.tick(10 * time.Second)
	e.f.mu.Lock()
	e.f.failRead[ipC] = errors.New("node lost")
	e.f.mu.Unlock()
	e.st.mv.Spec.Rollback.LostMembers = []sqlv1alpha1.MoveLostMember{{Member: "c", By: "wave owner", Reason: "node c destroyed by the provider"}}
	if q := e.quiet(); !strings.Contains(q, "honoured only after 5m0s") {
		t.Fatalf("honoured before the minimum period: %q", q)
	}
	tr := wayBackMember(e.st.mv, "c")
	if tr.Declaration == nil || !tr.Declaration.SeenAt.Time.Equal(e.now) || tr.LastReadable == nil || tr.LastReadable.StateID != readable {
		t.Fatalf("declaration/last readable not kept: %+v", tr)
	}
	// The pod is there and its StatefulSet would start it again.
	name := instanceset.StatefulSetName(e.st.set, "c")
	one := int32(1)
	sts := &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "sqlop"}, Spec: appsv1.StatefulSetSpec{Replicas: &one}}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name + "-0", Namespace: "sqlop"}, Status: corev1.PodStatus{Phase: corev1.PodPending}}
	for _, o := range []client.Object{sts, pod} {
		if err := e.kc.Create(ctx, o); err != nil {
			t.Fatal(err)
		}
	}
	e.tick(6 * time.Minute)
	q := e.quiet()
	if !strings.Contains(q, "nobody stated it is prevented from restarting") || !strings.Contains(q, "scale statefulset "+name+" --replicas=0") {
		t.Fatalf("honoured while its pod can come back: %q", q)
	}
	if tr := wayBackMember(e.st.mv, "c"); tr.LastReadable.StateID != readable {
		t.Fatalf("the last readable observation was overwritten: %+v", tr.LastReadable)
	}
	// The person scales the member's StatefulSet to 0: honoured, recorded with the last readable observation.
	zero := int32(0)
	sts.Spec.Replicas = &zero
	if err := e.kc.Update(ctx, sts); err != nil {
		t.Fatal(err)
	}
	if q := e.quiet(); q != "" {
		t.Fatalf("not honoured: %q", q)
	}
	d := wayBackMember(e.st.mv, "c").Declaration
	if d.HonouredAt == nil || d.LastReadable == nil || d.LastReadable.StateID != readable || !strings.Contains(d.PodSeen, "scaled to 0") || !e.st.recordPending {
		t.Fatalf("honoured statement %+v pending %v", d, e.st.recordPending)
	}
	if err := e.r.writeLedger(ctx, e.st.mv, ""); err != nil {
		t.Fatal(err)
	}
	_, rec, _ := e.r.readLedger(ctx, e.st.mv)
	if len(rec.Lost) != 1 || rec.Lost[0].Member != "c" || rec.Lost[0].Declaration.LastReadable.StateID != readable || rec.Lost[0].Declaration.By != "wave owner" {
		t.Fatalf("record %+v", rec.Lost)
	}
	// c answers again before the source's recovery: the statement lapses, the readable rules apply.
	e.f.mu.Lock()
	delete(e.f.failRead, ipC)
	e.f.mu.Unlock()
	e.tick(time.Minute)
	if q := e.quiet(); !strings.Contains(q, "c: ONLINE, in availability group") {
		t.Fatalf("a readable c did not block: %q", q)
	}
	if d := wayBackMember(e.st.mv, "c").Declaration; d.LapsedAt == nil || slices.Contains(e.st.mv.Status.Rollback.LostMembers, "c") {
		t.Fatalf("the statement did not lapse: %+v", d)
	}
	if err := e.r.writeLedger(ctx, e.st.mv, ""); err != nil {
		t.Fatal(err)
	}
	// Unreadable again: the lapsed statement does not count, even after the period.
	e.f.mu.Lock()
	e.f.failRead[ipC] = errors.New("node lost again")
	e.f.mu.Unlock()
	e.quiet()
	e.tick(6 * time.Minute)
	if q := e.quiet(); !strings.Contains(q, "lapsed at") {
		t.Fatalf("a lapsed statement counted again: %q", q)
	}
	// A new statement, stating the pod is prevented from restarting (StatefulSet back at 1).
	sts.Spec.Replicas = &one
	if err := e.kc.Update(ctx, sts); err != nil {
		t.Fatal(err)
	}
	e.st.mv.Spec.Rollback.LostMembers = []sqlv1alpha1.MoveLostMember{{Member: "c", By: "wave owner", Reason: "node c cordoned and drained, disk destroyed", PodPreventedFromRestarting: true}}
	if q := e.quiet(); q != "" {
		t.Fatalf("a new statement with podPreventedFromRestarting was not honoured: %q", q)
	}
	if p := e.obs("c").Proof; !strings.Contains(p, "states it is prevented from restarting") {
		t.Fatalf("proof %q", p)
	}
	// A status that undoes the recorded lapse is a mismatch with the record.
	edited := e.st.mv.DeepCopy()
	for i := range edited.Status.WayBackMembers {
		edited.Status.WayBackMembers[i].Declaration = &sqlv1alpha1.MoveLostDeclaration{By: "wave owner", Reason: "node c destroyed by the provider",
			Fingerprint: rec.Lost[0].Declaration.Fingerprint, SeenAt: rec.Lost[0].Declaration.SeenAt, HonouredAt: rec.Lost[0].Declaration.HonouredAt}
	}
	_, rec2, _ := e.r.readLedger(ctx, e.st.mv)
	if diff := ledgerDiff(rec2, recordOf(edited)); !strings.Contains(diff, "lapsed statement") {
		t.Fatalf("diff %q", diff)
	}
}

// Item 4: the writable copy's position under-reports; the block says that the comparison is between
// different kinds of readings and what a person can check.
func TestR5PositionComparisonSaysWhatIsCompared(t *testing.T) {
	e := newR5(t)
	b := e.copyAt(ipB, tdb, stateONLINE, r5Group, rolePRIMARY, "120")
	b.lsn = 400
	e.copyAt(ipA, tdb, stateRESTORING, "", "", "180")
	_, _, err := e.r.choosePath(context.Background(), e.st)
	if err == nil {
		t.Fatal("the way back proceeded")
	}
	msg := err.Error()
	if !strings.Contains(msg, "different kinds of readings") || !strings.Contains(msg, "log_end_lsn") || strings.Contains(msg, "the newest data is not on the writable copy") {
		t.Fatalf("message %q", msg)
	}
}

// Round 6: the "never recovered" proof falls back to the strict rule on a deviation: for the member
// that deviates, or for every member when the deviation is on the RECOVER target.
func TestR6NeverRecoveredFallsBack(t *testing.T) {
	hostOf := map[string]string{"a": ipA, "b": ipB, "c": ipC}
	setup := func(t *testing.T) (*harness, string) {
		h := newHarness(t, nil)
		h.until("ready", 40, ready)
		h.fake.setFail("WITH RECOVERY", &SQLError{Number: 50000, Message: "injected"})
		h.requestCutover(true)
		h.update(func(mv *sqlv1alpha1.SQLDatabaseMove) { mv.Spec.Cutover.TenantStopped = true })
		mv := h.until("stuck at recover", 60, func(mv *sqlv1alpha1.SQLDatabaseMove) bool {
			return mv.Status.Cutover != nil && mv.Status.Cutover.Step == StepRecover && mv.Status.Cutover.Attempts >= maxAttempts
		})
		h.fake.setFail("WITH RECOVERY", nil)
		return h, mv.Status.Cutover.RecoverSentTo
	}
	rollback := func(h *harness) *sqlv1alpha1.SQLDatabaseMove {
		h.update(func(mv *sqlv1alpha1.SQLDatabaseMove) {
			mv.Spec.Rollback = sqlv1alpha1.MoveRollbackSpec{Requested: true, AllowSourceRecovery: true}
		})
		for range 4 {
			h.step()
		}
		return h.get()
	}
	extraRestore := func(h *harness, host string, recovery bool) {
		h.fake.mu.Lock()
		defer h.fake.mu.Unlock()
		x := h.fake.host(host)
		if recovery {
			x.restores = append(x.restores, fakeRestore{at: h.fake.now(), db: tdb, recovery: true})
		}
		last := x.restores[len(x.restores)-1].b
		x.restores = append(x.restores, fakeRestore{at: h.fake.now(), db: tdb, b: last})
	}
	proven := func(mv *sqlv1alpha1.SQLDatabaseMove) map[string]bool {
		out := map[string]bool{}
		for _, o := range mv.Status.WayBackObservations {
			out[o.Member] = strings.HasPrefix(o.Proof, "never recovered")
		}
		return out
	}
	t.Run("target recovered and restored again", func(t *testing.T) {
		h, target := setup(t)
		extraRestore(h, hostOf[target], true)
		mv := rollback(h)
		if mv.Status.Rollback != nil || len(mv.Status.WayBackObservations) != 3 {
			t.Fatalf("the way back went on: %+v", mv.Status.Rollback)
		}
		for m, ok := range proven(mv) {
			if ok {
				t.Fatalf("%s proven although the RECOVER target deviates", m)
			}
		}
		if c := cond(mv, CondBlocked); !strings.Contains(c.Message, "the RECOVER target "+target+" deviates") {
			t.Fatalf("%+v", c)
		}
		noSourceRecovery(t, h, "the source was recovered after the target deviated")
	})
	for _, tc := range []struct {
		name, member string
		deviate      func(h *harness, host string)
		want         string
	}{
		{"hand-made group on one member", "c", func(h *harness, host string) {
			h.fake.mu.Lock()
			h.fake.host(host).ags = map[string]bool{group.DefaultAGName(tdb): true}
			h.fake.mu.Unlock()
		}, "an availability group named"},
		{"extra restore on one member", "a", func(h *harness, host string) { extraRestore(h, host, false) }, "does not match the"},
		// The reviewer's round-6 sequence: the copy is recovered and written to, dropped together
		// with its msdb history, and restored again from the same backups. Count and digest are the
		// same; only the copy's identity tells it apart.
		{"dropped with its history and restored again", "a", func(h *harness, host string) {
			h.tick(time.Minute)
			h.fake.mu.Lock()
			defer h.fake.mu.Unlock()
			x := h.fake.host(host)
			old := x.dbs[tdb]
			var again []fakeRestore
			for _, rr := range x.restores {
				if rr.db == tdb {
					again = append(again, fakeRestore{at: h.fake.now(), db: tdb, b: rr.b})
				}
			}
			x.restores = again
			h.fake.seq++
			x.dbs[tdb] = &fakeDB{state: stateRESTORING, created: h.fake.now(), family: old.family, rows: old.rows, applied: old.applied,
				id: old.id, guid: fmt.Sprintf("guid-%d", h.fake.seq)}
		}, "is not the one this move built"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, target := setup(t)
			if tc.member == target {
				t.Fatalf("test member %s is the RECOVER target", tc.member)
			}
			tc.deviate(h, hostOf[tc.member])
			mv := rollback(h)
			p := proven(mv)
			if mv.Status.Rollback != nil || p[tc.member] || !strings.Contains(cond(mv, CondBlocked).Message, tc.want) {
				t.Fatalf("proofs %v rollback %+v condition %+v", p, mv.Status.Rollback, cond(mv, CondBlocked))
			}
			for m, ok := range p {
				if m != tc.member && !ok {
					t.Fatalf("%s lost its proof because of %s", m, tc.member)
				}
			}
			// The deviating member goes to the strict rule: a statement quoting its state.
			id := stateIDs(mv)[tc.member]
			h.update(func(mv *sqlv1alpha1.SQLDatabaseMove) {
				mv.Spec.Rollback.LostMembers = []sqlv1alpha1.MoveLostMember{{Member: tc.member, By: "wave owner", Reason: "checked by hand, holds nothing newer", StateID: id}}
			})
			h.until("rolled back", 20, func(mv *sqlv1alpha1.SQLDatabaseMove) bool { return mv.Status.Phase == PhaseRolledBack })
		})
	}
}

// Round 7, point 2: the operator stopped between the new tier's REMOVE and its "done" record. The
// next pass sees the database out of the group and records the REMOVE done at that observation
// (inferred after restart), so the readings recorded before it can still prove the copies.
func TestR7RemoveDoneInferredAfterRestart(t *testing.T) {
	ctx := context.Background()
	e := newR5(t)
	e.tookTailFromB()
	e.copyAt(ipA, tdb, stateRESTORING, "", "", "150")
	e.copyAt(ipC, tdb, stateRESTORING, "", "", "150")
	b := e.copyAt(ipB, tdb, stateONLINE, "", "", "150") // out of the group, the tail not yet taken
	b.lsn = 200
	rb := e.st.mv.Status.Rollback
	rb.Step, rb.NewTierTail = RStepRemoveFromNewGroup, nil
	sent := e.now.Add(-time.Minute)
	rb.NewGroupRemoval = &sqlv1alpha1.MoveGroupRemoval{Group: r5Group, Primary: "b", SentAt: metav1.NewTime(sent)}
	rb.HardenedReadings = []sqlv1alpha1.MoveHardenedReading{
		{Member: "a", Group: r5Group, Role: roleSECONDARY, LSN: "180", At: metav1.NewTime(sent), PrimarySync: synchronized},
		{Member: "c", Group: r5Group, Role: roleSECONDARY, LSN: "180", At: metav1.NewTime(sent), PrimarySync: synchronized},
	}
	if err := e.r.writeLedger(ctx, e.st.mv, ""); err != nil {
		t.Fatal(err)
	}
	if err := e.r.rRemoveFromNewGroup(ctx, e.st); err != nil {
		t.Fatal(err)
	}
	if rm := rb.NewGroupRemoval; rm.DoneAt == nil || !rm.DoneInferred || rb.Step != RStepNewTierTail {
		t.Fatalf("removal %+v step %s", rm, rb.Step)
	}
	if err := e.r.writeLedger(ctx, e.st.mv, ""); err != nil {
		t.Fatal(err)
	}
	// The tail is taken from b and shipped: a and c are proven by the readings.
	e.tookTailFromB()
	e.st.mv.Status.Rollback.NewGroupRemoval, e.st.mv.Status.Rollback.HardenedReadings = rb.NewGroupRemoval, rb.HardenedReadings
	if q := e.quiet(); q != "" {
		t.Fatalf("the readings did not prove the copies after the inferred REMOVE: %q", q)
	}
}

// Round 7, point 4: a reading proves something only from a secondary the primary showed SYNCHRONIZED
// and not suspended, and never from a member the group's status lists as a former primary.
func TestR7ReadingNeedsASynchronizedSecondary(t *testing.T) {
	for _, tc := range []struct {
		name  string
		edit  func(rb *sqlv1alpha1.MoveRollbackStatus)
		want  string
		fails bool
	}{
		{"synchronized", func(*sqlv1alpha1.MoveRollbackStatus) {}, "", false},
		{"synchronizing", func(rb *sqlv1alpha1.MoveRollbackStatus) { rb.HardenedReadings[0].PrimarySync = "SYNCHRONIZING" }, `"SYNCHRONIZING"`, true},
		{"suspended", func(rb *sqlv1alpha1.MoveRollbackStatus) { rb.HardenedReadings[0].PrimarySuspended = true }, "suspended true", true},
		{"no view", func(rb *sqlv1alpha1.MoveRollbackStatus) { rb.HardenedReadings[0].PrimarySync = "" }, `showed it ""`, true},
		{"former primary", func(rb *sqlv1alpha1.MoveRollbackStatus) { rb.GroupFormerPrimaries = []string{"a"} }, "former primary", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newR5(t)
			e.tookTailFromB()
			e.copyAt(ipA, tdb, stateRESTORING, "", "", "150")
			e.copyAt(ipC, tdb, stateRESTORING, "", "", "150")
			rb := e.st.mv.Status.Rollback
			at := e.now.Add(-9 * time.Minute)
			rb.NewGroupRemoval = &sqlv1alpha1.MoveGroupRemoval{Group: r5Group, Primary: "b", SentAt: metav1.NewTime(at), DoneAt: mt(at)}
			rb.HardenedReadings = []sqlv1alpha1.MoveHardenedReading{
				{Member: "a", Group: r5Group, Role: roleSECONDARY, LSN: "180", At: metav1.NewTime(at), PrimarySync: synchronized},
				{Member: "c", Group: r5Group, Role: roleSECONDARY, LSN: "180", At: metav1.NewTime(at), PrimarySync: synchronized},
			}
			tc.edit(rb)
			if err := e.r.writeLedger(context.Background(), e.st.mv, ""); err != nil {
				t.Fatal(err)
			}
			q := e.quiet()
			if tc.fails != (q != "") || !strings.Contains(q, tc.want) {
				t.Fatalf("quiet %q", q)
			}
			if tc.fails && e.obs("a").Proof != "" {
				t.Fatalf("a proven: %+v", e.obs("a"))
			}
		})
	}
}

// Round 7, point 3: with group.create=false an existing SQLDatabaseGroup could have adopted the
// recovered copy without the move recording it: "never recovered" never applies.
func TestR7NeverRecoveredNeedsTheMoveToCreateTheGroup(t *testing.T) {
	ctx := context.Background()
	e := newR5(t)
	mv := e.st.mv
	chain := e.now.Add(-time.Hour)
	full := BackupSet{Type: TypeFull, FirstLSN: "1", LastLSN: "150", FamilyGUID: "fam-1"}
	for _, m := range []string{"a", "b", "c"} {
		host := map[string]string{"a": ipA, "b": ipB, "c": ipC}[m]
		d := e.copyAt(host, tdb, stateRESTORING, "", "", "150")
		d.id, d.guid, d.created = 7, "guid-"+m, chain.Add(time.Second)
		e.f.mu.Lock()
		e.f.host(host).restores = []fakeRestore{{at: chain.Add(time.Second), db: tdb, b: full}}
		e.f.mu.Unlock()
		ms := memberStatus(mv, m)
		ms.ChainStartedAt, ms.RestoresConfirmed = mt(chain), 1
		ms.RestoreDigest = foldRestore("", full.Type, full.FirstLSN, full.LastLSN)
		ms.CopyIdentity = &sqlv1alpha1.MoveCopyIdentity{DatabaseID: 7, Created: identityTime(d.created), DatabaseGUID: "guid-" + m}
	}
	if err := e.r.writeLedger(ctx, mv, ""); err != nil {
		t.Fatal(err)
	}
	e.st.rec = nil
	if ok, why := e.r.neverRecovered(ctx, e.st); len(ok) != 3 {
		t.Fatalf("the move-built copies were not proven: %v %v", ok, why)
	}
	no := false
	mv.Spec.Group.Create = &no
	e.st.rec = nil
	if ok, _ := e.r.neverRecovered(ctx, e.st); len(ok) != 0 {
		t.Fatalf("never recovered applied with a referenced group: %v", ok)
	}
}
