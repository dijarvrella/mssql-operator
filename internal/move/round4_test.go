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

// Regression tests for the fourth review round of PR #25.

import (
	"context"
	"net"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
)

// The reviewer's round-4 probe, kept: RECOVER was sent to b, the tenant ran on b, the group object
// was deleted, and b came back RESOLVING (EXTERNAL group, nobody sets its role). No copy is writable,
// but b may hold the newest writes: the way back must not proceed and the new tier is not quiet.
// No envtest: a fake client and the fake SQL side.
func TestR4WayBackRefusesAResolvingExPrimary(t *testing.T) {
	sch := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(sch)
	_ = sqlv1alpha1.AddToScheme(sch)
	kc := fake.NewClientBuilder().WithScheme(sch).Build()
	now := time.Now()
	f := newFakeSQL(func() time.Time { return now })
	src := f.host(srcHost)
	src.dbs[tdb] = &fakeDB{state: stateRESTORING, family: "fam-1", created: now.Add(-48 * time.Hour)}
	tailURL := diskPfx + "OMS_SkoolKraft_tail_x_1.trn"
	src.history = append(src.history, BackupSet{UUID: "u-tail", Type: TypeLog, FirstLSN: "100", LastLSN: "200", FamilyGUID: "fam-1",
		Finished: now.Add(-24 * time.Hour), Devices: []string{tailURL}, Host: srcHost})
	f.host(ipA).dbs[tdb] = &fakeDB{state: stateONLINE, group: groupName, role: "SECONDARY", family: "fam-1"}
	f.host(ipB).dbs[tdb] = &fakeDB{state: stateONLINE, group: groupName, role: "RESOLVING", family: "fam-1"}
	f.host(ipC).dbs[tdb] = &fakeDB{state: stateONLINE, group: groupName, role: "SECONDARY", family: "fam-1"}
	srv, broker := f.ident(srcHost)
	mv := &sqlv1alpha1.SQLDatabaseMove{ObjectMeta: metav1.ObjectMeta{Name: "m", Namespace: "sqlop"}}
	mv.Spec.DatabaseName, mv.Spec.Group.Name, mv.Spec.Source.Endpoint = tdb, groupName, "oms-ag"
	mv.Spec.Rollback.Requested, mv.Spec.Rollback.AllowSourceRecovery = true, true
	mv.Status.SourceFamilyGUID = "fam-1"
	mv.Status.SourceIdentity = &sqlv1alpha1.MoveSourceIdentity{Endpoint: "oms-ag", Address: net.JoinHostPort(srcHost, "1433"), Server: srv, BrokerGUID: broker, FamilyGUID: "fam-1"}
	mv.Status.Cutover = &sqlv1alpha1.MoveCutoverStatus{PreferredPrimary: "b", Members: []string{"a", "b", "c"}, RecoverSentTo: "b", TailURL: tailURL,
		Tail: &sqlv1alpha1.MoveBackupRef{Type: TypeLog, Devices: []string{tailURL}, FirstLSN: "100", LastLSN: "200"}}
	r := &Reconciler{Client: kc, APIReader: kc, SQL: f, Runner: &Runner{}}
	st := &state{mv: mv, members: []string{"a", "b", "c"}, now: now,
		targets:  map[string]Target{"a": {Host: ipA}, "b": {Host: ipB}, "c": {Host: ipC}},
		endpoint: SourceEndpoint{Name: "oms-ag", Host: srcHost, Port: 1433},
		source:   Target{Host: srcHost, Port: 1433}}
	path, prim, err := r.choosePath(context.Background(), st)
	if err == nil {
		t.Fatalf("the way back proceeds (path %q, primary %q) although b is RESOLVING and may hold the newest writes", path, prim)
	}
	if !strings.Contains(err.Error(), "b: ONLINE, in availability group "+groupName+" as RESOLVING") {
		t.Fatalf("the condition does not say what was seen on b: %v", err)
	}
	quiet, qerr := r.newTierQuiet(context.Background(), st)
	if qerr != nil || quiet == "" || !strings.Contains(quiet, "RESOLVING") {
		t.Fatalf("the new tier counts as quiet with b RESOLVING: %q %v", quiet, qerr)
	}
	for _, o := range mv.Status.WayBackObservations {
		if o.Proof != "" {
			t.Fatalf("a member in a group was counted as proven: %+v", o)
		}
	}
}

// Item 2: the alarm needs nothing but the recorded REMOVE time: shown with SourceCredentials when
// the credential cannot be read, and before the allowlist's first read after a restart.
func TestR4AlarmDoesNotDependOnCredentialOrAllowlist(t *testing.T) {
	h := newHarness(t, nil)
	h.fake.after = func(host, stmt string) {
		if host == srcHost && strings.Contains(stmt, "REMOVE DATABASE") {
			h.fake.host(srcHost).dbs[tdb].sessions = 1
		}
	}
	h.startCutover()
	h.until("removed", 60, func(mv *sqlv1alpha1.SQLDatabaseMove) bool {
		return mv.Status.Cutover != nil && mv.Status.Cutover.RemovedFromSourceGroupAt != nil
	})
	ctx := context.Background()
	if err := k8sClient.Delete(ctx, &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "legacy-sa", Namespace: h.ns}}); err != nil {
		t.Fatal(err)
	}
	h.step()
	mv := h.get()
	if c := cond(mv, CondOutsideGroup); c == nil || c.Status != metav1.ConditionTrue {
		t.Fatalf("no alarm while the credential cannot be read: %+v", c)
	}
	if r := blockedReason(mv); r != "SourceCredentials" {
		t.Fatalf("blocked reason %q", r)
	}
	// After a restart, before the allowlist's first read.
	r := h.newReconciler()
	r.Sources, r.SourcesFile = nil, "/nonexistent/move-sources.yaml"
	if _, err := r.Reconcile(ctx, reqMove(h)); err != nil {
		t.Fatal(err)
	}
	if c := cond(h.get(), CondOutsideGroup); c == nil || c.Status != metav1.ConditionTrue || !strings.Contains(c.Message, "OUTSIDE its availability group") {
		t.Fatalf("no alarm before the allowlist's first read: %+v", c)
	}
}

// Item 3: after a restart (no entry held in memory) a valid but different entry is a person's
// stop; the same entry goes on.
func TestR4ChangedEntryAfterRestartIsAStop(t *testing.T) {
	for _, changed := range []bool{true, false} {
		// A subtest each: one move per source database exists cluster-wide, and each harness's move
		// is removed when its (sub)test ends.
		t.Run(map[bool]string{true: "changed", false: "same"}[changed], func(t *testing.T) { checkEntryAfterRestart(t, changed) })
	}
}

func checkEntryAfterRestart(t *testing.T, changed bool) {
	{
		h := newHarness(t, nil)
		h.fake.after = func(host, stmt string) {
			if host == srcHost && strings.Contains(stmt, "REMOVE DATABASE") {
				h.fake.host(srcHost).dbs[tdb].sessions = 1
			}
		}
		h.startCutover()
		h.until("removed", 60, func(mv *sqlv1alpha1.SQLDatabaseMove) bool {
			return mv.Status.Cutover != nil && mv.Status.Cutover.RemovedFromSourceGroupAt != nil
		})
		_, rec, err := h.r.readLedger(context.Background(), h.get())
		if err != nil || rec.EntryHash == "" {
			t.Fatalf("no entry fingerprint in the record: %+v %v", rec, err)
		}
		h.r = h.newReconciler() // restart
		if changed {
			e := h.r.Sources["oms-ag"]
			e.CertificateSHA256 = strings.Repeat("ef", 32)
			h.r.Sources = map[string]SourceEndpoint{"oms-ag": e}
		}
		h.fake.mu.Lock()
		h.fake.host(srcHost).dbs[tdb].sessions = 0
		h.fake.after = nil
		h.fake.mu.Unlock()
		n := len(sourceWrites(h.fake))
		h.step()
		mv := h.get()
		if changed {
			if r := blockedReason(mv); r != ReasonOutsideGroup || len(sourceWrites(h.fake)) != n || !strings.Contains(cond(mv, CondBlocked).Message, "differs from the one recorded") {
				t.Fatalf("a changed entry after a restart was not a stop: %q %+v", r, cond(mv, CondBlocked))
			}
		} else if mv.Status.Cutover.StoppedAt == nil {
			h.until("tail taken with the same entry", 5, func(mv *sqlv1alpha1.SQLDatabaseMove) bool { return mv.Status.Cutover.StoppedAt != nil })
		}
	}
}

func reqMove(h *harness) ctrl.Request {
	return ctrl.Request{NamespacedName: types.NamespacedName{Name: "move-skoolkraft", Namespace: h.ns}}
}
