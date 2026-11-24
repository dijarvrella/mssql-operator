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

package instanceset

import (
	"context"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
)

func (h *harness) member(name string) sqlv1alpha1.MemberStatus {
	h.t.Helper()
	for _, ms := range h.fresh().Status.Members {
		if ms.Name == name {
			return ms
		}
	}
	h.t.Fatalf("member %s not in status", name)
	return sqlv1alpha1.MemberStatus{}
}

func (h *harness) cond(typ string) *metav1.Condition {
	return apimeta.FindStatusCondition(h.fresh().Status.Conditions, typ)
}

func (h *harness) appendMember(name string) error {
	set := h.fresh()
	patch := `[{"op":"add","path":"/spec/members/-","value":{"name":"` + name + `","nodeSelector":{"sqlop.digitaldisruptors.tech/member":"` + name + `"}}}]`
	return k8sClient.Patch(context.Background(), set, client.RawPatch(types.JSONPatchType, []byte(patch)))
}

func (h *harness) resourceVersions() map[string]string {
	out := map[string]string{}
	for k, o := range h.childObjects() {
		out[k] = o.GetResourceVersion()
	}
	return out
}

func (h *harness) sameChildren(before map[string]string) {
	h.t.Helper()
	for k, rv := range h.resourceVersions() {
		if rv != before[k] {
			h.t.Errorf("%s changed (%s -> %s)", k, before[k], rv)
		}
	}
}

// T30 (instance-set side): a member appended to a running set (JSON patch) gets its StatefulSet and
// is Joining; while its pod is Pending the set reports the scheduler's reason and the others stay
// configured; once its pod runs it is configured, trusted by the others, and Active after the gate
// held for ActiveAfter.
func TestEnvAppendMemberJoinsAndBecomesActive(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	h.startAllMembers()
	if err := h.appendMember("d"); err != nil {
		t.Fatalf("the API accepts an appended member: %v", err)
	}
	h.reconcile()
	if err := h.get(StatefulSetName(h.set, "d"), &appsv1.StatefulSet{}); err != nil {
		t.Fatalf("StatefulSet of d: %v", err)
	}
	if ms := h.member("d"); ms.Phase != sqlv1alpha1.MemberJoining {
		t.Fatalf("d must be Joining: %+v", ms)
	}
	for _, m := range []string{"a", "b", "c"} {
		if ms := h.member(m); !ms.Configured || ms.Phase != sqlv1alpha1.MemberActive {
			t.Fatalf("a member without a certificate must not unconfigure %s: %+v", m, ms)
		}
	}

	// Pending: the scheduler's reason.
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: PodName(h.set, "d"), Namespace: h.ns, Labels: MemberLabels(h.set, "d")},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: ContainerName, Image: testDigest}}},
	}
	if err := k8sClient.Create(ctx, pod); err != nil {
		t.Fatal(err)
	}
	pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionFalse,
		Reason: corev1.PodReasonUnschedulable, Message: "0/3 nodes are available: 3 Insufficient memory"}}
	if err := k8sClient.Status().Update(ctx, pod); err != nil {
		t.Fatal(err)
	}
	h.reconcile()
	if c := h.cond(sqlv1alpha1.ConditionMemberUnschedulable); c == nil || c.Status != metav1.ConditionTrue || !strings.Contains(c.Message, "Insufficient memory") {
		t.Fatalf("MemberUnschedulable %+v", c)
	}
	if ms := h.member("a"); !ms.Configured {
		t.Fatalf("a Pending member must not unconfigure the others: %+v", ms)
	}

	// Scheduled and running.
	zero := int64(0)
	if err := k8sClient.Delete(ctx, pod, &client.DeleteOptions{GracePeriodSeconds: &zero}); err != nil {
		t.Fatal(err)
	}
	h.setUpdateRevision("d", "rev1")
	h.makePod("d", "10.2.0.14", "rev1")
	for range 3 {
		h.reconcile()
	}
	ms := h.member("d")
	if !ms.Configured || ms.Phase != sqlv1alpha1.MemberJoining || ms.ActiveSince == nil {
		t.Fatalf("d configured, gate passed, still Joining: %+v", ms)
	}
	for _, m := range []string{"a", "b", "c"} {
		if ms := h.member(m); !ms.Configured {
			t.Fatalf("%s must trust d after its reconfiguration: %+v", m, ms)
		}
	}
	if !strings.Contains(strings.Join(h.sql.batches["10.2.0.11"], "\n"), PeerCertName("d")) {
		t.Fatalf("a must have installed d's certificate")
	}
	h.now = h.now.Add(ActiveAfter + time.Second)
	h.reconcile()
	if ms := h.member("d"); ms.Phase != sqlv1alpha1.MemberActive {
		t.Fatalf("d must be Active after the gate held: %+v", ms)
	}
	if c := h.cond(sqlv1alpha1.ConditionMemberUnschedulable); c == nil || c.Status != metav1.ConditionFalse {
		t.Fatalf("MemberUnschedulable must clear: %+v", c)
	}
}

// Review point 2: a renamed member (stored, the API no longer checks names) makes the set invalid;
// no child changes, and the members of the last valid state are still probed.
func TestEnvRenameKeepsProbing(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	h.startAllMembers()
	before := h.resourceVersions()
	set := h.fresh()
	set.Spec.Members[2].Name = "x"
	if err := k8sClient.Update(ctx, set); err != nil {
		t.Fatalf("the API stores a rename: %v", err)
	}
	h.now = h.now.Add(time.Minute)
	h.reconcile()
	if c := h.cond(CondValid); c == nil || c.Status != metav1.ConditionFalse || !strings.Contains(c.Message, `member "c" was removed from spec.members`) {
		t.Fatalf("Valid %+v", c)
	}
	if c := h.cond(sqlv1alpha1.ConditionMemberRemovalRefused); c == nil || c.Status != metav1.ConditionTrue {
		t.Fatalf("MemberRemovalRefused %+v", c)
	}
	h.sameChildren(before)
	if err := h.get(StatefulSetName(h.set, "x"), &appsv1.StatefulSet{}); !apierrors.IsNotFound(err) {
		t.Fatalf("no StatefulSet for the new name: %v", err)
	}
	s := h.fresh()
	if len(s.Status.Members) != 3 {
		t.Fatalf("the last valid members stay in status: %+v", s.Status.Members)
	}
	for _, ms := range s.Status.Members {
		if !ms.Reachable || ms.LastProbe == nil || !ms.LastProbe.Time.Equal(h.now) {
			t.Fatalf("member %s must still be probed: %+v", ms.Name, ms)
		}
	}
	if got := ServingMembers(s); strings.Join(got, ",") != "a,b,c" {
		t.Fatalf("the groups keep working with the last valid members: %v", got)
	}
}

// Review nit: a reorder of the members is accepted and changes nothing.
func TestEnvReorderChangesNothing(t *testing.T) {
	h := newHarness(t)
	h.startAllMembers()
	before := h.resourceVersions()
	set := h.fresh()
	set.Spec.Members = []sqlv1alpha1.InstanceSetMember{set.Spec.Members[2], set.Spec.Members[0], set.Spec.Members[1]}
	if err := k8sClient.Update(context.Background(), set); err != nil {
		t.Fatalf("a reorder must be accepted: %v", err)
	}
	h.reconcile()
	h.sameChildren(before)
	if s := h.fresh(); s.Status.Phase != PhaseSetReady {
		t.Fatalf("phase %s", s.Status.Phase)
	}
}

// Review of PR #52 (major 1): appending a member to a set whose groups use the default placement
// is accepted; a running group keeps the replicas it records (group package: Members), so nothing
// of it changes when the new member becomes Active.
func TestEnvAppendWithDefaultPlacementGroup(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	h.startAllMembers()
	g := &sqlv1alpha1.SQLDatabaseGroup{
		ObjectMeta: metav1.ObjectMeta{Name: "oms-x", Namespace: h.ns},
		Spec: sqlv1alpha1.SQLDatabaseGroupSpec{InstanceSet: "tier1", DatabaseName: "OMS_X",
			Placement: sqlv1alpha1.GroupPlacement{PreferredPrimary: "a"}},
	}
	if err := k8sClient.Create(ctx, g); err != nil {
		t.Fatal(err)
	}
	g.Status.Replicas = []sqlv1alpha1.GroupReplicaStatus{{Member: "a"}, {Member: "b"}, {Member: "c"}}
	if err := k8sClient.Status().Update(ctx, g); err != nil {
		t.Fatal(err)
	}
	if err := h.appendMember("d"); err != nil {
		t.Fatalf("the API accepts an appended member: %v", err)
	}
	h.reconcile()
	if c := h.cond(CondValid); c == nil || c.Status != metav1.ConditionTrue {
		t.Fatalf("Valid %+v", c)
	}
	if err := h.get(StatefulSetName(h.set, "d"), &appsv1.StatefulSet{}); err != nil {
		t.Fatalf("StatefulSet of d: %v", err)
	}
	if ms := h.member("d"); ms.Phase != sqlv1alpha1.MemberJoining {
		t.Fatalf("d must be Joining: %+v", ms)
	}
}

// drainAll reports every member drained as far as the groups are concerned.
type drainAll struct{ RefuseWithPrimaries }

func (drainAll) DrainProgress(context.Context, *sqlv1alpha1.SQLInstanceSet, string) (bool, string, error) {
	return true, "", nil
}

// T39 (instance-set side): drain, Drained, removal (StatefulSet scaled to 0, PVC kept, certificate
// dropped, name recorded), and the name is never accepted again.
func TestEnvDrainAndRemove(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	h.startAllMembers()

	set := h.fresh()
	set.Spec.Members[2].Drain = true
	if err := k8sClient.Update(ctx, set); err != nil {
		t.Fatal(err)
	}
	h.reconcile()
	if ms := h.member("c"); ms.Phase != sqlv1alpha1.MemberDraining || !strings.Contains(ms.Message, "no group coordinator") {
		t.Fatalf("without a group coordinator drain waits: %+v", ms)
	}
	h.r.Coordinator = drainAll{}
	h.reconcile()
	if ms := h.member("c"); ms.Phase != sqlv1alpha1.MemberDrained {
		t.Fatalf("c must be Drained: %+v", ms)
	}

	// Removal re-checks in the same pass: while c's own probe shows a replica, it stays.
	h.sql.mu.Lock()
	h.sql.replicas["10.2.0.13"] = 1
	h.sql.mu.Unlock()
	set = h.fresh()
	set.Spec.Members = set.Spec.Members[:2]
	if err := k8sClient.Update(ctx, set); err != nil {
		t.Fatal(err)
	}
	h.reconcile()
	if ms := h.member("c"); !strings.Contains(ms.Message, "removal pending") {
		t.Fatalf("removal must wait while c holds a replica: %+v", ms)
	}
	sts0 := &appsv1.StatefulSet{}
	if err := h.get(StatefulSetName(h.set, "c"), sts0); err != nil || (sts0.Spec.Replicas != nil && *sts0.Spec.Replicas == 0) {
		t.Fatalf("c's StatefulSet must not be scaled down yet: %v", err)
	}
	h.sql.mu.Lock()
	h.sql.replicas["10.2.0.13"] = 0
	h.sql.mu.Unlock()
	h.reconcile()
	s := h.fresh()
	if c := apimeta.FindStatusCondition(s.Status.Conditions, CondValid); c == nil || c.Status != metav1.ConditionTrue {
		t.Fatalf("removing a Drained member is valid: %+v", c)
	}
	sts := &appsv1.StatefulSet{}
	if err := h.get(StatefulSetName(h.set, "c"), sts); err != nil || sts.Spec.Replicas == nil || *sts.Spec.Replicas != 0 {
		t.Fatalf("c's StatefulSet must stay, scaled to 0: %v %+v", err, sts.Spec.Replicas)
	}
	if len(s.Status.RemovedMembers) != 1 || s.Status.RemovedMembers[0].Name != "c" || s.Status.RemovedMembers[0].PVC != PVCName(h.set, "c") {
		t.Fatalf("removedMembers %+v", s.Status.RemovedMembers)
	}
	if len(s.Status.Members) != 2 {
		t.Fatalf("status members %+v", s.Status.Members)
	}
	cm := &corev1.ConfigMap{}
	if err := h.get(CertConfigMapName(h.set), cm); err != nil || cm.BinaryData["c"] != nil {
		t.Fatalf("c's certificate must leave the peer set: %v", err)
	}
	h.reconcile()
	if c := h.cond(CondValid); c == nil || c.Status != metav1.ConditionTrue {
		t.Fatalf("the scaled-down StatefulSet of a removed member is known: %+v", c)
	}

	set = h.fresh()
	set.Spec.Members = append(set.Spec.Members, sqlv1alpha1.InstanceSetMember{Name: "c", NodeSelector: map[string]string{"sqlop.digitaldisruptors.tech/member": "c"}})
	if err := k8sClient.Update(ctx, set); err != nil {
		t.Fatal(err)
	}
	h.reconcile()
	if c := h.cond(CondValid); c == nil || c.Status != metav1.ConditionFalse || !strings.Contains(c.Message, "belonged to a removed member") {
		t.Fatalf("a removed name is never used again: %+v", c)
	}
}

// T42 (instance-set side): a set of two members.
func TestEnvTwoMemberSet(t *testing.T) {
	h := newHarness(t)
	set := h.fresh()
	set.Spec.Members = set.Spec.Members[:2]
	if err := k8sClient.Update(context.Background(), set); err != nil {
		t.Fatal(err)
	}
	h.reconcile()
	for _, m := range []string{"a", "b"} {
		if err := h.get(StatefulSetName(h.set, m), &appsv1.StatefulSet{}); err != nil {
			t.Fatalf("%s: %v", m, err)
		}
	}
	if err := h.get(StatefulSetName(h.set, "c"), &appsv1.StatefulSet{}); !apierrors.IsNotFound(err) {
		t.Fatalf("no third member: %v", err)
	}
	if c := h.cond(CondValid); c == nil || c.Status != metav1.ConditionTrue {
		t.Fatalf("Valid %+v", c)
	}
}
