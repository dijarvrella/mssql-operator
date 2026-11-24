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

import (
	"context"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/group"
)

// pairTenant applies what config/tenant-rbac applies in the tenant namespace: the Role
// mssql-operator-tenant-login with annotation login-for=<groupNamespace>/<groupName> and update on
// the login Secret. loginFor overrides the annotation ("" = the right one).
func pairTenant(t *testing.T, tenantNS, groupNS, loginFor string) {
	t.Helper()
	ctx := context.Background()
	if err := k8sClient.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: tenantNS}}); err != nil && !apierrors.IsAlreadyExists(err) {
		t.Fatal(err)
	}
	if loginFor == "" {
		loginFor = groupNS + "/" + groupName
	}
	want := &rbacv1.Role{
		ObjectMeta: metav1.ObjectMeta{Name: group.TenantRoleName, Namespace: tenantNS, Annotations: map[string]string{group.AnnotationLoginFor: loginFor}},
		Rules: []rbacv1.PolicyRule{
			{APIGroups: []string{""}, Resources: []string{"secrets"}, Verbs: []string{"create"}},
			{APIGroups: []string{""}, Resources: []string{"secrets"}, ResourceNames: []string{"oms-sql-login"}, Verbs: []string{"get", "update", "patch"}},
		},
	}
	cur := &rbacv1.Role{}
	err := k8sClient.Get(ctx, types.NamespacedName{Name: group.TenantRoleName, Namespace: tenantNS}, cur)
	switch {
	case apierrors.IsNotFound(err):
		if err := k8sClient.Create(ctx, want); err != nil {
			t.Fatal(err)
		}
	case err != nil:
		t.Fatal(err)
	default:
		cur.Annotations, cur.Rules = want.Annotations, want.Rules
		if err := k8sClient.Update(ctx, cur); err != nil {
			t.Fatal(err)
		}
	}
}

func unpairTenant(t *testing.T, tenantNS string) {
	t.Helper()
	err := k8sClient.Delete(context.Background(), &rbacv1.Role{ObjectMeta: metav1.ObjectMeta{Name: group.TenantRoleName, Namespace: tenantNS}})
	if err != nil && !apierrors.IsNotFound(err) {
		t.Fatal(err)
	}
}

// SQLOP-21 (2): a move whose group has spec.login is not ReadyForCutover while the tenant
// namespace is not paired with the group, starts no cutover (so nobody is asked to stop the
// tenant), says why in its conditions, and starts once the pairing is in place. A pairing removed
// after the cutover started holds it at WaitTenantStopped, before anything reaches the source.
func TestLoginNotPairedHoldsTheCutover(t *testing.T) {
	const tenantNS = "tenant-sqlop21-unpaired"
	unpairTenant(t, tenantNS)
	h := newHarness(t, func(mv *sqlv1alpha1.SQLDatabaseMove) {
		mv.Spec.Group.Login = &sqlv1alpha1.GroupLoginSpec{Secret: sqlv1alpha1.TenantSecretRef{Namespace: tenantNS}}
	})
	notPaired := func(mv *sqlv1alpha1.SQLDatabaseMove) bool {
		c := cond(mv, CondReadyForCutover)
		return c != nil && c.Reason == ReasonLoginNotPaired
	}
	mv := h.until("following, not paired", 40, notPaired)
	c := cond(mv, CondReadyForCutover)
	if c.Status != metav1.ConditionFalse || mv.Status.Phase != PhaseFollowing ||
		!strings.Contains(c.Message, "namespace "+tenantNS+" is not paired with this group") || !strings.Contains(c.Message, "tenant is not to be stopped") {
		t.Fatalf("phase %s, ReadyForCutover %+v", mv.Status.Phase, c)
	}
	h.requestCutover(true)
	for range 5 {
		h.step()
	}
	mv = h.get()
	if mv.Status.Cutover != nil {
		t.Fatalf("a cutover started while the namespace is not paired: step %s", mv.Status.Cutover.Step)
	}
	if c := cond(mv, CondCutover); c == nil || c.Reason != "NotStarted" || !strings.Contains(c.Message, "is not paired") {
		t.Fatalf("Cutover condition %+v", c)
	}
	if w := sourceWrites(h.fake); len(w) != 0 {
		t.Fatalf("statements reached the source: %v", w)
	}

	// Paired with another group: still refused, and the message names what the Role says.
	pairTenant(t, tenantNS, h.ns, "other-ns/other-group")
	mv = h.until("wrong pairing reported", 5, func(mv *sqlv1alpha1.SQLDatabaseMove) bool {
		c := cond(mv, CondReadyForCutover)
		return c != nil && c.Reason == ReasonLoginNotPaired && strings.Contains(c.Message, `"other-ns/other-group"`)
	})
	if mv.Status.Cutover != nil {
		t.Fatal("a cutover started with the namespace paired to another group")
	}

	// Paired: ready, and the requested cutover starts and waits for the tenant stop.
	pairTenant(t, tenantNS, h.ns, "")
	h.until("waiting for the tenant stop", 10, func(mv *sqlv1alpha1.SQLDatabaseMove) bool {
		c := cond(mv, CondBlocked)
		return mv.Status.Cutover != nil && mv.Status.Cutover.Step == StepWaitTenantStopped && c != nil && c.Reason == "Waiting"
	})

	// The pairing is removed before the tenant stop: the cutover holds, nothing reaches the source.
	unpairTenant(t, tenantNS)
	h.update(func(mv *sqlv1alpha1.SQLDatabaseMove) { mv.Spec.Cutover.TenantStopped = true })
	mv = h.until("held at the tenant stop", 5, func(mv *sqlv1alpha1.SQLDatabaseMove) bool {
		c := cond(mv, CondBlocked)
		return c != nil && c.Status == metav1.ConditionTrue && c.Reason == ReasonLoginNotPaired
	})
	if mv.Status.Cutover.Step != StepWaitTenantStopped || mv.Status.Cutover.TenantStoppedAt != nil {
		t.Fatalf("the cutover passed the tenant stop without the pairing: step %s", mv.Status.Cutover.Step)
	}
	if m := cond(mv, CondBlocked).Message; !strings.Contains(m, "tenantStopped is set") || !strings.Contains(m, "can start again on the old tier") ||
		strings.Contains(m, "is not to be stopped") {
		t.Fatalf("the message must fit a tenant already marked stopped: %s", m)
	}
	if w := sourceWrites(h.fake); len(w) != 0 {
		t.Fatalf("statements reached the source: %v", w)
	}
	// Paired again: the cutover goes on past the tenant stop.
	pairTenant(t, tenantNS, h.ns, "")
	h.until("past the tenant stop", 10, func(mv *sqlv1alpha1.SQLDatabaseMove) bool {
		return mv.Status.Cutover != nil && mv.Status.Cutover.TenantStoppedAt != nil
	})
}

// SQLOP-21 (2): without spec.login nothing is read and nothing waits for a pairing.
func TestNoLoginNeedsNoPairing(t *testing.T) {
	h := newHarness(t, nil)
	mv := h.until("ready", 40, ready)
	if c := cond(mv, CondReadyForCutover); c == nil || c.Status != metav1.ConditionTrue {
		t.Fatalf("ReadyForCutover %+v", c)
	}
}
