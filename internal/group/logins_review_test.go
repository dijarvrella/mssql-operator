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

// Regression tests for the review of PR #16 (SQLOP-7). The first is the reviewer's reproduction.

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/logins"
)

// B1: a login with the tenant's name but another SID exists on every member: no user is mapped to
// it and nothing is granted.
func TestReviewerForeignLoginGetsDBOwner(t *testing.T) {
	h := newHarness(t, "")
	foreign := []byte{9, 9, 9, 9}
	h.fake.mu.Lock()
	for _, ip := range []string{ipA, ipB, ipC} {
		h.fake.byHost[ip].logins[loginName] = &logins.Observed{Name: loginName, SID: foreign, Hash: []byte{1}}
	}
	h.fake.mu.Unlock()
	h.loginGroup(nil)
	h.reconcileN("g", 12)
	h.fake.mu.Lock()
	defer h.fake.mu.Unlock()
	for name, u := range h.fake.users[db] {
		if bytes.Equal(u.sid, foreign) {
			t.Errorf("user %q in %s is mapped to the FOREIGN login SID (owner=%v)", name, db, u.owner)
		}
	}
	if len(h.fake.users[db]) != 0 {
		t.Errorf("no user at all may be created: %v", h.fake.users[db])
	}
}

// B1: credentials exist and the user was mapped; then the primary's login of our name is
// replaced by one with another SID and the database loses the user: no user is created for it.
func TestReviewForeignLoginOnPrimaryOnly(t *testing.T) {
	h := newHarness(t, "")
	h.loginGroup(nil)
	h.reconcileN("g", 10)
	h.fake.mu.Lock()
	h.fake.byHost[ipB].logins[loginName] = &logins.Observed{Name: loginName, SID: []byte{8, 8}, Hash: []byte{1}}
	h.fake.users[db] = map[string]*fakeUser{}
	h.fake.mu.Unlock()
	h.now = h.now.Add(10 * time.Minute) // the user check is due
	n := h.count(ipB, kUser)
	h.reconcileN("g", 4)
	if len(h.fake.users[db]) != 0 || h.count(ipB, kUser) != n {
		t.Fatalf("no user statement on a primary whose login is not ours: %v", h.fake.users[db])
	}
	if c := cond(h.group("g"), CondLogins); c == nil || c.Status != metav1.ConditionFalse {
		t.Fatalf("not ready: %+v", c)
	}
}

// B1(2): two groups whose logins would share a name: the newer gets no login, no user, no Secret.
func TestReviewLoginNameUniqueAcrossGroups(t *testing.T) {
	h := newHarness(t, "")
	h.loginGroup(func(g *sqlv1alpha1.SQLDatabaseGroup) { g.Spec.Login.Name = "oms_shared" })
	h.reconcileN("g", 10)
	time.Sleep(1100 * time.Millisecond)
	other := h.tenantNS() + "-2"
	if err := k8sClient.Create(context.Background(), &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: other}}); err != nil {
		t.Fatal(err)
	}
	h.fake.addDBNamed("OMS_Second")
	h.newGroup("h", "b", func(g *sqlv1alpha1.SQLDatabaseGroup) {
		g.Spec.DatabaseName = "OMS_Second"
		g.Spec.Login = &sqlv1alpha1.GroupLoginSpec{Name: "oms_shared", Secret: sqlv1alpha1.TenantSecretRef{Namespace: other}}
	})
	h.pairTenant(other, h.ns+"/h", "oms-sql-login")
	n := len(h.fake.all())
	h.reconcileN("h", 6)
	gh := h.group("h")
	if c := cond(gh, CondLogins); c == nil || c.Reason != "LoginConflict" || !strings.Contains(c.Message, "already uses login oms_shared") {
		t.Fatalf("LoginConflict expected: %+v", c)
	}
	for _, l := range h.fake.all()[n:] {
		if strings.HasSuffix(l, kLogin) || strings.HasSuffix(l, kUser) {
			t.Fatalf("the loser sends no login or user statement: %v", h.fake.all()[n:])
		}
	}
	if h.fake.users["OMS_Second"] != nil {
		t.Fatalf("no user in the loser's database")
	}
	if err := k8sClient.Get(context.Background(), types.NamespacedName{Name: "oms-sql-login", Namespace: other}, &corev1.Secret{}); !apierrors.IsNotFound(err) {
		t.Fatalf("no Secret for the loser: %v", err)
	}
	if c := cond(h.group("g"), CondLogins); c.Status != metav1.ConditionTrue {
		t.Fatalf("the older group is unaffected: %+v", c)
	}
}

// Should-fix 4: one group per tenant namespace; and a namespace not paired with this group (Role
// annotation names another group, or no Role) receives nothing.
func TestReviewTenantNamespacePairing(t *testing.T) {
	h := newHarness(t, "")
	h.loginGroup(nil)
	h.pairTenant(h.tenantNS(), h.ns+"/someone-else", "oms-sql-login") // copy-paste mistake
	h.reconcileN("g", 10)
	if err := k8sClient.Get(context.Background(), types.NamespacedName{Name: "oms-sql-login", Namespace: h.tenantNS()}, &corev1.Secret{}); !apierrors.IsNotFound(err) {
		t.Fatalf("no Secret in a namespace paired with another group: %v", err)
	}
	if c := cond(h.group("g"), CondLogins); c == nil || !strings.Contains(c.Message, "not with "+h.ns+"/g") {
		t.Fatalf("pairing message expected: %+v", c)
	}
	h.pairTenant(h.tenantNS(), h.ns+"/g", "oms-sql-login")
	h.reconcileN("g", 2)
	h.tenantSecret()
	// A second group pointing at the same tenant namespace is refused.
	time.Sleep(1100 * time.Millisecond)
	h.fake.addDBNamed("OMS_Second")
	h.newGroup("h", "b", func(g *sqlv1alpha1.SQLDatabaseGroup) {
		g.Spec.DatabaseName = "OMS_Second"
		g.Spec.Login = &sqlv1alpha1.GroupLoginSpec{Secret: sqlv1alpha1.TenantSecretRef{Namespace: h.tenantNS(), Name: "other-name"}}
	})
	h.reconcileN("h", 4)
	if c := cond(h.group("h"), CondLogins); c == nil || c.Reason != "LoginConflict" || !strings.Contains(c.Message, "one group per tenant namespace") {
		t.Fatalf("namespace conflict expected: %+v", c)
	}
}

// A custom Secret name must be the one the tenant Role grants update on.
func TestReviewCustomSecretNameNeedsMatchingRole(t *testing.T) {
	h := newHarness(t, "")
	h.loginGroup(func(g *sqlv1alpha1.SQLDatabaseGroup) { g.Spec.Login.Secret.Name = "custom-sql" })
	h.reconcileN("g", 10)
	if c := cond(h.group("g"), CondLogins); c == nil || !strings.Contains(c.Message, "does not grant update on Secret custom-sql") {
		t.Fatalf("Role/name mismatch message expected: %+v", c)
	}
	h.pairTenant(h.tenantNS(), h.ns+"/g", "custom-sql")
	h.reconcileN("g", 2)
	if err := k8sClient.Get(context.Background(), types.NamespacedName{Name: "custom-sql", Namespace: h.tenantNS()}, &corev1.Secret{}); err != nil {
		t.Fatalf("written once the Role names it: %v", err)
	}
}

// Should-fix 1: TRUSTWORTHY or DB_CHAINING on: no user, no grant, a condition naming the setting;
// the setting is never changed by the operator.
func TestReviewTrustworthyRefusesGrant(t *testing.T) {
	for _, setting := range []string{"TRUSTWORTHY", "DB_CHAINING"} {
		t.Run(setting, func(t *testing.T) {
			h := newHarness(t, "")
			h.loginGroup(nil)
			h.fake.mu.Lock()
			d := h.fake.byHost[ipB].dbs[db]
			d.Trustworthy, d.DBChaining, d.Owner = setting == "TRUSTWORTHY", setting == "DB_CHAINING", "sa"
			h.fake.byHost[ipB].dbs[db] = d
			h.fake.mu.Unlock()
			h.reconcileN("g", 10)
			if len(h.fake.users[db]) != 0 {
				t.Fatalf("no user while %s is ON", setting)
			}
			c := cond(h.group("g"), CondLogins)
			if c == nil || c.Status != metav1.ConditionFalse || !strings.Contains(c.Message, setting+" ON") || !strings.Contains(c.Message, "never changes it") {
				t.Fatalf("condition naming %s expected: %+v", setting, c)
			}
			for _, l := range h.fake.all() {
				if strings.Contains(l, "TRUSTWORTHY") {
					t.Fatalf("the setting is never changed by the operator")
				}
			}
		})
	}
}

// Also: a lost credential Secret never produces a new SID next to existing logins.
func TestReviewCredentialSecretDeletedBlocks(t *testing.T) {
	h := newHarness(t, "")
	h.loginGroup(nil)
	h.reconcileN("g", 10)
	sid := h.fake.loginOn(ipA, loginName).SID
	if err := k8sClient.Delete(context.Background(), h.credSecret()); err != nil {
		t.Fatal(err)
	}
	n := len(h.fake.all())
	h.reconcileN("g", 3)
	c := cond(h.group("g"), CondLogins)
	if c == nil || c.Reason != "CredentialsMissing" || !strings.Contains(c.Message, "no new SID") || !strings.Contains(c.Message, "Restore the Secret") {
		t.Fatalf("CredentialsMissing with the runbook step expected: %+v", c)
	}
	if err := k8sClient.Get(context.Background(), types.NamespacedName{Name: "sqlop-login-g", Namespace: h.ns}, &corev1.Secret{}); !apierrors.IsNotFound(err) {
		t.Fatalf("no new credential Secret while logins exist: %v", err)
	}
	for _, l := range h.fake.all()[n:] {
		if strings.HasSuffix(l, kLogin) {
			t.Fatalf("no login statement")
		}
	}
	if !bytes.Equal(h.fake.loginOn(ipA, loginName).SID, sid) {
		t.Fatalf("SID unchanged")
	}
}

// Carried from SQLOP-5: the AG name cannot change between CREATE and the first observation.
func TestReviewAGNameFixedFromCreate(t *testing.T) {
	h := newHarness(t, "")
	h.fake.addDB(ipB, stateONLINE)
	h.newGroup("g", "b", nil)
	h.reconcile("g") // CREATE sent; the group is not observed yet
	g := h.group("g")
	if g.Status.BootstrapAvailabilityGroupName != "AG_OMS_SkoolKraft" || g.Status.AvailabilityGroupName != "" {
		t.Fatalf("name recorded before CREATE, group not yet observed: %+v", g.Status)
	}
	g.Spec.AvailabilityGroupName = "AG_Other"
	if err := k8sClient.Update(context.Background(), g); err == nil || !strings.Contains(err.Error(), "CREATE AVAILABILITY GROUP was attempted") {
		t.Fatalf("a name edit after CREATE must be refused: %v", err)
	}
	h.reconcileN("g", 6)
	if g := h.group("g"); g.Status.AvailabilityGroupName != "AG_OMS_SkoolKraft" || g.Status.Phase != PhaseHealthy {
		t.Fatalf("healthy under the attempted name: %+v", g.Status)
	}
}

// R2-4 (reviewer): both annotations set together, before the switch: the old slot stays enabled.
func TestR2MineConfirmationPresetDisablesAtSwitch(t *testing.T) {
	h := newHarness(t, "")
	h.loginGroup(nil)
	h.reconcileN("g", 10)
	h.annotate(AnnotationRotateLogin, "rot-1")
	h.annotate(AnnotationDisablePreviousLogin, "rot-1")
	h.reconcileN("g", 8)
	g := h.group("g")
	if g.Status.Login.ActiveSlot != logins.SlotB {
		t.Fatalf("setup: not switched: %+v", g.Status.Login)
	}
	h.now = h.now.Add(time.Hour)
	h.reconcileN("g", 3)
	if l := h.fake.loginOn(ipA, loginName); l == nil || l.Disabled {
		t.Fatalf("a confirmation prepared before the switch must never disable the old slot")
	}
}

// R2-4: the operator's token before the minimum age, then after it with a live session, then with
// no session.
func TestR2ConfirmationTokenAndMinimumAge(t *testing.T) {
	h := newHarness(t, "")
	h.loginGroup(nil)
	h.reconcileN("g", 10)
	h.annotate(AnnotationRotateLogin, "rot-1")
	h.reconcileN("g", 6)
	ls := h.group("g").Status.Login
	if ls.ActiveSlot != logins.SlotB || ls.ConfirmToken == "" {
		t.Fatalf("switched with a token expected: %+v", ls)
	}
	h.annotate(AnnotationDisablePreviousLogin, ls.ConfirmToken)
	h.now = h.now.Add(5 * time.Minute) // before the default 15 minutes
	h.reconcileN("g", 3)
	if l := h.fake.loginOn(ipA, loginName); l.Disabled {
		t.Fatalf("the right token before the minimum age must not disable")
	}
	if c := cond(h.group("g"), CondPreviousLogin); c == nil || !strings.Contains(c.Message, "accepted from") {
		t.Fatalf("the condition says from when: %+v", c)
	}
	h.fake.mu.Lock()
	h.fake.byHost[ipB].sessions[loginName] = 1
	h.fake.mu.Unlock()
	h.now = h.now.Add(20 * time.Minute)
	h.reconcileN("g", 3)
	if l := h.fake.loginOn(ipA, loginName); l.Disabled {
		t.Fatalf("the right token after the minimum age with a live session must not disable")
	}
	h.fake.mu.Lock()
	h.fake.byHost[ipB].sessions[loginName] = 0
	h.fake.mu.Unlock()
	h.reconcileN("g", 3)
	for _, host := range []string{ipA, ipB, ipC} {
		if l := h.fake.loginOn(host, loginName); !l.Disabled {
			t.Fatalf("the right token, after the minimum age, no session: disabled on %s expected", host)
		}
	}
}

// (a): CREATE USER bound to a foreign login: verified right after creation, nothing granted, a
// condition naming the user and the login that persists.
func TestReviewUserMappingVerifiedAfterCreate(t *testing.T) {
	h := newHarness(t, "")
	h.fake.mu.Lock()
	h.fake.byHost[ipB].logins["someone"] = &logins.Observed{Name: "someone", SID: []byte{7, 7}}
	h.fake.createUserSID = []byte{7, 7}
	h.fake.mu.Unlock()
	h.loginGroup(nil)
	h.reconcileN("g", 10)
	u := h.fake.users[db][loginName]
	if u == nil || u.owner {
		t.Fatalf("the user exists but must not be granted db_owner: %+v", u)
	}
	for range 2 {
		c := cond(h.group("g"), CondLogins)
		if c == nil || c.Status != metav1.ConditionFalse || !strings.Contains(c.Message, loginName) || !strings.Contains(c.Message, "someone") {
			t.Fatalf("condition naming the user and the foreign login expected: %+v", c)
		}
		h.now = h.now.Add(10 * time.Minute)
		h.reconcileN("g", 2)
	}
	if h.fake.users[db][loginName].owner {
		t.Fatalf("never granted later either")
	}
}
