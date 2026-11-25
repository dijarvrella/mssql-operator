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
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/logins"
)

// recordingRecorder keeps every Event note (to prove no secret value reaches an Event).
type recordingRecorder struct {
	mu    sync.Mutex
	notes []string
}

func (r *recordingRecorder) Eventf(_ runtime.Object, _ runtime.Object, typ, reason, action, note string, args ...any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.notes = append(r.notes, typ+" "+reason+" "+action+" "+fmt.Sprintf(note, args...))
}

func (r *recordingRecorder) all() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return strings.Join(r.notes, "\n")
}

const loginName = "oms_skoolkraft"

func (h *harness) tenantNS() string { return h.ns + "-tenant" }

func (h *harness) loginGroup(mutate func(*sqlv1alpha1.SQLDatabaseGroup)) {
	h.t.Helper()
	if err := k8sClient.Create(context.Background(), &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: h.tenantNS()}}); err != nil && !apierrors.IsAlreadyExists(err) {
		h.t.Fatal(err)
	}
	h.fake.addDB(ipB, stateONLINE)
	h.newGroup("g", "b", func(g *sqlv1alpha1.SQLDatabaseGroup) {
		g.Spec.Login = &sqlv1alpha1.GroupLoginSpec{Secret: sqlv1alpha1.TenantSecretRef{Namespace: h.tenantNS()}}
		if mutate != nil {
			mutate(g)
		}
	})
	h.pairTenant(h.tenantNS(), h.ns+"/g", "oms-sql-login")
}

// pairTenant applies the tenant Role of config/tenant-rbac (annotation and Secret name as given).
func (h *harness) pairTenant(ns, loginFor, secretName string) {
	h.t.Helper()
	role := &rbacv1.Role{
		ObjectMeta: metav1.ObjectMeta{Name: TenantRoleName, Namespace: ns, Annotations: map[string]string{AnnotationLoginFor: loginFor}},
		Rules: []rbacv1.PolicyRule{
			{APIGroups: []string{""}, Resources: []string{"secrets"}, Verbs: []string{"create"}},
			{APIGroups: []string{""}, Resources: []string{"secrets"}, ResourceNames: []string{secretName}, Verbs: []string{"get", "update", "patch"}},
		},
	}
	existing := &rbacv1.Role{}
	if err := k8sClient.Get(context.Background(), types.NamespacedName{Name: TenantRoleName, Namespace: ns}, existing); err == nil {
		existing.Annotations, existing.Rules = role.Annotations, role.Rules
		if err := k8sClient.Update(context.Background(), existing); err != nil {
			h.t.Fatal(err)
		}
		return
	}
	if err := k8sClient.Create(context.Background(), role); err != nil {
		h.t.Fatal(err)
	}
}

func (h *harness) tenantSecret() *corev1.Secret {
	h.t.Helper()
	s := &corev1.Secret{}
	if err := k8sClient.Get(context.Background(), types.NamespacedName{Name: "oms-sql-login", Namespace: h.tenantNS()}, s); err != nil {
		h.t.Fatalf("tenant Secret: %v", err)
	}
	return s
}

func (h *harness) credSecret() *corev1.Secret {
	h.t.Helper()
	s := &corev1.Secret{}
	if err := k8sClient.Get(context.Background(), types.NamespacedName{Name: "sqlop-login-g", Namespace: h.ns}, s); err != nil {
		h.t.Fatalf("credential Secret: %v", err)
	}
	return s
}

func (h *harness) count(host, k string) int {
	n := 0
	for _, x := range h.fake.kinds(host) {
		if x == k {
			n++
		}
	}
	return n
}

// assertNoSecretValues fails if any password or hash appears in status, conditions or Events.
func (h *harness) assertNoSecretValues() {
	h.t.Helper()
	cs := h.credSecret()
	g := h.group("g")
	st, _ := json.Marshal(g.Status)
	hay := string(st) + "\n" + h.rec.all()
	for k, v := range cs.Data {
		if (strings.HasSuffix(k, "_PASSWORD") || strings.HasSuffix(k, "_HASH")) && len(v) > 0 && strings.Contains(hay, string(v)) {
			h.t.Fatalf("secret value of %s appears in status or Events", k)
		}
	}
}

// assertPasswordNeverSent fails when any batch the fake server received (Exec, or Query with its
// arguments) contains a slot's password (#60: no plain tenant password reaches SQL Server).
func (h *harness) assertPasswordNeverSent() {
	h.t.Helper()
	h.fake.mu.Lock()
	n := len(h.fake.sent)
	h.fake.mu.Unlock()
	if n == 0 {
		h.t.Fatal("no statement recorded")
	}
	for k, v := range h.credSecret().Data {
		if strings.HasSuffix(k, "_PASSWORD") && len(v) > 0 && h.fake.sentContaining(string(v)) > 0 {
			h.t.Fatalf("the password of %s was sent to SQL Server", k)
		}
	}
}

func TestEnvLoginsCreatedEverywhereWithSameSIDAndHash(t *testing.T) {
	h := newHarness(t, "")
	h.loginGroup(nil)
	h.reconcileN("g", 10)
	g := h.group("g")
	if c := cond(g, CondLogins); c == nil || c.Status != metav1.ConditionTrue {
		t.Fatalf("LoginsReady expected: %+v", c)
	}
	if g.Status.Login.Name != loginName || g.Status.Login.ActiveSlot != logins.SlotA || g.Status.Login.ActiveLogin != loginName {
		t.Fatalf("login status: %+v", g.Status.Login)
	}
	la, lb, lc := h.fake.loginOn(ipA, loginName), h.fake.loginOn(ipB, loginName), h.fake.loginOn(ipC, loginName)
	if la == nil || lb == nil || lc == nil {
		t.Fatalf("login on every member expected")
	}
	if !bytes.Equal(la.SID, lb.SID) || !bytes.Equal(lb.SID, lc.SID) || !bytes.Equal(la.Hash, lb.Hash) || !bytes.Equal(lb.Hash, lc.Hash) {
		t.Fatalf("same SID and same hash on every member expected")
	}
	if la.DenyViewDB || la.Disabled {
		t.Fatalf("enabled, and no DENY VIEW ANY DATABASE by default (hideOtherDatabases defaults to false): %+v", la)
	}
	cs := h.credSecret()
	if !logins.Verify(string(cs.Data["A_PASSWORD"]), la.Hash) {
		t.Fatalf("the hash on the members must match the stored password")
	}
	// The user: created once, on the primary only, in db_owner.
	u := h.fake.users[db][loginName]
	if u == nil || !bytes.Equal(u.sid, la.SID) || !u.owner {
		t.Fatalf("user in db_owner mapped by SID expected: %+v", u)
	}
	if h.count(ipA, kUser) != 0 || h.count(ipC, kUser) != 0 || h.count(ipB, kUser) == 0 {
		t.Fatalf("user statements only on the primary: a=%d b=%d c=%d", h.count(ipA, kUser), h.count(ipB, kUser), h.count(ipC, kUser))
	}
	// Tenant Secret: the keys the OMS entrypoint reads, DB_CONNECTION as the tenant login.
	ts := h.tenantSecret()
	want := fmt.Sprintf("Server=sql-g.%s.svc.cluster.local,1433;Database=%s;User Id=%s;Password=%s;TrustServerCertificate=True;Encrypt=False;",
		h.ns, db, loginName, cs.Data["A_PASSWORD"])
	if string(ts.Data[TenantKeyConnection]) != want || string(ts.Data[TenantKeyUser]) != loginName || string(ts.Data[TenantKeyDatabase]) != db ||
		string(ts.Data[TenantKeyPort]) != "1433" || string(ts.Data[TenantKeyHost]) != "sql-g."+h.ns+".svc.cluster.local" {
		t.Fatalf("tenant Secret keys: %v", keys(ts.Data))
	}
	if _, ok := ts.Data["MSSQL_SA_PASSWORD"]; ok {
		t.Fatalf("never an sa key in the tenant Secret")
	}
	if ts.Labels[LabelGroup] != "g" || ts.Annotations[AnnotationLoginSlot] != "A" {
		t.Fatalf("labels/annotations: %v %v", ts.Labels, ts.Annotations)
	}
	// Steady state: compare before altering: no login or user statement, no Secret write.
	n := len(h.fake.all())
	rv := ts.ResourceVersion
	h.reconcileN("g", 4)
	for _, l := range h.fake.all()[n:] {
		if strings.HasSuffix(l, kLogin) || strings.HasSuffix(l, kUser) {
			t.Fatalf("no login statement in steady state: %v", h.fake.all()[n:])
		}
	}
	if h.tenantSecret().ResourceVersion != rv {
		t.Fatalf("the tenant Secret must not be rewritten in steady state")
	}
	h.assertNoSecretValues()
	h.assertPasswordNeverSent()
}

func keys(m map[string][]byte) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}

// A member rebuilt from an empty volume has no logins: they are created again (same SID, hash),
// on that member only, and the member is joined only after the login is there.
func TestEnvRebuiltMemberGetsLoginsBeforeJoin(t *testing.T) {
	h := newHarness(t, "")
	h.loginGroup(nil)
	h.reconcileN("g", 10)
	sid := h.fake.loginOn(ipA, loginName).SID
	h.fake.mu.Lock()
	h.fake.byHost[ipA].logins = map[string]*logins.Observed{}
	ag := AGName(h.group("g"))
	delete(h.fake.byHost[ipA].ags, ag) // rebuilt: no replica either
	delete(h.fake.byHost[ipA].dbs, db)
	h.fake.mu.Unlock()
	nB, nC := h.count(ipB, kLogin), h.count(ipC, kLogin)
	h.reconcileN("g", 6)
	l := h.fake.loginOn(ipA, loginName)
	if l == nil || !bytes.Equal(l.SID, sid) {
		t.Fatalf("login recreated on a with the same SID expected")
	}
	if h.count(ipB, kLogin) != nB || h.count(ipC, kLogin) != nC {
		t.Fatalf("no login statement on the other members")
	}
	ka := h.fake.kinds(ipA)
	li, ji := slices.Index(ka, kLogin), -1
	for i, k := range ka {
		if k == kJoin {
			ji = i
		}
	}
	if li < 0 || ji < 0 || ji < li {
		t.Fatalf("the login must come before the JOIN on a: %v", ka)
	}
}

// A login of that name with another SID is never altered or dropped; the tenant Secret is not
// written; the member is not joined.
func TestEnvLoginSIDConflict(t *testing.T) {
	h := newHarness(t, "")
	h.fake.mu.Lock()
	h.fake.byHost[ipC].logins[loginName] = &logins.Observed{Name: loginName, SID: []byte{9, 9}, Hash: []byte{1}}
	h.fake.mu.Unlock()
	h.loginGroup(nil)
	h.reconcileN("g", 10)
	g := h.group("g")
	c := cond(g, CondLogins)
	if c == nil || c.Reason != "CredentialsMissing" || !strings.Contains(c.Message, "c:"+loginName) || !strings.Contains(c.Message, "another principal") {
		t.Fatalf("no credentials are created while a login of that name exists: %+v", c)
	}
	if h.count(ipC, kLogin) != 0 || h.count(ipA, kLogin) != 0 || slices.Contains(h.fake.kinds(ipC), kJoin) {
		t.Fatalf("nothing sent: a=%v c=%v", h.fake.kinds(ipA), h.fake.kinds(ipC))
	}
	if err := k8sClient.Get(context.Background(), types.NamespacedName{Name: "oms-sql-login", Namespace: h.tenantNS()}, &corev1.Secret{}); !apierrors.IsNotFound(err) {
		t.Fatalf("no tenant Secret: %v", err)
	}
}

// A login of our name with another SID appearing on one member later (credentials exist): that
// member is not ready, its login is never altered, it is not joined.
func TestEnvLoginSIDConflictLater(t *testing.T) {
	h := newHarness(t, "")
	h.loginGroup(func(g *sqlv1alpha1.SQLDatabaseGroup) { g.Spec.Placement.Members = []string{"a", "b"} })
	h.reconcileN("g", 10)
	h.fake.mu.Lock()
	h.fake.byHost[ipC].logins[loginName] = &logins.Observed{Name: loginName, SID: []byte{9, 9}, Hash: []byte{1}}
	h.fake.mu.Unlock()
	n := h.count(ipC, kLogin)
	h.reconcileN("g", 3)
	var msg string
	for _, m := range h.group("g").Status.Login.Members {
		if m.Member == "c" {
			msg = m.Message
		}
	}
	if !strings.Contains(msg, "another SID") || h.count(ipC, kLogin) != n {
		t.Fatalf("member c: %q; statements %d -> %d", msg, n, h.count(ipC, kLogin))
	}
	if c := cond(h.group("g"), CondLogins); c.Status != metav1.ConditionFalse {
		t.Fatalf("not ready while a member conflicts: %+v", c)
	}
}

// Restore-based adoption: the database arrives with a user of the login's name whose SID maps to
// no login (orphan): it is re-mapped by ALTER USER ... WITH LOGIN, never dropped.
func TestEnvOrphanedUserIsRemapped(t *testing.T) {
	h := newHarness(t, "")
	h.fake.users[db] = map[string]*fakeUser{loginName: {sid: []byte{0xDE, 0xAD}, owner: true}}
	h.loginGroup(nil)
	h.reconcileN("g", 10)
	u := h.fake.users[db][loginName]
	if u == nil || !bytes.Equal(u.sid, h.fake.loginOn(ipB, loginName).SID) {
		t.Fatalf("orphan re-mapped to the login SID expected: %+v", u)
	}
	if c := cond(h.group("g"), CondLogins); c.Status != metav1.ConditionTrue {
		t.Fatalf("ready after the re-map: %+v", c)
	}
}

// A user of that name mapped to another existing login is a conflict.
func TestEnvUserOfAnotherLogin(t *testing.T) {
	h := newHarness(t, "")
	h.fake.mu.Lock()
	h.fake.byHost[ipB].logins["someone"] = &logins.Observed{Name: "someone", SID: []byte{7, 7}}
	h.fake.mu.Unlock()
	h.fake.users[db] = map[string]*fakeUser{loginName: {sid: []byte{7, 7}}}
	h.loginGroup(nil)
	h.reconcileN("g", 10)
	if c := cond(h.group("g"), CondLogins); c == nil || c.Status != metav1.ConditionFalse || !strings.Contains(c.Message, "someone") {
		t.Fatalf("UserConflict expected: %+v", c)
	}
	if !bytes.Equal(h.fake.users[db][loginName].sid, []byte{7, 7}) {
		t.Fatalf("a user of another login is never re-mapped")
	}
}

// Drift: a changed hash or a disabled login is corrected on that member only.
func TestEnvLoginDriftCorrected(t *testing.T) {
	h := newHarness(t, "")
	h.loginGroup(nil)
	h.reconcileN("g", 10)
	good := h.fake.loginOn(ipB, loginName).Hash
	h.fake.mu.Lock()
	h.fake.byHost[ipA].logins[loginName].Hash = logins.Hash("x", []byte{1, 2, 3, 4})
	h.fake.byHost[ipA].logins[loginName].Disabled = true
	h.fake.mu.Unlock()
	nB := h.count(ipB, kLogin)
	h.reconcileN("g", 2)
	l := h.fake.loginOn(ipA, loginName)
	if !bytes.Equal(l.Hash, good) || l.Disabled {
		t.Fatalf("drift corrected expected")
	}
	if h.count(ipB, kLogin) != nB {
		t.Fatalf("nothing sent to b")
	}
}

// Rotation A -> B without an outage: B is created and mapped first, the Secret switches, A stays
// enabled during the grace period and while a session of it exists, then is disabled everywhere.
func TestEnvLoginRotation(t *testing.T) {
	h := newHarness(t, "")
	h.loginGroup(nil)
	h.reconcileN("g", 10)
	h.annotate(AnnotationRotateLogin, "2026-11-18T10:00")
	h.reconcileN("g", 6)
	b := loginName + logins.SlotBSuffix
	g := h.group("g")
	if g.Status.Login.ActiveSlot != logins.SlotB || g.Status.Login.ActiveLogin != b {
		t.Fatalf("switched to B expected: %+v %+v", g.Status.Login, cond(g, CondLogins))
	}
	for _, host := range []string{ipA, ipB, ipC} {
		lb, la := h.fake.loginOn(host, b), h.fake.loginOn(host, loginName)
		if lb == nil || lb.Disabled || la == nil || la.Disabled {
			t.Fatalf("both slots enabled after the switch on %s", host)
		}
	}
	if u := h.fake.users[db][b]; u == nil || !u.owner {
		t.Fatalf("user for slot B in db_owner expected")
	}
	ts := h.tenantSecret()
	cs := h.credSecret()
	if string(ts.Data[TenantKeyUser]) != b || string(ts.Data[TenantKeyPassword]) != string(cs.Data["B_PASSWORD"]) || string(cs.Data["ACTIVE"]) != "B" {
		t.Fatalf("tenant Secret on slot B expected")
	}
	if ts.Annotations[AnnotationLoginRotated] == "" || ts.Annotations[AnnotationLoginSlot] != "B" {
		t.Fatalf("rotation annotations expected: %v", ts.Annotations)
	}
	// No timer: days later, no session anywhere, A is still enabled until a person confirms.
	h.now = h.now.Add(72 * time.Hour)
	h.reconcileN("g", 3)
	if l := h.fake.loginOn(ipA, loginName); l.Disabled {
		t.Fatalf("slot A must stay enabled until a person confirms")
	}
	token := h.group("g").Status.Login.ConfirmToken
	c := cond(h.group("g"), CondPreviousLogin)
	if token == "" || token == "2026-11-18T10:00" || c == nil || c.Status != metav1.ConditionTrue ||
		!strings.Contains(c.Message, AnnotationDisablePreviousLogin+"="+token) || !strings.Contains(c.Message, "since") {
		t.Fatalf("PreviousLoginEnabled with the operator's token expected: %q %+v", token, c)
	}
	// A confirmation with another value (here: the rotation value) is ignored.
	h.annotate(AnnotationDisablePreviousLogin, "2026-11-18T10:00")
	h.reconcileN("g", 2)
	if l := h.fake.loginOn(ipA, loginName); l.Disabled {
		t.Fatalf("a confirmation without the operator's token must not disable")
	}
	// The right confirmation, but a session of A remains on c: still enabled.
	h.fake.mu.Lock()
	h.fake.byHost[ipC].sessions[loginName] = 3
	h.fake.mu.Unlock()
	h.annotate(AnnotationDisablePreviousLogin, token)
	h.reconcileN("g", 2)
	if l := h.fake.loginOn(ipA, loginName); l.Disabled {
		t.Fatalf("slot A must stay enabled while a session of it exists")
	}
	h.fake.mu.Lock()
	h.fake.byHost[ipC].sessions[loginName] = 0
	h.fake.mu.Unlock()
	h.reconcileN("g", 3)
	for _, host := range []string{ipA, ipB, ipC} {
		if l := h.fake.loginOn(host, loginName); !l.Disabled {
			t.Fatalf("slot A disabled everywhere expected (%s)", host)
		}
	}
	if g := h.group("g"); !g.Status.Login.PreviousSlotDisabled || cond(g, CondPreviousLogin).Status != metav1.ConditionFalse {
		t.Fatalf("PreviousSlotDisabled and the condition cleared expected")
	}
	// Second rotation: A gets a new password and becomes active again; same SID.
	sidA := h.fake.loginOn(ipA, loginName).SID
	oldHash := h.fake.loginOn(ipA, loginName).Hash
	h.annotate(AnnotationRotateLogin, "2026-11-19T10:00")
	h.reconcileN("g", 6)
	l := h.fake.loginOn(ipA, loginName)
	if h.group("g").Status.Login.ActiveSlot != logins.SlotA || l.Disabled || !bytes.Equal(l.SID, sidA) || bytes.Equal(l.Hash, oldHash) {
		t.Fatalf("back to A with a new password and the same SID expected")
	}
	h.assertNoSecretValues()
	h.assertPasswordNeverSent()
}

// A Secret of that name in the tenant namespace that is not ours is never written.
func TestEnvForeignTenantSecretNotTouched(t *testing.T) {
	h := newHarness(t, "")
	if err := k8sClient.Create(context.Background(), &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: h.tenantNS()}}); err != nil {
		t.Fatal(err)
	}
	if err := k8sClient.Create(context.Background(), &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "oms-sql-login", Namespace: h.tenantNS()},
		Data: map[string][]byte{"x": []byte("y")}}); err != nil {
		t.Fatal(err)
	}
	h.loginGroup(nil)
	h.reconcileN("g", 10)
	ts := h.tenantSecret()
	if len(ts.Data) != 1 {
		t.Fatalf("a foreign Secret is never written")
	}
	if c := cond(h.group("g"), CondLogins); c == nil || c.Status != metav1.ConditionFalse || !strings.Contains(c.Message, "not this group's") {
		t.Fatalf("condition expected: %+v", c)
	}
}

// Without the tenant RoleBinding the update is forbidden: a condition names the Role to apply.
func TestEnvTenantSecretForbidden(t *testing.T) {
	h := newHarness(t, "")
	h.loginGroup(nil)
	h.reconcileN("g", 10)
	h.r.Client = interceptor.NewClient(k8sWatchClient, interceptor.Funcs{
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if s, ok := obj.(*corev1.Secret); ok && s.Namespace == h.tenantNS() {
				return apierrors.NewForbidden(schema.GroupResource{Resource: "secrets"}, s.Name, fmt.Errorf("no"))
			}
			return c.Update(ctx, obj, opts...)
		},
	})
	h.annotate(AnnotationRotateLogin, "r1")
	h.reconcileN("g", 6)
	if c := cond(h.group("g"), CondLogins); c == nil || c.Status != metav1.ConditionFalse || !strings.Contains(c.Message, "config/tenant-rbac") {
		t.Fatalf("Forbidden message expected: %+v", c)
	}
}

// Login names: default slug, explicit name, immutable once set.
func TestEnvLoginNaming(t *testing.T) {
	h := newHarness(t, "")
	h.loginGroup(func(g *sqlv1alpha1.SQLDatabaseGroup) { g.Spec.Login.Name = "oms_custom" })
	h.reconcileN("g", 10)
	if g := h.group("g"); g.Status.Login.Name != "oms_custom" || h.fake.loginOn(ipA, "oms_custom") == nil {
		t.Fatalf("explicit name used: %+v", g.Status.Login)
	}
	g := h.group("g")
	g.Spec.Login.Name = "oms_other"
	if err := k8sClient.Update(context.Background(), g); err == nil || !strings.Contains(err.Error(), "immutable") {
		t.Fatalf("login.name is immutable: %v", err)
	}
	g = h.group("g")
	g.Spec.Login.Name = "oms__b"
	if err := k8sClient.Update(context.Background(), g); err == nil {
		t.Fatalf("a name with __ is refused by the pattern")
	}
}

// The credential Secret is created once and reused; a broken one is never "repaired" silently.
func TestEnvCredentialSecretInconsistent(t *testing.T) {
	h := newHarness(t, "")
	h.loginGroup(nil)
	h.reconcileN("g", 4)
	cs := h.credSecret()
	cs.Data["A_PASSWORD"] = []byte("not-the-hashed-one")
	if err := k8sClient.Update(context.Background(), cs); err != nil {
		t.Fatal(err)
	}
	n := len(h.fake.all())
	h.reconcileN("g", 2)
	if c := cond(h.group("g"), CondLogins); c == nil || c.Reason != "CredentialsUnavailable" {
		t.Fatalf("inconsistent credentials refused: %+v", c)
	}
	for _, l := range h.fake.all()[n:] {
		if strings.HasSuffix(l, kLogin) {
			t.Fatalf("no login statement from inconsistent credentials")
		}
	}
}

// If the hash a member reports for the login does not match the password (here the fake server
// stores another hash than the one sent), the tenant never receives the credentials; the check is
// local, so the password is never sent (#60).
func TestEnvPasswordCheckGatesTheTenantSecret(t *testing.T) {
	h := newHarness(t, "")
	h.fake.brokenHash = true
	h.loginGroup(nil)
	h.reconcileN("g", 10)
	if err := k8sClient.Get(context.Background(), types.NamespacedName{Name: "oms-sql-login", Namespace: h.tenantNS()}, &corev1.Secret{}); !apierrors.IsNotFound(err) {
		t.Fatalf("no tenant Secret when the stored hash does not match: %v", err)
	}
	if c := cond(h.group("g"), CondLogins); c == nil || !strings.Contains(c.Message, "does not match the generated password") {
		t.Fatalf("condition expected: %+v", c)
	}
	h.assertNoSecretValues()
	h.assertPasswordNeverSent()
}
