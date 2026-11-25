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
	"context"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/dijarvrella/mssql-operator/internal/logins"
)

// #58 (dev 2026-11-25): SQL Server 2025 stored the tenant's 0x0200 hash as 0x0300 at the tenant's
// login on member c; the operator saw another hash and sent ALTER LOGIN ... HASHED every pass (28
// times in 90 s), and every tenant login upgraded it again. A hash the server upgraded from the
// slot's password is not a difference: no ALTER LOGIN, LoginsReady stays True. The stored hash is
// checked locally (0x0300 = PBKDF2-SHA512), so no statement carries the password, and once, not
// every pass. A hash of another password is still rewritten. A deleted group's answers are dropped.
func TestEnvServerUpgradedHashIsNotRewritten(t *testing.T) {
	h := newHarness(t, "")
	h.loginGroup(nil)
	h.reconcileN("g", 10)
	if c := cond(h.group("g"), CondLogins); c == nil || c.Status != metav1.ConditionTrue {
		t.Fatalf("setup: LoginsReady %+v", c)
	}
	pw := string(h.credSecret().Data["A_PASSWORD"])
	h.fake.serverUpgrade(ipC, loginName, pw)
	upgraded := h.fake.loginOn(ipC, loginName).Hash
	before := h.count(ipC, kLogin)
	h.reconcileN("g", 3)
	if n := h.count(ipC, kLogin) - before; n != 0 {
		t.Fatalf("login statements on c after the server upgraded the hash: %d", n)
	}
	if got := h.fake.loginOn(ipC, loginName).Hash; string(got) != string(upgraded) {
		t.Fatal("the upgraded hash was rewritten")
	}
	if n := h.fake.sentContaining("PWDCOMPARE"); n != 0 {
		t.Fatalf("the upgraded hash is checked locally; %d PWDCOMPARE queries", n)
	}
	h.assertPasswordNeverSent()
	gk := h.ns + "/g"
	h.r.hashMu.Lock()
	kept := len(h.r.hashSeen[gk])
	h.r.hashMu.Unlock()
	if kept != 1 {
		t.Fatalf("one answer kept for c's upgraded hash: %d", kept)
	}
	if c := cond(h.group("g"), CondLogins); c.Status != metav1.ConditionTrue {
		t.Fatalf("LoginsReady after the upgrade: %+v", c)
	}
	// Failover: every member still holds the same password (a and b 0x0200, c 0x0300).
	for _, ip := range []string{ipA, ipB, ipC} {
		if !fakePwdCompare(pw, h.fake.loginOn(ip, loginName).Hash) {
			t.Fatalf("member %s does not accept the tenant password", ip)
		}
	}
	// A 0x0300 hash of ANOTHER password is a real difference: rewritten once.
	h.fake.serverUpgrade(ipC, loginName, "someone-else")
	h.reconcileN("g", 2)
	if n := h.count(ipC, kLogin) - before; n != 1 {
		t.Fatalf("a hash of another password is rewritten once: %d statements", n)
	}
	if !fakePwdCompare(pw, h.fake.loginOn(ipC, loginName).Hash) {
		t.Fatal("c holds the slot's password again")
	}
	// Deleted: the group's kept answers go with it.
	if err := k8sClient.Delete(context.Background(), h.group("g")); err != nil {
		t.Fatal(err)
	}
	h.reconcile("g")
	h.r.hashMu.Lock()
	_, left := h.r.hashSeen[gk]
	h.r.hashMu.Unlock()
	if left {
		t.Fatal("the deleted group's hash answers are kept")
	}
}

// A stored hash in a format the operator does not know is not rewritten (a server that upgrades to
// it would loop as #58 did) and the member is not ready, but the login's other steps still run: a
// login that must be enabled is enabled in the same pass.
func TestEnvUnknownHashFormatStillPlansOtherSteps(t *testing.T) {
	h := newHarness(t, "")
	h.loginGroup(nil)
	h.reconcileN("g", 10)
	if c := cond(h.group("g"), CondLogins); c == nil || c.Status != metav1.ConditionTrue {
		t.Fatalf("setup: LoginsReady %+v", c)
	}
	unknown := append([]byte{0x04, 0x00, 1, 2, 3, 4}, make([]byte, 64)...)
	h.fake.setStoredHash(ipC, loginName, unknown)
	h.fake.setDisabled(ipC, loginName, true)
	h.reconcile("g")
	o := h.fake.loginOn(ipC, loginName)
	if o.Disabled {
		t.Fatal("the active slot's login on c is enabled although its hash could not be checked")
	}
	if string(o.Hash) != string(unknown) {
		t.Fatal("a hash of an unknown format was rewritten")
	}
	if c := cond(h.group("g"), CondLogins); c.Status == metav1.ConditionTrue {
		t.Fatalf("LoginsReady with an unchecked hash on c: %+v", c)
	}
}

// A cached answer never outlives the password: c holds a 0x0300 hash of slot A's password with a
// kept "same" answer; A is rotated to a new password (rotate to B, disable A, rotate back to A), and
// c gets ALTER LOGIN with the new hash, like a and b.
func TestEnvCachedUpgradedHashRewrittenAfterRotation(t *testing.T) {
	h := newHarness(t, "")
	h.loginGroup(nil)
	h.reconcileN("g", 10)
	oldPW := string(h.credSecret().Data["A_PASSWORD"])
	h.fake.serverUpgrade(ipC, loginName, oldPW)
	h.reconcileN("g", 2)
	gk := h.ns + "/g"
	h.r.hashMu.Lock()
	kept := len(h.r.hashSeen[gk])
	h.r.hashMu.Unlock()
	if kept != 1 {
		t.Fatalf("setup: one kept answer for c's upgraded hash: %d", kept)
	}
	// Rotate to B, let the tenant leave A, disable A, rotate back to A with a new password.
	h.annotate(AnnotationRotateLogin, "r1")
	h.reconcileN("g", 6)
	if h.group("g").Status.Login.ActiveSlot != logins.SlotB {
		t.Fatalf("switched to B expected: %+v", h.group("g").Status.Login)
	}
	h.now = h.now.Add(time.Hour) // past the confirmation delay (15 min by default)
	h.reconcile("g")
	h.annotate(AnnotationDisablePreviousLogin, h.group("g").Status.Login.ConfirmToken)
	h.reconcileN("g", 3)
	if !h.group("g").Status.Login.PreviousSlotDisabled {
		t.Fatalf("slot A disabled expected: %+v", h.group("g").Status.Login)
	}
	before := h.count(ipC, kLogin)
	h.annotate(AnnotationRotateLogin, "r2")
	h.reconcileN("g", 6)
	newPW := string(h.credSecret().Data["A_PASSWORD"])
	if h.group("g").Status.Login.ActiveSlot != logins.SlotA || newPW == oldPW {
		t.Fatalf("back to A with a new password expected: %+v", h.group("g").Status.Login)
	}
	if h.count(ipC, kLogin) == before {
		t.Fatal("no login statement on c after A's password changed")
	}
	for _, ip := range []string{ipA, ipB, ipC} {
		l := h.fake.loginOn(ip, loginName)
		if !fakePwdCompare(newPW, l.Hash) || fakePwdCompare(oldPW, l.Hash) {
			t.Fatalf("member %s holds A's new password only", ip)
		}
	}
	h.assertPasswordNeverSent()
}
