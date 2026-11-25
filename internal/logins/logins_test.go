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

package logins

import (
	"bytes"
	"crypto/sha512"
	"errors"
	"strings"
	"testing"
)

func TestSlug(t *testing.T) {
	for in, want := range map[string]string{
		"OMS_SkoolKraft":         "oms_skoolkraft",
		"OMS_Shell_Headquarters": "oms_shell_headquarters",
		"OMS_1800wheelchair":     "oms_1800wheelchair",
		"OMS_X":                  "oms_x",
	} {
		if got := Slug(in); got != want {
			t.Errorf("Slug(%q) = %q, want %q", in, got, want)
		}
	}
	// Names that fold to the same text get a hash of the exact name, and never equal a plain name.
	pairs := [][2]string{
		{"OMS_Shell-Headquarters", "OMS_Shell_Headquarters"},
		{"OMS_X", "X"},
		{"ECPuller_K8s_Production-2", "ECPuller_K8s_Production_2"},
		{"OMS_A.B", "OMS_A-B"},
		{"OMS_A__B", "OMS_A_B"},
	}
	for _, p := range pairs {
		a, b := Slug(p[0]), Slug(p[1])
		if a == b {
			t.Errorf("%s and %s collide: %s", p[0], p[1], a)
		}
		for _, n := range []string{a, b} {
			if strings.HasSuffix(n, SlotBSuffix) || len(n) > 100 {
				t.Errorf("%s: ends in the slot B suffix or too long", n)
			}
			if strings.Contains(n, "__") && !strings.Contains(n, "__h") {
				t.Errorf("%s: __ only in the hash suffix", n)
			}
		}
	}
	if got := Slug("OMS_Shell-Headquarters"); !strings.HasPrefix(got, "oms_shell_headquarters__h") || len(got) != len("oms_shell_headquarters__h")+8 || got != Slug("OMS_Shell-Headquarters") {
		t.Errorf("hashed form: %s", got)
	}
	if SlotName("oms_x", SlotB) != "oms_x__b" || SlotName("oms_x", SlotA) != "oms_x" || Other(SlotA) != SlotB {
		t.Fatalf("slot names")
	}
}

func TestPasswordAlphabetIsSafeForTheConnectionString(t *testing.T) {
	for range 50 {
		pw, err := NewPassword()
		if err != nil || len(pw) != PasswordLength {
			t.Fatalf("password: %v", err)
		}
		if strings.ContainsAny(pw, ";\"'\\$`{}= ") {
			t.Fatalf("unsafe character in a generated password")
		}
	}
}

func TestHashFormat(t *testing.T) {
	salt := []byte{1, 2, 3, 4}
	h := Hash("Ab1", salt)
	if len(h) != 70 || h[0] != 0x02 || h[1] != 0x00 || !bytes.Equal(h[2:6], salt) {
		t.Fatalf("layout: % x", h[:6])
	}
	// UTF-16LE of "Ab1" then the salt.
	want := sha512.Sum512([]byte{'A', 0, 'b', 0, '1', 0, 1, 2, 3, 4})
	if !bytes.Equal(h[6:], want[:]) {
		t.Fatalf("digest differs")
	}
	if !Verify("Ab1", h) || Verify("Ab2", h) {
		t.Fatalf("verify")
	}
	h2, _ := NewHash("Ab1")
	if bytes.Equal(h2[2:6], salt) && bytes.Equal(h2, h) {
		t.Fatalf("fresh salt expected")
	}
}

func TestPlanCreatesOnceAndComparesBeforeAltering(t *testing.T) {
	sid := bytes.Repeat([]byte{0xAB}, 16)
	hash := Hash("pw", []byte{9, 9, 9, 9})
	d := Desired{Name: "oms_x", SID: sid, Hash: hash, Enabled: true, HideDBs: true}
	stmts, err := Plan(d, nil)
	if err != nil || len(stmts) != 2 || !strings.HasPrefix(stmts[0], "CREATE LOGIN [oms_x] WITH PASSWORD = 0x0200") ||
		!strings.Contains(stmts[0], "HASHED, SID = 0xABAB") || !strings.Contains(stmts[1], "DENY VIEW ANY DATABASE TO [oms_x]") {
		t.Fatalf("create plan: %v %v", stmts, err)
	}
	if strings.Contains(strings.Join(stmts, " "), "pw") {
		t.Fatalf("the plain password must never be in a statement")
	}
	same := &Observed{Name: "oms_x", SID: sid, Hash: hash, DenyViewDB: true}
	if stmts, _ := Plan(d, same); len(stmts) != 0 {
		t.Fatalf("nothing differs, nothing runs: %v", stmts)
	}
	drift := &Observed{Name: "oms_x", SID: sid, Hash: Hash("other", []byte{1, 1, 1, 1}), Disabled: true}
	stmts, _ = Plan(d, drift)
	if len(stmts) != 3 || !strings.Contains(stmts[0], "ALTER LOGIN [oms_x] WITH PASSWORD = 0x") || !strings.Contains(stmts[1], "ENABLE") || !strings.Contains(stmts[2], "DENY") {
		t.Fatalf("drift plan: %v", stmts)
	}
	if _, err := Plan(d, &Observed{Name: "oms_x", SID: []byte{1}, Hash: hash}); !errors.Is(err, ErrSIDConflict) {
		t.Fatalf("SID conflict must never be altered: %v", err)
	}
	d.Enabled, d.HideDBs = false, false
	stmts, _ = Plan(d, same)
	if len(stmts) != 2 || !strings.Contains(stmts[0], "DISABLE") || !strings.Contains(stmts[1], "REVOKE VIEW ANY DATABASE") {
		t.Fatalf("disable + revoke: %v", stmts)
	}
}

// #58: SQL Server 2025 upgrades the 0x0200 hash we set to 0x0300 at the login's next login. A
// stored hash that our own check (VerifyStored, in the operator) says is the slot's password is not
// a difference: no ALTER LOGIN for a format change. Every step says why it is sent, without a secret.
func TestPlanStepsKeepsAServerUpgradedHash(t *testing.T) {
	sid := bytes.Repeat([]byte{0xAB}, 16)
	hash := Hash("pw", []byte{9, 9, 9, 9})
	upgraded := append([]byte{0x03, 0x00, 1, 2, 3, 4}, bytes.Repeat([]byte{7}, 64)...)
	asked := 0
	d := Desired{Name: "oms_x", SID: sid, Hash: hash, Enabled: true,
		SamePassword: func(stored []byte) bool { asked++; return bytes.Equal(stored, upgraded) }}
	if HashVersion(upgraded) != 0x0300 || HashVersion(hash) != 0x0200 || HashVersion(nil) != 0 {
		t.Fatal("hash versions")
	}
	steps, err := PlanSteps(d, &Observed{Name: "oms_x", SID: sid, Hash: upgraded})
	if err != nil || len(steps) != 0 || asked != 1 {
		t.Fatalf("an upgraded hash of the same password: %+v %v (asked %d)", steps, err, asked)
	}
	if steps, _ := PlanSteps(d, &Observed{Name: "oms_x", SID: sid, Hash: hash}); len(steps) != 0 || asked != 1 {
		t.Fatalf("our own hash is equal without asking: %+v (asked %d)", steps, asked)
	}
	other := append([]byte{0x03, 0x00, 1, 2, 3, 4}, bytes.Repeat([]byte{8}, 64)...)
	steps, _ = PlanSteps(d, &Observed{Name: "oms_x", SID: sid, Hash: other})
	if len(steps) != 1 || steps[0].Kind != "ALTER LOGIN PASSWORD" || !strings.Contains(steps[0].Reason, "format 0x0300") {
		t.Fatalf("another password is rewritten: %+v", steps)
	}
	for _, st := range steps {
		if strings.Contains(st.Reason+st.Kind, Hex(hash)[2:10]) || strings.Contains(st.Reason+st.Kind, "pw") {
			t.Fatalf("a reason names a secret: %+v", st)
		}
	}
	d.SamePassword = nil
	if steps, _ := PlanSteps(d, &Observed{Name: "oms_x", SID: sid, Hash: upgraded}); len(steps) != 1 {
		t.Fatalf("without a check any other hash differs: %+v", steps)
	}
	steps, _ = PlanSteps(Desired{Name: "oms_y", SID: sid, Hash: hash, HideDBs: true}, nil)
	if len(steps) != 3 || steps[0].Kind != "CREATE LOGIN" || steps[1].Kind != "ALTER LOGIN DISABLE" || steps[2].Kind != "DENY" {
		t.Fatalf("create steps: %+v", steps)
	}
}

// The 0x0300 format of SQL Server 2025 is PBKDF2-HMAC-SHA512 over UTF-16LE with the 4-byte salt,
// 100000 iterations (layout checked against a hash SQL Server 2025 stored on dev member c and in
// TestSQLServerTenantLoginHashUpgrade). The vector is Python's hashlib.pbkdf2_hmac for a dummy
// password. VerifyStored tells an unknown format from another password.
func TestVerifyStoredV3(t *testing.T) {
	const want = "0x03000102030454BD319B245321789B433A497EB83E1F2C7D38985E6517B0FA9ADF38A4A1AE77A3DC9CF226D6E59EFF9578933006F304C1AA81A4B329A12C588A3FFDA5A6D4C1"
	h, err := HashV3("Ab1-test.pw", []byte{1, 2, 3, 4})
	if err != nil || Hex(h) != want {
		t.Fatalf("HashV3: %s %v", Hex(h), err)
	}
	if ok, err := VerifyStored("Ab1-test.pw", h); !ok || err != nil {
		t.Fatalf("own 0x0300 hash: %v %v", ok, err)
	}
	if ok, err := VerifyStored("Ab1-test.pX", h); ok || err != nil {
		t.Fatalf("another password: %v %v", ok, err)
	}
	if !Verify("Ab1-test.pw", h) || Verify("x", h) {
		t.Fatal("Verify with 0x0300")
	}
	v2 := Hash("Ab1-test.pw", []byte{1, 2, 3, 4})
	if ok, err := VerifyStored("Ab1-test.pw", v2); !ok || err != nil {
		t.Fatalf("0x0200: %v %v", ok, err)
	}
	// A format the server never upgrades a hash to (0x0100, 0x0200 of the wrong length) is simply
	// another password: rewritten. 0x0300 of another length and newer formats are unknown, an empty
	// hash is not readable: neither is rewritten.
	for _, other := range [][]byte{append([]byte{0x01, 0x00}, h[2:]...), v2[:69], v2[:10], {0x02}} {
		if ok, err := VerifyStored("Ab1-test.pw", other); ok || err != nil {
			t.Fatalf("format 0x%04X len %d is another password: %v %v", HashVersion(other), len(other), ok, err)
		}
	}
	for _, unreadable := range [][]byte{nil, {}} {
		if ok, err := VerifyStored("Ab1-test.pw", unreadable); ok || !errors.Is(err, ErrHashNotReadable) {
			t.Fatalf("empty hash: %v %v", ok, err)
		}
	}
	for _, newer := range [][]byte{append([]byte{0x04, 0x00}, h[2:]...), {0x03, 0x01}, {0xFF, 0xFF, 1},
		append([]byte{0x03, 0x00}, make([]byte, 65)...), h[:69], {0x03, 0x00}} {
		if ok, err := VerifyStored("Ab1-test.pw", newer); ok || !errors.Is(err, ErrUnknownHashFormat) {
			t.Fatalf("newer format 0x%04X: %v %v", HashVersion(newer), ok, err)
		}
	}
	if !Equal(h, append([]byte(nil), h...)) || Equal(h, v2) || Equal(h, h[:69]) {
		t.Fatal("Equal")
	}
}

func TestUserMapAndRolePlan(t *testing.T) {
	sid := []byte{1, 2, 3}
	// No user: create, no role yet.
	s, err := UserMapPlan("OMS_X", "oms_x", sid, nil)
	if err != nil || len(s) != 1 || s[0] != "USE [OMS_X]; CREATE USER [oms_x] FOR LOGIN [oms_x];" {
		t.Fatalf("create: %v %v", s, err)
	}
	// Orphaned user of the same name (RESTORE from another instance): re-mapped, never dropped.
	s, err = UserMapPlan("OMS_X", "oms_x", sid, []UserRow{{Name: "oms_x", SID: []byte{9}, DBOwner: true}})
	if err != nil || len(s) != 1 || !strings.Contains(s[0], "ALTER USER [oms_x] WITH LOGIN = [oms_x];") {
		t.Fatalf("orphan re-map: %v %v", s, err)
	}
	// Already mapped by SID (any name): nothing.
	if s, _ := UserMapPlan("OMS_X", "oms_x", sid, []UserRow{{Name: "legacy", SID: sid}}); len(s) != 0 {
		t.Fatalf("mapped: %v", s)
	}
	// A user of that name belonging to another login: conflict.
	if _, err := UserMapPlan("OMS_X", "oms_x", sid, []UserRow{{Name: "oms_x", SID: []byte{7}, LoginName: "someone"}}); err == nil {
		t.Fatalf("conflict expected")
	}
	// The role goes only to the user whose SID is ours, by its own name.
	s, err = RolePlan("OMS_X", sid, []UserRow{{Name: "oms_x", SID: []byte{7}}, {Name: "legacy", SID: sid}})
	if err != nil || len(s) != 1 || !strings.Contains(s[0], "ADD MEMBER [legacy]") {
		t.Fatalf("role by SID: %v %v", s, err)
	}
	if s, _ := RolePlan("OMS_X", sid, []UserRow{{Name: "oms_x", SID: sid, DBOwner: true}}); len(s) != 0 {
		t.Fatalf("already db_owner: %v", s)
	}
	if _, err := RolePlan("OMS_X", sid, []UserRow{{Name: "oms_x", SID: []byte{7}}}); err == nil {
		t.Fatalf("no user with our SID: no role, error expected")
	}
}

func TestUserQueryAndConnectionString(t *testing.T) {
	q := UserQuerySQL("OMS_X", []string{"oms_x", "oms_x__b"}, [][]byte{{0xAA}})
	for _, want := range []string{"[OMS_X].sys.database_principals", "u.name = N'oms_x'", "u.name = N'oms_x__b'", "u.sid = 0xAA", "N'db_owner'", "sys.server_principals"} {
		if !strings.Contains(q, want) {
			t.Errorf("query lacks %s", want)
		}
	}
	cs := ConnectionString("sql-g.sqlop.svc.cluster.local", 1433, "OMS_X", "oms_x", "p")
	if cs != "Server=sql-g.sqlop.svc.cluster.local,1433;Database=OMS_X;User Id=oms_x;Password=p;TrustServerCertificate=True;Encrypt=False;" {
		t.Fatalf("connection string: %s", cs)
	}
}
