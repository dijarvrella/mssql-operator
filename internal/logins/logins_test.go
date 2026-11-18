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
		"OMS_SkoolKraft":            "oms_skoolkraft",
		"OMS_Shell-Headquarters":    "oms_shell_headquarters",
		"OMS_1800wheelchair":        "oms_1800wheelchair",
		"OMS_A--B__c":               "oms_a_b_c",
		"ECPuller_K8s_Production-2": "oms_ecpuller_k8s_production_2",
		"OMS_":                      "oms_db",
	} {
		if got := Slug(in); got != want {
			t.Errorf("Slug(%q) = %q, want %q", in, got, want)
		}
		if strings.Contains(Slug(in), "__") {
			t.Errorf("Slug(%q) contains __: the slot B suffix would be ambiguous", in)
		}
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

func TestUserPlan(t *testing.T) {
	sid := []byte{1, 2, 3}
	// No user: create and add to db_owner.
	s, err := UserPlan("OMS_X", "oms_x", sid, nil)
	if err != nil || len(s) != 2 || !strings.Contains(s[0], "USE [OMS_X]; CREATE USER [oms_x] FOR LOGIN [oms_x];") || !strings.Contains(s[1], "ALTER ROLE [db_owner] ADD MEMBER [oms_x]") {
		t.Fatalf("create: %v %v", s, err)
	}
	// Orphaned user of the same name (RESTORE from another instance): re-mapped, never dropped.
	s, err = UserPlan("OMS_X", "oms_x", sid, []UserRow{{Name: "oms_x", SID: []byte{9}, DBOwner: true}})
	if err != nil || len(s) != 1 || !strings.Contains(s[0], "ALTER USER [oms_x] WITH LOGIN = [oms_x];") {
		t.Fatalf("orphan re-map: %v %v", s, err)
	}
	for _, st := range s {
		if strings.Contains(st, "DROP") {
			t.Fatalf("never drop a user")
		}
	}
	// Already mapped and in db_owner: nothing.
	if s, _ := UserPlan("OMS_X", "oms_x", sid, []UserRow{{Name: "oms_x", SID: sid, DBOwner: true, LoginName: "oms_x"}}); len(s) != 0 {
		t.Fatalf("steady state: %v", s)
	}
	// Mapped under another name: kept, role added.
	s, _ = UserPlan("OMS_X", "oms_x", sid, []UserRow{{Name: "legacy", SID: sid, LoginName: "oms_x"}})
	if len(s) != 1 || !strings.Contains(s[0], "ADD MEMBER [legacy]") {
		t.Fatalf("other name: %v", s)
	}
	// A user of that name belonging to another login: conflict.
	if _, err := UserPlan("OMS_X", "oms_x", sid, []UserRow{{Name: "oms_x", SID: []byte{7}, LoginName: "someone"}}); err == nil {
		t.Fatalf("conflict expected")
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
