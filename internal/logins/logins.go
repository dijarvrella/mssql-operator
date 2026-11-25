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

// Package logins holds the pure parts of the tenant logins (design section 6): login names, the
// credential material (password, SID, SQL Server password hash), the T-SQL statements and the
// comparison of a desired login with what a member reports. It does no I/O. Nothing here formats a
// password or a hash into a log line or an error.
package logins

import (
	"bytes"
	"crypto/pbkdf2"
	"crypto/rand"
	"crypto/sha256"
	"crypto/sha512"
	"crypto/subtle"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"math/big"
	"strings"
	"unicode/utf16"
)

// Slots of the A/B rotation pair.
const (
	SlotA = "A"
	SlotB = "B"
)

// SlotBSuffix is appended to the base login name for slot B. A base name ends either in a letter
// or digit (plain) or in "__h" + 8 hex (hashed), never in "__b", so a classifier (SQLOP-14 Resource
// Governor) maps both slots of a tenant to one key by removing a trailing "__b".
const SlotBSuffix = "__b"

// Slug returns the stable base login name for a database. Folding: lower case, a leading "oms_"
// removed, every character outside [a-z0-9] mapped to '_', runs collapsed and trimmed, "oms_" put
// in front. When the result is exactly the lower-cased database name (the database is "OMS_" plus
// letters, digits and single underscores), that is the name: OMS_SkoolKraft -> oms_skoolkraft.
// Otherwise folding lost information ('-', '.', doubled '_', no OMS_ prefix), so "__h" plus the
// first 8 hex characters of SHA-256 of the exact database name are appended:
// OMS_Shell-Headquarters -> oms_shell_headquarters__h<8 hex>. A plain name never contains "__", so
// a plain name and a hashed name can never be equal; two hashed names collide only on a 32-bit
// hash collision, which the group conflict check refuses. Names differing only by case are one
// database on a case-insensitive server and are already refused as two groups.
func Slug(database string) string {
	s := strings.ToLower(database)
	s = strings.TrimPrefix(s, "oms_")
	var b strings.Builder
	under := false
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
			b.WriteRune(r)
			under = false
			continue
		}
		if !under && b.Len() > 0 {
			b.WriteByte('_')
			under = true
		}
	}
	out := "oms_" + strings.TrimRight(b.String(), "_")
	if out == "oms_" {
		out = "oms_db"
	}
	if out != strings.ToLower(database) {
		sum := sha256.Sum256([]byte(database))
		out += "__h" + hex.EncodeToString(sum[:])[:8]
	}
	return out
}

// SlotName is the login name of a slot.
func SlotName(base, slot string) string {
	if slot == SlotB {
		return base + SlotBSuffix
	}
	return base
}

// Other returns the other slot.
func Other(slot string) string {
	if slot == SlotB {
		return SlotA
	}
	return SlotB
}

// passwordAlphabet avoids characters that break the OMS connection string or the JSON file the
// container entrypoint writes it into (; " ' \ $ ` { } = and space).
const passwordAlphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_.!@#%^*+"

// PasswordLength is the length of generated passwords (about 196 bits of entropy).
const PasswordLength = 32

// NewPassword returns a random password from passwordAlphabet.
func NewPassword() (string, error) {
	b := make([]byte, PasswordLength)
	max := big.NewInt(int64(len(passwordAlphabet)))
	for i := range b {
		n, err := rand.Int(rand.Reader, max)
		if err != nil {
			return "", err
		}
		b[i] = passwordAlphabet[n.Int64()]
	}
	return string(b), nil
}

// NewSID returns a random 16-byte login SID.
func NewSID() ([]byte, error) {
	b := make([]byte, 16)
	_, err := rand.Read(b)
	return b, err
}

// Hash returns the SQL Server 2012+ password hash: 0x0200, a 4-byte salt, then
// SHA2-512(UTF-16LE(password) + salt). CREATE LOGIN / ALTER LOGIN ... WITH PASSWORD = <hash>
// HASHED stores it as is, so every member holds the same hash. No plain password reaches SQL Server:
// statements carry only this hash, and a stored hash is checked here (VerifyStored), never by the
// server (#58, #60).
func Hash(password string, salt []byte) []byte {
	buf := append(utf16le(password), salt...)
	sum := sha512.Sum512(buf)
	out := make([]byte, 0, 2+len(salt)+len(sum))
	out = append(out, 0x02, 0x00)
	out = append(out, salt...)
	return append(out, sum[:]...)
}

// NewHash hashes password with a fresh random salt.
func NewHash(password string) ([]byte, error) {
	salt := make([]byte, 4)
	if _, err := rand.Read(salt); err != nil {
		return nil, err
	}
	return Hash(password, salt), nil
}

func utf16le(s string) []byte {
	u := utf16.Encode([]rune(s))
	out := make([]byte, 0, len(u)*2)
	for _, c := range u {
		out = binary.LittleEndian.AppendUint16(out, c)
	}
	return out
}

// V3Iterations is the PBKDF2 iteration count of the 0x0300 format.
const V3Iterations = 100000

// HashV3 returns the SQL Server 2025 password hash: 0x0300, a 4-byte salt, then
// PBKDF2-HMAC-SHA512(UTF-16LE(password), salt, 100000 iterations, 64 bytes). SQL Server 2025
// stores a login's 0x0200 hash in this format at the login's next successful login (#58). The
// layout was checked against a hash SQL Server 2025 itself stored (dev member c, 2026-11-25, and
// TestSQLServerTenantLoginHashUpgrade on every sql-integration run). It costs about 100k SHA-512
// rounds: callers that check it every pass keep the answer. Under GODEBUG=fips140=only, PBKDF2 may
// refuse the 4-byte salt (FIPS asks for at least 16 bytes): the error makes the member not ready
// for that login, and nothing is rewritten, so it cannot loop.
func HashV3(password string, salt []byte) ([]byte, error) {
	sum, err := pbkdf2.Key(sha512.New, string(utf16le(password)), salt, V3Iterations, sha512.Size)
	if err != nil {
		return nil, err
	}
	out := make([]byte, 0, 2+len(salt)+len(sum))
	out = append(out, 0x03, 0x00)
	out = append(out, salt...)
	return append(out, sum...), nil
}

// ErrUnknownHashFormat means a stored hash is in a format newer than the ones Verify knows (above
// 0x0300, or 0x0300 of a length other than 70 bytes): the caller cannot tell whether it is the slot's password, and must not rewrite it (a
// server that upgrades to that format would undo every rewrite, as #58 did with 0x0300).
var ErrUnknownHashFormat = errors.New("stored password hash format unknown to the operator")

// Verify reports whether hash (as stored by SQL Server) matches password, computed locally: the
// password never leaves the operator.
func Verify(password string, hash []byte) bool {
	ok, err := VerifyStored(password, hash)
	return ok && err == nil
}

// ErrHashNotReadable means a member reported no password hash: sys.sql_logins shows password_hash
// as NULL to a reader without CONTROL SERVER, so the hash was not readable, not another password.
var ErrHashNotReadable = errors.New("password_hash not readable")

// VerifyStored says whether a stored hash was made from password. 0x0200 (SHA2-512) and 0x0300
// (PBKDF2-SHA512, SQL Server 2025) of 70 bytes are checked. 0x0100 (SHA-1) and a 0x0200 of another
// length are simply not the password (the server never upgrades a hash to them, so rewriting cannot
// loop). An empty hash is ErrHashNotReadable; 0x0300 of another length or any format above 0x0300
// is ErrUnknownHashFormat: 0x0300 and above are what the server upgrades TO, so a rewrite of one it
// made would be undone at the next login, every pass (#58). Neither error is rewritten. Comparisons
// are constant-time.
func VerifyStored(password string, hash []byte) (bool, error) {
	v := HashVersion(hash)
	switch {
	case len(hash) == 0:
		return false, ErrHashNotReadable
	case v > 0x0300, v == 0x0300 && len(hash) != 70:
		return false, ErrUnknownHashFormat
	case len(hash) != 70:
		return false, nil
	case v == 0x0200:
		return Equal(Hash(password, hash[2:6]), hash), nil
	case v == 0x0300:
		h, err := HashV3(password, hash[2:6])
		if err != nil {
			return false, err
		}
		return Equal(h, hash), nil
	}
	return false, nil
}

// Equal compares two hashes in constant time.
func Equal(a, b []byte) bool { return subtle.ConstantTimeCompare(a, b) == 1 }

// Hex renders bytes as a T-SQL binary literal (0x...).
func Hex(b []byte) string { return "0x" + strings.ToUpper(hex.EncodeToString(b)) }

// ParseHex reads a 0x... literal as returned by CONVERT(..., 1).
func ParseHex(s string) ([]byte, error) {
	s = strings.TrimPrefix(strings.TrimPrefix(s, "0x"), "0X")
	return hex.DecodeString(s)
}

func quoteName(s string) string   { return "[" + strings.ReplaceAll(s, "]", "]]") + "]" }
func quoteString(s string) string { return "N'" + strings.ReplaceAll(s, "'", "''") + "'" }

// Observed is a login as a member reports it (sys.sql_logins).
type Observed struct {
	Name       string
	SID        []byte
	Hash       []byte
	Disabled   bool
	DenyViewDB bool // DENY VIEW ANY DATABASE in effect
}

// Desired is a slot's login as it must be on every member.
type Desired struct {
	Name     string
	SID      []byte
	Hash     []byte
	Enabled  bool
	HideDBs  bool
	Database string
	// SamePassword, when set, says whether a stored hash other than Hash is this slot's password
	// all the same (another salt or a format the server upgraded to). nil = any other hash differs.
	// A caller that cannot tell answers true for that pass (no rewrite) and reports it itself: the
	// other steps (ENABLE, DISABLE, DENY, REVOKE) are planned either way.
	SamePassword func(stored []byte) bool
}

// ErrSIDConflict means a login of that name exists with another SID: it is never altered or
// dropped by the operator (a person resolves it).
var ErrSIDConflict = errors.New("a login of that name exists with a different SID")

// Step is one statement of a plan and why it is sent. SQL carries the hash and SID as literals and
// is never logged; Kind and Reason are (they name no secret).
type Step struct {
	SQL    string
	Kind   string // CREATE LOGIN, ALTER LOGIN PASSWORD, ALTER LOGIN ENABLE, ALTER LOGIN DISABLE, DENY, REVOKE
	Reason string
}

// HashVersion is the format of a stored password hash: its first two bytes (0x0100 SHA-1,
// 0x0200 SHA2-512 since SQL Server 2012, 0x0300 on SQL Server 2025, which upgrades a 0x0200 hash
// to it at the login's next successful login). 0 when too short.
func HashVersion(h []byte) uint16 {
	if len(h) < 2 {
		return 0
	}
	return uint16(h[0])<<8 | uint16(h[1])
}

// Plan compares the desired login with what a member reports and returns the statements that
// bring it there, in order; none when nothing differs. The statements carry the hash and SID as
// literals and must never be logged.
func Plan(d Desired, o *Observed) ([]string, error) {
	steps, err := PlanSteps(d, o)
	out := make([]string, 0, len(steps))
	for _, st := range steps {
		out = append(out, st.SQL)
	}
	return out, err
}

// PlanSteps is Plan with the reason of each statement. A stored hash other than d.Hash is a
// difference only when d.SamePassword is nil or says it is not d's password: a hash the server
// upgraded at a login (SQL Server 2025: 0x0200 -> 0x0300) is the same password in another format,
// and rewriting it made the server upgrade it again at the next login, every pass (#58).
func PlanSteps(d Desired, o *Observed) ([]Step, error) {
	var out []Step
	add := func(kind, reason, sql string) { out = append(out, Step{SQL: sql, Kind: kind, Reason: reason}) }
	if o == nil {
		add("CREATE LOGIN", "the login does not exist on the member",
			fmt.Sprintf("CREATE LOGIN %s WITH PASSWORD = %s HASHED, SID = %s, DEFAULT_DATABASE = [master], CHECK_POLICY = OFF, CHECK_EXPIRATION = OFF;",
				quoteName(d.Name), Hex(d.Hash), Hex(d.SID)))
		if !d.Enabled {
			add("ALTER LOGIN DISABLE", "created for a slot that is disabled", fmt.Sprintf("ALTER LOGIN %s DISABLE;", quoteName(d.Name)))
		}
		if d.HideDBs {
			add("DENY", "hideOtherDatabases", fmt.Sprintf("DENY VIEW ANY DATABASE TO %s;", quoteName(d.Name)))
		}
		return out, nil
	}
	if !bytes.Equal(o.SID, d.SID) {
		return nil, ErrSIDConflict
	}
	if !Equal(o.Hash, d.Hash) && (d.SamePassword == nil || !d.SamePassword(o.Hash)) {
		add("ALTER LOGIN PASSWORD", fmt.Sprintf("the stored hash (format 0x%04X) is not the slot's password", HashVersion(o.Hash)),
			fmt.Sprintf("ALTER LOGIN %s WITH PASSWORD = %s HASHED;", quoteName(d.Name), Hex(d.Hash)))
	}
	switch {
	case d.Enabled && o.Disabled:
		add("ALTER LOGIN ENABLE", "the slot is in use and the login is disabled", fmt.Sprintf("ALTER LOGIN %s ENABLE;", quoteName(d.Name)))
	case !d.Enabled && !o.Disabled:
		add("ALTER LOGIN DISABLE", "the slot is not in use and the login is enabled", fmt.Sprintf("ALTER LOGIN %s DISABLE;", quoteName(d.Name)))
	}
	switch {
	case d.HideDBs && !o.DenyViewDB:
		add("DENY", "hideOtherDatabases is on", fmt.Sprintf("DENY VIEW ANY DATABASE TO %s;", quoteName(d.Name)))
	case !d.HideDBs && o.DenyViewDB:
		add("REVOKE", "hideOtherDatabases is off", fmt.Sprintf("REVOKE VIEW ANY DATABASE FROM %s;", quoteName(d.Name)))
	}
	return out, nil
}

// UserRow is a database principal found by UserQuerySQL.
type UserRow struct {
	Name    string
	SID     []byte
	DBOwner bool
	// LoginName is the server login with this SID on the instance ("" = orphaned).
	LoginName string
}

// UserQuerySQL lists, in database, the users named after the slots or carrying their SIDs, with
// db_owner membership and the server login their SID maps to. Columns: name, sid (0x...), is
// db_owner member (0/1), login name or "".
func UserQuerySQL(database string, names []string, sids [][]byte) string {
	conds := make([]string, 0, len(names)+len(sids))
	for _, n := range names {
		conds = append(conds, "u.name = "+quoteString(n))
	}
	for _, s := range sids {
		conds = append(conds, "u.sid = "+Hex(s))
	}
	return fmt.Sprintf("SELECT u.name, CONVERT(nvarchar(200), u.sid, 1), "+
		"CAST(CASE WHEN EXISTS (SELECT 1 FROM %[1]s.sys.database_role_members rm JOIN %[1]s.sys.database_principals r ON r.principal_id = rm.role_principal_id "+
		"WHERE rm.member_principal_id = u.principal_id AND r.name = N'db_owner') THEN 1 ELSE 0 END AS int), "+
		"ISNULL(sp.name, N'') "+
		"FROM %[1]s.sys.database_principals u LEFT JOIN sys.server_principals sp ON sp.sid = u.sid "+
		"WHERE u.type = 'S' AND (%[2]s);", quoteName(database), strings.Join(conds, " OR "))
}

// UserMapPlan returns the statements (run in database, on the primary only, and only after the
// caller has seen the slot's login with OUR SID on the primary in the same reconcile) that give the
// login a user: none when a user with our SID exists (under any name); ALTER USER ... WITH LOGIN for
// an orphaned user of the login's name (its SID maps to no login, as after a RESTORE from another
// instance), never DROP; CREATE USER ... FOR LOGIN otherwise. A user of that name mapped to ANOTHER
// login is a conflict that a person resolves. No role is granted here: see RolePlan.
func UserMapPlan(database, login string, sid []byte, rows []UserRow) ([]string, error) {
	use := "USE " + quoteName(database) + "; "
	var byName *UserRow
	for i := range rows {
		r := &rows[i]
		if bytes.Equal(r.SID, sid) {
			return nil, nil
		}
		if strings.EqualFold(r.Name, login) {
			byName = r
		}
	}
	switch {
	case byName != nil && byName.LoginName == "":
		return []string{use + fmt.Sprintf("ALTER USER %s WITH LOGIN = %s;", quoteName(byName.Name), quoteName(login))}, nil
	case byName != nil:
		return nil, fmt.Errorf("database user %s in %s is mapped to login %s, not to %s; a person resolves it", byName.Name, database, byName.LoginName, login)
	}
	return []string{use + fmt.Sprintf("CREATE USER %s FOR LOGIN %s;", quoteName(login), quoteName(login))}, nil
}

// RolePlan grants db_owner to the user whose SID is ours, read back AFTER UserMapPlan ran: the role
// is never granted by name to a user whose SID was not verified. An error when no such user exists.
func RolePlan(database string, sid []byte, rows []UserRow) ([]string, error) {
	for _, r := range rows {
		if !bytes.Equal(r.SID, sid) {
			continue
		}
		if r.DBOwner {
			return nil, nil
		}
		return []string{"USE " + quoteName(database) + "; " + fmt.Sprintf("ALTER ROLE [db_owner] ADD MEMBER %s;", quoteName(r.Name))}, nil
	}
	return nil, fmt.Errorf("no user with the login's SID in %s after mapping; db_owner is not granted", database)
}

// ConnectionString is what the OMS container entrypoint expects in DB_CONNECTION (same shape as
// the one it builds for sa: docker/entrypoint.sh in the OMS repository).
func ConnectionString(host string, port int, database, user, password string) string {
	return fmt.Sprintf("Server=%s,%d;Database=%s;User Id=%s;Password=%s;TrustServerCertificate=True;Encrypt=False;",
		host, port, database, user, password)
}
