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
	"crypto/rand"
	"crypto/sha512"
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

// SlotBSuffix is appended to the base login name for slot B. Slug never produces "__", so the
// suffix is unambiguous: a classifier (SQLOP-14 Resource Governor) maps both slots of a tenant to one
// key by removing a trailing "__b".
const SlotBSuffix = "__b"

// Slug returns the stable base login name for a database: "oms_" + the lower-cased database name
// without a leading "oms_", every character outside [a-z0-9] replaced by '_', runs of '_' collapsed
// and trimmed. OMS_SkoolKraft -> oms_skoolkraft, OMS_Shell-Headquarters -> oms_shell_headquarters.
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
	out := strings.TrimRight(b.String(), "_")
	if out == "" {
		out = "db"
	}
	return "oms_" + out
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
// SHA2-512(UTF-16LE(password) + salt). CREATE LOGIN ... WITH PASSWORD = <hash> HASHED stores it
// as is, so every member holds the same hash and the plain password never reaches SQL Server.
func Hash(password string, salt []byte) []byte {
	u := utf16.Encode([]rune(password))
	buf := make([]byte, 0, len(u)*2+len(salt))
	for _, c := range u {
		buf = binary.LittleEndian.AppendUint16(buf, c)
	}
	buf = append(buf, salt...)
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

// Verify reports whether hash (as stored by SQL Server) matches password.
func Verify(password string, hash []byte) bool {
	if len(hash) != 70 || hash[0] != 0x02 || hash[1] != 0x00 {
		return false
	}
	return bytes.Equal(Hash(password, hash[2:6]), hash)
}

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
}

// ErrSIDConflict means a login of that name exists with another SID: it is never altered or
// dropped by the operator (a person resolves it).
var ErrSIDConflict = errors.New("a login of that name exists with a different SID")

// Plan compares the desired login with what a member reports and returns the statements that
// bring it there, in order; none when nothing differs. The statements carry the hash and SID as
// literals and must never be logged.
func Plan(d Desired, o *Observed) ([]string, error) {
	var out []string
	if o == nil {
		out = append(out, fmt.Sprintf("CREATE LOGIN %s WITH PASSWORD = %s HASHED, SID = %s, DEFAULT_DATABASE = [master], CHECK_POLICY = OFF, CHECK_EXPIRATION = OFF;",
			quoteName(d.Name), Hex(d.Hash), Hex(d.SID)))
		if !d.Enabled {
			out = append(out, fmt.Sprintf("ALTER LOGIN %s DISABLE;", quoteName(d.Name)))
		}
		if d.HideDBs {
			out = append(out, fmt.Sprintf("DENY VIEW ANY DATABASE TO %s;", quoteName(d.Name)))
		}
		return out, nil
	}
	if !bytes.Equal(o.SID, d.SID) {
		return nil, ErrSIDConflict
	}
	if !bytes.Equal(o.Hash, d.Hash) {
		out = append(out, fmt.Sprintf("ALTER LOGIN %s WITH PASSWORD = %s HASHED;", quoteName(d.Name), Hex(d.Hash)))
	}
	switch {
	case d.Enabled && o.Disabled:
		out = append(out, fmt.Sprintf("ALTER LOGIN %s ENABLE;", quoteName(d.Name)))
	case !d.Enabled && !o.Disabled:
		out = append(out, fmt.Sprintf("ALTER LOGIN %s DISABLE;", quoteName(d.Name)))
	}
	switch {
	case d.HideDBs && !o.DenyViewDB:
		out = append(out, fmt.Sprintf("DENY VIEW ANY DATABASE TO %s;", quoteName(d.Name)))
	case !d.HideDBs && o.DenyViewDB:
		out = append(out, fmt.Sprintf("REVOKE VIEW ANY DATABASE FROM %s;", quoteName(d.Name)))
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

// UserPlan returns the statements (run in database, on the primary only) that give the slot's
// login a user in db_owner. An orphaned user of the same name (its SID maps to no login, as after a
// RESTORE from another instance) is re-mapped with ALTER USER ... WITH LOGIN, never dropped. A user of
// the same name mapped to ANOTHER login is a conflict that a person resolves.
func UserPlan(database, login string, sid []byte, rows []UserRow) ([]string, error) {
	use := "USE " + quoteName(database) + "; "
	var byName, bySID *UserRow
	for i := range rows {
		r := &rows[i]
		if strings.EqualFold(r.Name, login) {
			byName = r
		}
		if bytes.Equal(r.SID, sid) {
			bySID = r
		}
	}
	var out []string
	user := login
	switch {
	case bySID != nil:
		user = bySID.Name // already mapped (possibly under another name): keep it
	case byName != nil && byName.LoginName == "":
		out = append(out, use+fmt.Sprintf("ALTER USER %s WITH LOGIN = %s;", quoteName(byName.Name), quoteName(login)))
		user = byName.Name
	case byName != nil:
		return nil, fmt.Errorf("database user %s in %s is mapped to login %s, not to %s; a person resolves it", byName.Name, database, byName.LoginName, login)
	default:
		out = append(out, use+fmt.Sprintf("CREATE USER %s FOR LOGIN %s;", quoteName(login), quoteName(login)))
	}
	owner := false
	if bySID != nil {
		owner = bySID.DBOwner
	} else if byName != nil {
		owner = byName.DBOwner
	}
	if !owner {
		out = append(out, use+fmt.Sprintf("ALTER ROLE [db_owner] ADD MEMBER %s;", quoteName(user)))
	}
	return out, nil
}

// ConnectionString is what the OMS container entrypoint expects in DB_CONNECTION (same shape as
// the one it builds for sa: docker/entrypoint.sh in the OMS repository).
func ConnectionString(host string, port int, database, user, password string) string {
	return fmt.Sprintf("Server=%s,%d;Database=%s;User Id=%s;Password=%s;TrustServerCertificate=True;Encrypt=False;",
		host, port, database, user, password)
}

// PasswordCheckSQL asks a member whether the password (parameter @p1) matches the stored hash of
// login @p2: one row, 1 or 0. The password travels as a parameter of the encrypted connection.
const PasswordCheckSQL = "SELECT CAST(PWDCOMPARE(@p1, password_hash) AS int) FROM sys.sql_logins WHERE name = @p2;"
