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
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"github.com/dijarvrella/mssql-operator/internal/instanceset"
	"github.com/dijarvrella/mssql-operator/internal/logins"
)

const (
	kLogin = "LOGIN"
	kUser  = "USER"
)

type fakeUser struct {
	sid   []byte
	owner bool
}

var (
	reCreateLogin = regexp.MustCompile(`CREATE LOGIN \[([^\]]+)\] WITH PASSWORD = (0x[0-9A-F]+) HASHED, SID = (0x[0-9A-F]+)`)
	reAlterPw     = regexp.MustCompile(`ALTER LOGIN \[([^\]]+)\] WITH PASSWORD = (0x[0-9A-F]+) HASHED`)
	reEnable      = regexp.MustCompile(`ALTER LOGIN \[([^\]]+)\] (ENABLE|DISABLE);`)
	reDeny        = regexp.MustCompile(`DENY VIEW ANY DATABASE TO \[([^\]]+)\]`)
	reRevoke      = regexp.MustCompile(`REVOKE VIEW ANY DATABASE FROM \[([^\]]+)\]`)
	reUse         = regexp.MustCompile(`USE \[([^\]]+)\];`)
	reCreateUser  = regexp.MustCompile(`CREATE USER \[([^\]]+)\] FOR LOGIN \[([^\]]+)\]`)
	reAlterUser   = regexp.MustCompile(`ALTER USER \[([^\]]+)\] WITH LOGIN = \[([^\]]+)\]`)
	reAddMember   = regexp.MustCompile(`ALTER ROLE \[db_owner\] ADD MEMBER \[([^\]]+)\]`)
	reQueryDB     = regexp.MustCompile(`FROM \[([^\]]+)\]\.sys\.database_principals u`)
	reQueryName   = regexp.MustCompile(`u\.name = N'([^']+)'`)
	reQuerySID    = regexp.MustCompile(`u\.sid = (0x[0-9A-F]+)`)
)

func hexb(s string) []byte { b, _ := logins.ParseHex(s); return b }

// fakeV3Hash is the 0x0300 format SQL Server 2025 upgrades a 0x0200 hash to at a login (the real
// algorithm: the operator checks it locally, logins.VerifyStored).
func fakeV3Hash(password string, salt []byte) []byte {
	h, err := logins.HashV3(password, salt)
	if err != nil {
		panic(err)
	}
	return h
}

// fakePwdCompare says whether a hash was made from password (both formats; local, as the operator).
func fakePwdCompare(password string, h []byte) bool { return logins.Verify(password, h) }

// setStoredHash puts a hash on a member's login as the server would store it.
func (c *fakeCluster) setStoredHash(host, login string, h []byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.byHost[host].logins[strings.ToLower(login)].Hash = h
}

// setDisabled flips a member's login enabled/disabled as a person would.
func (c *fakeCluster) setDisabled(host, login string, disabled bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.byHost[host].logins[strings.ToLower(login)].Disabled = disabled
}

// serverUpgrade does what SQL Server 2025 does at a successful login with a 0x0200 hash: it stores
// the same password as 0x0300 (a new salt).
func (c *fakeCluster) serverUpgrade(host, login, password string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.byHost[host].logins[strings.ToLower(login)].Hash = fakeV3Hash(password, []byte{9, 8, 7, 6})
}

// stored is the hash the fake server keeps for one it was sent: the same, or, with brokenHash, one
// that matches no password.
func (c *fakeCluster) stored(h []byte) []byte {
	if !c.brokenHash || len(h) == 0 {
		return h
	}
	out := append([]byte(nil), h...)
	out[len(out)-1] ^= 0xFF
	return out
}

// sentContaining counts the recorded batches that contain s.
func (c *fakeCluster) sentContaining(s string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, b := range c.sent {
		if strings.Contains(b, s) {
			n++
		}
	}
	return n
}

func (c *fakeCluster) execLogins(m *fakeMember, batch string) error {
	for line := range strings.SplitSeq(batch, "\n") {
		switch {
		case reCreateLogin.MatchString(line):
			mm := reCreateLogin.FindStringSubmatch(line)
			if m.logins[strings.ToLower(mm[1])] != nil {
				return errors.New("sql error 15025: The server principal already exists")
			}
			m.logins[strings.ToLower(mm[1])] = &logins.Observed{Name: mm[1], Hash: c.stored(hexb(mm[2])), SID: hexb(mm[3])}
		case reAlterPw.MatchString(line):
			mm := reAlterPw.FindStringSubmatch(line)
			m.logins[strings.ToLower(mm[1])].Hash = c.stored(hexb(mm[2]))
		case reEnable.MatchString(line):
			mm := reEnable.FindStringSubmatch(line)
			m.logins[strings.ToLower(mm[1])].Disabled = mm[2] == "DISABLE"
		case reDeny.MatchString(line):
			m.logins[strings.ToLower(reDeny.FindStringSubmatch(line)[1])].DenyViewDB = true
		case reRevoke.MatchString(line):
			m.logins[strings.ToLower(reRevoke.FindStringSubmatch(line)[1])].DenyViewDB = false
		case reUse.MatchString(line):
			if err := c.execUser(m, line); err != nil {
				return err
			}
		default:
			if strings.TrimSpace(line) != "" {
				return fmt.Errorf("fake: unknown login statement")
			}
		}
	}
	return nil
}

// execUser runs a USE [db]; ... statement: only where the database is ONLINE and READ_WRITE (the
// primary); the users live in the database (shared map, as if replicated).
func (c *fakeCluster) execUser(m *fakeMember, line string) error {
	db := reUse.FindStringSubmatch(line)[1]
	d, ok := m.dbs[db]
	if !ok || d.State != stateONLINE || d.Updateability != updRW {
		return errors.New("sql error 976: the database is not accessible (not the primary)")
	}
	if c.users[db] == nil {
		c.users[db] = map[string]*fakeUser{}
	}
	loginSID := func(n string) []byte {
		if l := m.logins[strings.ToLower(n)]; l != nil {
			return l.SID
		}
		return nil
	}
	switch {
	case reCreateUser.MatchString(line):
		mm := reCreateUser.FindStringSubmatch(line)
		if c.users[db][strings.ToLower(mm[1])] != nil {
			return errors.New("sql error 15023: user already exists")
		}
		sid := loginSID(mm[2])
		if c.createUserSID != nil {
			sid = c.createUserSID
		}
		c.users[db][strings.ToLower(mm[1])] = &fakeUser{sid: sid}
	case reAlterUser.MatchString(line):
		mm := reAlterUser.FindStringSubmatch(line)
		c.users[db][strings.ToLower(mm[1])].sid = loginSID(mm[2])
	case reAddMember.MatchString(line):
		c.users[db][strings.ToLower(reAddMember.FindStringSubmatch(line)[1])].owner = true
	default:
		return errors.New("fake: unknown user statement")
	}
	return nil
}

// Query answers UserQuerySQL from the shared users map.
func (c *fakeCluster) Query(_ context.Context, t instanceset.Target, batch string, args ...any) ([][]string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.sent = append(c.sent, fmt.Sprint(append([]any{batch}, args...)...))
	m := c.byHost[t.Host]
	if m == nil || m.down {
		return nil, errors.New("connection refused")
	}
	c.log = append(c.log, t.Host+": QUERY")
	if batch == LogBackupsSQL {
		return c.queryLogBackups(m, args), nil
	}
	if batch == VolumeSQL {
		v, ok := c.volume[m.server]
		if !ok {
			v = [2]int64{1 << 40, 1 << 39}
		}
		return [][]string{{strconv.FormatInt(v[0], 10), strconv.FormatInt(v[1], 10)}}, nil
	}
	if batch == DatabaseSizesSQL {
		var out [][]string
		for name, d := range m.dbs {
			out = append(out, []string{name, strconv.FormatInt(max(d.SizeMB, 1), 10)})
		}
		return out, nil
	}
	if batch == SeedPressureSQL {
		logMs, allMs := m.ioLogMs, m.ioAllMs
		if logMs == 0 {
			logMs = 2
		}
		if allMs == 0 {
			allMs = 5
		}
		m.io[0] += 100 * logMs
		m.io[1] += 100
		m.io[2] += 100 * allMs
		m.io[3] += 100
		if c.seedPressureReads == nil {
			c.seedPressureReads = map[string]int{}
		}
		c.seedPressureReads[t.Host]++
		return [][]string{{strconv.FormatInt(m.io[0], 10), strconv.FormatInt(m.io[1], 10), strconv.FormatInt(m.io[2], 10), strconv.FormatInt(m.io[3], 10)}}, nil
	}
	if batch == CommitWaitSQL {
		ms := m.commitWaitMs
		if ms == 0 {
			ms = 1
		}
		m.commitWait[0] += 50 * ms
		m.commitWait[1] += 50
		return [][]string{{strconv.FormatInt(m.commitWait[0], 10), strconv.FormatInt(m.commitWait[1], 10)}}, nil
	}
	if batch == CopySeedingSQL {
		v := c.copySeed[args[1].(string)]
		return [][]string{{v[0], v[1]}}, nil
	}
	if batch == RestoredFilesSQL {
		var out [][]string
		for _, f := range c.restoredFiles[m.server] {
			out = append(out, []string{f})
		}
		return out, nil
	}
	db := reQueryDB.FindStringSubmatch(batch)[1]
	names := map[string]bool{}
	for _, mm := range reQueryName.FindAllStringSubmatch(batch, -1) {
		names[strings.ToLower(mm[1])] = true
	}
	var sids [][]byte
	for _, mm := range reQuerySID.FindAllStringSubmatch(batch, -1) {
		sids = append(sids, hexb(mm[1]))
	}
	var out [][]string
	for name, u := range c.users[db] {
		match := names[name]
		for _, s := range sids {
			if bytes.Equal(s, u.sid) {
				match = true
			}
		}
		if !match {
			continue
		}
		login := ""
		for _, l := range m.logins {
			if bytes.Equal(l.SID, u.sid) {
				login = l.Name
			}
		}
		owner := "0"
		if u.owner {
			owner = "1"
		}
		out = append(out, []string{name, logins.Hex(u.sid), owner, login})
	}
	return out, nil
}

// loginsOn returns the login map of a host (test helper; caller holds no lock).
func (c *fakeCluster) loginOn(host, name string) *logins.Observed {
	c.mu.Lock()
	defer c.mu.Unlock()
	l := c.byHost[host].logins[strings.ToLower(name)]
	if l == nil {
		return nil
	}
	cp := *l
	return &cp
}
