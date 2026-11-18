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
	"errors"
	"fmt"
	"maps"
	"regexp"
	"strconv"
	"strings"
	"sync"

	"github.com/dijarvrella/mssql-operator/internal/instanceset"
	"github.com/dijarvrella/mssql-operator/internal/logins"
)

// fakeAG is one availability group on one fake member.
type fakeAG struct {
	role     string // PRIMARY, SECONDARY, RESOLVING
	required int32
	seq      int64
	servers  []string
	lsn      int64 // local last hardened LSN of the group's database
	db       string
}

// fakeMember is one SQL Server instance.
type fakeMember struct {
	server string // @@SERVERNAME
	dbs    map[string]DatabaseInfo
	ags    map[string]*fakeAG
	down   bool
	// logins (lower-cased name) and user sessions per login name
	logins   map[string]*logins.Observed
	sessions map[string]int
	rg       ResourceGovernorInfo
}

// fakeCluster simulates enough of SQL Server availability groups for the controller: CREATE,
// JOIN (+ automatic seeding), SET ROLE, REQUIRED, OFFLINE, FORCE_FAILOVER, RESUME. It records every
// statement per host.
type fakeCluster struct {
	mu         sync.Mutex
	byHost     map[string]*fakeMember
	byServer   map[string]*fakeMember
	log        []string // "host: statement-kind"
	seedDone   bool     // when false, a joined secondary stays SYNCHRONIZING
	failOn     string   // statement substring that fails
	snapshots  int
	disconnect map[string]bool // server -> its replica is DISCONNECTED as seen by the primary
	// nullLocalLSN: these servers report NULL for their own LSN columns.
	nullLocalLSN map[string]bool
	// users simulates database users, which live in the database and replicate: db -> name -> user.
	users map[string]map[string]*fakeUser
	// brokenHash makes PWDCOMPARE fail (a wrong hash format).
	brokenHash bool
	// createUserSID, when set, is the SID CREATE USER binds to (simulates a mapping that went wrong).
	createUserSID []byte
}

func newFakeCluster() *fakeCluster {
	return &fakeCluster{byHost: map[string]*fakeMember{}, byServer: map[string]*fakeMember{}, seedDone: true, disconnect: map[string]bool{},
		users: map[string]map[string]*fakeUser{}}
}

func (c *fakeCluster) add(host, server string) {
	m := &fakeMember{server: server, dbs: map[string]DatabaseInfo{}, ags: map[string]*fakeAG{}, logins: map[string]*logins.Observed{}, sessions: map[string]int{}}
	c.byHost[host] = m
	c.byServer[server] = m
}

// addDB puts the test database on a member.
func (c *fakeCluster) addDB(host, state string) {
	name := db
	c.byHost[host].dbs[name] = DatabaseInfo{Name: name, State: state, RecoveryModel: "FULL", Updateability: "READ_WRITE", LogChain: true}
}

const (
	kJoinDB  = "JOINDB"
	kJoin    = "JOIN"
	kOffline = "OFFLINE"
	kForce   = "FORCE"
)

var (
	reCreate  = regexp.MustCompile(`CREATE AVAILABILITY GROUP \[([^\]]+)\][\s\S]*FOR DATABASE \[([^\]]+)\]`)
	reReplica = regexp.MustCompile(`N'([^']+)' WITH \(ENDPOINT_URL`)
	reAG      = regexp.MustCompile(`ALTER AVAILABILITY GROUP \[([^\]]+)\]`)
	reReq     = regexp.MustCompile(`REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT = (\d+)`)
)

func kind(batch string) string {
	switch {
	case strings.Contains(batch, " LOGIN ") || strings.Contains(batch, "VIEW ANY DATABASE"):
		if strings.Contains(batch, "USER ") || strings.Contains(batch, "ALTER ROLE") {
			return kUser
		}
		return kLogin
	case strings.Contains(batch, "ALTER ROLE"):
		return kUser
	case strings.Contains(batch, "CREATE AVAILABILITY GROUP"):
		return "CREATE"
	case strings.Contains(batch, " JOIN WITH"):
		return kJoin
	case strings.Contains(batch, "SET HADR AVAILABILITY GROUP"):
		return kJoinDB
	case strings.Contains(batch, "SET (ROLE = SECONDARY)"):
		return "SETROLE"
	case strings.Contains(batch, "REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT"):
		return "REQUIRED"
	case strings.Contains(batch, " OFFLINE;"):
		return kOffline
	case strings.Contains(batch, "FORCE_FAILOVER_ALLOW_DATA_LOSS"):
		return kForce
	case strings.Contains(batch, "SET HADR RESUME"):
		return "RESUME"
	}
	return "OTHER"
}

func (c *fakeCluster) Exec(_ context.Context, t instanceset.Target, batch string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	m := c.byHost[t.Host]
	if m == nil || m.down {
		return errors.New("connection refused")
	}
	k := kind(batch)
	c.log = append(c.log, t.Host+": "+k)
	if c.failOn != "" && strings.Contains(batch, c.failOn) {
		return errors.New("injected failure")
	}
	if k == kLogin || k == kUser {
		return c.execLogins(m, batch)
	}
	if strings.Contains(batch, "ALTER AVAILABILITY GROUP") || strings.Contains(batch, "CREATE AVAILABILITY GROUP") || k == kForce || k == kOffline {
		if !strings.Contains(batch, "external_cluster") && k != kJoinDB && k != "RESUME" {
			return errors.New("Msg 41105: statement needs sp_set_session_context external_cluster")
		}
	}
	switch k {
	case "CREATE":
		mm := reCreate.FindStringSubmatch(batch)
		ag, db := mm[1], mm[2]
		d := m.dbs[db]
		d.InGroup = true
		m.dbs[db] = d
		var servers []string
		for _, r := range reReplica.FindAllStringSubmatch(batch, -1) {
			servers = append(servers, r[1])
		}
		m.ags[ag] = &fakeAG{role: rolePRIMARY, seq: 1, servers: servers, lsn: 1000, db: db}
	case kJoin:
		ag := reAG.FindStringSubmatch(batch)[1]
		prim := c.primaryOf(ag)
		if prim == nil {
			return errors.New("no primary")
		}
		pa := prim.ags[ag]
		m.ags[ag] = &fakeAG{role: roleSECONDARY, seq: pa.seq, servers: pa.servers, lsn: pa.lsn, db: pa.db}
		m.dbs[pa.db] = DatabaseInfo{Name: pa.db, State: "RESTORING", RecoveryModel: "FULL", Updateability: "READ_WRITE", InGroup: true, LogChain: true}
	case kJoinDB:
	case "SETROLE":
		ag := reAG.FindStringSubmatch(batch)[1]
		if a := m.ags[ag]; a != nil {
			if a.role == rolePRIMARY {
				return errors.New("Msg 41104")
			}
			a.role = roleSECONDARY
			if p := c.primaryOf(ag); p != nil {
				a.seq = p.ags[ag].seq
			}
		}
	case "REQUIRED":
		ag := reAG.FindStringSubmatch(batch)[1]
		n, _ := strconv.Atoi(reReq.FindStringSubmatch(batch)[1])
		m.ags[ag].required = int32(n)
	case kOffline:
		ag := reAG.FindStringSubmatch(batch)[1]
		m.ags[ag].role = roleRESOLVING
	case kForce:
		ag := reAG.FindStringSubmatch(batch)[1]
		a := m.ags[ag]
		a.role = rolePRIMARY
		a.seq += 1 << 32
		if d, ok := m.dbs[a.db]; ok {
			d.State = stateONLINE
			m.dbs[a.db] = d
		}
		for _, other := range c.byHost {
			if other != m && other.ags[ag] != nil {
				if d, ok := other.dbs[a.db]; ok {
					d.State = "RESTORING"
					other.dbs[a.db] = d
				}
			}
		}
	}
	return nil
}

func (c *fakeCluster) primaryOf(ag string) *fakeMember {
	for _, m := range c.byHost {
		if a := m.ags[ag]; a != nil && a.role == rolePRIMARY && !m.down {
			return m
		}
	}
	return nil
}

func (c *fakeCluster) Snapshot(_ context.Context, t instanceset.Target) (*MemberSnapshot, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.snapshots++
	m := c.byHost[t.Host]
	if m == nil || m.down {
		return nil, errors.New("connection refused")
	}
	snap := &MemberSnapshot{Databases: map[string]DatabaseInfo{}, Groups: map[string]*GroupInfo{}}
	maps.Copy(snap.Databases, m.dbs)
	snap.Logins = map[string]logins.Observed{}
	for n, l := range m.logins {
		snap.Logins[n] = *l
	}
	snap.Sessions = maps.Clone(m.sessions)
	snap.RG = m.rg
	snap.RG.Groups = maps.Clone(m.rg.Groups)
	for name, a := range m.ags {
		gi := &GroupInfo{Name: name, Sequence: fmt.Sprint(a.seq), Required: a.required, LocalRole: a.role, Replicas: map[string]ReplicaInfo{}}
		local := ReplicaInfo{Server: m.server, IsLocal: true, Role: a.role, Connected: connCONNECTED, LastHardened: fmt.Sprint(a.lsn), EndOfLog: fmt.Sprint(a.lsn)}
		if c.nullLocalLSN[m.server] {
			local.LastHardened, local.EndOfLog = "", ""
		}
		gi.Replicas[m.server] = local
		if a.role == rolePRIMARY {
			for _, s := range a.servers {
				if s == m.server {
					continue
				}
				o := c.byServer[s]
				ri := ReplicaInfo{Server: s}
				if o != nil && o.ags[name] != nil && !o.down && !c.disconnect[s] {
					ri.Role, ri.Connected = o.ags[name].role, connCONNECTED
					ri.SyncState = "SYNCHRONIZING"
					ri.LastHardened = fmt.Sprint(o.ags[name].lsn)
					if c.seedDone && o.ags[name].role == roleSECONDARY {
						ri.SyncState = stateSYNCED
					} else if !c.seedDone {
						if gi.SeedingTo == nil {
							gi.SeedingTo = map[string]bool{}
						}
						gi.SeedingTo[s] = true
					}
				} else {
					ri.Connected = "DISCONNECTED"
					ri.SyncState = "NOT SYNCHRONIZING"
				}
				gi.Replicas[s] = ri
			}
		}
		snap.Groups[name] = gi
	}
	return snap, nil
}

func (c *fakeCluster) kinds(host string) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []string
	for _, l := range c.log {
		if rest, ok := strings.CutPrefix(l, host+": "); ok {
			out = append(out, rest)
		}
	}
	return out
}

func (c *fakeCluster) all() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.log...)
}

// write commits n log units on the primary of ag; connected secondaries harden them too.
func (c *fakeCluster) write(ag string, n int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	p := c.primaryOf(ag)
	if p == nil {
		return
	}
	p.ags[ag].lsn += n
	for _, o := range c.byHost {
		if o != p && o.ags[ag] != nil && !o.down && !c.disconnect[o.server] {
			o.ags[ag].lsn = p.ags[ag].lsn
		}
	}
}

// addDBNamed puts a named ONLINE database on member b (the preferred primary of the tests).
func (c *fakeCluster) addDBNamed(name string) {
	c.byHost[ipB].dbs[name] = DatabaseInfo{Name: name, State: stateONLINE, RecoveryModel: "FULL", Updateability: "READ_WRITE", LogChain: true}
}
