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
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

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
	// As on real SQL Server after FORCE_FAILOVER (SQLOP-8 findings 14.1): the new primary shows
	// every other replica SUSPEND_FROM_PARTNER (suspended), while the replica's own row says not
	// suspended; RESUME alone has no effect until SET (ROLE = SECONDARY) was run on it (needsRole).
	suspended bool
	needsRole bool
	// needsWait: a replica that stayed SECONDARY during FORCE_FAILOVER resumes only with a RESUME
	// at least fakeResumeWait after SET ROLE (runs 44233465469: back to back did nothing in 46 s,
	// SET ROLE, wait 5 s, RESUME synchronized in 5.6 s). The old primary (RESOLVING) does not.
	needsWait bool
	setRoleAt time.Time
}

const fakeResumeWait = 5 * time.Second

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
	// setRoleRefusals: the next n SET ROLE statements on a host fail with 41104.
	setRoleRefusals map[string]int
	resumes         int
	// setRoleIneffective: SET ROLE on these servers does not clear the suspension (as in the run
	// where SET ROLE + RESUME did not resynchronize the third replica); -1 = never, n > 0 = the
	// next n SET ROLE statements. A re-seed (REMOVE, drop, ADD, JOIN) always works.
	setRoleIneffective map[string]int
	// failoverNoDemote: a non-forced FAILOVER promotes the target but leaves the old primary
	// PRIMARY (the 2026-10-01 incident); otherwise it demotes it (run 44231864816).
	failoverNoDemote bool
	// now is the fake's clock (the harness's); nil = time.Now.
	now func() time.Time
	// onExec, when set, runs after each accepted statement (lock held): host and statement kind.
	onExec func(host, kind string)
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
		users: map[string]map[string]*fakeUser{}, setRoleRefusals: map[string]int{}, setRoleIneffective: map[string]int{}}
}

func (c *fakeCluster) add(host, server string) {
	m := &fakeMember{server: server, dbs: map[string]DatabaseInfo{}, ags: map[string]*fakeAG{}, logins: map[string]*logins.Observed{}, sessions: map[string]int{}}
	c.byHost[host] = m
	c.byServer[server] = m
}

// addDB puts the test database on a member.
func (c *fakeCluster) addDB(host, state string) {
	name := db
	c.byHost[host].dbs[name] = DatabaseInfo{Name: name, State: state, RecoveryModel: "FULL", Updateability: "READ_WRITE", LogChain: true, SizeMB: 5}
}

const (
	kJoinDB   = "JOINDB"
	kJoin     = "JOIN"
	kOffline  = "OFFLINE"
	kForce    = "FORCE"
	kFailover = "FAILOVER"
	kRemove   = "REMOVE"
	kAdd      = "ADD"
	kDropCopy = "DROPCOPY"
	kResume   = "RESUME"
)

var (
	reCreate   = regexp.MustCompile(`CREATE AVAILABILITY GROUP \[([^\]]+)\][\s\S]*FOR DATABASE \[([^\]]+)\]`)
	reReplica  = regexp.MustCompile(`N'([^']+)' WITH \(ENDPOINT_URL`)
	reAG       = regexp.MustCompile(`ALTER AVAILABILITY GROUP \[([^\]]+)\]`)
	reResumeDB = regexp.MustCompile(`ALTER DATABASE \[([^\]]+)\] SET HADR RESUME`)
	reRemove   = regexp.MustCompile(`REMOVE REPLICA ON N'([^']+)'`)
	reAdd      = regexp.MustCompile(`ADD REPLICA ON N'([^']+)'`)
	reReq      = regexp.MustCompile(`REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT = (\d+)`)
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
	case strings.Contains(batch, " FAILOVER;"):
		return kFailover
	case strings.Contains(batch, "REMOVE REPLICA"):
		return kRemove
	case strings.Contains(batch, "ADD REPLICA"):
		return kAdd
	case strings.Contains(batch, "DROP AVAILABILITY GROUP"):
		return kDropCopy
	case strings.Contains(batch, "SET HADR RESUME"):
		return kResume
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
		if !strings.Contains(batch, "external_cluster") && k != kJoinDB && k != kResume {
			return errors.New("Msg 41105: statement needs sp_set_session_context external_cluster")
		}
	}
	if err := c.execAG(m, t, k, batch); err != nil {
		return err
	}
	if c.onExec != nil {
		c.onExec(t.Host, k)
	}
	return nil
}

// execAG applies an availability group statement to member m.
func (c *fakeCluster) execAG(m *fakeMember, t instanceset.Target, k, batch string) error {
	switch k {
	case "CREATE":
		mm := reCreate.FindStringSubmatch(batch)
		ag, db := mm[1], mm[2]
		d := m.dbs[db]
		d.InGroup = true
		m.dbs[db] = d
		reps := reReplica.FindAllStringSubmatch(batch, -1)
		servers := make([]string, 0, len(reps))
		for _, r := range reps {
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
		if !slices.Contains(pa.servers, m.server) {
			return errors.New("Msg 19405: the local instance is not a replica of the availability group")
		}
		m.ags[ag] = &fakeAG{role: roleSECONDARY, seq: pa.seq, servers: pa.servers, lsn: pa.lsn, db: pa.db}
		m.dbs[pa.db] = DatabaseInfo{Name: pa.db, State: stateRESTORING, RecoveryModel: "FULL", Updateability: "READ_WRITE", InGroup: true, LogChain: true, SizeMB: prim.dbs[pa.db].SizeMB}
	case kJoinDB:
	case "SETROLE":
		ag := reAG.FindStringSubmatch(batch)[1]
		if a := m.ags[ag]; a != nil {
			if a.role == rolePRIMARY {
				return errors.New("sql error 41104: Failover of the availability group to the local replica failed")
			}
			if c.setRoleRefusals[t.Host] > 0 {
				// shortly after OFFLINE SET ROLE is refused with 41104 (accepted 16 s later on real SQL)
				c.setRoleRefusals[t.Host]--
				return errors.New("sql error 41104: the local availability replica is not in a state to change its role")
			}
			a.role = roleSECONDARY
			srv := m.server
			if n := c.setRoleIneffective[srv]; n != 0 {
				if n > 0 {
					c.setRoleIneffective[srv]--
				}
			} else {
				a.needsRole = false
			}
			a.setRoleAt = c.clock()
			if p := c.primaryOf(ag); p != nil {
				a.seq = p.ags[ag].seq
			}
		}
	case "REQUIRED":
		// group metadata: replicated to every member (the promoted replica keeps it)
		ag := reAG.FindStringSubmatch(batch)[1]
		n, _ := strconv.Atoi(reReq.FindStringSubmatch(batch)[1])
		for _, o := range c.byHost {
			if o.ags[ag] != nil {
				o.ags[ag].required = int32(n)
			}
		}
	case kOffline:
		ag := reAG.FindStringSubmatch(batch)[1]
		m.ags[ag].role = roleRESOLVING
	case kResume:
		db := reResumeDB.FindStringSubmatch(batch)[1]
		for _, a := range m.ags {
			if a.db == db && !a.needsRole && (!a.needsWait || c.clock().Sub(a.setRoleAt) >= fakeResumeWait) {
				a.suspended, a.needsWait = false, false
			}
		}
		c.resumes++
	default:
		return c.execRoles(m, k, batch)
	}
	return nil
}

// execRoles applies FORCE_FAILOVER, a non-forced FAILOVER and the re-seed statements.
func (c *fakeCluster) execRoles(m *fakeMember, k, batch string) error {
	switch k {
	case kForce:
		ag := reAG.FindStringSubmatch(batch)[1]
		a := m.ags[ag]
		a.role = rolePRIMARY
		a.seq += 1 << 32
		a.suspended, a.needsRole = false, false
		for _, other := range c.byHost {
			if o := other.ags[ag]; other != m && o != nil {
				o.suspended, o.needsRole = true, true
				o.needsWait = o.role == roleSECONDARY
			}
		}
		if d, ok := m.dbs[a.db]; ok {
			d.State = stateONLINE
			m.dbs[a.db] = d
		}
		for _, other := range c.byHost {
			if other != m && other.ags[ag] != nil {
				if d, ok := other.dbs[a.db]; ok {
					d.State = stateRESTORING
					other.dbs[a.db] = d
				}
			}
		}
	case kFailover:
		ag := reAG.FindStringSubmatch(batch)[1]
		a := m.ags[ag]
		old := c.primaryOf(ag)
		if a == nil || a.role != roleSECONDARY || a.suspended || old == nil || old == m {
			return errors.New("Msg 41142: the availability replica cannot become the primary (not SYNCHRONIZED)")
		}
		a.role = rolePRIMARY
		a.seq = old.ags[ag].seq + 1<<32
		if d, ok := m.dbs[a.db]; ok {
			d.State = stateONLINE
			m.dbs[a.db] = d
		}
		if !c.failoverNoDemote {
			for _, o := range c.byHost {
				if o != m && o.ags[ag] != nil {
					o.ags[ag].role, o.ags[ag].seq = roleSECONDARY, a.seq
					if d, ok := o.dbs[a.db]; ok {
						d.State = stateRESTORING
						o.dbs[a.db] = d
					}
				}
			}
		}
	default:
		return c.execReseed(m, k, batch)
	}
	return nil
}

// execReseed applies REMOVE REPLICA, ADD REPLICA and the drop of a replica's copy.
func (c *fakeCluster) execReseed(m *fakeMember, k, batch string) error {
	switch k {
	case kRemove:
		ag := reAG.FindStringSubmatch(batch)[1]
		srv := reRemove.FindStringSubmatch(batch)[1]
		a := m.ags[ag]
		if a == nil || a.role != rolePRIMARY {
			return errors.New("REMOVE REPLICA must run on the primary")
		}
		for _, o := range c.byHost {
			if o.ags[ag] != nil {
				o.ags[ag].servers = slices.DeleteFunc(slices.Clone(o.ags[ag].servers), func(x string) bool { return x == srv })
			}
		}
		if o := c.byServer[srv]; o != nil && o.ags[ag] != nil {
			o.ags[ag].role = roleRESOLVING
		}
	case kAdd:
		ag := reAG.FindStringSubmatch(batch)[1]
		srv := reAdd.FindStringSubmatch(batch)[1]
		a := m.ags[ag]
		if a == nil || a.role != rolePRIMARY {
			return errors.New("ADD REPLICA must run on the primary")
		}
		if !slices.Contains(a.servers, srv) {
			a.servers = append(slices.Clone(a.servers), srv)
		}
	case kDropCopy:
		for name, a := range m.ags {
			if strings.Contains(batch, "N'"+name+"'") {
				if a.role == rolePRIMARY {
					return errors.New("cannot drop the group on its primary in this test")
				}
				delete(m.ags, name)
				if d, ok := m.dbs[a.db]; ok && d.State != stateONLINE {
					delete(m.dbs, a.db)
				}
			}
		}
	}
	return nil
}

func (c *fakeCluster) clock() time.Time {
	if c.now != nil {
		return c.now()
	}
	return time.Now()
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
					if o.ags[name].suspended {
						ri.Suspended, ri.SyncState = true, syncNOT
					} else if c.seedDone && o.ags[name].role == roleSECONDARY {
						ri.SyncState = stateSYNCED
					} else if !c.seedDone {
						if gi.SeedingTo == nil {
							gi.SeedingTo = map[string]bool{}
						}
						gi.SeedingTo[s] = true
					}
				} else {
					ri.Connected = "DISCONNECTED"
					ri.SyncState = syncNOT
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

// tryWrite commits n log units like write, but refuses as SQL Server does with msg 988 while the
// primary's REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT exceeds its synchronized secondaries.
func (c *fakeCluster) tryWrite(ag string, n int64) error {
	c.mu.Lock()
	p := c.primaryOf(ag)
	if p == nil {
		c.mu.Unlock()
		return errors.New("no primary")
	}
	var synced int32
	for _, s := range p.ags[ag].servers {
		o := c.byServer[s]
		if o == nil || o == p || o.down || c.disconnect[s] || o.ags[ag] == nil {
			continue
		}
		if a := o.ags[ag]; a.role == roleSECONDARY && !a.suspended && c.seedDone {
			synced++
		}
	}
	req := p.ags[ag].required
	c.mu.Unlock()
	if req > 0 && synced < req {
		return errors.New("Msg 988: the database lacks a quorum of nodes for high availability")
	}
	c.write(ag, n)
	return nil
}
