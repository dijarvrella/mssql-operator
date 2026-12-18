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
	// needsWait: kept for older tests; the model is now recoverFor (run 44246701128) (runs 44233465469: back to back did nothing in 46 s,
	// SET ROLE, wait 5 s, RESUME synchronized in 5.6 s). The old primary (RESOLVING) does not.
	needsWait bool
	setRoleAt time.Time
	// recoveringUntil: a former primary after SET ROLE is RECOVERING until then (run 44239666531):
	// not suspended on either view, RESUME is a no-op, and when recovery ends the primary's view
	// flips to SUSPEND_FROM_PARTNER (recoverPending).
	recoveringUntil time.Time
	recoverPending  bool
	// suspendReason overrides SUSPEND_FROM_PARTNER as the primary's suspend_reason_desc.
	suspendReason string
	// awaitingDB: joined with manual seeding; the database is attached by SET HADR AVAILABILITY
	// GROUP (only after its log was restored: restored).
	awaitingDB bool
	// joinedAt: when JOIN was accepted (the start of its automatic seeding row).
	joinedAt time.Time
	// groupID is sys.availability_groups.group_id (CREATE assigns it, JOIN copies the primary's)
	groupID string
	// seedPending: joined while its server was in holdSeed; it stays being seeded until cleared
	seedPending bool
}

// err41180 is the error a JOIN returned in run 44322899497.
const err41180 = "sql error 41180: Attempt to access non-existent or uninitialized availability group with ID '{E8F5DB86-7471-3E81-0CC0-4177F98AE3C2}.'"

// testRejoinDisk is the rejoin backup directory of the tests' instance sets.
const testRejoinDisk = "/var/opt/mssql/rejoin"

type fakeLogBackup struct {
	db, path    string
	first, last int64
	copyOnly    bool
}

// fakeMember is one SQL Server instance.
type fakeMember struct {
	server string // @@SERVERNAME
	dbs    map[string]DatabaseInfo
	ags    map[string]*fakeAG
	down   bool
	// contended: the check loses a lock (#49): it answers, as "contended"; loginsContended: the
	// check answers and its logins read loses a lock (LoginsUnknown).
	contended, loginsContended bool
	// logins (lower-cased name) and user sessions per login name
	logins   map[string]*logins.Observed
	sessions map[string]int
	rg       ResourceGovernorInfo
	// io: cumulative file I/O (SeedPressureSQL: log stall ms, log writes, all stall ms, all I/Os);
	// every read advances it by 100 log writes and 100 I/Os at ioLogMs / ioAllMs each (defaults
	// 2 and 5 ms; SQLOP-24).
	io               [4]int64
	ioLogMs, ioAllMs int64
	// commitWait: cumulative HADR_SYNC_COMMIT (ms, waits); every CommitWaitSQL read advances it by
	// 50 waits at commitWaitMs each (default 1 ms).
	commitWait   [2]int64
	commitWaitMs int64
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
	// setRoleRefusedUntil: SET ROLE on a host fails with 41104 until this time. OFFLINE on a
	// member that was a second PRIMARY (a returned old primary) sets it to 16 s later, as on real
	// SQL Server (refused 2 s after OFFLINE, accepted 16 s after; run 44235077160).
	setRoleRefusedUntil map[string]time.Time
	// backups: log backups taken (path -> backup); history: per server, as in its msdb;
	// archive: per database, where the last REGULAR log backup ended (every log backup, copy-only
	// or not, starts there: run 44238752070). restored: member server -> db -> LSN restored to.
	backups  map[string]fakeLogBackup
	history  map[string][]fakeLogBackup
	archive  map[string]int64
	restored map[string]map[string]int64
	// keptLSN: where a detached copy stands (server/db).
	keptLSN map[string]int64
	// manualSeed: replicas added with SEEDING_MODE = MANUAL.
	manualSeed map[string]bool
	// logGap: RESTORE LOG on these servers fails with msg 4305 (a regular log backup in between).
	logGap  map[string]bool
	resumes int
	// setRoleIneffective: SET ROLE on these servers does not clear the suspension (as in the run
	// where SET ROLE + RESUME did not resynchronize the third replica); -1 = never, n > 0 = the
	// next n SET ROLE statements. A re-seed (REMOVE, drop, ADD, JOIN) always works.
	setRoleIneffective map[string]int
	// failoverNoDemote: a non-forced FAILOVER promotes the target but leaves the old primary
	// PRIMARY (the 2026-10-01 incident); otherwise it demotes it (run 44231864816).
	failoverNoDemote bool
	// staleSeedingAfterForce: after FORCE_FAILOVER the new primary's sys.dm_hadr_automatic_seeding
	// has an open row (no completion_time, state staleSeedingState) toward every other replica. As
	// observed (run 44308245665): NEW rows started at the FORCE, in CHECK_IF_SEEDING_NEEDED or
	// CATCHUP, one open past Done. staleSeedingLeftover instead starts each row at that replica's
	// JOIN (a row left over from its seeding). staleSeeding holds the rows: primary -> replica.
	staleSeedingAfterForce bool
	staleSeedingState      string
	staleSeedingLeftover   bool
	staleSeeding           map[string]map[string]time.Time
	// seedState is the current_state of a genuine seed's row while seedDone is false ("" =
	// SEEDING); the target's database is not joined on either view meanwhile.
	seedState string
	// restoredFiles: per server, the log backup files restored there (its msdb restore history).
	restoredFiles map[string][]string
	// ignoreNext: the next n statements of a kind on any host are accepted and have no effect.
	ignoreNext map[string]int
	// keptAhead: the detached copy on these servers stands far beyond the primary's chain.
	keptAhead map[string]bool
	// restoreGate, when set, holds every RESTORE LOG (outside the lock) until it is closed.
	restoreGate chan struct{}
	// lostResumes: the next n RESUMEs on these servers are lost (the suspension arrives after them).
	lostResumes map[string]int
	// joinErrJoined: the next n JOINs on these servers take effect and still return sql error
	// 41180 (run 44322899497); joinErrNotJoined: the next n JOINs return 41180 without effect
	// (-1: every JOIN).
	joinErrJoined, joinErrNotJoined map[string]int
	// openRows: open seeding rows a primary shows whatever the replica's state (primary server ->
	// replica server -> current_state), e.g. toward a replica it cannot reach.
	openRows map[string]map[string]string
	// joinErrResolving: the next n JOINs create the local replica but leave it RESOLVING (never
	// connected) and return 41180.
	joinErrResolving map[string]int
	agSeq            int
	// recoverFor: how long a stuck member recovers its database after SET ROLE before the primary
	// suspends it (default 2 s; tests set it).
	recoverFor time.Duration
	// now is the fake's clock (the harness's); nil = time.Now.
	now func() time.Time
	// onExec, when set, runs after each accepted statement (lock held): host and statement kind.
	onExec func(host, kind string)
	// nullLocalLSN: these servers report NULL for their own LSN columns.
	nullLocalLSN map[string]bool
	// users simulates database users, which live in the database and replicate: db -> name -> user.
	users map[string]map[string]*fakeUser
	// brokenHash makes the server store another hash than the one sent (a wrong hash format).
	brokenHash bool
	// sent records every batch Exec and Query received, with Query's arguments (#60: no
	// statement may carry a plain password).
	sent []string
	// createUserSID, when set, is the SID CREATE USER binds to (simulates a mapping that went wrong).
	createUserSID []byte
	// timeouts: SESSION_TIMEOUT per group and replica server (group metadata: every member shows
	// the same sys.availability_replicas.session_timeout). A replica without an entry has SQL
	// Server's default, 10.
	timeouts map[string]map[string]int32
	// hang: reads of these hosts answer only once the channel is closed (a paused server),
	// whatever their context says.
	hang map[string]chan struct{}
	// seedPressureReads counts SeedPressureSQL reads per host (SQLOP-24).
	seedPressureReads map[string]int
	// copySeed answers CopySeedingSQL per replica server: the automatic seeding row
	// ("STATE|failure|error") and the physical progress ("bytes|size"); unset = empty strings.
	copySeed map[string][2]string
	// holdSeed: replicas JOINed on these servers stay being seeded (seedPending) whatever seedDone
	// says, while the other replicas stay SYNCHRONIZED.
	holdSeed map[string]bool
	// async: replicas on these servers run in ASYNCHRONOUS_COMMIT (a person's ALTER): the copy
	// shows SYNCHRONIZING, never SYNCHRONIZED.
	async map[string]bool
	// volume answers VolumeSQL per server: total and available bytes (unset: 1 TiB, half free).
	volume map[string][2]int64
	// opCut: the operator cannot reach these hosts (its checks fail) while the instances run and
	// replicate normally (SQLOP-6: a path problem is not a lost primary).
	opCut map[string]bool
	// snapsByHost counts Snapshot calls per host (SQLOP-6: a member on a NotReady node is not dialled).
	snapsByHost map[string]int
}

func newFakeCluster() *fakeCluster {
	return &fakeCluster{byHost: map[string]*fakeMember{}, byServer: map[string]*fakeMember{}, seedDone: true, disconnect: map[string]bool{},
		users: map[string]map[string]*fakeUser{}, setRoleRefusedUntil: map[string]time.Time{}, setRoleIneffective: map[string]int{},
		backups: map[string]fakeLogBackup{}, history: map[string][]fakeLogBackup{}, archive: map[string]int64{}, restored: map[string]map[string]int64{}, manualSeed: map[string]bool{}, logGap: map[string]bool{}, keptLSN: map[string]int64{}, recoverFor: 2 * time.Second, lostResumes: map[string]int{}, joinErrJoined: map[string]int{}, joinErrNotJoined: map[string]int{}, joinErrResolving: map[string]int{},
		restoredFiles: map[string][]string{}, ignoreNext: map[string]int{}, keptAhead: map[string]bool{}, timeouts: map[string]map[string]int32{}}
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
	kSetRole  = "SETROLE"
	kDropGrp  = "DROPGROUP"
	kBackup   = "BACKUPLOG"
	kRestore  = "RESTORELOG"
	kModify   = "MODIFY"
	// kTimeout: MODIFY REPLICA ... WITH (SESSION_TIMEOUT = n)
	kTimeout = "SESSIONTIMEOUT"
)

var (
	reCreate   = regexp.MustCompile(`CREATE AVAILABILITY GROUP \[([^\]]+)\][\s\S]*FOR DATABASE \[([^\]]+)\]`)
	reReplica  = regexp.MustCompile(`N'([^']+)' WITH \(ENDPOINT_URL`)
	reAG       = regexp.MustCompile(`ALTER AVAILABILITY GROUP \[([^\]]+)\]`)
	reResumeDB = regexp.MustCompile(`ALTER DATABASE \[([^\]]+)\] SET HADR RESUME`)
	reRemove   = regexp.MustCompile(`REMOVE REPLICA ON N'([^']+)'`)
	reAdd      = regexp.MustCompile(`ADD REPLICA ON N'([^']+)'`)
	reFile     = regexp.MustCompile(`(?:URL|DISK) = N'([^']+)'`)
	reLogDB    = regexp.MustCompile(`(?:BACKUP|RESTORE) LOG \[([^\]]+)\]`)
	reReq      = regexp.MustCompile(`REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT = (\d+)`)
	reDropDB   = regexp.MustCompile(`DROP DATABASE \[([^\]]+)\]`)
	// a replica definition (CREATE, ADD REPLICA) carrying SESSION_TIMEOUT, and MODIFY REPLICA of it
	reDefTimeout    = regexp.MustCompile(`N'([^']+)' WITH \(ENDPOINT_URL[^)]*?SESSION_TIMEOUT = (\d+)`)
	reModifyTimeout = regexp.MustCompile(`MODIFY REPLICA ON N'([^']+)' WITH \(SESSION_TIMEOUT = (\d+)\)`)
)

func kind(batch string) string {
	switch {
	case strings.Contains(batch, "BACKUP LOG"):
		return kBackup
	case strings.Contains(batch, "RESTORE LOG"):
		return kRestore
	case strings.Contains(batch, "MODIFY REPLICA") && strings.Contains(batch, "SESSION_TIMEOUT"):
		return kTimeout
	case strings.Contains(batch, "MODIFY REPLICA"):
		return kModify
	case strings.Contains(batch, "DROP DATABASE") && strings.Contains(batch, "DROP AVAILABILITY GROUP"):
		return kDropCopy
	case strings.Contains(batch, "DROP AVAILABILITY GROUP"):
		return kDropGrp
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
		return kSetRole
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
	case strings.Contains(batch, "SET HADR RESUME"):
		return kResume
	}
	return "OTHER"
}

func (c *fakeCluster) Exec(_ context.Context, t instanceset.Target, batch string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.sent = append(c.sent, batch)
	m := c.byHost[t.Host]
	if m == nil || m.down {
		return errors.New("connection refused")
	}
	if c.opCut[t.Host] {
		return errors.New("dial tcp: i/o timeout")
	}
	c.settle()
	k := kind(batch)
	if k == kRestore && c.restoreGate != nil {
		gate := c.restoreGate
		c.mu.Unlock()
		<-gate
		c.mu.Lock()
	}
	c.log = append(c.log, t.Host+": "+k)
	if c.ignoreNext[k] > 0 {
		c.ignoreNext[k]--
		if c.onExec != nil {
			c.onExec(t.Host, k)
		}
		return nil
	}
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
	if err := c.guard(m, batch); err != nil {
		return err
	}
	if err := c.execAG(m, t, k, batch); err != nil {
		return err
	}
	if c.onExec != nil {
		c.onExec(t.Host, k)
	}
	return nil
}

// execJoin applies JOIN on member m (automatic or manual seeding), with the injected 41180 errors.
func (c *fakeCluster) execJoin(m *fakeMember, batch string) error {
	ag := reAG.FindStringSubmatch(batch)[1]
	prim := c.primaryOf(ag)
	if prim == nil {
		return errors.New("no primary")
	}
	pa := prim.ags[ag]
	if !slices.Contains(pa.servers, m.server) {
		return errors.New("Msg 19405: the local instance is not a replica of the availability group")
	}
	if a := m.ags[ag]; a != nil && a.role != "" {
		return errors.New("sql error 41145: the local availability replica has already joined the availability group")
	}
	if n := c.joinErrNotJoined[m.server]; n != 0 {
		if n > 0 {
			c.joinErrNotJoined[m.server]--
		}
		return errors.New(err41180)
	}
	if c.manualSeed[m.server] {
		// manual seeding: the kept copy is attached later (SET HADR AVAILABILITY GROUP)
		m.ags[ag] = &fakeAG{role: roleSECONDARY, seq: pa.seq, servers: pa.servers, lsn: 0, db: pa.db, awaitingDB: true, groupID: pa.groupID}
		return nil
	}
	m.ags[ag] = &fakeAG{role: roleSECONDARY, seq: pa.seq, servers: pa.servers, lsn: pa.lsn, db: pa.db, joinedAt: c.clock(), groupID: pa.groupID, seedPending: c.holdSeed[m.server]}
	if c.joinErrResolving[m.server] > 0 {
		c.joinErrResolving[m.server]--
		m.ags[ag].role = roleRESOLVING
		return errors.New(err41180)
	}
	m.dbs[pa.db] = DatabaseInfo{Name: pa.db, State: stateRESTORING, RecoveryModel: "FULL", Updateability: "READ_WRITE", InGroup: true, LogChain: true, SizeMB: prim.dbs[pa.db].SizeMB}
	if c.joinErrJoined[m.server] > 0 {
		c.joinErrJoined[m.server]--
		return errors.New(err41180)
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
		c.agSeq++
		c.timeouts[ag] = map[string]int32{}
		c.setTimeouts(ag, batch)
		m.ags[ag] = &fakeAG{role: rolePRIMARY, seq: 1, servers: servers, lsn: 1000, db: db, groupID: fmt.Sprintf("%08X-0000-0000-0000-%012d", c.agSeq, c.agSeq)}
	case kJoin:
		return c.execJoin(m, batch)
	case kJoinDB:
		return c.execAttach(m, batch)
	case kSetRole:
		ag := reAG.FindStringSubmatch(batch)[1]
		if a := m.ags[ag]; a != nil {
			if a.role == rolePRIMARY {
				return errors.New("sql error 41104: Failover of the availability group to the local replica failed")
			}
			if c.clock().Before(c.setRoleRefusedUntil[t.Host]) {
				return errors.New("sql error 41104: the local availability replica is not in a state to change its role")
			}
			a.role = roleSECONDARY
			srv := m.server
			a.setRoleAt = c.clock()
			if p := c.primaryOf(ag); p != nil {
				a.seq = p.ags[ag].seq
			}
			if !a.needsRole {
				return nil // a secondary whose primary is alive: accepted, changes nothing (run 44243390929)
			}
			if n := c.setRoleIneffective[srv]; n != 0 {
				if n > 0 {
					c.setRoleIneffective[srv]--
				}
				return nil
			}
			// run 44246701128: the member recovers its database (not suspended on either view, a
			// RESUME now is lost) and is suspended by the primary at the END of that recovery; only
			// a RESUME after that resumes it.
			a.needsRole = false
			if c.recoverFor > 0 {
				a.recoveringUntil, a.recoverPending = c.clock().Add(c.recoverFor), true
				a.suspended = false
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
		for _, o := range c.byHost {
			if o != m && o.ags[ag] != nil && o.ags[ag].role == rolePRIMARY && !o.down && m.ags[ag].role == rolePRIMARY {
				// a returned old primary taken OFFLINE while another member is PRIMARY
				c.setRoleRefusedUntil[t.Host] = c.clock().Add(16 * time.Second)
			}
		}
		m.ags[ag].role = roleRESOLVING
	case kResume:
		db := reResumeDB.FindStringSubmatch(batch)[1]
		for _, a := range m.ags {
			if a.db == db && c.lostResumes[m.server] > 0 {
				c.lostResumes[m.server]--
				continue
			}
			if a.db == db && !a.recovering(c.clock()) && !a.recoverPending && !a.needsRole {
				a.suspended, a.needsWait = false, false
			}
		}
		c.resumes++
	default:
		return c.execRoles(m, k, batch)
	}
	return nil
}

// execAttach applies SET HADR AVAILABILITY GROUP: a manually seeded copy is attached only after
// its log was restored.
func (c *fakeCluster) execAttach(m *fakeMember, batch string) error {
	for _, a := range m.ags {
		if a.awaitingDB {
			if _, ok := c.restored[m.server][a.db]; !ok {
				return errors.New("Msg 1478: the mirror database has insufficient transaction log data (not rolled forward)")
			}
			if p := c.primaryOf(reAGName(batch)); p != nil {
				a.lsn = p.ags[reAGName(batch)].lsn
			}
			a.awaitingDB = false
			d := m.dbs[a.db]
			d.InGroup = true
			m.dbs[a.db] = d
		}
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
		if c.staleSeedingAfterForce {
			if c.staleSeeding == nil {
				c.staleSeeding = map[string]map[string]time.Time{}
			}
			c.staleSeeding[m.server] = map[string]time.Time{}
			for _, s := range a.servers {
				if s != m.server {
					at := c.clock()
					if o := c.byServer[s]; c.staleSeedingLeftover && o != nil && o.ags[ag] != nil && !o.ags[ag].joinedAt.IsZero() {
						at = o.ags[ag].joinedAt
					}
					c.staleSeeding[m.server][s] = at
				}
			}
		}
		for _, other := range c.byHost {
			if o := other.ags[ag]; other != m && o != nil {
				// every other replica, the old primary (RESOLVING) included (run 44244193150: back to
				// back left the old primary unsynchronized in 29 of 30 moves)
				o.suspended, o.needsRole, o.needsWait = true, true, true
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
	case kTimeout:
		return c.execTimeout(m, batch)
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
		c.manualSeed[srv] = strings.Contains(batch, "SEEDING_MODE = MANUAL")
		delete(c.timeouts[ag], srv)
		c.setTimeouts(ag, batch)
	case kDropGrp:
		for name, a := range m.ags {
			if strings.Contains(batch, "N'"+name+"'") {
				c.keptLSN[m.server+"/"+a.db] = a.lsn // the kept copy stands where it stood
				if c.keptAhead[m.server] {
					c.keptLSN[m.server+"/"+a.db] = a.lsn + 1_000_000
				}
				delete(m.ags, name)
				if d, ok := m.dbs[a.db]; ok {
					d.State, d.InGroup = stateRESTORING, false
					m.dbs[a.db] = d
				}
			}
		}
	case kBackup:
		db := reLogDB.FindStringSubmatch(batch)[1]
		for _, a := range m.ags {
			if a.db == db && a.role == rolePRIMARY {
				c.logBackup(m, db, reFile.FindStringSubmatch(batch)[1], strings.Contains(batch, "COPY_ONLY"))
				return nil
			}
		}
		return errors.New("BACKUP LOG: not the primary of this database in this test")
	case kRestore:
		if c.logGap[m.server] {
			return errors.New("sql error 4305: The log in this backup set begins at LSN 2000, which is too recent to apply to the database")
		}
		db := reLogDB.FindStringSubmatch(batch)[1]
		b, ok := c.backups[reFile.FindStringSubmatch(batch)[1]]
		if !ok {
			return errors.New("Cannot open backup device: file not found")
		}
		if c.restored[m.server] == nil {
			c.restored[m.server] = map[string]int64{}
		}
		at, ok := c.restored[m.server][db]
		if !ok {
			at = c.keptLSN[m.server+"/"+db]
		}
		switch {
		case b.first > at:
			return fmt.Errorf("sql error 4305: The log in this backup set begins at LSN %d, which is too recent to apply to the database. An earlier log backup that includes LSN %d can be restored", b.first, at)
		case b.last <= at:
			return fmt.Errorf("sql error 4326: The log in this backup set terminates at LSN %d, which is too early to apply to the database", b.last)
		}
		c.restored[m.server][db] = b.last
		c.restoredFiles[m.server] = append(c.restoredFiles[m.server], b.path)
	case kModify:
		c.modifySeeding(batch)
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
		m.dropDatabase(batch)
	}
	return nil
}

// dropDatabase: the batch drops the database when it exists and is not ONLINE, group or not.
func (m *fakeMember) dropDatabase(batch string) {
	if mm := reDropDB.FindStringSubmatch(batch); mm != nil {
		if d, ok := m.dbs[mm[1]]; ok && d.State != stateONLINE {
			delete(m.dbs, mm[1])
		}
	}
}

// execTimeout applies MODIFY REPLICA ... WITH (SESSION_TIMEOUT = n): on the primary only, at
// least 5 seconds.
func (c *fakeCluster) execTimeout(m *fakeMember, batch string) error {
	ag := reAG.FindStringSubmatch(batch)[1]
	if a := m.ags[ag]; a == nil || a.role != rolePRIMARY {
		return errors.New("sql error 41190: MODIFY REPLICA is supported only on the primary replica")
	}
	for _, mm := range reModifyTimeout.FindAllStringSubmatch(batch, -1) {
		n, _ := strconv.Atoi(mm[2])
		if n < 5 {
			return errors.New("sql error 41138: SESSION_TIMEOUT below the minimum of 5 seconds")
		}
		c.setTimeout(ag, mm[1], int32(n))
	}
	return nil
}

// setTimeouts records the SESSION_TIMEOUT of every replica definition in a CREATE or ADD REPLICA.
func (c *fakeCluster) setTimeouts(ag, batch string) {
	for _, mm := range reDefTimeout.FindAllStringSubmatch(batch, -1) {
		n, _ := strconv.Atoi(mm[2])
		c.setTimeout(ag, mm[1], int32(n))
	}
}

func (c *fakeCluster) setTimeout(ag, server string, n int32) {
	if c.timeouts[ag] == nil {
		c.timeouts[ag] = map[string]int32{}
	}
	c.timeouts[ag][server] = n
}

// timeout is sys.availability_replicas.session_timeout of a replica (10 when never set).
func (c *fakeCluster) timeout(ag, server string) int32 {
	if n, ok := c.timeouts[ag][server]; ok {
		return n
	}
	return 10
}

// mode is sys.availability_replicas.availability_mode_desc of a replica.
func (c *fakeCluster) mode(server string) string {
	if c.async[server] {
		return modeAsync
	}
	return modeSync
}

// syncedState is what a caught-up secondary shows.
func (c *fakeCluster) syncedState(server string) string {
	if c.async[server] {
		return stateSYNCING
	}
	return stateSYNCED
}

// setAsync switches a replica's availability mode behind the operator's back (a person's ALTER).
func (c *fakeCluster) setAsync(server string, on bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.async == nil {
		c.async = map[string]bool{}
	}
	c.async[server] = on
}

// driftTimeout changes a replica's SESSION_TIMEOUT behind the operator's back (a person's ALTER).
func (c *fakeCluster) driftTimeout(ag, server string, n int32) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.setTimeout(ag, server, n)
}

func reAGName(batch string) string {
	if mm := reAG.FindStringSubmatch(batch); mm != nil {
		return mm[1]
	}
	return ""
}

// guard evaluates the in-batch guards of the detach / drop / restore statements as SQL Server
// would (THROW 50001-50003) on the member's state at that moment.
func (c *fakeCluster) guard(m *fakeMember, batch string) error {
	if !strings.Contains(batch, "sqlop guard") {
		return nil
	}
	for name, a := range m.ags {
		if a.role == rolePRIMARY && strings.Contains(batch, "WHERE ag.name = N'"+name+"'") {
			return errors.New("sql error 50001: sqlop guard: the local replica is PRIMARY")
		}
	}
	for name, d := range m.dbs {
		if !strings.Contains(batch, "WHERE name = N'"+name+"'") {
			continue
		}
		if d.State == stateONLINE && d.Updateability == updRW && !m.isSecondaryCopy(name) {
			return errors.New("sql error 50002: sqlop guard: database is ONLINE and writable")
		}
		if strings.Contains(batch, "RESTORE LOG") && d.State != stateRESTORING {
			return errors.New("sql error 50003: sqlop guard: database is not RESTORING")
		}
	}
	return nil
}

// isSecondaryCopy: the fake keeps READ_WRITE on secondary copies; a copy in a SECONDARY or
// RESOLVING replica is not writable on real SQL Server.
func (m *fakeMember) isSecondaryCopy(db string) bool {
	for _, a := range m.ags {
		if a.db == db && a.role != rolePRIMARY {
			return true
		}
	}
	return false
}

// recovering: still RECOVERING at now.
func (a *fakeAG) recovering(now time.Time) bool {
	return a.recoverPending && now.Before(a.recoveringUntil)
}

// settle applies what happens without any statement: a recovery that ended flips the primary's
// view to SUSPEND_FROM_PARTNER (the replica then needs SET ROLE, a wait, RESUME).
func (c *fakeCluster) settle() {
	now := c.clock()
	for _, m := range c.byHost {
		for _, a := range m.ags {
			if a.recoverPending && !now.Before(a.recoveringUntil) {
				a.recoverPending = false
				a.suspended = true // SUSPEND_FROM_PARTNER at the end of recovery
			}
		}
	}
}

// seedTarget: a secondary joined with automatic seeding while seeding has not finished.
func (c *fakeCluster) seedTarget(a *fakeAG) bool {
	return a != nil && (!c.seedDone || a.seedPending) && a.role == roleSECONDARY && !a.awaitingDB && !a.suspended
}

// seedRow is one open sys.dm_hadr_automatic_seeding row (no completion_time) on the source, as
// SnapshotSQL's fourth result set returns it.
func (c *fakeCluster) seedRow(gi *GroupInfo, server, state string, start time.Time) {
	if gi.SeedingTo == nil {
		gi.SeedingTo = map[string]bool{}
	}
	gi.SeedingTo[server] = true
	if gi.Seeding == nil {
		gi.Seeding = map[string]SeedingInfo{}
	}
	gi.Seeding[server] = SeedingInfo{State: state, StartUTC: start.UTC()}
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

// waitHang blocks while the host hangs.
func (c *fakeCluster) waitHang(host string) {
	c.mu.Lock()
	ch := c.hang[host]
	c.mu.Unlock()
	if ch != nil {
		<-ch
	}
}

// Roles is the failover watch's probe.
func (c *fakeCluster) Roles(ctx context.Context, t instanceset.Target) (map[string]LocalRole, error) {
	snap, err := c.Snapshot(ctx, t)
	if err != nil {
		return nil, err
	}
	out := map[string]LocalRole{}
	for ag, gi := range snap.Groups {
		out[ag] = LocalRole{Role: gi.LocalRole, Connected: gi.Local().Connected}
	}
	return out, nil
}

func (c *fakeCluster) Snapshot(_ context.Context, t instanceset.Target) (*MemberSnapshot, error) {
	c.waitHang(t.Host)
	c.mu.Lock()
	defer c.mu.Unlock()
	c.snapshots++
	if c.snapsByHost == nil {
		c.snapsByHost = map[string]int{}
	}
	c.snapsByHost[t.Host]++
	c.settle()
	m := c.byHost[t.Host]
	if m == nil || m.down {
		return nil, errors.New("connection refused")
	}
	if c.opCut[t.Host] {
		return nil, errors.New("dial tcp: i/o timeout")
	}
	if m.contended {
		return nil, contendedErr
	}
	snap := &MemberSnapshot{Databases: map[string]DatabaseInfo{}, Groups: map[string]*GroupInfo{}, NowUTC: c.clock().UTC()}
	maps.Copy(snap.Databases, m.dbs)
	snap.Logins = map[string]logins.Observed{}
	for n, l := range m.logins {
		snap.Logins[n] = *l
	}
	snap.Sessions = maps.Clone(m.sessions)
	if m.loginsContended {
		snap.Logins, snap.LoginsUnknown = nil, true
	}
	snap.RG = m.rg
	snap.RG.Groups = maps.Clone(m.rg.Groups)
	for name, a := range m.ags {
		gi := &GroupInfo{Name: name, Sequence: fmt.Sprint(a.seq), Required: a.required, LocalRole: a.role, GroupID: a.groupID, Replicas: map[string]ReplicaInfo{}}
		local := ReplicaInfo{Server: m.server, IsLocal: true, Role: a.role, Connected: connCONNECTED, LastHardened: fmt.Sprint(a.lsn), EndOfLog: fmt.Sprint(a.lsn), DBState: stateONLINE,
			SessionTimeout: c.timeout(name, m.server), Mode: c.mode(m.server)}
		if a.recovering(c.clock()) {
			local.DBState = stateRECOVERING
		}
		local.Connected = c.ownConnected(m, name, a)
		if c.nullLocalLSN[m.server] {
			local.LastHardened, local.EndOfLog = "", ""
		}
		switch {
		case a.role == rolePRIMARY:
			local.SyncState = stateSYNCED
		case c.seedTarget(a):
			// being seeded: no local database-replica row; the copy is RESTORING, not in the group
			local.SyncState = ""
			if d, ok := snap.Databases[a.db]; ok {
				d.State, d.InGroup = stateRESTORING, false
				snap.Databases[a.db] = d
			}
		case a.awaitingDB:
			local.SyncState = ""
		case a.suspended || a.role != roleSECONDARY:
			local.SyncState = syncNOT
		default:
			local.SyncState = c.syncedState(m.server)
		}
		gi.Replicas[m.server] = local
		if a.role == rolePRIMARY {
			for _, s := range a.servers {
				if s == m.server {
					continue
				}
				o := c.byServer[s]
				ri := ReplicaInfo{Server: s, SessionTimeout: c.timeout(name, s), Mode: c.mode(s)}
				if o != nil && o.ags[name] != nil && !o.down && !c.disconnect[s] {
					ri.Role, ri.Connected = o.ags[name].role, connCONNECTED
					ri.SyncState = "SYNCHRONIZING"
					ri.LastHardened = fmt.Sprint(o.ags[name].lsn)
					ri.DBState = stateONLINE
					if o.ags[name].awaitingDB || o.ags[name].recovering(c.clock()) {
						ri.SyncState = syncNOT
					} else if o.ags[name].suspended {
						ri.Suspended, ri.SyncState, ri.SuspendReason = true, syncNOT, nz(o.ags[name].suspendReason, suspendFromPartner)
					} else if c.seedDone && !o.ags[name].seedPending && o.ags[name].role == roleSECONDARY {
						ri.SyncState = c.syncedState(s)
					} else if c.seedTarget(o.ags[name]) {
						ri.SyncState, ri.LastHardened = syncNOT, "0"
						at := o.ags[name].joinedAt
						if at.IsZero() {
							at = c.clock()
						}
						c.seedRow(gi, s, nz(c.seedState, "SEEDING"), at)
					}
					if at, ok := c.staleSeeding[m.server][s]; ok && a.role == rolePRIMARY {
						c.seedRow(gi, s, nz(c.staleSeedingState, "SEEDING"), at)
					}
				} else {
					ri.Connected = "DISCONNECTED"
					ri.SyncState = syncNOT
				}
				gi.Replicas[s] = ri
			}
			for s, state := range c.openRows[m.server] {
				c.seedRow(gi, s, state, c.clock())
			}
		}
		snap.Groups[name] = gi
	}
	return snap, nil
}

// ownConnected is a member's own connected_state_desc: a secondary is connected to a primary only
// while one is up and reachable (SQLOP-6).
func (c *fakeCluster) ownConnected(m *fakeMember, ag string, a *fakeAG) string {
	if a.role == rolePRIMARY {
		return connCONNECTED
	}
	if p := c.primaryOf(ag); p == nil || c.disconnect[m.server] || c.disconnect[p.server] {
		return "DISCONNECTED"
	}
	return connCONNECTED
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
		if a := o.ags[ag]; o != p && a != nil && !o.down && !c.disconnect[o.server] && !a.suspended && !a.awaitingDB && !a.recovering(c.clock()) {
			a.lsn = p.ags[ag].lsn
		}
	}
}

// addDBNamed puts a named ONLINE database on member b (the preferred primary of the tests).
func (c *fakeCluster) addDBNamed(name string) {
	c.byHost[ipB].dbs[name] = DatabaseInfo{Name: name, State: stateONLINE, RecoveryModel: "FULL", Updateability: "READ_WRITE", LogChain: true}
}

// tryWrite commits n log units like write, but refuses as SQL Server does with msg 988 while the
// primary's REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT exceeds its synchronized secondaries.
func (c *fakeCluster) tryWrite(ag string) error {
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
		if a := o.ags[ag]; a.role == roleSECONDARY && !a.suspended && c.seedDone && !c.async[s] {
			synced++
		}
	}
	req := p.ags[ag].required
	c.mu.Unlock()
	if req > 0 && synced < req {
		return errors.New("Msg 988: the database lacks a quorum of nodes for high availability")
	}
	c.write(ag, 1)
	return nil
}

// logBackup records a log backup on primary m: it starts where the last regular log backup ended;
// a regular one moves that point, a copy-only one does not.
func (c *fakeCluster) logBackup(m *fakeMember, db, path string, copyOnly bool) {
	var lsn int64
	for _, a := range m.ags {
		if a.db == db {
			lsn = a.lsn
		}
	}
	first, ok := c.archive[db]
	if !ok {
		first = 500
	}
	b := fakeLogBackup{db: db, path: path, first: first, last: lsn + 1, copyOnly: copyOnly}
	if !copyOnly {
		c.archive[db] = b.last
	}
	c.backups[path] = b
	c.history[m.server] = append(c.history[m.server], b)
}

// regularLogBackup is the tenant's 15-minute log backup job, on the current primary of ag.
func (c *fakeCluster) regularLogBackup(ag, path string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	p := c.primaryOf(ag)
	c.logBackup(p, p.ags[ag].db, path, false)
}

// queryLogBackups answers LogBackupsSQL from the member's own history (its msdb).
func (c *fakeCluster) queryLogBackups(m *fakeMember, args []any) [][]string {
	db := args[0].(string)
	since, _ := strconv.ParseInt(args[1].(string), 10, 64)
	var out [][]string
	for _, b := range c.history[m.server] {
		if b.db != db || b.last <= since {
			continue
		}
		co := "0"
		if b.copyOnly {
			co = "1"
		}
		out = append(out, []string{strconv.FormatInt(b.first, 10), strconv.FormatInt(b.last, 10), co, "2", b.path, "1048576", b.path})
	}
	return out
}

// modifySeeding applies MODIFY REPLICA ... WITH (SEEDING_MODE = ...) to the replica's mode.
func (c *fakeCluster) modifySeeding(batch string) {
	srv := reAdd.FindStringSubmatch(strings.Replace(batch, "MODIFY REPLICA", "ADD REPLICA", 1))[1]
	if strings.Contains(batch, "SEEDING_MODE = MANUAL") {
		c.manualSeed[srv] = true
		return
	}
	delete(c.manualSeed, srv)
}
