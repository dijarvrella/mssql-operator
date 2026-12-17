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
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/dijarvrella/mssql-operator/internal/instanceset"
	"github.com/dijarvrella/mssql-operator/internal/logins"
)

// DatabaseInfo is one user database on a member.
type DatabaseInfo struct {
	Name          string
	State         string // ONLINE, RESTORING, ...
	RecoveryModel string
	Updateability string // READ_WRITE, READ_ONLY
	InGroup       bool   // group_database_id IS NOT NULL
	LogChain      bool   // last_log_backup_lsn IS NOT NULL (a full backup started the log chain)
	Trustworthy   bool   // is_trustworthy_on
	DBChaining    bool   // is_db_chaining_on (cross-database ownership chaining)
	Owner         string // SUSER_SNAME(owner_sid), read by LoginsSQL ("" when contended)
	SizeMB        int64  // data + log files (sys.master_files), MB
}

// ReplicaInfo is one replica of a group as seen by a member (all replicas on the primary; on a
// secondary only the local replica carries live state).
type ReplicaInfo struct {
	Server       string
	IsLocal      bool
	Role         string
	Connected    string
	SyncState    string
	Suspended    bool
	LastHardened string // last_hardened_lsn ("" when NULL)
	EndOfLog     string // end_of_log_lsn ("" when NULL); recorded as evidence only
	// SuspendReason (suspend_reason_desc, e.g. SUSPEND_FROM_PARTNER) and DBState (database_state_desc
	// of this replica's database copy, e.g. RECOVERING) as this member shows them.
	SuspendReason string
	DBState       string
	// SessionTimeout is sys.availability_replicas.session_timeout (seconds; 0 when not read).
	SessionTimeout int32
	// Mode is sys.availability_replicas.availability_mode_desc (modeSync, modeAsync; "" when not
	// read). Group metadata: the primary's row decides.
	Mode string
}

// view is a compact form of one row (both views are recorded in status, SQLOP-6 review).
func (ri ReplicaInfo) view() string {
	if ri.Server == "" && ri.Role == "" {
		return noRow
	}
	return fmt.Sprintf("%s/%s/%s suspended=%v%s db=%s%s", nz(ri.Role, "-"), nz(ri.Connected, "-"), nz(ri.SyncState, "-"), ri.Suspended, func() string {
		if ri.SuspendReason != "" && ri.SuspendReason != sqlNULL {
			return "(" + ri.SuspendReason + ")"
		}
		return ""
	}(), nz(ri.DBState, "-"), ri.asyncNote())
}

const (
	noRow       = "no row"
	notReadable = "not readable"
)

// SeedingInfo is one open automatic seeding operation (sys.dm_hadr_automatic_seeding).
type SeedingInfo struct {
	State    string // current_state
	StartUTC time.Time
}

// GroupInfo is one availability group as seen by a member.
type GroupInfo struct {
	Name      string
	Sequence  string
	Required  int32
	LocalRole string // PRIMARY, SECONDARY, RESOLVING
	// GroupID is sys.availability_groups.group_id on this member: a member joined to the group
	// shows the primary's id; another id is another group of the same name.
	GroupID  string
	Replicas map[string]ReplicaInfo
	// SeedingTo holds the replica servers toward which this member has an OPEN automatic seeding
	// row (sys.dm_hadr_automatic_seeding, source side, no completion_time, started within
	// MaxSeedHold), in ANY current_state. It is not "being seeded": SQL Server opens such rows
	// toward every other replica at a FORCE_FAILOVER (CHECK_IF_SEEDING_NEEDED, CATCHUP; one stayed
	// open past Done; run 44308245665, n = 1 run, 3 moves). The controller decides with seedClass.
	SeedingTo map[string]bool
	// Seeding holds the same open rows by replica server: current_state and start time (UTC).
	Seeding map[string]SeedingInfo
}

// Local returns the member's own replica row.
func (g *GroupInfo) Local() ReplicaInfo {
	for _, r := range g.Replicas {
		if r.IsLocal {
			return r
		}
	}
	return ReplicaInfo{}
}

// LocalHardenedLSN is the member's own last_hardened_lsn of the group's database ("" unknown).
// Compared only between secondaries: on a synchronous-commit primary the documented meaning
// differs (design 3.5, as built).
func (g *GroupInfo) LocalHardenedLSN() string { return g.Local().LastHardened }

// CompareLSN compares two decimal LSN strings: -1, 0, 1. Both must be non-empty.
func CompareLSN(a, b string) int {
	a, b = strings.TrimLeft(a, "0"), strings.TrimLeft(b, "0")
	switch {
	case len(a) != len(b):
		if len(a) < len(b) {
			return -1
		}
		return 1
	case a < b:
		return -1
	case a > b:
		return 1
	}
	return 0
}

// MemberSnapshot is everything the group controller reads from one member in ONE batch: every
// user database and every availability group with its replicas. One snapshot serves all groups.
type MemberSnapshot struct {
	Databases map[string]DatabaseInfo
	Groups    map[string]*GroupInfo
	// Logins are the SQL logins (lower-cased name), Sessions the user sessions per login name.
	Logins   map[string]logins.Observed
	Sessions map[string]int
	// LoginsUnknown: the logins read (LoginsSQL) was contended on this member this pass. Logins is
	// nil and database owners are empty; logins are not judged on the member (no CREATE or ALTER
	// planned from a missing row), the rest of the snapshot is the member check's and holds.
	LoginsUnknown bool
	// LoginsUnknownSince is the start of the member's run of contended logins reads (set by the
	// SnapshotCache; zero when the logins were read). Within the member-check grace the logins pass
	// waits for the member; past it the member counts as not readable (SnapshotCache.LoginsHeld).
	LoginsUnknownSince time.Time
	// RG is the member's Resource Governor state as far as joins depend on it.
	RG    ResourceGovernorInfo
	Taken time.Time
	// NowUTC is the instance's own SYSUTCDATETIME() read in the same batch (zero when not read):
	// the join time recorded for a member comes from the member itself, not the operator's clock.
	NowUTC time.Time
}

// ResourceGovernorInfo: enabled, the classifier in effect (schema.name and the operator version
// read from its definition), whether a reconfiguration is pending, and workload group -> pool in
// effect (lower-cased group names).
type ResourceGovernorInfo struct {
	Enabled           bool
	Pending           bool
	Classifier        string
	ClassifierVersion string
	Groups            map[string]string
}

// Observer reads member snapshots.
type Observer interface {
	Snapshot(ctx context.Context, t instanceset.Target) (*MemberSnapshot, error)
}

// Executor runs statements on a member.
type Executor interface {
	Exec(ctx context.Context, t instanceset.Target, batch string) error
}

// BoundedExecutor runs a long statement (RESTORE LOG, BACKUP LOG of a rejoin) under its own
// context bound, with a per-read cap above it; Exec's 60 s bound is not used for those.
type BoundedExecutor interface {
	ExecWithin(ctx context.Context, t instanceset.Target, batch string, bound time.Duration) error
}

// Querier reads rows from a member (first result set, as strings). args are sent as parameters
// (@p1, @p2, ...), never formatted into the text.
type Querier interface {
	Query(ctx context.Context, t instanceset.Target, batch string, args ...any) ([][]string, error)
}

// SnapshotCache shares member snapshots between all group reconciles: at most one batch per member
// per TTL (concurrent callers wait for the same read), and at most MaxConcurrent reads at once.
// With 85 groups on one set, a whole-tier pass costs 3 batches per TTL, not 85 x 3.
type SnapshotCache struct {
	Observer      Observer
	TTL           time.Duration
	MaxConcurrent int
	Now           func() time.Time
	// Grace (--member-check-grace) is how long the checks of a member that answered before may fail
	// before the member counts as not observed: within it Held is true and the group holds (decides
	// nothing, changes no condition). 0 = no grace (a failed check counts at once).
	Grace time.Duration
	// Slow (--member-check-slow) is the time over which a check that answered is reported slow
	// (0 = DefaultCheckSlow).
	Slow time.Duration
	// Log receives one line per failed or slow check, and when a member answers again (nil = the
	// controller-runtime logger "member-check").
	Log func(msg string, keysAndValues ...any)

	mu      sync.Mutex
	entries map[string]*cacheEntry
	sem     chan struct{}
	reads   int // number of real reads (for tests and metrics)
	// hist is each member's failure run, keyed by member AND address: a new pod on an address
	// another member (or an earlier pod) used does not inherit its successes (review of #51).
	hist map[string]*checkHistory
}

// checkHistory is a member's run of failed checks at one address.
type checkHistory struct {
	// failingSince is the time of the first failed check after the last success (zero while the
	// checks succeed), failures the number of failed checks since, lastGood the last success,
	// lastCheck the last real check (histories unused for histForget are dropped).
	failingSince time.Time
	failures     int
	lastGood     time.Time
	lastCheck    time.Time
	// contendedSince is the time of the first contended check (1205, 1222) after the last success,
	// contended the number of contended checks since. A contended check neither starts nor clears
	// the failure run, and a failed check does not clear the contended run: only a success ends
	// both, so a member alternating timeouts and lost locks runs out of grace from the first of
	// them (review of #57).
	contendedSince time.Time
	contended      int
	// loginsUnknownSince is the start of the run of checks that answered with a contended logins
	// read (zero once the logins are read).
	loginsUnknownSince time.Time
	// lastElapsed is how long the last check that answered took (SQLOP-24: seeding back-pressure
	// reads it for the target of a copy change).
	lastElapsed time.Duration
}

// histForget: a member/address pair not checked for this long is forgotten (pod gone, IP changed).
const histForget = 30 * time.Minute

type cacheEntry struct {
	mu   sync.Mutex
	snap *MemberSnapshot
	err  error
	at   time.Time
}

func (c *SnapshotCache) now() time.Time {
	if c.Now != nil {
		return c.Now()
	}
	return time.Now()
}

func (c *SnapshotCache) entry(host string) *cacheEntry {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.entries == nil {
		c.entries = map[string]*cacheEntry{}
		n := c.MaxConcurrent
		if n <= 0 {
			n = 3
		}
		c.sem = make(chan struct{}, n)
	}
	e, ok := c.entries[host]
	if !ok {
		e = &cacheEntry{}
		c.entries[host] = e
	}
	return e
}

// Snapshot returns a snapshot no older than TTL (the member is named by its address).
func (c *SnapshotCache) Snapshot(ctx context.Context, t instanceset.Target) (*MemberSnapshot, error) {
	return c.SnapshotMember(ctx, t, t.Host)
}

// SnapshotMember returns a snapshot no older than TTL; member names the member in the log and the
// metrics ("<namespace>/<set>/<member>").
func (c *SnapshotCache) SnapshotMember(ctx context.Context, t instanceset.Target, member string) (*MemberSnapshot, error) {
	e := c.entry(t.Host)
	e.mu.Lock()
	defer e.mu.Unlock()
	ttl := c.TTL
	if ttl <= 0 {
		ttl = 5 * time.Second
	}
	if !e.at.IsZero() && c.now().Sub(e.at) < ttl {
		return e.snap, e.err
	}
	select {
	case c.sem <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	start := c.now()
	snap, err := c.Observer.Snapshot(withMember(ctx, member), t)
	<-c.sem
	c.mu.Lock()
	c.reads++
	c.mu.Unlock()
	e.snap, e.err, e.at = snap, err, c.now()
	c.mu.Lock()
	c.record(c.history(member, t.Host, e.at), member, snap, err, start, e.at)
	c.mu.Unlock()
	return snap, err
}

// history returns the failure run of member at host, and forgets runs not checked for histForget
// (c.mu held).
func (c *SnapshotCache) history(member, host string, now time.Time) *checkHistory {
	if c.hist == nil {
		c.hist = map[string]*checkHistory{}
	}
	for k, h := range c.hist {
		if now.Sub(h.lastCheck) > histForget {
			delete(c.hist, k)
		}
	}
	k := member + "|" + host
	h, ok := c.hist[k]
	if !ok {
		h = &checkHistory{}
		c.hist[k] = h
	}
	h.lastCheck = now
	return h
}

// record logs and counts one real check and keeps the member's failure and contended runs, and
// the run of contended logins reads (c.mu held).
func (c *SnapshotCache) record(e *checkHistory, member string, snap *MemberSnapshot, err error, start, end time.Time) {
	elapsed := end.Sub(start)
	if IsContended(err) {
		// The member answered; it lost a lock to a tenant. Not a failure: the failure run is left as
		// it is (neither started nor cleared). The pass holds within the grace, counted from the
		// first check since the last success that failed or was contended (held); past it the
		// member counts as not observed and its groups report MemberCheckContended (review of #57).
		if e.contended == 0 {
			e.contendedSince = start
		}
		e.contended++
		checkContended.WithLabelValues(member, "check").Inc()
		checkDuration.WithLabelValues(member, CheckContended).Observe(elapsed.Seconds())
		c.log("Member check contended", "member", member, "error", err.Error(), "elapsedMs", elapsed.Milliseconds(),
			"consecutiveContended", e.contended, "contendedForMs", end.Sub(e.contendedSince).Milliseconds(),
			"consecutiveFailures", e.failures, "graceMs", c.Grace.Milliseconds(), "heldInGrace", c.held(e, end))
		return
	}
	if err != nil {
		reason, limit := checkReason(err)
		if e.failures == 0 {
			e.failingSince = start
		}
		e.failures++
		checkFailures.WithLabelValues(member, reason).Inc()
		checkDuration.WithLabelValues(member, "failed").Observe(elapsed.Seconds())
		c.log("Member check failed", "member", member, "reason", reason, "error", err.Error(),
			"elapsedMs", elapsed.Milliseconds(), "limitMs", limit.Milliseconds(),
			"consecutiveFailures", e.failures, "failingForMs", end.Sub(e.failingSince).Milliseconds(),
			"consecutiveContended", e.contended, "graceMs", c.Grace.Milliseconds(), "heldInGrace", c.held(e, end))
		return
	}
	if e.failures > 0 || e.contended > 0 {
		since := e.runStart()
		c.log("Member check answers again", "member", member, "failedChecks", e.failures,
			"contendedChecks", e.contended, "failedForMs", start.Sub(since).Milliseconds(), "elapsedMs", elapsed.Milliseconds())
	}
	e.failures, e.failingSince, e.lastGood = 0, time.Time{}, end
	e.contended, e.contendedSince = 0, time.Time{}
	e.lastElapsed = elapsed
	if snap != nil && snap.LoginsUnknown {
		if e.loginsUnknownSince.IsZero() {
			e.loginsUnknownSince = start
		}
		snap.LoginsUnknownSince = e.loginsUnknownSince
	} else {
		e.loginsUnknownSince = time.Time{}
	}
	slow := c.Slow
	if slow <= 0 {
		slow = DefaultCheckSlow
	}
	if elapsed > slow {
		checkSlow.WithLabelValues(member).Inc()
		checkDuration.WithLabelValues(member, "slow").Observe(elapsed.Seconds())
		c.log("Member check slow", "member", member, "elapsedMs", elapsed.Milliseconds(), "slowMs", slow.Milliseconds())
		return
	}
	checkDuration.WithLabelValues(member, "ok").Observe(elapsed.Seconds())
}

// runStart is the first check since the last success that failed or was contended (zero when the
// last check succeeded).
func (e *checkHistory) runStart() time.Time {
	since := time.Time{}
	if e.failures > 0 {
		since = e.failingSince
	}
	if e.contended > 0 && (since.IsZero() || e.contendedSince.Before(since)) {
		since = e.contendedSince
	}
	return since
}

func (c *SnapshotCache) log(msg string, kv ...any) {
	logf := c.Log
	if logf == nil {
		logf = checkLog.Info
	}
	logf(msg, kv...)
}

// held: the member's checks fail or are contended, it answered at this address (a success, or a
// contended check: a server that lost a lock is up, so after an operator restart a busy primary's
// first contended check starts the grace instead of being reported at once; review of #57), and
// the first failed or contended check since its last success is less than Grace ago.
func (c *SnapshotCache) held(e *checkHistory, now time.Time) bool {
	since := e.runStart()
	answered := !e.lastGood.IsZero() || e.contended > 0
	return c.Grace > 0 && !since.IsZero() && answered && now.Sub(since) < c.Grace
}

// Held says whether member at host is within its grace: its last check failed or was contended,
// it answered at this address (a success, or any contended check), and its checks have failed or been contended for less than
// Grace. A member that never answered at this address, or whose checks have failed or been
// contended for Grace or longer, is not held: it is reported as not observed (a contended one also
// as MemberCheckContended).
func (c *SnapshotCache) Held(member, host string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	h, ok := c.hist[member+"|"+host]
	if !ok {
		return false
	}
	return c.held(h, c.now())
}

// CheckState is a member's member-check state at host: whether its last check failed and for how
// long its checks have failed (false, 0 while the last check answered; a contended check is an answer here: the member's engine schedules),
// measured on the cache's clock, how long the last check that answered took, and whether the
// member was checked at this address at all.
func (c *SnapshotCache) CheckState(member, host string) (failing bool, failingFor, lastElapsed time.Duration, known bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	h, ok := c.hist[member+"|"+host]
	if !ok {
		return false, 0, 0, false
	}
	if h.failures > 0 {
		failing, failingFor = true, c.now().Sub(h.failingSince)
	}
	return failing, failingFor, h.lastElapsed, true
}

// SlowThreshold is the time over which a check that answered counts as slow.
func (c *SnapshotCache) SlowThreshold() time.Duration {
	if c.Slow > 0 {
		return c.Slow
	}
	return DefaultCheckSlow
}

// LoginsHeld says whether a snapshot whose logins read was contended is within the member-check
// grace: the logins pass waits for the member (judges and changes nothing). Past it, or with no
// grace, the member counts as not readable for logins (LoginsReady=False, reason
// LoginsReadContended; nothing is sent to it and no rotation switches).
func (c *SnapshotCache) LoginsHeld(s *MemberSnapshot) bool {
	if c == nil || s == nil || !s.LoginsUnknown || s.LoginsUnknownSince.IsZero() || c.Grace <= 0 {
		return false
	}
	return c.now().Sub(s.LoginsUnknownSince) < c.Grace
}

// Invalidate drops a member's snapshot after a statement changed its state.
func (c *SnapshotCache) Invalidate(host string) {
	e := c.entry(host)
	e.mu.Lock()
	e.at = time.Time{}
	e.mu.Unlock()
}

// Reads returns how many real snapshot batches were issued.
func (c *SnapshotCache) Reads() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.reads
}
