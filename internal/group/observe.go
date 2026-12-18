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
	// Background (--member-check-background, SQLOP-33 production regression of 2026-12-18): a pass
	// takes the member's last snapshot when it is older than TTL but younger than MaxStale, and the
	// next read starts in the background; the pass does not wait for it. A member whose read takes
	// seconds (production: about 85 availability groups per member) then costs no pass any time; on
	// d20e4cf, without it, each pass waited for the reads of all three members in turn (about 20 s
	// per pass, 2 passes a minute instead of 70-110). A read the pass asked for after a statement
	// (Invalidate) is still waited for: that pass decides on what its statement did. Only a group
	// pass (a passView that allows it) gets a snapshot older than the TTL, and such a pass may only
	// report: its first decision abandons it (decide) and it runs again on fresh snapshots. Every
	// other caller (background jobs, other controllers) waits for one younger than the TTL.
	Background bool
	// MaxStale bounds the age of a snapshot a pass takes without waiting (0 = DefaultMaxStale).
	MaxStale time.Duration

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

// cacheEntry is one host's cached snapshot. mu guards the fields only and is never held during a
// read: a read of a hung member runs to the driver's 15 s connection timeout whatever its context
// says, and holding the lock through it made every group's pass (and every Invalidate) wait for it
// in turn (real-SQL run 47500628220, case F: SET ROLE then RESUME went out 15 s apart per group,
// 2 min after the failover, while the same statements on a SQL Server with a paused primary
// resynchronised the remaining secondary in 0.2 s, run 47502504265).
type cacheEntry struct {
	mu   sync.Mutex
	snap *MemberSnapshot
	err  error
	at   time.Time
	// Background mode only (the synchronous mode holds mu across the read): gen counts Invalidate
	// calls, readGen is the gen the snapshot was read at (it is fresh only when they match), and
	// inflight is closed when the running read ends (nil: no read runs).
	gen, readGen uint64
	inflight     chan struct{}
	// left: a failover's caller stopped waiting for the running check (leave, errNotWaitedFor);
	// until that check ends, background callers get its CheckTimeout at once (SQLOP-6).
	left bool
}

// DefaultMaxStale is the oldest snapshot a pass takes without waiting in background mode: the
// check's 10 s bound plus margin, so a member whose read fails or times out is still read once
// more before the passes wait on it.
const DefaultMaxStale = 30 * time.Second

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
	if c.Background {
		return c.snapshotBackground(ctx, t, member)
	}
	e := c.entry(t.Host)
	ttl := c.TTL
	if ttl <= 0 {
		ttl = 5 * time.Second
	}
	for {
		e.mu.Lock()
		if !e.at.IsZero() && c.now().Sub(e.at) < ttl {
			snap, err := e.snap, e.err
			e.mu.Unlock()
			return snap, err
		}
		if ch := e.inflight; ch != nil {
			if e.err != nil && !IsContended(e.err) {
				// The host's last check failed and the next is still running (a hung member
				// holds it to the driver's timeout): the member is not read again, and its last
				// failure stands. Nothing is recorded: no check ran.
				err := e.err
				e.mu.Unlock()
				return nil, err
			}
			e.mu.Unlock()
			select {
			case <-ch:
				continue // its result, when no Invalidate came during it; else a read of our own
			case <-ctx.Done():
				return nil, c.leave(ctx, e, ch)
			}
		}
		ch := make(chan struct{})
		gen := e.gen
		e.inflight = ch
		e.mu.Unlock()
		// The check runs to its own bound (Pool.Snapshot) and records its result; a caller whose
		// context ends first leaves it: the driver does not end the read of a hung member with the
		// context.
		type result struct {
			snap *MemberSnapshot
			err  error
		}
		done := make(chan result, 1)
		go func() {
			snap, err := c.read(context.WithoutCancel(ctx), e, ch, gen, t, member)
			done <- result{snap, err}
		}()
		select {
		case x := <-done:
			return x.snap, x.err
		case <-ctx.Done():
			return nil, c.leave(ctx, e, ch)
		}
	}
}

// errNotWaitedFor is the cause of a context that ends because its member is the one in question of an
// automatic failover (readMember), not because the caller gave up for reasons of its own.
var errNotWaitedFor = errors.New("the member in question of an automatic failover is not waited for")

// leave is what a caller gets whose context ended before the host's check did. With the cause
// errNotWaitedFor the host counts as failing while that check runs, so the next callers do not
// wait for it in turn; the check's own result replaces this.
func (c *SnapshotCache) leave(ctx context.Context, e *cacheEntry, ch chan struct{}) error {
	err := &CheckError{Reason: CheckTimeout, Phase: "query", Err: ctx.Err()}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.inflight == ch && e.err == nil && errors.Is(context.Cause(ctx), errNotWaitedFor) {
		e.snap, e.err, e.at, e.left = nil, err, time.Time{}, true
	}
	return err
}

// LastFailed: the host's last check failed, or is still running after a caller stopped waiting.
func (c *SnapshotCache) LastFailed(host string) bool {
	e := c.entry(host)
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.err != nil && !IsContended(e.err)
}

// Unfinished: err is not a failed check of the member but a check that has not ended (the caller
// stopped waiting): its last finished check answered. The pass holds as for a first failed check;
// the check ends within its bound and is recorded then.
func (c *SnapshotCache) Unfinished(member, host string, err error) bool {
	if err == nil || IsContended(err) {
		return false
	}
	failing, _, _, known := c.CheckState(member, host)
	return known && !failing
}

// read runs one check of t for SnapshotMember (e.inflight is ch) and stores its result.
func (c *SnapshotCache) read(ctx context.Context, e *cacheEntry, ch chan struct{}, gen uint64, t instanceset.Target, member string) (*MemberSnapshot, error) {
	select {
	case c.sem <- struct{}{}:
	case <-ctx.Done():
		e.mu.Lock()
		e.inflight = nil
		e.mu.Unlock()
		close(ch)
		return nil, ctx.Err()
	}
	start := c.now()
	snap, err := c.Observer.Snapshot(withMember(ctx, member), t)
	<-c.sem
	end := c.now()
	e.mu.Lock()
	e.snap, e.err, e.at = snap, err, end
	if e.gen != gen {
		e.at = time.Time{}
	}
	e.inflight = nil
	e.mu.Unlock()
	close(ch)
	c.mu.Lock()
	c.reads++
	c.record(c.history(member, t.Host, end), member, snap, err, start, end)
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

// Invalidate drops a member's snapshot after a statement changed its state. It does not wait for a
// read in progress; that read's result is not cached.
func (c *SnapshotCache) Invalidate(host string) {
	e := c.entry(host)
	e.mu.Lock()
	e.at = time.Time{}
	e.gen++
	e.mu.Unlock()
}

func (c *SnapshotCache) ttl() time.Duration {
	if c.TTL <= 0 {
		return 5 * time.Second
	}
	return c.TTL
}

func (c *SnapshotCache) maxStale() time.Duration {
	if c.MaxStale <= 0 {
		return DefaultMaxStale
	}
	return c.MaxStale
}

// passView records, for one group pass, whether it may use snapshots older than the TTL and
// whether it did (SQLOP-33 review of #84). A pass that used one may only report: before its first
// statement, transition, endpoint, Lease, Secret or decision-bearing status write it is abandoned
// (decide) and run again on snapshots younger than the TTL, as every pass was before #84.
type passView struct {
	allowStale bool
	mu         sync.Mutex
	stale      bool
	oldest     time.Time // the oldest snapshot the pass used (zero: none)
}

func (v *passView) note(at time.Time, stale bool) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.stale = v.stale || stale
	if v.oldest.IsZero() || at.Before(v.oldest) {
		v.oldest = at
	}
}

func (v *passView) usedStale() bool {
	if v == nil {
		return false
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.stale
}

type passViewKey struct{}

func withPassView(ctx context.Context, v *passView) context.Context {
	return context.WithValue(ctx, passViewKey{}, v)
}

func passViewOf(ctx context.Context) *passView {
	v, _ := ctx.Value(passViewKey{}).(*passView)
	return v
}

// staleViewAbort is the panic value that abandons a pass at its first decision when it used a
// snapshot older than the TTL; Reconcile recovers it and runs the pass again on fresh snapshots.
type staleViewAbort struct{}

// decide is called before every write a pass decides from its snapshots. It abandons the pass
// (staleViewAbort) when the pass used a snapshot older than the TTL; nothing is sent.
func decide(ctx context.Context) {
	if passViewOf(ctx).usedStale() {
		panic(staleViewAbort{})
	}
}

// snapshotBackground is SnapshotMember in background mode. Fresh (younger than TTL, read after the
// last Invalidate): returned. Older than TTL but younger than MaxStale and not invalidated:
// returned, and a read starts in the background if none runs. Otherwise (none yet, too old, or
// invalidated): the caller waits for a read that started after the invalidation, bounded by ctx.
// At most one read per member runs at a time, whoever asked for it.
func (c *SnapshotCache) snapshotBackground(ctx context.Context, t instanceset.Target, member string) (*MemberSnapshot, error) {
	view := passViewOf(ctx)
	allowStale := view != nil && view.allowStale
	e := c.entry(t.Host)
	e.mu.Lock()
	for {
		valid := !e.at.IsZero() && e.readGen == e.gen
		age := c.now().Sub(e.at)
		if valid && age < c.ttl() {
			snap, err, at := e.snap, e.err, e.at
			e.mu.Unlock()
			if view != nil {
				view.note(at, false)
			}
			return snap, err
		}
		if e.inflight == nil {
			e.inflight = make(chan struct{})
			go c.readBackground(e, t, member, e.gen, e.inflight)
		} else if e.left {
			// The member in question of a failover: its check hangs and was left; nobody waits
			// for it in turn (SQLOP-6, no per-host convoy). Nothing is recorded: no check ended.
			err := e.err
			e.mu.Unlock()
			return nil, err
		}
		if valid && allowStale && age < c.maxStale() {
			snap, err, at := e.snap, e.err, e.at
			e.mu.Unlock()
			view.note(at, true)
			return snap, err
		}
		done := e.inflight
		e.mu.Unlock()
		select {
		case <-done:
		case <-ctx.Done():
			return nil, c.leave(ctx, e, done) // the member in question of a failover counts as failing (SQLOP-6)
		}
		e.mu.Lock()
		if e.readGen == e.gen && !e.at.IsZero() {
			snap, err, at := e.snap, e.err, e.at
			e.mu.Unlock()
			if view != nil {
				view.note(at, false)
			}
			return snap, err // the read the caller waited for, even if it took longer than TTL
		}
	}
}

// readBackground runs one member check outside any pass (its own context; the check bounds itself,
// snapshotTimeout) and stores it as read at gen.
func (c *SnapshotCache) readBackground(e *cacheEntry, t instanceset.Target, member string, gen uint64, done chan struct{}) {
	defer close(done)
	c.sem <- struct{}{}
	start := c.now()
	snap, err := c.Observer.Snapshot(withMember(context.Background(), member), t)
	<-c.sem
	end := c.now()
	c.mu.Lock()
	c.reads++
	c.record(c.history(member, t.Host, end), member, snap, err, start, end)
	c.mu.Unlock()
	e.mu.Lock()
	e.snap, e.err, e.at, e.readGen = snap, err, end, gen
	e.inflight, e.left = nil, false
	e.mu.Unlock()
}

// Reads returns how many real snapshot batches were issued.
func (c *SnapshotCache) Reads() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.reads
}
