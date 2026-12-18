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
	"database/sql"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"time"

	mssql "github.com/microsoft/go-mssqldb"
	"github.com/prometheus/client_golang/prometheus"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

// The member check (SQLOP-21) is the snapshot read of one member (SnapshotSQL, bound
// snapshotTimeout). On dev 2026-11-24 a member CPU-throttled at its 1-CPU limit answered the check
// in 0.3-4.7 s and now and then not within the 10 s bound; each failure was dropped without a log
// line and flipped the group to PrimaryUnobserved / Protected=False for one pass while SQL showed
// every copy SYNCHRONIZED. Now:
//   - every failed check is logged (member, reason, error, elapsed, limit) and counted
//     (sqlop_member_check_failures_total{member,reason}); a check that answered after more than the
//     slow threshold is logged and counted apart (sqlop_member_check_slow_total), not as a failure;
//   - the reason says what failed: "unreachable" (no TCP connection: refused, no route, dial
//     timeout) is told apart from a member that was reached but slow ("login_timeout": the login did
//     not finish in time; "timeout": logged in, the batch did not answer in time) and from
//     "login_failed", "sql_error" and "connection_lost";
//   - a member that answered before and whose checks have failed for less than the grace
//     (--member-check-grace, default 60 s) is held: the group decides nothing and changes no
//     condition in that pass (SnapshotCache.Held, Reconciler.Reconcile);
//   - the check runs on its own connection per member that stays logged in between checks
//     (Pool.Snapshot); logins are counted (sqlop_member_check_logins_total).
//
// And since #49 (dev 2026-11-25, the check chosen as deadlock victim every 30-60 s on a member with
// a busy tenant): the check reads no login rows (LoginsSQL is a second batch), runs with
// DEADLOCK_PRIORITY LOW and LOCK_TIMEOUT 2000, and a check that lost a lock (1205 deadlock victim,
// 1222 lock timeout) is "contended": the member answered and its engine schedules, so it is not a
// failed check and never starts or extends a failure run. The pass decides nothing on that member
// (it is held) and the next check reads again. Logged as "Member check contended", counted in
// sqlop_member_check_contended_total{member,phase}. Review of #57: the hold is bounded by the same
// grace, counted from the first failed or contended check since the last success (a contended check
// does not clear the failure run); past it the member is not observed and its groups report
// MemberCheckContended. A logins read contended past the grace makes the member not readable for
// logins (LoginsReady=False, reason LoginsReadContended).

// Reasons of a failed member check (label "reason" of sqlop_member_check_failures_total).
const (
	CheckUnreachable    = "unreachable"
	CheckLoginTimeout   = "login_timeout"
	CheckLoginFailed    = "login_failed"
	CheckTimeout        = "timeout"
	CheckSQLError       = "sql_error"
	CheckConnectionLost = "connection_lost"
	// CheckContended: the member answered, but the check lost a lock (deadlock victim or lock
	// timeout). Not a failure.
	CheckContended = "contended"
	// CheckOther is the reason of an error that is not a *CheckError (test fakes).
	CheckOther = "error"
)

// DefaultCheckSlow is the slow threshold when none is set: a check that answers after more than
// this is reported slow. Idle dev members answered in 0.12-0.37 s, throttled ones in 0.3-4.7 s.
const DefaultCheckSlow = 2 * time.Second

// CheckError is a failed member check. Err never carries a password.
type CheckError struct {
	Reason string
	// Phase is where it failed: connect (TCP), login, or query.
	Phase   string
	Elapsed time.Duration
	Limit   time.Duration
	Err     error
}

func (e *CheckError) Error() string {
	return fmt.Sprintf("%s in the %s phase after %s (limit %s): %v", e.Reason, e.Phase, e.Elapsed.Round(time.Millisecond), e.Limit, e.Err)
}

func (e *CheckError) Unwrap() error { return e.Err }

// SQL Server errors of a statement that lost a lock: deadlock victim, lock request timeout.
const (
	sqlDeadlockVictim = 1205
	sqlLockTimeout    = 1222
)

// contended says whether err is a lost lock (1205, 1222) as the driver returned it.
func contended(err error) bool {
	var me mssql.Error
	if errors.As(err, &me) {
		return me.Number == sqlDeadlockVictim || me.Number == sqlLockTimeout
	}
	return false
}

// IsContended says whether a member check returned "contended": the member answered.
func IsContended(err error) bool {
	var ce *CheckError
	return errors.As(err, &ce) && ce.Reason == CheckContended
}

// checkReason returns the reason and bound of any error a check returned.
func checkReason(err error) (string, time.Duration) {
	var ce *CheckError
	if errors.As(err, &ce) {
		return ce.Reason, ce.Limit
	}
	return CheckOther, 0
}

var (
	checkFailures = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "sqlop_member_check_failures_total",
		Help: "Member checks (snapshot reads) that failed, by member and reason (unreachable, login_timeout, login_failed, timeout, sql_error, connection_lost).",
	}, []string{"member", "reason"})
	checkSlow = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "sqlop_member_check_slow_total",
		Help: "Member checks that answered, after more than the slow threshold (--member-check-slow).",
	}, []string{"member"})
	// staleReruns counts group passes abandoned at a decision because they had used a member snapshot
	// older than the TTL, and run again on fresh snapshots (--member-check-background, SQLOP-33).
	staleReruns = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "sqlop_group_stale_view_reruns_total",
		Help: "Group passes run again on fresh member checks because they reached a decision on a check older than the cache TTL.",
	})
	// heldPasses counts group passes held on a member check that failed within the grace (SQLOP-21):
	// they decide nothing and write only MemberCheckFailing (SQLOP-33).
	heldPasses = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "sqlop_group_passes_held_total",
		Help: "Group passes held because a member check failed or lost a lock within the member-check grace; they decide nothing.",
	})
	// passOutcomes counts how group passes end for the status: written (status patched with a
	// change), or not: held, unchanged (nothing new, a member not observed), conflict_<where>
	// (SQLOP-33).
	passOutcomes = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "sqlop_group_pass_outcomes_total",
		Help: "Group passes by how they ended for the status: written, held, unchanged, conflict_placement, conflict_drive, conflict_logins, conflict_status.",
	}, []string{"outcome"})
	checkLogins = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "sqlop_member_check_logins_total",
		Help: "New logins of the member check's connection (one at start, then one after each failure that closed it).",
	}, []string{"member"})
	checkContended = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "sqlop_member_check_contended_total",
		Help: "Member checks that lost a lock (deadlock victim 1205, lock timeout 1222): the member answered. phase: check (the check batch, after one retry) or logins (the logins read; logins not judged that pass).",
	}, []string{"member", "phase"})
	checkDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "sqlop_member_check_duration_seconds",
		Help:    "Duration of member checks by outcome (ok, slow, contended, failed).",
		Buckets: []float64{0.05, 0.1, 0.25, 0.5, 1, 2, 4, 6, 8, 10, 15},
	}, []string{"member", "outcome"})
)

func init() {
	metrics.Registry.MustRegister(checkFailures, checkSlow, checkLogins, checkContended, checkDuration, staleReruns, heldPasses, passOutcomes)
}

var checkLog = ctrl.Log.WithName("member-check")

type memberKey struct{}

// withMember names the member a check is for (metric label and log key).
func withMember(ctx context.Context, member string) context.Context {
	return context.WithValue(ctx, memberKey{}, member)
}

func memberOf(ctx context.Context, t instanceset.Target) string {
	if m, ok := ctx.Value(memberKey{}).(string); ok && m != "" {
		return m
	}
	return t.Host
}

// checkDialer dials the member check's connections: it counts them (each is a login) and keeps
// the last dial's error, which tells "unreachable" from a member reached but slow to log in.
type checkDialer struct {
	mu      sync.Mutex
	dials   int64
	lastErr error
}

func (d *checkDialer) DialContext(ctx context.Context, network, addr string) (net.Conn, error) {
	c, err := (&net.Dialer{}).DialContext(ctx, network, addr)
	d.mu.Lock()
	d.dials++
	d.lastErr = err
	d.mu.Unlock()
	return c, err
}

func (d *checkDialer) count() int64 {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.dials
}

func (d *checkDialer) last() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.lastErr
}

// checkDB is the member check's connection pool: at most one connection, kept logged in.
type checkDB struct {
	db     *sql.DB
	dialer *checkDialer
	used   time.Time
}

// checkForget: a check pool not used for this long is closed and dropped (the pod is gone or its
// address changed), so addresses no member has any more leak nothing (review of #51).
const checkForget = 30 * time.Minute

// check returns the member's check pool (a new one for new credentials on the same address).
func (p *Pool) check(t instanceset.Target) (*checkDB, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.checks == nil {
		p.checks = map[string]*checkDB{}
	}
	now := time.Now()
	k := poolKey(t)
	prefix := fmt.Sprintf("%s:%d/", t.Host, t.Port)
	for old, cd := range p.checks {
		// Another password on the same address, or an address not checked for checkForget.
		if old != k && (strings.HasPrefix(old, prefix) || now.Sub(cd.used) > checkForget) {
			_ = cd.db.Close()
			delete(p.checks, old)
		}
	}
	if cd, ok := p.checks[k]; ok {
		cd.used = now
		return cd, nil
	}
	conn, err := mssql.NewConnector(poolDSN(t, snapshotTimeout+readCapMargin))
	if err != nil {
		return nil, err
	}
	d := &checkDialer{}
	conn.Dialer = d
	db := sql.OpenDB(conn)
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	db.SetConnMaxIdleTime(10 * time.Minute)
	cd := &checkDB{db: db, dialer: d, used: now}
	p.checks[k] = cd
	return cd, nil
}

func isTimeout(ctx context.Context, err error) bool {
	if errors.Is(ctx.Err(), context.DeadlineExceeded) || errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}

// connectError classifies a failure to get a logged-in connection. dialed: this attempt dialled.
func (cd *checkDB) connectError(ctx context.Context, err error, elapsed time.Duration, dialed bool) *CheckError {
	ce := &CheckError{Phase: "login", Elapsed: elapsed, Limit: snapshotTimeout, Err: sanitize(err)}
	switch derr := cd.dialer.last(); {
	case dialed && derr != nil:
		// A dial error names the address and the cause (refused, no route, timeout); no secret.
		ce.Reason, ce.Phase, ce.Err = CheckUnreachable, "connect", errors.New(derr.Error())
	case isTimeout(ctx, err):
		ce.Reason = CheckLoginTimeout
	default:
		ce.Reason = CheckLoginFailed
	}
	return ce
}

// errSnapshotShape: the batch ended without one of its result sets (and without a read error).
var errSnapshotShape = errors.New("snapshot: a result set is missing")

func shapeError(rows *sql.Rows, which string) error {
	if err := rows.Err(); err != nil {
		return err
	}
	return fmt.Errorf("%w: %s", errSnapshotShape, which)
}

// queryError classifies a failure of the logged-in check batch.
func queryError(ctx context.Context, err error, elapsed time.Duration) *CheckError {
	ce := &CheckError{Phase: "query", Elapsed: elapsed, Limit: snapshotTimeout, Err: sanitize(err)}
	var me mssql.Error
	switch {
	case contended(err):
		// Before the timeout case: a lock wait that ran into the bound is still a lost lock.
		ce.Reason = CheckContended
	case isTimeout(ctx, err):
		ce.Reason = CheckTimeout
	case errors.As(err, &me):
		ce.Reason = CheckSQLError
	case errors.Is(err, errSnapshotShape):
		ce.Reason, ce.Err = CheckConnectionLost, err
	default:
		ce.Reason = CheckConnectionLost
	}
	return ce
}
