//go:build sqlserver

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

// T03 observations: after FORCE_FAILOVER_ALLOW_DATA_LOSS on a target with
// REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT = 1, how long until the new primary accepts a
// write, with the old primary (a) reachable and demoted promptly, (b) stopped (SIGKILL), (c) cut
// from its peers by a network disconnect; with three replicas and with two. The statements are
// the operator's builders (sql.go) in the order of design 3.6; the unplanned failover itself is
// SQLOP-6 and not coded yet, so these are OBSERVATIONS of SQL Server, not tests of a controller.

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/dijarvrella/mssql-operator/internal/sqltest"
)

const (
	modeReachable    = "reachable, demoted promptly (OFFLINE first)"
	modeStopped      = "stopped (docker kill = SIGKILL, like a pod deleted with grace 0)"
	modeDisconnected = "network-disconnected from its peers (docker network disconnect), still running"
)

// roleOf reads a member's own role ("" unreadable or no group).
func roleOf(e *sqltest.Env, in *sqltest.Instance, ag string) string { return e.Role(in, ag) }

// followUp is design 3.6 step 5 on one remaining replica after a forced promotion: SET (ROLE =
// SECONDARY) when it shows RESOLVING, then RESUME (data movement is suspended after a forced
// failover).
func followUp(k *sqltest.Case, in *sqltest.Instance) {
	switch r := roleOf(k.Env, in, k.AG); r {
	case roleRESOLVING:
		_ = k.Run(in, "SET (ROLE = SECONDARY) (follow-up, was RESOLVING)", SetRoleSecondarySQL(k.AG))
	case rolePRIMARY:
		k.Note("follow-up: %s still reports PRIMARY; not touched here", in.Member)
		return
	default:
		k.Note("follow-up: %s reports role %q", in.Member, r)
	}
	_ = k.Run(in, "RESUME (follow-up)", ResumeSQL(k.Database))
}

// UnguardedResumeSQL is RESUME without the operator's guard. ResumeSQL resumes only when the
// replica's OWN row says is_suspended = 1; after a forced failover the new primary showed the other
// secondaries as SUSPEND_FROM_PARTNER while their own rows said not suspended, so the guarded
// statement did nothing (first real run, T03).
func UnguardedResumeSQL(database string) string {
	return fmt.Sprintf("ALTER DATABASE %s SET HADR RESUME;", quoteName(database))
}

// resumeAll is the corrected follow-up the harness applies AFTER the operator's own statements,
// repeated every 3 s until the primary sees none of the secondaries suspended (at most 30 s):
// first an unguarded RESUME; for a replica still suspended after that, SET (ROLE = SECONDARY)
// (even when it already reports SECONDARY) followed by RESUME. Run 44225792820 showed a third
// replica that was SECONDARY throughout the promotion staying SUSPEND_FROM_PARTNER on the new
// primary through ten unguarded RESUMEs, while the old primary, which had received SET ROLE,
// synchronized. It returns whether no secondary is suspended at the end.
func resumeAll(k *sqltest.Case, prim *sqltest.Instance, secs []*sqltest.Instance) bool {
	deadline := time.Now().Add(30 * time.Second)
	tried := map[string]int{}
	for {
		v := k.Env.Observe(prim, k.AG, k.Database)
		for _, s := range secs {
			if row := v.Row(s.Member); !row.Suspended && row.SyncState != "NOT SYNCHRONIZING" && row.SyncState != "NULL" {
				continue
			}
			tried[s.Member]++
			if tried[s.Member] > 1 {
				_ = k.Run(s, "corrected: SET (ROLE = SECONDARY) on a still-suspended secondary", SetRoleSecondarySQL(k.AG))
			}
			_ = k.Run(s, "corrected: RESUME without guard", UnguardedResumeSQL(k.Database))
		}
		time.Sleep(3 * time.Second)
		v = k.Env.Observe(prim, k.AG, k.Database)
		ok := true
		for _, s := range secs {
			if row := v.Row(s.Member); row.Suspended || row.SyncState == "NOT SYNCHRONIZING" || row.SyncState == "NULL" {
				ok = false
			}
		}
		if ok {
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
	}
}

// higherLSN returns the secondary with the higher own last_hardened_lsn (the design's promotion
// rule), preferring the planned target on a tie or when one cannot be read.
func higherLSN(k *sqltest.Case, planned, other *sqltest.Instance) *sqltest.Instance {
	lp := k.Env.Observe(planned, k.AG, k.Database).Local().LastHardened
	lo := k.Env.Observe(other, k.AG, k.Database).Local().LastHardened
	k.Note("promotion rule: own last_hardened_lsn %s=%s %s=%s", planned.Member, lp, other.Member, lo)
	// ASSERTED (14.3 step 2): both secondaries report a readable own last_hardened_lsn after the
	// primary is gone, so they can be compared.
	if lp == "" || lp == "NULL" || lo == "" || lo == "NULL" {
		k.Failf("ASSERTION: a secondary's own last_hardened_lsn is not readable after the primary was lost (%s=%q %s=%q)", planned.Member, lp, other.Member, lo)
	}
	k.Number("secondaries' own last_hardened_lsn equal when the target is chosen", "%v", lp == lo)
	if lp != "NULL" && lo != "NULL" && lp != "" && lo != "" && CompareLSN(lo, lp) > 0 {
		k.Note("%s is ahead of %s: it becomes the target", other.Member, planned.Member)
		return other
	}
	return planned
}

// watchRole samples a member's role for d and reports every distinct value seen.
func watchRole(k *sqltest.Case, in *sqltest.Instance, d time.Duration) []string {
	seen := []string{}
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		v := k.Env.Observe(in, k.AG, k.Database)
		r := v.LocalRole
		if v.Err != "" {
			r = "unreadable"
		}
		if len(seen) == 0 || seen[len(seen)-1] != r {
			seen = append(seen, r)
		}
		time.Sleep(2 * time.Second)
	}
	return seen
}

// t03Variant runs one variant on a healthy group whose primary is p. others are the remaining
// members (one or two). It returns the new primary.
func t03Variant(t *testing.T, e *sqltest.Env, id, ag, database, mode string, p *sqltest.Instance, others []*sqltest.Instance, probeBase int64) (*sqltest.Instance, bool) {
	k := e.NewCase(t, id, ag, database, true)
	all := append([]*sqltest.Instance{p}, others...)
	k.Note("old primary %s, mode: %s", p.Member, mode)
	w := sqltest.NewWriter(database, probeBase, func() (sqltest.Conn, bool) { return p.Conn(), true })
	w.Start()
	defer w.Stop()
	time.Sleep(2 * time.Second)
	k.Step("before the fault", all...)
	for _, in := range all { // SQLOP-33: on a synchronized group, every member's check reads what the joins read
		compareCheckBatches(k, in, "before the fault on "+in.Member)
	}

	faultAt := time.Now()
	switch mode {
	case modeReachable:
		_ = k.Run(p, "OFFLINE (old primary)", OfflineSQL(ag))
		d, ok, last := sqltest.Poll(30*time.Second, func() (bool, string) { r := roleOf(e, p, ag); return r != rolePRIMARY && r != "", r })
		k.Note("old primary left PRIMARY: %v after %s (%s)", ok, d.Round(time.Millisecond), last)
	case modeStopped:
		t.Cleanup(func() { p.Heal(t) })
		if err := p.Kill(); err != nil {
			k.Stop("kill: " + err.Error())
		}
	case modeDisconnected:
		t.Cleanup(func() { p.Heal(t) })
		if err := p.Disconnect(); err != nil {
			k.Stop("disconnect: " + err.Error())
		}
	}
	if mode != modeReachable {
		time.Sleep(time.Second)
		k.Step("+1 s after the fault (what the secondaries show about a primary they cannot reach)", all...)
		time.Sleep(time.Until(faultAt.Add(12 * time.Second)))
		k.Step("+12 s after the fault (past the 10 s session timeout)", all...)
	}

	target := others[0]
	if len(others) == 2 {
		target = higherLSN(k, others[0], others[1])
	}
	rest := []*sqltest.Instance{}
	for _, o := range others {
		if o != target {
			rest = append(rest, o)
		}
	}
	forceAt := time.Now()
	if err := k.Run(target, "FORCE_FAILOVER_ALLOW_DATA_LOSS (target)", ForceFailoverSQL(ag)); err != nil {
		w.Stop()
		k.Stop("FORCE_FAILOVER on the target failed: " + sqltest.Describe(err))
	}
	k.Step("right after FORCE_FAILOVER", all...)
	bare := sqltest.ProbeWrite(target.Conn(), database, probeBase+500_000, 10*time.Second)
	k.Number("write on the new primary with no follow-up (10 s)", "%s", bare.String())

	// Design 3.6 step 5 with the operator's own builders on the remaining replicas (and on the
	// demoted old primary when reachable), whether or not the new primary already accepts writes.
	followAt := time.Now()
	for _, o := range rest {
		followUp(k, o)
	}
	if mode == modeReachable {
		followUp(k, p)
	}
	firstWrite := time.Duration(0)
	if bare.OK {
		firstWrite = bare.After
	} else {
		pr := sqltest.ProbeWrite(target.Conn(), database, probeBase+600_000, 8*time.Second)
		k.Number("write after the operator's follow-up (SET ROLE/guarded RESUME)", "%s", pr.String())
		// ASSERTED (14.1 item 3): with REQUIRED 1 and three replicas, a promoted primary without a
		// synchronized secondary refuses commits with msg 988.
		if len(all) == 3 && !pr.OK {
			has988 := false
			for msg := range pr.Errors {
				if strings.Contains(msg, "msg 988") {
					has988 = true
				}
			}
			if !has988 {
				k.Failf("ASSERTION: the refused writes on the promoted primary did not carry msg 988: %v", pr.Errors)
			}
			k.Number("ASSERTED: refused writes on the new primary carry msg 988", "%v", has988)
		}
		if pr.OK {
			firstWrite = followAt.Sub(forceAt) + pr.After
		} else {
			secs := append([]*sqltest.Instance(nil), rest...)
			if mode == modeReachable {
				secs = append(secs, p)
			}
			fixAt := time.Now()
			ok := resumeAll(k, target, secs)
			pr = sqltest.ProbeWrite(target.Conn(), database, probeBase+650_000, 20*time.Second)
			k.Number("write after the corrected RESUME (unguarded, until the primary sees no suspended secondary)", "%s; secondaries resumed: %v", pr.String(), ok)
			if pr.OK {
				firstWrite = time.Since(forceAt)
				k.Number("time from the corrected RESUME to the first write", "%s", time.Since(fixAt).Round(time.Millisecond))
			}
		}
		if firstWrite == 0 && len(all) == 2 && mode != modeReachable {
			firstWrite = twoReplicaUnblock(k, target, p, probeBase, forceAt)
		}
	}
	if firstWrite > 0 {
		k.Number("time from FORCE to the first accepted write", "%s", firstWrite.Round(time.Millisecond))
	} else {
		k.Number("time from FORCE to the first accepted write", "never (within the probes)")
	}
	k.Step("after the first write on the new primary (or the probes gave up)", all...)

	// The old primary: does it still accept writes after the target was promoted (split brain)?
	time.Sleep(time.Second)
	w.Stop()
	before, after := 0, 0
	var beforeAcks []sqltest.Ack
	for _, a := range w.Acks() {
		if a.At.Before(forceAt) {
			before++
			beforeAcks = append(beforeAcks, a)
		} else {
			after++
		}
	}
	k.Number("writes acknowledged by the OLD primary after FORCE on the target", "%d", after)
	if fs := w.Failures(); len(fs) > 0 {
		counts := map[string]int{}
		for _, f := range fs {
			if f.At.After(faultAt) {
				counts[f.Err]++
			}
		}
		k.Note("writer on the old primary after the fault: %d acknowledged before FORCE, %d after; failures %v", before, after, counts)
	}
	if firstWrite > 0 {
		missing, unacked, err := sqltest.Missing(target.Conn(), database, beforeAcks)
		k.Number("acknowledged writes (before FORCE) missing on the new primary", "%d of %d (%v)", len(missing), len(beforeAcks), sqltest.Describe(err))
		// ASSERTED (14.3 step 2): the copy chosen by the LSN rule holds every acknowledged write.
		if err == nil && len(missing) > 0 {
			k.Failf("ASSERTION: %d acknowledged writes missing on the promoted copy %s", len(missing), target.Member)
		}
		k.Note("ledger on the new primary %s: %d acknowledged-before-FORCE ids missing %v; %d rows present that were never acknowledged", target.Member, len(missing), missing[:min(len(missing), 20)], unacked)
	}

	// Bring the old primary back and observe it.
	switch mode {
	case modeStopped:
		if err := p.Start(); err != nil {
			k.Note("start: %v", err)
		}
		if err := p.WaitReady(3 * time.Minute); err != nil {
			k.Note("old primary not ready again: %v", err)
		}
		roles := watchRole(k, p, 30*time.Second)
		k.Number("restarted old primary's role over 30 s", "%s", strings.Join(roles, " -> "))
		k.Step("restarted old primary, 30 s after start", all...)
	case modeDisconnected:
		probe := sqltest.ProbeWrite(p.Conn(), database, probeBase+700_000, 5*time.Second)
		k.Number("write on the isolated old primary after the promotion", "%s", probe.String())
		if err := p.Connect(); err != nil {
			k.Note("reconnect: %v", err)
		}
		roles := watchRole(k, p, 20*time.Second)
		k.Number("reconnected old primary's role over 20 s", "%s", strings.Join(roles, " -> "))
		k.Step("old primary reconnected, 20 s later", all...)
	}
	if mode != modeReachable {
		rejoin(k, p, target)
	}
	newPrimary := target
	if roleOf(e, target, ag) != rolePRIMARY {
		k.Stop("the target is not PRIMARY at the end of the variant")
	}
	rem := []*sqltest.Instance{}
	for _, in := range all {
		if in != target {
			rem = append(rem, in)
		}
	}
	resumeAll(k, target, rem)
	d, ok, last := sqltest.Poll(90*time.Second, synced(e, target, ag, rem...))
	k.Number("re-protected (all SYNCHRONIZED again)", "%v after %s (%s)", ok, d.Round(time.Second), last)
	k.Step("end of the variant", all...)
	k.Observed(fmt.Sprintf("first write on the new primary: %s", firstWriteText(firstWrite)))
	return newPrimary, ok
}

func firstWriteText(d time.Duration) string {
	if d == 0 {
		return "none within the probes"
	}
	return d.Round(time.Millisecond).String() + " after FORCE"
}

// rejoin brings a returned old primary back as a secondary, recording every refusal: SET (ROLE
// = SECONDARY) first; if refused or it is still PRIMARY, OFFLINE (design 3.7) and again; then
// RESUME.
func rejoin(k *sqltest.Case, p, prim *sqltest.Instance) {
	r := roleOf(k.Env, p, k.AG)
	k.Note("old primary %s before rejoin: role %q", p.Member, r)
	if r == "" {
		k.Note("old primary has no group (removed); not rejoined here")
		return
	}
	if r != roleSECONDARY {
		err := k.Run(p, "SET (ROLE = SECONDARY) on the returned old primary", SetRoleSecondarySQL(k.AG))
		k.Number("SET ROLE = SECONDARY on the returned old primary", "%s", sqltest.Describe(err))
		time.Sleep(2 * time.Second)
		if r2 := roleOf(k.Env, p, k.AG); r2 == rolePRIMARY {
			_ = k.Run(p, "OFFLINE on the returned old primary (design 3.7)", OfflineSQL(k.AG))
			roles := watchRole(k, p, 16*time.Second)
			k.Number("returned old primary's role after OFFLINE (16 s, no further statement)", "%s", strings.Join(roles, " -> "))
			if roleOf(k.Env, p, k.AG) != roleSECONDARY {
				err = k.Run(p, "SET (ROLE = SECONDARY) after OFFLINE", SetRoleSecondarySQL(k.AG))
				k.Number("SET ROLE = SECONDARY after OFFLINE", "%s", sqltest.Describe(err))
			}
		}
	}
	_ = k.Run(p, "RESUME (operator, guarded) on the returned old primary", ResumeSQL(k.Database))
	if prim == nil {
		return
	}
	ok := resumeAll(k, prim, []*sqltest.Instance{p})
	k.Number("returned old primary resumed (corrected RESUME)", "%v", ok)
	if ok || roleOf(k.Env, p, k.AG) == roleSECONDARY {
		return
	}
	// Statements did not bring it back: restart the instance (what a pod delete would do) and
	// observe whether it returns as a secondary and synchronizes without a re-seed.
	k.Step("returned old primary still not a synchronizing secondary: before its restart", p, prim)
	start := time.Now()
	if err := p.Stop(); err != nil {
		k.Note("stop: %v", err)
	}
	if err := p.Start(); err != nil {
		k.Note("start: %v", err)
	}
	if err := p.WaitReady(3 * time.Minute); err != nil {
		k.Note("not ready after the restart: %v", err)
	}
	roles := watchRole(k, p, 20*time.Second)
	k.Number("returned old primary after an instance restart: role over 20 s", "%s", strings.Join(roles, " -> "))
	ok = resumeAll(k, prim, []*sqltest.Instance{p})
	d, synced2, last := sqltest.Poll(60*time.Second, synced(k.Env, prim, k.AG, p))
	k.Number("returned old primary after an instance restart: SYNCHRONIZED without re-seed", "%v %s after the restart (resume %v; %s)", synced2, (time.Since(start) - 0).Round(time.Second), ok, last)
	_ = d
	k.Step("returned old primary after its restart", p, prim)
}

// twoReplicaUnblock runs the design 3.6 variants U1 and U2 on a two-replica group whose promoted
// target cannot commit: U1 lowers REQUIRED to 0; if that is not enough, U2 removes the lost replica.
func twoReplicaUnblock(k *sqltest.Case, target, lost *sqltest.Instance, probeBase int64, forceAt time.Time) time.Duration {
	_ = k.RunWithin(target, "U1: REQUIRED=0 on the new primary (20 s bound)", SetRequiredSQL(k.AG, 0), 20*time.Second)
	pr := sqltest.ProbeWrite(target.Conn(), k.Database, probeBase+800_000, 20*time.Second)
	k.Number("U1 (REQUIRED 0): write", "%s", pr.String())
	if pr.OK {
		return time.Since(forceAt)
	}
	k.Step("U1 did not make the new primary writable", target, lost)
	_ = k.Run(target, "U2: REMOVE REPLICA ON the lost replica", externalCluster+
		fmt.Sprintf("ALTER AVAILABILITY GROUP %s REMOVE REPLICA ON %s;", quoteName(k.AG), quoteString(lost.Container)))
	pr = sqltest.ProbeWrite(target.Conn(), k.Database, probeBase+900_000, 20*time.Second)
	k.Number("U2 (REMOVE REPLICA): write", "%s", pr.String())
	if pr.OK {
		return time.Since(forceAt)
	}
	return 0
}

// primaryOf returns the member that reports PRIMARY when every other listed member is a
// connected, SYNCHRONIZED secondary of it, else nil.
func primaryOf(e *sqltest.Env, ag string, ins []*sqltest.Instance) *sqltest.Instance {
	for _, in := range ins {
		if roleOf(e, in, ag) != rolePRIMARY {
			continue
		}
		rest := []*sqltest.Instance{}
		for _, o := range ins {
			if o != in {
				rest = append(rest, o)
			}
		}
		if ok, _ := synced(e, in, ag, rest...)(); ok {
			return in
		}
	}
	return nil
}

// runT03 runs the three variants as subtests, so an incomplete variant ends only itself; a group
// that is not healthy afterwards is rebuilt for the next variant.
func runT03(t *testing.T, e *sqltest.Env, prefix, ag, database string, ins []*sqltest.Instance, build func(prim *sqltest.Instance)) {
	build(ins[0])
	for i, m := range []string{modeReachable, modeStopped, modeDisconnected} {
		p := primaryOf(e, ag, ins)
		if p == nil {
			e.Report.Note(t, prefix+" setup", "the group is not healthy before variant %c; rebuilding it", 'a'+i)
			build(ins[0])
			p = ins[0]
		}
		others := []*sqltest.Instance{}
		for _, in := range ins {
			if in != p {
				others = append(others, in)
			}
		}
		id := fmt.Sprintf("%s%c, old primary %s", prefix, 'a'+i, m)
		t.Run(fmt.Sprintf("variant-%c", 'a'+i), func(t *testing.T) {
			t03Variant(t, e, id, ag, database, m, p, others, int64(i+1)*10_000_000)
		})
	}
}

func TestSQLServerT03ThreeReplicas(t *testing.T) {
	e := sqltest.Load(t)
	if !e.Enterprise() {
		t.Skip("three replicas need Enterprise")
	}
	ins := e.Need(t, 3)
	const database = "OMS_ItestT03"
	ag := DefaultAGName(database)
	configureEndpoints(t, e.Instances)
	build := func(prim *sqltest.Instance) {
		order := []*sqltest.Instance{prim}
		for _, in := range ins {
			if in != prim {
				order = append(order, in)
			}
		}
		setup := e.NewCase(t, "T03 setup: three-replica group, REQUIRED = 1", ag, database, true)
		setupGroup(setup, order, 20, 1)
		setup.Observed("healthy three-replica group")
	}
	runT03(t, e, "T03 three replicas ", ag, database, ins, build)
}

func TestSQLServerT03TwoReplicas(t *testing.T) {
	e := sqltest.Load(t)
	ins := e.Need(t, 2)[:2]
	const database = "OMS_ItestT03two"
	ag := DefaultAGName(database)
	configureEndpoints(t, e.Instances)
	build := func(prim *sqltest.Instance) {
		sec := ins[0]
		if sec == prim {
			sec = ins[1]
		}
		setup := e.NewCase(t, fmt.Sprintf("T03-2 setup: two-replica group (%s), REQUIRED = 1", e.Edition), ag, database, true)
		setupGroup(setup, []*sqltest.Instance{prim, sec}, 20, 1)
		setup.Observed("healthy two-replica group")
	}
	runT03(t, e, fmt.Sprintf("T03-2 two replicas (%s) ", e.Edition), ag, database, ins, build)
}
