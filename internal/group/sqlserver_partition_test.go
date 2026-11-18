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

// PP (OBSERVATION): a partial partition. Three replicas a (primary), b, c, REQUIRED 1; only the
// path a <-> b is cut (host iptables rules on the peer network), a <-> c stays up, so a keeps
// committing with c. A writer commits one row per transaction on a throughout. The cases decide
// what fence a failover controller needs before promoting when it cannot reach the primary.

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/dijarvrella/mssql-operator/internal/sqltest"
)

type ppCase struct {
	id string
	// fence runs on c before the promotion; "" means none.
	fence string
	// promoteHigher promotes the secondary with the higher own last_hardened_lsn instead of b.
	promoteHigher bool
}

func TestSQLServerPartialPartition(t *testing.T) {
	e := sqltest.Load(t)
	if !e.Enterprise() {
		t.Skip("three replicas need Enterprise")
	}
	ins := e.Need(t, 3)
	configureEndpoints(t, e.Instances)
	cases := []ppCase{
		{id: "PP1/PP3 a<->b cut, promote b while c still serves a (no fence; the operator reaches only b)"},
		{id: "PP2 a<->b cut, SUSPEND on c first, promote the more advanced of b and c", fence: "suspend", promoteHigher: true},
		{id: "PP4a a<->b cut, SET (ROLE = SECONDARY) on c first (live primary), promote the more advanced", fence: "setrole", promoteHigher: true},
		{id: "PP4b a<->b cut, OFFLINE on c first (live primary), promote the more advanced", fence: "offline", promoteHigher: true},
	}
	for n, c := range cases {
		t.Run(fmt.Sprintf("pp-%d", n+1), func(t *testing.T) { partitionCase(t, e, ins, c, n+1) })
	}
}

func partitionCase(t *testing.T, e *sqltest.Env, ins []*sqltest.Instance, c ppCase, n int) {
	a, b, cc := ins[0], ins[1], ins[2]
	database := fmt.Sprintf("OMS_ItestPP%d", n)
	ag := DefaultAGName(database)
	k := e.NewCase(t, c.id, ag, database, true)
	for _, in := range ins {
		in.Heal(t)
	}
	setupGroup(k, ins, 0, 1)
	w := sqltest.NewWriter(database, 0, func() (sqltest.Conn, bool) { return a.Conn(), true })
	w.Timeout = 2 * time.Second
	w.Start()
	defer w.Stop()
	time.Sleep(3 * time.Second)

	cutAt := time.Now()
	restore, err := sqltest.Block(a, b)
	if err != nil {
		k.Stop("cannot cut a <-> b: " + err.Error())
	}
	t.Cleanup(restore)
	k.Note("a <-> b cut on the peer network (iptables DOCKER-USER DROP both ways); a <-> c and b <-> c up")
	time.Sleep(12 * time.Second)
	v := k.Step("+12 s after the a <-> b cut", ins...)
	for _, x := range v {
		if x.Member == "a" {
			k.Number("a's view after the cut", "b %s/%s, c %s/%s", x.Row("b").Connected, x.Row("b").SyncState, x.Row("c").Connected, x.Row("c").SyncState)
			if x.Row("b").Connected == connCONNECTED {
				// Run 44241585296: without br_netfilter the host rules never saw the bridged
				// traffic; the results would describe an uncut group.
				k.Stop("the a <-> b cut did not take effect (a still sees b CONNECTED)")
			}
		}
	}
	acksIn := func(from, to time.Time) int {
		n := 0
		for _, x := range w.Acks() {
			if x.At.After(from) && x.At.Before(to) {
				n++
			}
		}
		return n
	}
	k.Number("writes a acknowledged in the 12 s after the cut", "%d", acksIn(cutAt, time.Now()))

	var fenceAt time.Time
	if c.fence != "" {
		fenceAt = time.Now()
		var err error
		switch c.fence {
		case "suspend":
			err = k.Run(cc, "fence: ALTER DATABASE SET HADR SUSPEND on c", fmt.Sprintf("ALTER DATABASE %s SET HADR SUSPEND;", quoteName(database)))
		case "setrole":
			err = k.Run(cc, "fence: SET (ROLE = SECONDARY) on c (its primary a is alive)", SetRoleSecondarySQL(ag))
		case "offline":
			err = k.Run(cc, "fence: OFFLINE on c (a secondary)", OfflineSQL(ag))
		}
		k.Number("fence statement on c", "%s", sqltest.Describe(err))
		d, stopped, last := sqltest.Poll(20*time.Second, func() (bool, string) {
			r := e.Observe(a, ag, database).Row("c")
			return r.SyncState != stateSYNCED || r.Suspended, fmt.Sprintf("a sees c %s/%s suspended=%v", r.Connected, r.SyncState, r.Suspended)
		})
		k.Number("a sees c no longer SYNCHRONIZED", "%v after %s (%s)", stopped, d.Round(time.Millisecond), last)
		time.Sleep(5 * time.Second)
		var lastAck time.Time
		for _, x := range w.Acks() {
			if x.At.After(fenceAt) {
				lastAck = x.At
			}
		}
		if lastAck.IsZero() {
			k.Number("a's last acknowledged write after the fence", "none")
		} else {
			k.Number("a's last acknowledged write after the fence", "fence%+.2fs (%d acks after the fence)", lastAck.Sub(fenceAt).Seconds(), acksIn(fenceAt, time.Now()))
		}
		k.Step("5 s after the fence on c", ins...)
	}

	target, other := b, cc
	if c.promoteHigher {
		lb := e.Observe(b, ag, database).Local().LastHardened
		lc := e.Observe(cc, ag, database).Local().LastHardened
		k.Note("own last_hardened_lsn: b=%s c=%s", lb, lc)
		if lb != "NULL" && lc != "NULL" && CompareLSN(lc, lb) > 0 {
			target, other = cc, b
		}
	}
	promoteAt := time.Now()
	errF := k.Run(target, "FORCE_FAILOVER_ALLOW_DATA_LOSS on "+target.Member, ForceFailoverSQL(ag))
	k.Number("promoted", "%s (%s)", target.Member, sqltest.Describe(errF))
	_ = k.Run(other, "SET (ROLE = SECONDARY) on the other secondary", SetRoleSecondarySQL(ag))
	time.Sleep(5 * time.Second)
	_ = k.Run(other, "RESUME on the other secondary", UnguardedResumeSQL(database))
	time.Sleep(10 * time.Second)
	k.Step("15 s after the promotion, a still cut from b", ins...)
	k.Number("writes a acknowledged after the promotion (cut still in place)", "%d", acksIn(promoteAt, time.Now()))
	restore()
	time.Sleep(5 * time.Second)
	w.Stop()

	var after []sqltest.Ack
	for _, x := range w.Acks() {
		if x.At.After(cutAt) {
			after = append(after, x)
		}
	}
	// Leave it clean first: demote a if it is still PRIMARY, so the new primary has a synchronized
	// secondary again and its ledger can be read (msg 988 refuses even reads until then).
	if roleOf(e, a, ag) == rolePRIMARY {
		_ = k.Run(a, "recovery: OFFLINE on a", OfflineSQL(ag))
		time.Sleep(16 * time.Second)
		_ = k.Run(a, "recovery: SET (ROLE = SECONDARY) on a", SetRoleSecondarySQL(ag))
		time.Sleep(5 * time.Second)
		_ = k.Run(a, "recovery: RESUME on a", UnguardedResumeSQL(database))
	}
	resumeAll(k, target, []*sqltest.Instance{a, other})
	var missing []int64
	var errM error
	sqltest.Poll(60*time.Second, func() (bool, string) {
		missing, _, errM = sqltest.Missing(target.Conn(), database, after)
		return errM == nil, sqltest.Describe(errM)
	})
	k.Number("writes a acknowledged after the cut", "%d", len(after))
	k.Number("of those MISSING on the new primary "+target.Member+" (acknowledged and lost)", "%d (%s)", len(missing), sqltest.Describe(errM))
	if len(missing) > 0 {
		first, last := time.Time{}, time.Time{}
		ids := map[int64]bool{}
		for _, m := range missing {
			ids[m] = true
		}
		for _, x := range after {
			if ids[x.ID] {
				if first.IsZero() {
					first = x.At
				}
				last = x.At
			}
		}
		k.Number("lost writes were acknowledged between", "cut%+.2fs and cut%+.2fs (promotion at cut%+.2fs)", first.Sub(cutAt).Seconds(), last.Sub(cutAt).Seconds(), promoteAt.Sub(cutAt).Seconds())
	}
	errs := map[string]int{}
	for _, f := range w.Failures() {
		if f.At.After(cutAt) {
			errs[f.Err]++
		}
	}
	k.Number("writer errors after the cut", "%v", errs)
	k.Step("end", ins...)
	k.Observed(fmt.Sprintf("fence %q, promoted %s: %d acknowledged after the cut, %d lost; %s", c.fence, target.Member, len(after), len(missing),
		strings.TrimSpace(fmt.Sprint(errs))))
}
