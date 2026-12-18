package group

import (
	"slices"
	"testing"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
)

// Review of 54340ff, finding 2: FORCE takes effect on the target a, a cannot be read right after
// it, and the paused old primary b comes back still PRIMARY. The failover must not end with b
// (that threw away the record that proves a legitimate and left two primaries a person had to
// sort out); once a is read PRIMARY again, the recorded failover proves a, b is taken out and the
// address goes to a.
func TestEnvAutomaticFailoverOldPrimaryReturnsAfterForce(t *testing.T) {
	h, ag := failoverHarness(t, true)
	fired := false
	h.setFake(func(c *fakeCluster) {
		c.byHost[ipB].down = true
		c.onExec = func(host, k string) {
			if host == ipA && k == kForce && !fired {
				fired = true
				if c.opCut == nil {
					c.opCut = map[string]bool{}
				}
				c.opCut[ipA] = true        // the target's next reads fail
				c.byHost[ipB].down = false // the paused old primary resumes, still PRIMARY
			}
		}
	})
	g := h.runFor(40, func(g *sqlv1alpha1.SQLDatabaseGroup) bool { return fired && g.Status.Transition == nil })
	if !fired {
		t.Fatalf("setup: FORCE never went to a; forces %v", h.forces())
	}
	if tr := g.Status.Transition; tr == nil || tr.Kind != KindFailover || tr.To != "a" {
		t.Fatalf("the failover ended while a could not be read and b was back as PRIMARY: transition %+v, move %+v", tr, cond(g, CondMove))
	}
	if m := cond(g, CondMove); m != nil && m.Reason == ReasonMoveAborted {
		t.Fatalf("the failover was closed out to the returned old primary: %+v", m)
	}
	if a := addresses(h.slice("g")); len(a) != 0 {
		t.Fatalf("address %v while two members may be PRIMARY", a)
	}
	h.setFake(func(c *fakeCluster) { c.opCut[ipA] = false })
	g = h.runFor(40, func(g *sqlv1alpha1.SQLDatabaseGroup) bool {
		return g.Status.Transition == nil && slices.Equal(addresses(h.slice("g")), []string{ipA})
	})
	if g.Status.Primary != "a" || g.Status.Transition != nil {
		t.Fatalf("a readable again: primary %q transition %+v blocked %+v", g.Status.Primary, g.Status.Transition, cond(g, CondBlocked))
	}
	if b := cond(g, CondBlocked); b != nil && b.Status == "True" {
		t.Fatalf("blocked: %+v", b)
	}
	if a := addresses(h.slice("g")); !slices.Equal(a, []string{ipA}) {
		t.Fatalf("address %v, want a's", a)
	}
	h.fake.mu.Lock()
	role := h.fake.byHost[ipB].ags[ag].role
	h.fake.mu.Unlock()
	if role == rolePRIMARY {
		t.Fatalf("the returned old primary b is still PRIMARY")
	}
}

// Review of 54340ff, finding 1: during the failover's resynchronization (old primary b still
// away), c joins the new primary a, receives a's new log (its own LSN passes the fork) and is then
// suspended again. The fork check must not hold c back: that log is a's, and without c the new
// primary refuses every commit (REQUIRED 1) until a person acts.
func TestEnvAutomaticFailoverRejoinedMemberBeyondForkResumes(t *testing.T) {
	h, ag := failoverHarness(t, true)
	h.setFake(func(c *fakeCluster) { c.byHost[ipB].down = true })
	g := h.runFor(120, func(g *sqlv1alpha1.SQLDatabaseGroup) bool {
		if g.Status.Primary != "a" || g.Status.Transition == nil {
			return false
		}
		if !slices.Contains(h.fake.kinds(ipC), kResume) {
			return false
		}
		for _, rm := range g.Status.Resync {
			if rm.Member == "c" {
				return false
			}
		}
		h.fake.mu.Lock()
		defer h.fake.mu.Unlock()
		cc := h.fake.byHost[ipC].ags[ag]
		return cc.role == roleSECONDARY && !cc.suspended && !cc.recovering(h.fake.clock())
	})
	if g.Status.Primary != "a" || g.Status.Transition == nil {
		t.Fatalf("setup: primary %q transition %+v", g.Status.Primary, g.Status.Transition)
	}
	h.fake.write(ag, 20) // c receives the new primary's log, past the fork
	h.setFake(func(c *fakeCluster) { c.byHost[ipC].ags[ag].suspended = true })
	resumed := false
	for i := 0; i < 60 && !resumed; i++ {
		h.runFor(1, nil)
		h.fake.mu.Lock()
		resumed = !h.fake.byHost[ipC].ags[ag].suspended
		h.fake.mu.Unlock()
	}
	g = h.group("g")
	if !resumed {
		t.Fatalf("c, joined to a and beyond the fork with a's log, was never resumed: statements %v, move %+v", h.fake.kinds(ipC), cond(g, CondMove))
	}
	if err := h.fake.tryWrite(ag); err != nil {
		t.Fatalf("write on a after c resumed: %v", err)
	}
}
