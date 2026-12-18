package group

import (
	"slices"
	"testing"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
)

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
