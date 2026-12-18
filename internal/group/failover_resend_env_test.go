package group

import (
	"testing"
	"time"
)

// Review of a895bdf, finding 1: the first FORCE has no effect; meanwhile the old primary b comes back as
// PRIMARY with a and c CONNECTED to it, but the operator cannot reach b. Does the StepPromote
// resend FORCE a while the peers report CONNECTED?
func TestEnvAutomaticFailoverNoResendWhilePeersConnected(t *testing.T) {
	h, ag := failoverHarness(t, true)
	h.setFake(func(c *fakeCluster) {
		c.byHost[ipB].down = true
		c.ignoreNext[kForce] = 1
		c.onExec = func(host, kind string) {
			if kind == kForce && host == ipA && c.byHost[ipB].down {
				c.byHost[ipB].down = false
				if c.opCut == nil {
					c.opCut = map[string]bool{}
				}
				c.opCut[ipB] = true
			}
		}
	})
	h.tick = time.Second
	for i := range 40 {
		h.reconcile("g")
		if i%5 == 0 {
			h.fake.write(ag, 5)
		}
	}
	g := h.group("g")
	h.fake.mu.Lock()
	var prim []string
	for host, m := range h.fake.byHost {
		if a := m.ags[ag]; a != nil && a.role == rolePRIMARY {
			prim = append(prim, host)
		}
	}
	h.fake.mu.Unlock()
	t.Logf("forces=%v primaries=%v recorded=%q transition=%+v phase=%s", h.forces(), prim, g.Status.Primary, g.Status.Transition, g.Status.Phase)
	if len(prim) > 1 {
		t.Errorf("two PRIMARY replicas after a FORCE resent while the peers were CONNECTED to the returned primary: %v (forces %v)", prim, h.forces())
	}
}
