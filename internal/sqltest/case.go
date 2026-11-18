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

package sqltest

import (
	"fmt"
	"testing"
	"time"
)

// Case is one evidence case of a test: it names the rows it writes and carries the group and
// database it observes.
type Case struct {
	T        testing.TB
	Env      *Env
	ID       string
	AG       string
	Database string
	// Observation cases never fail the test: a harness problem ends them as INCOMPLETE.
	Observation bool
	numbers     map[string]string
	done        bool
	// BeforeFinish runs once, just before the case's result is written (whichever way it ends:
	// pass, failure, Stop), so numbers it records (a writer's summary) are always in the result.
	BeforeFinish func()
}

// NewCase starts a case.
func (e *Env) NewCase(t testing.TB, id, ag, database string, observation bool) *Case {
	c := &Case{T: t, Env: e, ID: id, AG: ag, Database: database, Observation: observation, numbers: map[string]string{}}
	if observation {
		e.Report.Note(t, id, "OBSERVATION case: records what SQL Server does; it does not fail the job")
	}
	t.Cleanup(func() {
		switch {
		case c.done:
		case t.Failed() && !observation:
			c.finish(Fail, "the test failed before the case recorded a result (see the log)")
		default:
			c.finish(Incomplete, "the case ended without a result (see the log)")
		}
	})
	return c
}

// Step records every member's view of the case's group.
func (c *Case) Step(step string, ins ...*Instance) []MemberView {
	c.T.Helper()
	v := c.Env.ObserveAll(c.AG, c.Database, ins...)
	c.Env.Report.Step(c.T, c.ID, step, v)
	return v
}

// Note records a finding.
func (c *Case) Note(format string, args ...any) {
	c.T.Helper()
	c.Env.Report.Note(c.T, c.ID, format, args...)
}

// Number records a key measurement for the result row.
func (c *Case) Number(k, format string, args ...any) {
	c.numbers[k] = fmt.Sprintf(format, args...)
}

// Run sends a batch to a member (master unless database is set), records it and returns the error.
func (c *Case) Run(in *Instance, what, batch string) error {
	c.T.Helper()
	d, err := ExecTimed(in.Conn(), "master", batch, 90*time.Second)
	c.Env.Report.Statement(c.T, c.ID, in.Member, what, d, err)
	return err
}

// RunWithin is Run with its own timeout (for statements that may block, such as REQUIRED changes
// on a primary without synchronized partners).
func (c *Case) RunWithin(in *Instance, what, batch string, timeout time.Duration) error {
	c.T.Helper()
	d, err := ExecTimed(in.Conn(), "master", batch, timeout)
	c.Env.Report.Statement(c.T, c.ID, in.Member, what, d, err)
	return err
}

// RunIn sends a batch in a database.
func (c *Case) RunIn(in *Instance, database, what, batch string) error {
	c.T.Helper()
	d, err := ExecTimed(in.Conn(), database, batch, 90*time.Second)
	c.Env.Report.Statement(c.T, c.ID, in.Member, what, d, err)
	return err
}

// Must is Run that ends the case when the statement fails (harness or operator-code failure).
func (c *Case) Must(in *Instance, what, batch string) {
	c.T.Helper()
	if err := c.Run(in, what, batch); err != nil {
		c.Stop(fmt.Sprintf("%s on %s failed: %s", what, in.Member, Describe(err)))
	}
}

// WaitFor polls cond until it holds; on timeout the case stops.
func (c *Case) WaitFor(what string, timeout time.Duration, cond func() (bool, string)) time.Duration {
	c.T.Helper()
	d, ok, last := Poll(timeout, cond)
	if !ok {
		c.Stop(fmt.Sprintf("%s: not reached in %s; last state: %s", what, timeout, last))
	}
	c.Note("%s after %s (%s)", what, d.Round(time.Millisecond), last)
	return d
}

// Poll polls cond every 500 ms until it holds or the timeout passes.
func Poll(timeout time.Duration, cond func() (bool, string)) (time.Duration, bool, string) {
	start := time.Now()
	last := ""
	for {
		ok, state := cond()
		last = state
		if ok {
			return time.Since(start), true, last
		}
		if time.Since(start) > timeout {
			return time.Since(start), false, last
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// Stop ends the case early: FAIL for an operator-code case, INCOMPLETE for an observation.
func (c *Case) Stop(reason string) {
	c.T.Helper()
	if c.Observation {
		c.finish(Incomplete, reason)
		c.T.Skip("observation incomplete: " + reason)
	}
	c.finish(Fail, reason)
	c.T.Fatal(reason)
}

// Pass ends an operator-code case successfully.
func (c *Case) Pass(summary string) { c.T.Helper(); c.finish(Pass, summary) }

// Failf records a failure of an operator-code case and fails the test (it continues).
func (c *Case) Failf(format string, args ...any) {
	c.T.Helper()
	msg := fmt.Sprintf(format, args...)
	c.finish(Fail, msg)
	c.T.Error(msg)
}

// ExpectedFailure ends an operator-code case whose failure is known and tracked (issue): XFAIL,
// the test passes.
func (c *Case) ExpectedFailure(issue, summary string) {
	c.T.Helper()
	c.finish(ExpectedFail, "known defect, "+issue+": "+summary)
	c.T.Logf("XFAIL (%s): %s", issue, summary)
}

// UnexpectedPass ends an operator-code case whose known failure did not happen: XPASS, the test
// fails so the expected-failure marker is removed.
func (c *Case) UnexpectedPass(issue, summary string) {
	c.T.Helper()
	msg := "the known defect of " + issue + " did not occur (" + summary + "); remove the expected-failure marker"
	c.finish(ExpectedFailPassed, msg)
	c.T.Error(msg)
}

// Observed ends an observation case.
func (c *Case) Observed(summary string) { c.T.Helper(); c.finish(Observation, summary) }

func (c *Case) finish(kind, summary string) {
	if c.done {
		return
	}
	c.done = true
	if c.BeforeFinish != nil {
		c.BeforeFinish()
	}
	c.Env.Report.Result(c.T, c.ID, kind, summary, c.numbers)
}

// Data records structured evidence of a case (one SQLOP-EVIDENCE line of the given kind and a
// one-line entry in the summary). Safe from several goroutines while the test runs.
func (c *Case) Data(kind, summary string, payload map[string]any) {
	c.T.Helper()
	c.Env.Report.Data(c.T, c.ID, kind, summary, payload)
}
