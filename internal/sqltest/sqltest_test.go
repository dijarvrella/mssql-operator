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
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"
)

func TestErrNumberAndDescribe(t *testing.T) {
	cases := []struct {
		err  error
		num  int32
		desc string
	}{
		{nil, 0, "ok"},
		{errors.New("sql error 41104: Failover of the availability group failed"), 41104, "sql error 41104: Failover of the availability group failed"},
		{fmt.Errorf("wrapped: %w", context.DeadlineExceeded), -1, "timeout"},
		{errors.New("read tcp 1.2.3.4:5->6.7.8.9:1433: i/o timeout"), -1, "timeout"},
		{errors.New("dial tcp: connection refused"), -1, "connection failed"},
		{errors.New("sql error x: not a number"), -1, "sql error x: not a number"},
	}
	for _, c := range cases {
		if got := ErrNumber(c.err); got != c.num {
			t.Errorf("ErrNumber(%v) = %d, want %d", c.err, got, c.num)
		}
		if got := Describe(c.err); got != c.desc {
			t.Errorf("Describe(%v) = %q, want %q", c.err, got, c.desc)
		}
	}
}

func TestMemberViewRows(t *testing.T) {
	v := MemberView{Member: "b", Rows: []ReplicaRow{
		{Replica: "a", Role: "SECONDARY", SyncState: "NOT SYNCHRONIZING", Suspended: true, SuspendReason: "SUSPEND_FROM_PARTNER"},
		{Replica: "b", IsLocal: true, Role: "PRIMARY", SyncState: "SYNCHRONIZED"},
	}}
	if v.Local().Replica != "b" || v.Local().Role != "PRIMARY" {
		t.Fatalf("Local: %+v", v.Local())
	}
	if r := v.Row("a"); !r.Suspended || r.SuspendReason != "SUSPEND_FROM_PARTNER" {
		t.Fatalf("Row(a): %+v", r)
	}
	if r := v.Row("zz"); r.Replica != "" {
		t.Fatalf("Row of an unknown member must be empty: %+v", r)
	}
	e := &Env{Instances: []*Instance{{Member: "a", Container: "sqlop-itest-a-0"}}}
	if e.ByServer("SQLOP-ITEST-A-0") != "a" || e.ByServer("other") != "other" {
		t.Fatal("ByServer must map container names case-insensitively and pass unknown names through")
	}
}

func TestOutageIn(t *testing.T) {
	t0 := time.Date(2026, 11, 18, 4, 0, 0, 0, time.UTC)
	w := &Writer{
		acks: []Ack{{ID: 1, At: t0}, {ID: 2, At: t0.Add(100 * time.Millisecond)}, {ID: 5, At: t0.Add(7 * time.Second)}, {ID: 6, At: t0.Add(7100 * time.Millisecond)}},
		failures: []Failure{{ID: 3, At: t0.Add(time.Second), Err: "msg 988: x"}, {ID: 4, At: t0.Add(2 * time.Second), Err: "msg 988: x"},
			{ID: 9, At: t0.Add(time.Hour), Err: "outside"}},
	}
	o := w.OutageIn(t0, t0.Add(10*time.Second))
	if o.MaxGap != 6900*time.Millisecond || !o.GapFrom.Equal(t0.Add(100*time.Millisecond)) || !o.GapTo.Equal(t0.Add(7*time.Second)) {
		t.Fatalf("max gap %s from %s to %s", o.MaxGap, o.GapFrom, o.GapTo)
	}
	if o.Failed != 2 || o.ErrorCounts["msg 988: x"] != 2 {
		t.Fatalf("failures in the window: %d %v", o.Failed, o.ErrorCounts)
	}
	if got := w.OutageIn(t0.Add(time.Hour), t0.Add(2*time.Hour)); got.MaxGap != 0 || got.Failed != 1 {
		t.Fatalf("window without acks: %+v", got)
	}
}

func TestProbeResultString(t *testing.T) {
	ok := ProbeResult{OK: true, After: 1234 * time.Millisecond, Attempts: 2, Errors: map[string]int{"msg 988: x": 1}}
	if !strings.HasPrefix(ok.String(), "first write after 1.23s (2 attempts") {
		t.Fatalf("%q", ok.String())
	}
	no := ProbeResult{After: 3 * time.Second, Attempts: 9}
	if !strings.HasPrefix(no.String(), "no write accepted in 3s (9 attempts") {
		t.Fatalf("%q", no.String())
	}
}

func TestReportWritesEvidence(t *testing.T) {
	dir := t.TempDir()
	r := newReport(dir)
	views := []MemberView{
		{Member: "b", GroupPresent: true, LocalRole: "PRIMARY", Sequence: "8589934594", Required: "1", DBState: "ONLINE", Updateability: "READ_WRITE",
			Rows: []ReplicaRow{
				{Replica: "a", Role: "SECONDARY", Connected: "CONNECTED", SyncState: "NOT SYNCHRONIZING", Suspended: true, SuspendReason: "SUSPEND_FROM_PARTNER", LastHardened: "0"},
				{Replica: "b", IsLocal: true, Role: "PRIMARY", Connected: "CONNECTED", SyncState: "SYNCHRONIZED", LastHardened: "58000000592000001"},
			}},
		{Member: "a", Err: "connection failed"},
		{Member: "c", GroupPresent: false, DBState: "absent", Updateability: "NULL"},
	}
	r.Step(t, "T|1", "after FORCE | promotion", views)
	r.Result(t, "T|1", Fail, "two | words", map[string]string{"k": "v|w"})
	sum, err := os.ReadFile(filepath.Join(dir, "summary.md"))
	if err != nil {
		t.Fatal(err)
	}
	s := string(sum)
	for _, want := range []string{
		`### T|1`,
		`**after FORCE \| promotion**`,
		"| a | - | unreadable: connection failed |",
		"| b | a | SECONDARY |  | CONNECTED | NOT SYNCHRONIZING |  | yes SUSPEND_FROM_PARTNER | 0 |",
		"| b | b (self) | PRIMARY |",
		"| c | - | no group |",
		`**Result: FAIL** - two \| words`,
	} {
		if !strings.Contains(s, want) {
			t.Errorf("summary.md lacks %q:\n%s", want, s)
		}
	}
	res, _ := os.ReadFile(filepath.Join(dir, "results.md"))
	if !strings.Contains(string(res), `| T|1 | FAIL | two \| words | k: v\|w |`) {
		t.Errorf("results.md: %q", res)
	}
	raw, _ := os.ReadFile(filepath.Join(dir, "results.jsonl"))
	var row map[string]any
	if err := json.Unmarshal([]byte(strings.TrimSpace(string(raw))), &row); err != nil || row["result"] != "FAIL" || row["case"] != "T|1" {
		t.Errorf("results.jsonl: %s (%v)", raw, err)
	}
	ev, _ := os.ReadFile(filepath.Join(dir, "evidence.jsonl"))
	if n := strings.Count(string(ev), "\n"); n != 2 {
		t.Errorf("evidence.jsonl has %d lines, want 2", n)
	}
}

func TestCaseResultsAreFinalOnce(t *testing.T) {
	dir := t.TempDir()
	e := &Env{Report: newReport(dir)}
	t.Run("inner", func(t *testing.T) {
		c := e.NewCase(t, "X1", "", "", false)
		c.ExpectedFailure("issue #1", "known")
		c.Pass("must not overwrite the expected failure")
	})
	raw, _ := os.ReadFile(filepath.Join(dir, "results.jsonl"))
	if strings.Count(string(raw), "\n") != 1 || !strings.Contains(string(raw), `"result":"XFAIL"`) {
		t.Fatalf("one XFAIL result expected: %s", raw)
	}
}

func TestBeforeFinishAndData(t *testing.T) {
	dir := t.TempDir()
	e := &Env{Report: newReport(dir)}
	t.Run("inner", func(t *testing.T) {
		c := e.NewCase(t, "X2", "", "", false)
		calls := 0
		c.BeforeFinish = func() { calls++; c.Number("writer: acknowledged", "%d", 7) }
		c.Data("capture", "one capture", map[string]any{"moment": "before the move"})
		c.Pass("ok")
		c.Pass("again: no second result, no second BeforeFinish")
		if calls != 1 {
			t.Errorf("BeforeFinish ran %d times, want 1", calls)
		}
	})
	raw, _ := os.ReadFile(filepath.Join(dir, "results.jsonl"))
	if !strings.Contains(string(raw), `"writer: acknowledged":"7"`) {
		t.Errorf("the result lacks the number recorded by BeforeFinish: %s", raw)
	}
	ev, _ := os.ReadFile(filepath.Join(dir, "evidence.jsonl"))
	if !strings.Contains(string(ev), `"kind":"capture"`) || !strings.Contains(string(ev), `"moment":"before the move"`) {
		t.Errorf("evidence.jsonl lacks the capture: %s", ev)
	}
}

func TestIsShortID(t *testing.T) {
	if !isShortID("0123456789ab") || isShortID("sqlop-itest-a") || isShortID("0123456789AB") {
		t.Fatal("isShortID")
	}
}

func TestGuardServerName(t *testing.T) {
	for _, ok := range []string{"sqlop-itest-a-0", "SQLOP-ITEST-B-0", "sqlop-itest-old-0", "sqlop-itest-production-a-0"} {
		if err := CheckServerName(ok); err != nil {
			t.Errorf("%q must be accepted: %v", ok, err)
		}
	}
	for _, bad := range []string{"", "mssql-0", "sqlop-tier1-a-0", "oms-ag-0", "prod03", "itest-sqlop-a-0", "sqlop-itestX"} {
		err := CheckServerName(bad)
		if err == nil || !strings.Contains(err.Error(), "refusing to run") || !strings.Contains(err.Error(), TestServerPrefix) {
			t.Errorf("%q must be refused with a reason: %v", bad, err)
		}
	}
}

func TestGuardContainerName(t *testing.T) {
	if err := CheckContainerName("sqlop-itest-c-0"); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{"sqlop-old-0", "sql-ag-0", "SQLOP-ITEST-A-0", ""} {
		if err := CheckContainerName(bad); err == nil {
			t.Errorf("container %q must be refused", bad)
		}
	}
}

func TestGuardDockerEndpoint(t *testing.T) {
	type env struct{ actions, runnerEnv bool }
	all := []env{{false, false}, {true, false}, {false, true}, {true, true}}
	for _, e := range all {
		for _, ok := range []string{"", "unix:///var/run/docker.sock"} {
			if err := CheckDockerEndpoint(ok, e.actions, e.runnerEnv); err != nil {
				t.Errorf("%q must be accepted (%+v): %v", ok, e, err)
			}
		}
		for _, bad := range []string{"tcp://10.0.0.5:2376", "tcp://127.0.0.1:2375", "ssh://admin@prod-host", "npipe:////./pipe/docker_engine", "unknown (docker: not found)"} {
			if err := CheckDockerEndpoint(bad, e.actions, e.runnerEnv); err == nil || !strings.Contains(err.Error(), "refusing to run") {
				t.Errorf("%q must always be refused (%+v): %v", bad, e, err)
			}
		}
		other := "unix:///Users/x/.colima/default/docker.sock"
		err := CheckDockerEndpoint(other, e.actions, e.runnerEnv)
		if e.actions && e.runnerEnv {
			if err != nil {
				t.Errorf("%q must be accepted on a GitHub Actions runner: %v", other, err)
			}
		} else if err == nil || !strings.Contains(err.Error(), "refusing to run") {
			t.Errorf("%q must be refused unless GITHUB_ACTIONS=true and RUNNER_ENVIRONMENT are both set (%+v): %v", other, e, err)
		}
	}
}

// TestNoHostAccessFlags: no test container may be started privileged, with a host mount, the host
// network or the host PID namespace. The jobs run in a privileged Docker sidecar on CI nodes shared
// with other builds (docs/ci-runners.md); a container with any of these could reach the node.
func TestNoHostAccessFlags(t *testing.T) {
	root := filepath.Join("..", "..")
	globs := []string{".github/workflows/*.yml", ".github/workflows/*.yaml", "internal/sqltest/*.go", "internal/*/sqlserver_*_test.go",
		"hack/*.sh", "*.sh", "test/*.sh", "testing/*.sh"}
	files := make([]string, 0, 64)
	for _, g := range globs {
		m, err := filepath.Glob(filepath.Join(root, g))
		if err != nil {
			t.Fatal(err)
		}
		files = append(files, m...)
	}
	forbidden := []*regexp.Regexp{
		regexp.MustCompile(`--privileged`),
		regexp.MustCompile(`--(network|net)[ =]+"?host\b`),
		regexp.MustCompile(`--pid[ =]+"?host\b`),
		regexp.MustCompile(`"--(network|net|pid)",\s*"host"`),
		regexp.MustCompile(`(^|\s|")(-v|--volume)[ =]+"?/`),
		regexp.MustCompile(`"(-v|--volume)",\s*"/`),
		regexp.MustCompile(`--mount[ =]+"?[^ ]*type=bind`),
	}
	if len(files) < 3 {
		t.Fatalf("found only %d files to check: %v", len(files), files)
	}
	for _, f := range files {
		if strings.HasSuffix(f, "sqltest_test.go") {
			continue // this file names the flags
		}
		raw, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		for i, line := range strings.Split(string(raw), "\n") {
			for _, re := range forbidden {
				if re.MatchString(line) {
					t.Errorf("%s:%d: a container must not get host access (%s): %s", f, i+1, re, strings.TrimSpace(line))
				}
			}
		}
	}
}
