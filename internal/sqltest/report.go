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
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
)

// Result kinds. PASS and FAIL judge the operator's own code; OBSERVATION records what SQL Server
// did and never fails the job; INCOMPLETE means the case could not run to the end (the reason is
// recorded).
const (
	Pass        = "PASS"
	Fail        = "FAIL"
	Observation = "OBSERVATION"
	Incomplete  = "INCOMPLETE"
	// ExpectedFail is a failure of the operator's code that is known and tracked in an issue; it
	// does not fail the job. ExpectedFailPassed means the known failure did NOT happen: the job
	// fails so the marker is removed when the fix lands.
	ExpectedFail       = "XFAIL"
	ExpectedFailPassed = "XPASS"
)

// Report writes the evidence: "SQLOP-EVIDENCE {json}" log lines, evidence.jsonl, results.jsonl
// and summary.md (markdown, per case: notes, statements and DMV tables) in the report directory.
type Report struct {
	mu    sync.Mutex
	dir   string
	cases map[string]bool
}

func newReport(dir string) *Report { return &Report{dir: dir, cases: map[string]bool{}} }

func (r *Report) appendFile(name, text string) {
	if r.dir == "" {
		return
	}
	f, err := os.OpenFile(filepath.Join(r.dir, name), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
	if err != nil {
		return
	}
	defer func() { _ = f.Close() }()
	_, _ = f.WriteString(text)
}

func (r *Report) evidence(t testing.TB, kind, caseID string, payload map[string]any) {
	payload["kind"] = kind
	payload["case"] = caseID
	payload["at"] = time.Now().UTC().Format(time.RFC3339Nano)
	b, _ := json.Marshal(payload)
	t.Logf("SQLOP-EVIDENCE %s", b)
	r.appendFile("evidence.jsonl", string(b)+"\n")
}

// header starts the case's section in summary.md once. Callers hold r.mu.
func (r *Report) header(caseID string) {
	if r.cases[caseID] {
		return
	}
	r.cases[caseID] = true
	r.appendFile("summary.md", fmt.Sprintf("\n### %s\n\n", caseID))
}

// Note records a free-text finding of a case.
func (r *Report) Note(t testing.TB, caseID, format string, args ...any) {
	t.Helper()
	msg := fmt.Sprintf(format, args...)
	r.mu.Lock()
	defer r.mu.Unlock()
	r.header(caseID)
	r.evidence(t, "note", caseID, map[string]any{"text": msg})
	r.appendFile("summary.md", "- "+mdEscape(msg)+"\n")
}

// Data records structured evidence of a case: payload as one SQLOP-EVIDENCE line of the given
// kind, and summary as one line of the case's section in summary.md.
func (r *Report) Data(t testing.TB, caseID, kind, summary string, payload map[string]any) {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	r.header(caseID)
	if payload == nil {
		payload = map[string]any{}
	}
	r.evidence(t, kind, caseID, payload)
	if summary != "" {
		r.appendFile("summary.md", "- "+mdEscape(summary)+"\n")
	}
}

// Statement records one statement sent to a member, its duration and its outcome.
func (r *Report) Statement(t testing.TB, caseID, member, what string, d time.Duration, err error) {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	r.header(caseID)
	r.evidence(t, "statement", caseID, map[string]any{"member": member, "statement": what,
		"durationMs": d.Milliseconds(), "errorNumber": ErrNumber(err), "outcome": Describe(err)})
	r.appendFile("summary.md", fmt.Sprintf("- `%s` on **%s**: %s in %s\n", what, member, mdEscape(Describe(err)), d.Round(time.Millisecond)))
}

// Step records every member's view of the group at one step, as one table.
func (r *Report) Step(t testing.TB, caseID, step string, views []MemberView) {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	r.header(caseID)
	r.evidence(t, "step", caseID, map[string]any{"step": step, "views": views})
	var b strings.Builder
	fmt.Fprintf(&b, "\n**%s** (%s)\n\n", mdEscape(step), time.Now().UTC().Format("15:04:05.000"))
	b.WriteString("| seen on | replica | role | operational | connected | sync state | health | susp | last_hardened_lsn | end_of_log_lsn | last_commit_lsn | seq | REQ | database |\n")
	b.WriteString("|---|---|---|---|---|---|---|---|---|---|---|---|---|---|\n")
	sort.SliceStable(views, func(i, j int) bool { return views[i].Member < views[j].Member })
	for _, v := range views {
		switch {
		case v.Err != "":
			fmt.Fprintf(&b, "| %s | - | unreadable: %s | | | | | | | | | | | |\n", v.Member, mdEscape(v.Err))
			continue
		case !v.GroupPresent:
			fmt.Fprintf(&b, "| %s | - | no group | | | | | | | | | | | %s/%s |\n", v.Member, v.DBState, v.Updateability)
			continue
		}
		for _, row := range v.Rows {
			if !row.IsLocal && v.LocalRole != "PRIMARY" && row.Role == "NULL" && row.SyncState == "NULL" {
				continue // a secondary has no live state for other replicas
			}
			who := row.Replica
			if row.IsLocal {
				who += " (self)"
			}
			susp := ""
			if row.Suspended {
				susp = "yes " + row.SuspendReason
			}
			fmt.Fprintf(&b, "| %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s/%s |\n",
				v.Member, who, row.Role, row.OpState, row.Connected, row.SyncState, row.Health, susp,
				row.LastHardened, row.EndOfLog, row.LastCommit, v.Sequence, v.Required, v.DBState, v.Updateability)
		}
	}
	r.appendFile("summary.md", b.String())
}

// Seeding records the seeding DMV rows of each member.
func (r *Report) Seeding(t testing.TB, caseID, step string, perMember map[string][2][]SeedingRow, errs map[string]string) {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	r.header(caseID)
	r.evidence(t, "seeding", caseID, map[string]any{"step": step, "rows": perMember, "errors": errs})
	var b strings.Builder
	fmt.Fprintf(&b, "\n**%s: seeding DMVs**\n\n", mdEscape(step))
	b.WriteString("| member | view | row |\n|---|---|---|\n")
	members := make([]string, 0, len(perMember)+len(errs))
	for m := range perMember {
		members = append(members, m)
	}
	for m := range errs {
		if _, ok := perMember[m]; !ok {
			members = append(members, m)
		}
	}
	sort.Strings(members)
	for _, m := range members {
		if e := errs[m]; e != "" {
			fmt.Fprintf(&b, "| %s | error | %s |\n", m, mdEscape(e))
		}
		for i, view := range []string{"dm_hadr_automatic_seeding", "dm_hadr_physical_seeding_stats"} {
			for _, row := range perMember[m][i] {
				keys := make([]string, 0, len(row))
				for k := range row {
					keys = append(keys, k)
				}
				sort.Strings(keys)
				parts := make([]string, 0, len(keys))
				for _, k := range keys {
					parts = append(parts, k+"="+row[k])
				}
				fmt.Fprintf(&b, "| %s | %s | %s |\n", m, view, mdEscape(strings.Join(parts, ", ")))
			}
		}
	}
	r.appendFile("summary.md", b.String())
}

// Result records the outcome of a case. numbers holds the key measurements.
func (r *Report) Result(t testing.TB, caseID, kind, summary string, numbers map[string]string) {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	payload := map[string]any{"result": kind, "summary": summary, "numbers": numbers}
	r.evidence(t, "result", caseID, payload)
	b, _ := json.Marshal(map[string]any{"case": caseID, "result": kind, "summary": summary, "numbers": numbers})
	r.appendFile("results.jsonl", string(b)+"\n")
	keys := make([]string, 0, len(numbers))
	for k := range numbers {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, k+": "+numbers[k])
	}
	r.appendFile("results.md", fmt.Sprintf("| %s | %s | %s | %s |\n", caseID, kind, mdEscape(summary), mdEscape(strings.Join(parts, "; "))))
	r.header(caseID)
	r.appendFile("summary.md", fmt.Sprintf("\n**Result: %s** - %s\n", kind, mdEscape(summary)))
}

func mdEscape(s string) string {
	s = strings.ReplaceAll(s, "|", "\\|")
	return strings.ReplaceAll(s, "\n", " ")
}
