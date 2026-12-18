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

package health

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"regexp"
	"strings"
	"testing"
)

// statements splits a batch; the batches hold no string literal or comment with a semicolon.
func statements(batch string) []string {
	var out []string
	for s := range strings.SplitSeq(batch, ";") {
		if s = strings.TrimSpace(s); s != "" {
			out = append(out, s)
		}
	}
	return out
}

var (
	// The session settings a batch may start with. Anything else that is not a SELECT is refused.
	allowedSet = regexp.MustCompile(`^SET (NOCOUNT ON|XACT_ABORT ON|DEADLOCK_PRIORITY LOW|LOCK_TIMEOUT \d+)$`)
	// Words that change something, or start something that could, wherever they stand.
	changing = regexp.MustCompile(`(?i)\b(INSERT|UPDATE|DELETE|MERGE|TRUNCATE|CREATE|ALTER|DROP|GRANT|REVOKE|DENY|EXEC|EXECUTE|INTO|BACKUP|RESTORE|DBCC|KILL|SHUTDOWN|RECONFIGURE|CHECKPOINT|USE|DECLARE|BEGIN|COMMIT|WAITFOR|OPENROWSET|OPENQUERY|OPENDATASOURCE)\b|\b[sx]p_`)
)

// readOnly says what is wrong with a batch, "" = it only reads.
func readOnly(batch string) string {
	if w := changing.FindString(batch); w != "" {
		return "holds " + w
	}
	for _, s := range statements(batch) {
		if !allowedSet.MatchString(s) && !strings.HasPrefix(s, "SELECT ") {
			return "a statement is neither an allowed SET nor a SELECT: " + s
		}
	}
	return ""
}

func TestTheBatchesOnlyRead(t *testing.T) {
	for name, batch := range map[string]string{"CountersSQL": CountersSQL, "CopiesSQL": CopiesSQL} {
		if why := readOnly(batch); why != "" {
			t.Errorf("%s: %s", name, why)
		}
	}
	// The check itself: each of these must be refused.
	for _, bad := range []string{
		"ALTER AVAILABILITY GROUP [g] MODIFY REPLICA ON N'b' WITH (AVAILABILITY_MODE = ASYNCHRONOUS_COMMIT);",
		CountersSQL + " DBCC SQLPERF(N'sys.dm_os_wait_stats', CLEAR);",
		"SELECT name INTO t FROM sys.databases;", "EXEC sp_configure;", "sp_who;", "SET IMPLICIT_TRANSACTIONS ON;", "select 1;",
	} {
		if readOnly(bad) == "" {
			t.Errorf("accepted: %s", bad)
		}
	}
}

// Nothing else can reach SQL Server: in the package's code only Pool.query touches the driver's
// statement methods (one QueryContext, no Exec, no transaction), and it is called with the two
// constants above by name.
func TestOnlyTheTwoBatchesAreSent(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	sent := map[string]int{}
	fset := token.NewFileSet()
	for _, e := range entries {
		if !strings.HasSuffix(e.Name(), ".go") || strings.HasSuffix(e.Name(), "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, e.Name(), nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		ast.Inspect(f, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			sel, ok := call.Fun.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			switch sel.Sel.Name {
			case "Exec", "ExecContext", "Query", "QueryRow", "QueryRowContext", "Prepare", "PrepareContext", "Begin", "BeginTx", "Conn", "Raw":
				t.Errorf("%s calls %s", fset.Position(call.Pos()), sel.Sel.Name)
			case "QueryContext":
				sent["QueryContext"]++
			case "query":
				if id, ok := call.Args[2].(*ast.Ident); ok {
					sent[id.Name]++
				} else {
					t.Errorf("%s sends something that is not a named constant", fset.Position(call.Pos()))
				}
			}
			return true
		})
	}
	if len(sent) != 3 || sent["QueryContext"] != 1 || sent["CountersSQL"] != 1 || sent["CopiesSQL"] != 1 {
		t.Errorf("sent = %v, want one QueryContext, CountersSQL and CopiesSQL once each", sent)
	}
}
