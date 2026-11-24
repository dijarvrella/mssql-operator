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

package move

import (
	"strings"
	"testing"
	"time"

	"github.com/dijarvrella/mssql-operator/internal/group"
)

// datediffMinute is SQL Server's DATEDIFF(minute, a, b): the number of minute boundaries crossed
// from a to b (not the elapsed time divided by 60).
func datediffMinute(a, b time.Time) int {
	return int(b.Truncate(time.Minute).Sub(a.Truncate(time.Minute)) / time.Minute)
}

// SQLOP-21 (3), the mechanism with the numbers of 2026-11-24: the old offset was
// DATEDIFF(minute, GETDATE(), GETUTCDATE()), two clock readings of a UTC instance. When the first
// reading lands on 13:57:00.000 and the second on 13:56:59.997 (separate readings, each rounded to
// datetime's 1/300 s), the offset is -1 minute, and the move's copy created 13:35:14.933 is reported
// as created 13:34:14: before its own restore started, so not the move's.
func TestTwoClockOffsetWasOneMinuteEarly(t *testing.T) {
	getdate := time.Date(2026, 11, 24, 13, 57, 0, 0, time.UTC)
	getutcdate := time.Date(2026, 11, 24, 13, 56, 59, 997_000_000, time.UTC)
	off := datediffMinute(getdate, getutcdate)
	if off != -1 {
		t.Fatalf("two-clock offset %d, want -1", off)
	}
	created := time.Date(2026, 11, 24, 13, 35, 14, 933_000_000, time.UTC)
	read := created.Add(time.Duration(off) * time.Minute)
	if got := read.Format(time.RFC3339); got != "2026-11-24T13:34:14Z" {
		t.Fatalf("misread create time %s, want the one quoted in the StaleCopy message", got)
	}
	// One reading has no boundary to cross: the same instant gives 0.
	if datediffMinute(getutcdate, getutcdate) != 0 {
		t.Fatal("one reading")
	}
}

// Every query that converts the instance's local times reads the offset from one clock reading.
func TestOffsetReadsTheClockOnce(t *testing.T) {
	const once = "DECLARE @off int = -DATEPART(TZOFFSET, SYSDATETIMEOFFSET());"
	for name, q := range map[string]string{"historySQL": historySQL, "targetDBSQL": targetDBSQL, "restoreAuditSQL": restoreAuditSQL} {
		if !strings.Contains(q, once) {
			t.Errorf("%s does not read the offset once", name)
		}
		if strings.Contains(q, "GETUTCDATE") {
			t.Errorf("%s still reads a second clock", name)
		}
	}
	if strings.Contains(group.SnapshotSQL, "GETUTCDATE") || !strings.Contains(group.SnapshotSQL, "-DATEPART(TZOFFSET, SYSDATETIMEOFFSET())") {
		t.Error("the group snapshot converts seeding start times with a two-clock offset")
	}
}
