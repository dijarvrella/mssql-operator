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

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
)

// SQLOP-21 (3), reproduced: on 2026-11-24 13:57:01 member c's own copy (create_date 13:35:14.933,
// its GUID equal to status.copyIdentity) was reported as "StaleCopy ... created
// 2026-11-24T13:34:14Z" for 2 s. The comparison is right; its input was one minute early: the
// create time came back converted with an offset of -1 minute on a UTC instance (the two-clock
// DATEDIFF, see TestTwoClockOffsetWasOneMinuteEarly). Fed the same misread, the move reports
// exactly that StaleCopy; read right, the copy is the move's own and the block clears by itself.
func TestStaleCopyFromACreateTimeReadOneMinuteEarly(t *testing.T) {
	h := newHarness(t, nil)
	h.until("ready", 40, ready)
	h.fake.mu.Lock()
	d := h.fake.host(ipC).dbs[tdb]
	created := d.created
	d.created = created.Add(-time.Minute) // what @off = -1 made of create_date
	h.fake.mu.Unlock()
	mv := h.until("blocked", 5, func(mv *sqlv1alpha1.SQLDatabaseMove) bool { return mv.Status.Phase == PhaseBlocked })
	want := "StaleCopy: a database named " + tdb + " already exists on c (RESTORING, created " + created.Add(-time.Minute).UTC().Format(time.RFC3339) + ")"
	if c := cond(mv, CondBlocked); c == nil || !strings.Contains(c.Message, want) {
		t.Fatalf("Blocked %+v, want %q", c, want)
	}
	if c := cond(mv, CondReadyForCutover); c == nil || c.Status != metav1.ConditionFalse {
		t.Fatalf("ReadyForCutover %+v", c)
	}
	// Read right (the fix: the offset is read from one clock), the block clears by itself.
	h.fake.mu.Lock()
	d.created = created
	h.fake.mu.Unlock()
	h.until("ready again", 10, ready)
}
