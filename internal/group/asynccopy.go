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

import (
	"fmt"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

// Asynchronous copies in the group's status (SQLOP-48, design 19 section 3.3). Status only: the
// operator switches no copy's mode, and every decision (planned move, copy change, ladder,
// REQUIRED) still needs SYNCHRONIZED copies as before.

const (
	modeSync  = "SYNCHRONOUS_COMMIT"
	modeAsync = "ASYNCHRONOUS_COMMIT"

	stateSYNCING = "SYNCHRONIZING"

	// CondCommitPathReduced: a copy is ASYNCHRONOUS_COMMIT on the primary, so commits do not wait
	// for it and it protects nothing.
	CondCommitPathReduced = "CommitPathReduced"
	// ReasonSynchronizedWithAsyncCopy: Protected=True although a copy is asynchronous.
	ReasonSynchronizedWithAsyncCopy = "SynchronizedWithAsyncCopy"
)

func (ri ReplicaInfo) async() bool { return ri.Mode == modeAsync }

// asyncNote marks an asynchronous copy in the texts of status.
func (ri ReplicaInfo) asyncNote() string {
	if ri.async() {
		return " asynchronous"
	}
	return ""
}

// asyncInStep: an asynchronous copy that is receiving and applying the log. It never shows
// SYNCHRONIZED, so this is all it can be.
func asyncInStep(ri ReplicaInfo) bool {
	return ri.async() && ri.Role == roleSECONDARY && ri.Connected == connCONNECTED && ri.SyncState == stateSYNCING && !ri.Suspended
}

// promotable: the copy holds every acknowledged commit. The mode must have been read as
// synchronous; an unknown mode is not promotable.
func promotable(ri ReplicaInfo) bool { return synchronized(ri) && ri.Mode == modeSync }

// commitPath is the primary's view of the group's secondaries by availability mode.
type commitPath struct {
	observed bool // the recorded primary was read as PRIMARY in this pass
	required int32
	async    []string // asynchronous copies
	lagging  []string // asynchronous copies that are not in step, with their state
	synced   []string // synchronous copies SYNCHRONIZED
	behind   int      // synchronous copies that are not, or copies the primary does not show
}

func (st *state) commitPath() commitPath {
	g := st.g
	cp := commitPath{observed: st.localRoles()[g.Status.Primary] == rolePRIMARY, required: g.Status.RequiredSynchronizedSecondaries}
	sec := st.secondaryStates()
	for _, m := range st.members {
		if m == g.Status.Primary {
			continue
		}
		switch ri, ok := sec[m]; {
		case ok && ri.async():
			cp.async = append(cp.async, m)
			if !asyncInStep(ri) {
				cp.lagging = append(cp.lagging, fmt.Sprintf("%s (%s/%s suspended=%v)", m, nz(ri.Connected, "?"), nz(ri.SyncState, "?"), ri.Suspended))
			}
		case ok && synchronized(ri):
			cp.synced = append(cp.synced, m)
		default:
			cp.behind++
		}
	}
	return cp
}

// covered: some copy is asynchronous and the synchronous ones alone keep every acknowledged write
// through a single failure: all of them SYNCHRONIZED, at least one, and as many as REQUIRED.
func (cp commitPath) covered() bool {
	return len(cp.async) > 0 && cp.behind == 0 && len(cp.synced) >= max(1, int(cp.required))
}

// healthy: covered, and the asynchronous copies are in step too.
func (cp commitPath) healthy() bool { return cp.covered() && len(cp.lagging) == 0 }

// commitPathCondition sets CommitPathReduced. Without a view from the primary it stays as it is,
// and a group that never had an asynchronous copy does not get the condition.
func (st *state) commitPathCondition(cp commitPath) {
	g := st.g
	if !cp.observed {
		return
	}
	if len(cp.async) == 0 {
		if findCond(g, CondCommitPathReduced) != nil {
			setCond(g, CondCommitPathReduced, metav1.ConditionFalse, "AllSynchronous", "every copy is in synchronous commit")
		}
		return
	}
	who := "The operator did not switch it and does not switch it back. "
	if ours := asyncByOperator(g); len(ours) > 0 {
		// SQLOP-50: the slow-member mitigation switched these; it switches them back once Healthy
		who = "The operator switched " + strings.Join(ours, ", ") + " (slow member, condition SlowCopyAsync) and switches it back once Healthy; it does not switch back any other. "
	}
	msg := fmt.Sprintf("the copy on %s is in asynchronous commit: commits on %s do not wait for it and it is never promoted. %s",
		strings.Join(cp.async, ", "), g.Status.Primary, who)
	if len(cp.lagging) > 0 {
		msg += "Not receiving the log: " + strings.Join(cp.lagging, ", ") + ". "
	}
	switch spare := len(cp.synced) - int(cp.required); {
	case instanceset.Edition(st.set).IsStandard() || cp.required == 0:
		msg += "Synchronous copies SYNCHRONIZED: " + nz(strings.Join(cp.synced, ", "), "none")
	case spare < 0:
		msg += fmt.Sprintf("Synchronous copies SYNCHRONIZED: %s, fewer than REQUIRED=%d: writes are refused", nz(strings.Join(cp.synced, ", "), "none"), cp.required)
	case spare == 0:
		msg += fmt.Sprintf("Synchronous copies SYNCHRONIZED: %s (REQUIRED=%d): losing one more stops writes until a person makes a copy synchronous", strings.Join(cp.synced, ", "), cp.required)
	default:
		msg += fmt.Sprintf("Synchronous copies SYNCHRONIZED: %s (REQUIRED=%d)", strings.Join(cp.synced, ", "), cp.required)
	}
	setCond(g, CondCommitPathReduced, metav1.ConditionTrue, "AsynchronousCopy", msg)
}
