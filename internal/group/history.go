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
	"slices"
	"strconv"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
)

// The primary history (review of PR #31, point 3): per member that was primary, the epoch and the
// position at which it stopped being primary (its fork). It decides whether msg 4326 may be accepted
// by position for a member: a copy that was primary may hold log of another fork in the same LSN
// range. No single group-wide fork LSN decides for a member of another epoch.

// historyStart records m as the current primary (epoch from its sequence number when observed).
func (st *state) historyStart(m string) {
	h := st.g.Status.PrimaryHistory
	if n := len(h); n > 0 && !h[n-1].Ended && h[n-1].Member == m {
		return
	}
	ep := ""
	if s := st.snaps[m]; s != nil && s.Groups[st.ag] != nil {
		if e, ok := epoch(s.Groups[st.ag].Sequence); ok {
			ep = strconv.FormatUint(e, 10)
		}
	}
	st.g.Status.PrimaryHistory = append(h, sqlv1alpha1.PrimaryRecord{Member: m, Epoch: ep})
}

// historyEnd records that m stopped being primary at fork ("" = unknown). A record already ended
// with a known fork is kept.
func (st *state) historyEnd(m, fork string) {
	h := st.g.Status.PrimaryHistory
	for i := len(h) - 1; i >= 0; i-- {
		if h[i].Member != m {
			continue
		}
		if !h[i].Ended {
			h[i].Ended, h[i].ForkLSN = true, fork
			return
		}
		if h[i].ForkLSN != "" || fork == "" {
			return
		}
		break
	}
	st.g.Status.PrimaryHistory = append(h, sqlv1alpha1.PrimaryRecord{Member: m, Ended: true, ForkLSN: fork})
}

// observePrimary records a primary change the operator did not make (a person's manual failover):
// the previous primary becomes a former primary with fork unknown. Runs on every pass with the
// recorded primary observed as the only PRIMARY.
func (st *state) observePrimary() {
	p := st.g.Status.Primary
	if p == "" || st.localRoles()[p] != rolePRIMARY || len(st.primaries()) != 1 {
		return
	}
	h := st.g.Status.PrimaryHistory
	for i := range h {
		if !h[i].Ended && h[i].Member != p {
			h[i].Ended = true // fork unknown: the operator did not make this change
		}
	}
	st.historyStart(p)
}

// memberHistory: known = the history covers the group's whole life; wasPrimary = m was primary
// in it (or is listed in the legacy formerPrimaries); fork = where it last stopped being primary
// ("" = unknown).
func (st *state) memberHistory(m string) (known, wasPrimary bool, fork string) {
	known = st.g.Status.PrimaryHistoryKnown
	h := st.g.Status.PrimaryHistory
	for i := len(h) - 1; i >= 0; i-- {
		if h[i].Member == m && h[i].Ended {
			return known, true, h[i].ForkLSN
		}
	}
	if slices.Contains(st.g.Status.FormerPrimaries, m) {
		return known, true, ""
	}
	return known, false, ""
}
