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
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

// CondSessionTimeout reports whether every replica of the group carries the set's
// spec.failover.sessionTimeoutSeconds (sys.availability_replicas.session_timeout on the primary).
const CondSessionTimeout = "SessionTimeout"

// SessionTimeout is the SESSION_TIMEOUT the set asks for on every replica of its groups; 0 means
// the field is unset (only an object stored without the API's defaulting) and the operator then
// neither writes the option nor corrects it: SQL Server's own default (10 s) applies.
func SessionTimeout(set *sqlv1alpha1.SQLInstanceSet) int32 {
	if set == nil || set.Spec.Failover.SessionTimeoutSeconds <= 0 {
		return 0
	}
	return set.Spec.Failover.SessionTimeoutSeconds
}

// syncSessionTimeout sets SESSION_TIMEOUT on every replica of the group whose value on the
// primary differs from the set's (drift correction; CREATE and ADD REPLICA already carry it). It
// runs only in steady state (drive returns earlier during a transition), only on the observed
// primary of the group, and only for replicas of the group's placement. All differing replicas are
// changed in one batch on the primary. A refused statement does not block the group: the
// condition and a Warning event say so and the next pass tries again; it is a tuning setting, not
// a correctness one. done reports that a statement was sent (one changing step per pass).
func (r *Reconciler) syncSessionTimeout(ctx context.Context, st *state) (time.Duration, bool) {
	g := st.g
	want := SessionTimeout(st.set)
	if want == 0 {
		setCond(g, CondSessionTimeout, metav1.ConditionTrue, "NotManaged",
			"spec.failover.sessionTimeoutSeconds is unset: SQL Server's default (10 s) applies and the operator changes nothing")
		return 0, false
	}
	prim := g.Status.Primary
	snap := st.snaps[prim]
	if prim == "" || snap == nil || snap.Groups[st.ag] == nil || snap.Groups[st.ag].LocalRole != rolePRIMARY {
		return 0, false // not observed on its primary: the condition keeps its last value
	}
	gi := snap.Groups[st.ag]
	pods := map[string]string{} // pod (replica server name) -> member
	for _, m := range st.members {
		pods[instanceset.PodName(st.set, m)] = m
	}
	var drift []string
	var stmts []string
	servers := make([]string, 0, len(gi.Replicas))
	for s := range gi.Replicas {
		servers = append(servers, s)
	}
	slices.Sort(servers)
	for _, s := range servers {
		ri := gi.Replicas[s]
		if _, ours := pods[s]; !ours || ri.SessionTimeout <= 0 || ri.SessionTimeout == want {
			continue // not a placement replica, not read, or already right
		}
		drift = append(drift, fmt.Sprintf("%s %d s", s, ri.SessionTimeout))
		stmts = append(stmts, SessionTimeoutSQL(st.ag, s, want))
	}
	if len(stmts) == 0 {
		setCond(g, CondSessionTimeout, metav1.ConditionTrue, "Applied",
			fmt.Sprintf("SESSION_TIMEOUT is %d s on every replica of %s", want, st.ag))
		return 0, false
	}
	// externalCluster is repeated by each statement; one batch is fine (the context is per session).
	batch := strings.Join(stmts, "\n")
	if err := r.exec(ctx, st, prim, batch); err != nil {
		msg := fmt.Sprintf("SESSION_TIMEOUT = %d on %s (now %s) failed on %s: %v; retried on the next pass",
			want, st.ag, strings.Join(drift, ", "), prim, err)
		if prev := findCond(st.orig, CondSessionTimeout); prev == nil || prev.Status != metav1.ConditionFalse || prev.Message != msg {
			r.event(g, corev1.EventTypeWarning, "SessionTimeoutFailed", msg)
		}
		setCond(g, CondSessionTimeout, metav1.ConditionFalse, "ApplyFailed", msg)
		return 0, false
	}
	msg := fmt.Sprintf("SESSION_TIMEOUT set to %d s on %s (was %s)", want, st.ag, strings.Join(drift, ", "))
	r.event(g, corev1.EventTypeNormal, "SessionTimeoutApplied", msg)
	setCond(g, CondSessionTimeout, metav1.ConditionFalse, "Applying", msg+"; confirmed on the next read")
	return 2 * time.Second, true
}
