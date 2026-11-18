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

package rg

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"sort"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/group"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
	"github.com/dijarvrella/mssql-operator/internal/logins"
)

// Conditions on SQLInstanceSet written by this controller.
const (
	CondValid      = "ResourceGovernorValid"
	CondReady      = "ResourceGovernorReady"
	CondConsistent = "ResourceGovernorConsistent"
	CondDrift      = "ResourceGovernorDrift"
	CondRolledBack = "ResourceGovernorRolledBack"
	CondHeld       = "ResourceGovernorHeld"
)

// Member states.
const (
	StateApplied        = "Applied"
	StatePending        = "Pending"
	StateRolledBack     = "RolledBack"
	StateFailed         = "Failed"
	StateDisabledByHand = "DisabledByHand"
	StateUnreadable     = "Unreadable"
	StateRefused        = "Refused"
)

// probeLogins is the number of fresh logins measured before and after a change.
const probeLogins = 3

// Reconciler installs and keeps the Resource Governor configuration of an SQLInstanceSet.
type Reconciler struct {
	client.Client
	// APIReader reads sets, groups and Secrets without a cache.
	APIReader client.Reader
	SQL       SQL
	Recorder  events.EventRecorder
	Metrics   *Collector
	Now       func() time.Time
}

// +kubebuilder:rbac:groups=sqlop.squiderp.net,resources=sqlinstancesets,verbs=get;list;watch
// +kubebuilder:rbac:groups=sqlop.squiderp.net,resources=sqlinstancesets/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=sqlop.squiderp.net,resources=sqldatabasegroups,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=secrets,verbs=get
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch

func (r *Reconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

func (r *Reconciler) reader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

func (r *Reconciler) event(set *sqlv1alpha1.SQLInstanceSet, typ, reason, msg string) {
	if r.Recorder != nil {
		r.Recorder.Eventf(set, nil, typ, reason, "ResourceGovernor", "%s", msg)
	}
}

type memberView struct {
	name      string
	target    instanceset.Target
	readable  bool
	observed  *Member
	plan      Result
	primaries int
}

// Reconcile drives one set.
func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	set := &sqlv1alpha1.SQLInstanceSet{}
	if err := r.reader().Get(ctx, req.NamespacedName, set); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	spec := set.Spec.ResourceGovernor
	if spec == nil || !set.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil // not configured: the operator does not touch Resource Governor
	}
	orig := set.DeepCopy()
	st := set.Status.ResourceGovernor.DeepCopy()
	if st == nil {
		st = &sqlv1alpha1.ResourceGovernorStatus{}
	}
	groups, tenants, err := r.tenants(ctx, set)
	if err != nil {
		return ctrl.Result{}, err
	}
	var maxdop int32
	if p := set.Spec.SQLConfig.MaxDegreeOfParallelism; p != nil {
		maxdop = *p
	}
	desired, problems := Desired(spec, tenants, maxdop)
	dfp := desired.Fingerprint()
	st.DesiredFingerprint, st.ClassifierVersion = dfp, ClassifierVersion()
	if len(problems) > 0 {
		setCond(set, CondValid, metav1.ConditionFalse, "SpecInvalid", strings.Join(problems, "; ")+"; nothing is changed on any member")
	} else {
		setCond(set, CondValid, metav1.ConditionTrue, "SpecValid", "")
	}

	views, err := r.observe(ctx, set)
	if err != nil {
		return ctrl.Result{}, err
	}
	countPrimaries(views, groups)
	prevState := map[string]sqlv1alpha1.ResourceGovernorMemberStatus{}
	for _, m := range st.Members {
		prevState[m.Name] = m
	}
	for _, v := range views {
		if v.readable {
			// A member the operator itself rolled back (DISABLE) is not "disabled by hand": it gets
			// the next configuration when the spec changes.
			enforce := spec.EnforceEnabled || prevState[v.name].State == StateRolledBack
			v.plan = Plan(desired, *v.observed, enforce)
		}
	}
	st.Members = r.memberStatuses(views, prevState, st.FailedFingerprint == dfp)

	if len(problems) == 0 {
		if msg := r.step(ctx, set, st, views, desired); msg != "" {
			setCond(set, CondHeld, metav1.ConditionTrue, "Held", msg)
		} else {
			setCond(set, CondHeld, metav1.ConditionFalse, "None", "")
		}
	}
	summarize(set, st, dfp)
	set.Status.ResourceGovernor = st
	if err := r.Status().Patch(ctx, set, client.MergeFromWithOptions(orig, client.MergeFromWithOptimisticLock{})); err != nil {
		if apierrors.IsConflict(err) {
			return ctrl.Result{RequeueAfter: 2 * time.Second}, nil
		}
		return ctrl.Result{}, err
	}
	for _, m := range st.Members {
		if m.State == StatePending {
			return ctrl.Result{RequeueAfter: 10 * time.Second}, nil
		}
	}
	return ctrl.Result{RequeueAfter: time.Minute}, nil
}

func setCond(set *sqlv1alpha1.SQLInstanceSet, typ string, s metav1.ConditionStatus, reason, msg string) {
	apimeta.SetStatusCondition(&set.Status.Conditions, metav1.Condition{Type: typ, Status: s, Reason: reason, Message: msg, ObservedGeneration: set.Generation})
}

// tenants lists the set's groups and, for those with a recorded tenant login, the tenants.
func (r *Reconciler) tenants(ctx context.Context, set *sqlv1alpha1.SQLInstanceSet) ([]sqlv1alpha1.SQLDatabaseGroup, []Tenant, error) {
	list := &sqlv1alpha1.SQLDatabaseGroupList{}
	if err := r.reader().List(ctx, list, client.InNamespace(set.Namespace)); err != nil {
		return nil, nil, err
	}
	var gs []sqlv1alpha1.SQLDatabaseGroup
	var ts []Tenant
	for _, g := range list.Items {
		if g.Spec.InstanceSet != set.Name {
			continue
		}
		gs = append(gs, g)
		if g.Spec.Login != nil && g.Status.Login != nil && g.Status.Login.Name != "" {
			ts = append(ts, Tenant{Group: g.Name, Login: g.Status.Login.Name, Class: g.Spec.ResourceClass})
		}
	}
	sort.Slice(ts, func(i, j int) bool { return ts[i].Login < ts[j].Login })
	return gs, ts, nil
}

func (r *Reconciler) observe(ctx context.Context, set *sqlv1alpha1.SQLInstanceSet) ([]*memberView, error) {
	ref := set.Spec.SAPasswordSecretRef
	sec := &corev1.Secret{}
	if err := r.reader().Get(ctx, types.NamespacedName{Name: ref.Name, Namespace: set.Namespace}, sec); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	pw := string(sec.Data[ref.Key])
	ips := map[string]string{}
	for _, ms := range set.Status.Members {
		ips[ms.Name] = ms.PodIP
	}
	views := make([]*memberView, 0, len(set.Spec.Members))
	for _, m := range set.Spec.Members {
		v := &memberView{name: m.Name}
		views = append(views, v)
		if ips[m.Name] == "" {
			r.metrics(set, m.Name, nil)
			continue
		}
		v.target = instanceset.Target{Host: ips[m.Name], Port: instanceset.SQLPort, User: "sa", Password: pw}
		obs, stats, err := r.SQL.Observe(ctx, v.target)
		if err != nil {
			r.metrics(set, m.Name, nil)
			continue
		}
		v.readable, v.observed = true, obs
		r.metrics(set, m.Name, stats)
	}
	return views, nil
}

func (r *Reconciler) metrics(set *sqlv1alpha1.SQLInstanceSet, member string, s *Stats) {
	if r.Metrics != nil {
		r.Metrics.Set(set.Namespace+"/"+set.Name, member, s)
	}
}

// countPrimaries uses the groups' recorded primaries: a member holding none is changed first.
func countPrimaries(views []*memberView, groups []sqlv1alpha1.SQLDatabaseGroup) {
	for _, v := range views {
		for _, g := range groups {
			if g.Status.Primary == v.name {
				v.primaries++
			}
		}
	}
}

func (r *Reconciler) memberStatuses(views []*memberView, prev map[string]sqlv1alpha1.ResourceGovernorMemberStatus, failedNow bool) []sqlv1alpha1.ResourceGovernorMemberStatus {
	out := make([]sqlv1alpha1.ResourceGovernorMemberStatus, 0, len(views))
	for _, v := range views {
		ms := prev[v.name]
		ms.Name = v.name
		switch {
		case !v.readable:
			ms.State, ms.Message = StateUnreadable, "the member cannot be read; nothing is changed anywhere until it can"
		default:
			ms.Fingerprint, ms.Enabled, ms.ClassifierVersion = v.observed.Fingerprint(), v.observed.Enabled, v.observed.Classifier
			switch {
			case len(v.plan.Problems) > 0:
				ms.State, ms.Message = StateRefused, strings.Join(v.plan.Problems, "; ")
			case (prev[v.name].State == StateRolledBack || prev[v.name].State == StateFailed) && failedNow:
				// keep: the configuration that failed here is not retried until the spec changes
			case v.plan.DisabledByHand && len(v.plan.Statements) == 0:
				ms.State, ms.Message = StateDisabledByHand, "Resource Governor was disabled on this member by hand; the operator reports it and changes nothing here (spec.resourceGovernor.enforceEnabled re-enables)"
			case len(v.plan.Statements) == 0:
				ms.State, ms.Message = StateApplied, ""
			default:
				ms.State, ms.Message = StatePending, fmt.Sprintf("%d statement(s) to apply", len(v.plan.Statements))
			}
		}
		out = append(out, ms)
	}
	return out
}

// step applies at most one member per reconcile. It returns why nothing was applied ("" = nothing
// held). The spec's enabled=false (DISABLE) is applied to every readable member at once: it is the
// off switch and needs no verification.
func (r *Reconciler) step(ctx context.Context, set *sqlv1alpha1.SQLInstanceSet, st *sqlv1alpha1.ResourceGovernorStatus, views []*memberView, desired Config) string {
	if !desired.Enabled {
		for i, v := range views {
			if v.readable && len(v.plan.Statements) > 0 {
				if err := r.execAll(ctx, v.target, v.plan.Statements); err != nil {
					st.Members[i].Message = "DISABLE failed: " + err.Error()
					continue
				}
				st.Members[i].State, st.Members[i].Enabled = StateApplied, false
				r.event(set, corev1.EventTypeNormal, "ResourceGovernorDisabled", "member "+v.name)
			}
		}
		return ""
	}
	if st.FailedFingerprint == st.DesiredFingerprint {
		return "this configuration was rolled back on a member; it is not tried again until the spec changes"
	}
	if set.Status.Rollout != nil {
		return "a member rollout is in progress (member " + set.Status.Rollout.Member + ")"
	}
	if msg := r.transitionInProgress(ctx, set); msg != "" {
		return msg
	}
	for _, v := range views {
		if !v.readable {
			return "member " + v.name + " cannot be read"
		}
	}
	var next *memberView
	idx := -1
	for i, v := range views {
		if st.Members[i].State != StatePending {
			continue
		}
		if next == nil || v.primaries < next.primaries || (v.primaries == next.primaries && v.name < next.name) {
			next, idx = v, i
		}
	}
	if next == nil {
		return ""
	}
	r.apply(ctx, set, st, next, &st.Members[idx], desired)
	return ""
}

func (r *Reconciler) transitionInProgress(ctx context.Context, set *sqlv1alpha1.SQLInstanceSet) string {
	list := &sqlv1alpha1.SQLDatabaseGroupList{}
	if err := r.reader().List(ctx, list, client.InNamespace(set.Namespace)); err != nil {
		return "cannot list the groups: " + err.Error()
	}
	for _, g := range list.Items {
		if g.Spec.InstanceSet == set.Name && g.Status.Transition != nil {
			return "a role or membership change is in progress (SQLDatabaseGroup " + g.Name + ")"
		}
	}
	return ""
}

func (r *Reconciler) execAll(ctx context.Context, t instanceset.Target, stmts []string) error {
	s, err := r.SQL.Hold(ctx, t)
	if err != nil {
		return err
	}
	defer func() { _ = s.Close() }()
	for _, q := range stmts {
		if err := s.Exec(ctx, q); err != nil {
			return err
		}
	}
	return nil
}

// apply installs the plan on one member: a held session is opened first and used for every
// statement and, if needed, for the rollback (it is not re-classified); logins are measured before
// and after; a tenant login of a group whose primary is this member must land in its workload group.
// Any failure after RECONFIGURE disables Resource Governor on this member through the held session,
// or through the dedicated admin connection when that fails and remoteDAC is on.
func (r *Reconciler) apply(ctx context.Context, set *sqlv1alpha1.SQLInstanceSet, st *sqlv1alpha1.ResourceGovernorStatus,
	v *memberView, ms *sqlv1alpha1.ResourceGovernorMemberStatus, desired Config) {
	spec := set.Spec.ResourceGovernor
	now := metav1.NewTime(r.now())
	fail := func(state, msg string) {
		ms.State, ms.Message, ms.ChangedAt = state, msg, &now
		st.FailedFingerprint = st.DesiredFingerprint
		r.event(set, corev1.EventTypeWarning, "ResourceGovernor"+state, "member "+v.name+": "+msg)
	}
	sess, err := r.SQL.Hold(ctx, v.target)
	if err != nil {
		ms.Message = "cannot open a session: " + err.Error()
		return
	}
	defer func() { _ = sess.Close() }()
	defer func() {
		// Record what the member reports now (after the change or the rollback).
		if obs, _, err := r.SQL.Observe(ctx, v.target); err == nil {
			ms.Fingerprint, ms.Enabled, ms.ClassifierVersion = obs.Fingerprint(), obs.Enabled, obs.Classifier
		}
	}()
	baseline, err := r.SQL.LoginProbe(ctx, v.target, probeLogins)
	if err != nil {
		ms.Message = "logins fail before any change (" + err.Error() + "); nothing is changed"
		return
	}
	reconfigured := false
	for _, q := range v.plan.Statements {
		if err := sess.Exec(ctx, q); err != nil {
			if !reconfigured {
				fail(StateFailed, "a statement failed before RECONFIGURE, nothing took effect: "+err.Error())
				return
			}
			r.rescue(ctx, set, sess, v, fail, "a statement failed after RECONFIGURE: "+err.Error())
			return
		}
		if q == ReconfigureSQL {
			reconfigured = true
		}
	}
	limit := time.Duration(spec.MaxLoginMillis) * time.Millisecond
	if limit <= 0 {
		limit = 2 * time.Second
	}
	after, err := r.SQL.LoginProbe(ctx, v.target, probeLogins)
	switch {
	case err != nil:
		r.rescue(ctx, set, sess, v, fail, "a login failed after the change: "+err.Error())
		return
	case after > limit || after > 3*baseline+200*time.Millisecond:
		r.rescue(ctx, set, sess, v, fail, fmt.Sprintf("logins take %d ms after the change (before: %d ms, limit %d ms)", after.Milliseconds(), baseline.Milliseconds(), limit.Milliseconds()))
		return
	}
	if msg := r.classificationCheck(ctx, set, sess, v, desired); msg != "" {
		r.rescue(ctx, set, sess, v, fail, msg)
		return
	}
	ms.State, ms.Message, ms.ChangedAt, ms.LoginMillis = StateApplied, "", &now, int32(after.Milliseconds())
	r.event(set, corev1.EventTypeNormal, "ResourceGovernorApplied", fmt.Sprintf("member %s: %d statement(s); login %d ms (before %d ms)", v.name, len(v.plan.Statements), after.Milliseconds(), baseline.Milliseconds()))
}

func (r *Reconciler) rescue(ctx context.Context, set *sqlv1alpha1.SQLInstanceSet, sess Session, v *memberView, fail func(string, string), why string) {
	if err := sess.Exec(ctx, DisableSQL); err == nil {
		fail(StateRolledBack, why+"; Resource Governor DISABLED on this member through the held session")
		return
	}
	if set.Spec.ResourceGovernor.RemoteDAC {
		if dac, err := r.SQL.DAC(ctx, v.target); err == nil {
			defer func() { _ = dac.Close() }()
			if err := dac.Exec(ctx, DisableSQL); err == nil {
				fail(StateRolledBack, why+"; Resource Governor DISABLED on this member through the dedicated admin connection")
				return
			}
		}
	}
	fail(StateRolledBack, why+"; the automatic DISABLE FAILED: a person disables it through the dedicated admin connection in the pod "+
		"(sqlcmd -S admin:localhost ... ALTER RESOURCE GOVERNOR DISABLE), see docs/design/15-resource-governor.md")
}

// classificationCheck logs in as the tenant of a group whose primary is this member and checks its
// session lands in the workload group named like the login ("" = fine or nothing to check).
func (r *Reconciler) classificationCheck(ctx context.Context, set *sqlv1alpha1.SQLInstanceSet, sess Session, v *memberView, desired Config) string {
	list := &sqlv1alpha1.SQLDatabaseGroupList{}
	if err := r.reader().List(ctx, list, client.InNamespace(set.Namespace)); err != nil {
		return ""
	}
	want := map[string]bool{}
	for _, g := range desired.Groups {
		want[strings.ToLower(g.Name)] = true
	}
	for i := range list.Items {
		g := &list.Items[i]
		if g.Spec.InstanceSet != set.Name || g.Status.Primary != v.name || g.Status.Login == nil || g.Status.Login.Name == "" || !want[strings.ToLower(g.Status.Login.Name)] {
			continue
		}
		user, pw, ok := r.tenantCredentials(ctx, g)
		if !ok {
			continue
		}
		app := "sqlop-rg-probe-" + nonce()
		c, err := r.SQL.TenantProbe(ctx, v.target, user, pw, g.Spec.DatabaseName, app)
		if err != nil {
			return fmt.Sprintf("tenant login %s failed after the change: %s", user, err)
		}
		got, err := sess.QueryString(ctx, SessionGroupSQL(app))
		_ = c.Close()
		if err != nil {
			return "reading the probe session's workload group failed: " + err.Error()
		}
		if !strings.EqualFold(got, g.Status.Login.Name) {
			return fmt.Sprintf("tenant login %s landed in workload group %q, expected %q", user, got, g.Status.Login.Name)
		}
		return ""
	}
	return ""
}

func (r *Reconciler) tenantCredentials(ctx context.Context, g *sqlv1alpha1.SQLDatabaseGroup) (string, string, bool) {
	s := &corev1.Secret{}
	if err := r.reader().Get(ctx, types.NamespacedName{Name: group.CredentialSecretName(g), Namespace: g.Namespace}, s); err != nil {
		return "", "", false
	}
	slot := string(s.Data["ACTIVE"])
	pw := string(s.Data[slot+"_PASSWORD"])
	if slot == "" || pw == "" {
		return "", "", false
	}
	return logins.SlotName(g.Status.Login.Name, slot), pw, true
}

func nonce() string {
	b := make([]byte, 6)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

// summarize sets the set's Resource Governor conditions.
func summarize(set *sqlv1alpha1.SQLInstanceSet, st *sqlv1alpha1.ResourceGovernorStatus, dfp string) {
	fps := map[string][]string{}
	var unread, byHand, rolled, pending, refused []string
	for _, m := range st.Members {
		switch m.State {
		case StateUnreadable:
			unread = append(unread, m.Name)
			continue
		case StateDisabledByHand:
			byHand = append(byHand, m.Name)
		case StateRolledBack, StateFailed:
			rolled = append(rolled, m.Name+": "+m.Message)
		case StatePending:
			pending = append(pending, m.Name)
		case StateRefused:
			refused = append(refused, m.Name+": "+m.Message)
		}
		fps[m.Fingerprint] = append(fps[m.Fingerprint], m.Name)
	}
	if len(fps) > 1 || len(unread) > 0 {
		parts := make([]string, 0, len(fps))
		for fp, ms := range fps {
			parts = append(parts, fmt.Sprintf("%s=%s", strings.Join(ms, ","), fp))
		}
		sort.Strings(parts)
		msg := "members differ: " + strings.Join(parts, " ")
		if len(unread) > 0 {
			msg += "; not readable: " + strings.Join(unread, ",")
		}
		setCond(set, CondConsistent, metav1.ConditionFalse, "Differ", msg)
	} else {
		setCond(set, CondConsistent, metav1.ConditionTrue, "Equal", "every member reports the same configuration")
	}
	if len(byHand) > 0 {
		setCond(set, CondDrift, metav1.ConditionTrue, "DisabledByHand", "Resource Governor disabled by hand on "+strings.Join(byHand, ", ")+"; reported, not reverted")
	} else {
		setCond(set, CondDrift, metav1.ConditionFalse, "None", "")
	}
	if len(rolled) > 0 {
		setCond(set, CondRolledBack, metav1.ConditionTrue, "RolledBack", strings.Join(rolled, "; "))
	} else {
		setCond(set, CondRolledBack, metav1.ConditionFalse, "None", "")
	}
	switch {
	case len(rolled) > 0 || len(refused) > 0 || len(unread) > 0:
		setCond(set, CondReady, metav1.ConditionFalse, "NotApplied", strings.Join(append(rolled, refused...), "; "))
	case len(pending) > 0:
		setCond(set, CondReady, metav1.ConditionFalse, "Applying", "pending on "+strings.Join(pending, ", "))
	default:
		setCond(set, CondReady, metav1.ConditionTrue, "Applied", "desired fingerprint "+dfp)
	}
}
