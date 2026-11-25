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
	"slices"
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

// Targets of a reconcile.
const (
	modeDesired  = "desired"
	modeLastGood = "last-good"
	modeOff      = "off"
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

// probeLogins is the number of fresh logins measured (median) before and after a change;
// verifyAttempts bounds the re-probes (verifyPause apart) before a slow result counts as a failure.
const (
	probeLogins    = 5
	verifyAttempts = 3
	verifyPause    = 2 * time.Second
)

// Reconciler installs and keeps the Resource Governor configuration of an SQLInstanceSet.
type Reconciler struct {
	client.Client
	// APIReader reads sets, groups and Secrets without a cache.
	APIReader client.Reader
	SQL       SQL
	Recorder  events.EventRecorder
	Metrics   *Collector
	Now       func() time.Time
	// Sleep pauses between verification attempts (time.Sleep when nil).
	Sleep func(time.Duration)
}

// +kubebuilder:rbac:groups=sqlop.digitaldisruptors.tech,resources=sqlinstancesets,verbs=get;list;watch
// +kubebuilder:rbac:groups=sqlop.digitaldisruptors.tech,resources=sqlinstancesets/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=sqlop.digitaldisruptors.tech,resources=sqldatabasegroups,verbs=get;list;watch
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
	if st.FailedFingerprint != "" && st.FailedFingerprint != dfp {
		// The spec changed after a failure: try the new configuration.
		st.FailedFingerprint, st.FailureMessage, st.RestoreFailed, st.FailedClassifierChange = "", "", false, false
	}
	// The target: the desired configuration; after it failed on a member, the last configuration
	// that was applied on ALL members (so the tier is consistent again); if that fails too, or none
	// exists, Resource Governor off on every member.
	target, mode := desired, modeDesired
	if st.FailedFingerprint == dfp {
		if st.LastGood != nil && !st.RestoreFailed && !st.FailedClassifierChange && st.LastGood.Fingerprint != dfp {
			target, mode = FromRecord(st.LastGood), modeLastGood
		} else {
			target, mode = Config{Enabled: false}, modeOff
		}
	}
	planAll(views, st, spec, target, mode, dfp)
	st.Members = r.memberStatuses(views, st.Members)

	if len(problems) == 0 {
		if msg := r.step(ctx, set, st, views, target, mode); msg != "" {
			setCond(set, CondHeld, metav1.ConditionTrue, "Held", msg)
		} else {
			setCond(set, CondHeld, metav1.ConditionFalse, "None", "")
		}
	}
	st.OffByOperator = mode == modeOff && consistentlyOff(views)
	if mode == modeDesired && desired.Enabled && allApplied(st, desired, views) {
		rec := Record(desired)
		st.LastGood = &rec
	}
	summarize(set, st, dfp, mode)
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

// planAll computes each readable member's plan against the target. A restore keeps the member's own
// classifier; the loop guard refuses a second replacement of the classifier for the same spec and
// operator version.
func planAll(views []*memberView, st *sqlv1alpha1.ResourceGovernorStatus, spec *sqlv1alpha1.ResourceGovernorSpec, target Config, mode, dfp string) {
	guardKey := dfp + "/" + ClassifierVersion()
	prevByName := map[string]sqlv1alpha1.ResourceGovernorMemberStatus{}
	for _, m := range st.Members {
		prevByName[m.Name] = m
	}
	for _, v := range views {
		if !v.readable {
			continue
		}
		t := target
		if mode == modeLastGood && v.observed.Classifier != "" && !strings.HasPrefix(v.observed.Classifier, "foreign:") {
			// A restore never touches the classifier a member already has (installed and proven).
			t.Classifier = v.observed.Classifier
		}
		// A member the operator itself rolled back (DISABLE) is not "disabled by hand".
		enforce := spec.EnforceEnabled || slices.Contains(st.RolledBackMembers, v.name)
		v.plan = Plan(t, *v.observed, Options{Enforce: enforce, DropLeftoverPools: spec.DropLeftoverPools})
		// (A member rebuilt from an empty volume has no classifier function: installing it there is
		// not a repeat and is allowed.)
		if pm := prevByName[v.name]; v.plan.ClassifierChange && v.observed.FunctionVersion != "" && pm.ClassifierChangesFor == guardKey && pm.ClassifierChanges >= 1 {
			// Hard guard: the classifier was already changed once on this member for this spec and
			// this operator version; it is never changed again until one of them changes.
			v.plan = Result{Problems: []string{"the classifier was already installed or replaced once on this member for this spec and operator version; " +
				"it is not changed again (a loop guard) until the spec or the operator version changes"}}
		}
	}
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
	reachable := map[string]bool{}
	for _, ms := range set.Status.Members {
		reachable[ms.Name] = ms.Reachable
	}
	for _, m := range instanceset.EffectiveMembers(set) {
		if instanceset.IsJoining(set, m.Name) && !reachable[m.Name] {
			// A Joining member that cannot be reached yet (its pod Pending) is left out of "every
			// member" (design 18, 4.2); once it answers it is configured like the others before it
			// may become Active.
			continue
		}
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

func (r *Reconciler) memberStatuses(views []*memberView, prevList []sqlv1alpha1.ResourceGovernorMemberStatus) []sqlv1alpha1.ResourceGovernorMemberStatus {
	prev := map[string]sqlv1alpha1.ResourceGovernorMemberStatus{}
	for _, m := range prevList {
		prev[m.Name] = m
	}
	out := make([]sqlv1alpha1.ResourceGovernorMemberStatus, 0, len(views))
	for _, v := range views {
		ms := prev[v.name]
		ms.Name = v.name
		switch {
		case !v.readable:
			ms.State, ms.Message = StateUnreadable, "the member cannot be read; nothing is changed anywhere until it can"
		default:
			ms.Fingerprint, ms.Enabled, ms.ClassifierVersion = v.observed.Fingerprint(), v.observed.Enabled, v.observed.Classifier
			ms.LeftoverPools = v.plan.Leftover
			switch {
			case len(v.plan.Problems) > 0 && len(v.plan.Statements) == 0:
				ms.State, ms.Message = StateRefused, strings.Join(v.plan.Problems, "; ")
			case len(v.plan.Problems) > 0:
				// Refused objects are left out; the rest of the plan stands.
				ms.State, ms.Message = StatePending, fmt.Sprintf("%d statement(s) to apply; refused: %s", len(v.plan.Statements), strings.Join(v.plan.Problems, "; "))
			case v.plan.DisabledByHand && len(v.plan.Statements) == 0:
				ms.State, ms.Message = StateDisabledByHand, "Resource Governor was disabled on this member by hand; the operator reports it and changes nothing here (spec.resourceGovernor.enforceEnabled re-enables)"
			case len(v.plan.Statements) == 0:
				if ms.State != StateRolledBack || v.observed.Enabled {
					ms.State, ms.Message = StateApplied, ""
				}
			default:
				ms.State, ms.Message = StatePending, fmt.Sprintf("%d statement(s) to apply", len(v.plan.Statements))
			}
		}
		out = append(out, ms)
	}
	return out
}

// consistentlyOff: every member readable and reporting Resource Governor disabled.
func consistentlyOff(views []*memberView) bool {
	for _, v := range views {
		if !v.readable || v.observed.Enabled {
			return false
		}
	}
	return len(views) > 0
}

// allApplied: every member readable, Applied, and reporting the configuration expected from the
// desired one (so it may become the last good configuration).
func allApplied(st *sqlv1alpha1.ResourceGovernorStatus, desired Config, views []*memberView) bool {
	for i, v := range views {
		if !v.readable || st.Members[i].State != StateApplied || v.observed.Fingerprint() != Expected(desired, *v.observed).Fingerprint() {
			return false
		}
	}
	return len(views) > 0
}

// step applies at most one member per reconcile. It returns why nothing was applied ("" = nothing
// held). The spec's enabled=false (DISABLE) is applied to every readable member at once: it is the
// off switch and needs no verification.
func (r *Reconciler) step(ctx context.Context, set *sqlv1alpha1.SQLInstanceSet, st *sqlv1alpha1.ResourceGovernorStatus, views []*memberView, target Config, mode string) string {
	if !target.Enabled {
		for i, v := range views {
			if v.readable && len(v.plan.Statements) > 0 {
				if err := r.execAll(ctx, v.target, v.plan.Statements); err != nil {
					st.Members[i].Message = "DISABLE failed: " + err.Error()
					continue
				}
				st.Members[i].State, st.Members[i].Enabled = StateApplied, false
				r.event(set, corev1.EventTypeNormal, "ResourceGovernorDisabled", "member "+v.name+" ("+mode+")")
			}
		}
		return ""
	}
	if set.Status.Rollout != nil {
		return "a member rollout is in progress (member " + set.Status.Rollout.Member + ")"
	}
	for _, v := range views {
		if !v.readable {
			return "member " + v.name + " cannot be read"
		}
	}
	// During a role or membership change only additions (new pools and workload groups, nothing
	// existing touched, classifier unchanged) go through: they cannot affect the change.
	held := r.transitionInProgress(ctx, set)
	var next *memberView
	idx := -1
	for i, v := range views {
		if st.Members[i].State != StatePending || (held != "" && !v.plan.AdditionsOnly) {
			continue
		}
		if next == nil || v.primaries < next.primaries || (v.primaries == next.primaries && v.name < next.name) {
			next, idx = v, i
		}
	}
	waiting := ""
	if held != "" {
		var w []string
		for i, v := range views {
			if st.Members[i].State == StatePending && !v.plan.AdditionsOnly {
				why := "changes beyond additions"
				if v.observed.ReconfigurePending {
					why = "a pending reconfiguration (activated only by RECONFIGURE)"
				}
				w = append(w, v.name+": "+why)
			}
		}
		if len(w) > 0 {
			waiting = "; waiting until it ends: " + strings.Join(w, ", ")
		}
	}
	if next == nil {
		return held + waiting
	}
	r.apply(ctx, set, st, next, &st.Members[idx], target, mode)
	if held != "" {
		return held + "; only additions are applied meanwhile" + waiting
	}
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
// and after (median of probeLogins, re-probed up to verifyAttempts times before a slow result
// counts); the classifier's tenant path is proven on this member with the operator's probe logins;
// and, if a group's primary is this member, a real tenant login must land in its workload group.
// On failure: a plan that did not touch the classifier is reverted value by value; otherwise
// Resource Governor is disabled on this member (held session, then DAC with remoteDAC).
func (r *Reconciler) apply(ctx context.Context, set *sqlv1alpha1.SQLInstanceSet, st *sqlv1alpha1.ResourceGovernorStatus,
	v *memberView, ms *sqlv1alpha1.ResourceGovernorMemberStatus, target Config, mode string) {
	spec := set.Spec.ResourceGovernor
	now := metav1.NewTime(r.now())
	fail := func(state, msg string) {
		ms.State, ms.Message, ms.ChangedAt = state, msg, &now
		if mode == modeDesired {
			st.FailedFingerprint, st.FailureMessage = st.DesiredFingerprint, "member "+v.name+": "+msg
			st.FailedClassifierChange = v.plan.ClassifierChange
		} else {
			st.RestoreFailed = true
			st.FailureMessage += "; returning member " + v.name + " to the last good configuration failed: " + msg
		}
		r.event(set, corev1.EventTypeWarning, "ResourceGovernor"+state, "member "+v.name+" ("+mode+"): "+msg)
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
	if v.plan.ClassifierChange {
		key := st.DesiredFingerprint + "/" + ClassifierVersion()
		if ms.ClassifierChangesFor != key {
			ms.ClassifierChangesFor, ms.ClassifierChanges = key, 0
		}
		ms.ClassifierChanges++
	}
	reconfigured := false
	for _, q := range v.plan.Statements {
		if err := sess.Exec(ctx, q); err != nil {
			if !reconfigured {
				fail(StateFailed, "a statement failed before RECONFIGURE, nothing took effect: "+err.Error())
				return
			}
			r.rollback(ctx, set, st, sess, v, fail, "a statement failed after RECONFIGURE: "+err.Error())
			return
		}
		if q == ReconfigureSQL {
			reconfigured = true
		}
	}
	after, msg := r.verifyLogins(ctx, spec, v, baseline)
	if msg == "" {
		msg = r.probeTenantPath(ctx, sess, v)
	}
	if msg == "" {
		msg = r.classificationCheck(ctx, set, sess, v, target)
	}
	if msg != "" {
		r.rollback(ctx, set, st, sess, v, fail, msg)
		return
	}
	ms.State, ms.Message, ms.ChangedAt, ms.LoginMillis = StateApplied, "", &now, int32(after.Milliseconds())
	st.RolledBackMembers = slices.DeleteFunc(st.RolledBackMembers, func(n string) bool { return n == v.name })
	r.event(set, corev1.EventTypeNormal, "ResourceGovernorApplied", fmt.Sprintf("member %s (%s): %d statement(s); login median %d ms (before %d ms); tenant path proven",
		v.name, mode, len(v.plan.Statements), after.Milliseconds(), baseline.Milliseconds()))
}

func (r *Reconciler) sleep(d time.Duration) {
	if r.Sleep != nil {
		r.Sleep(d)
		return
	}
	time.Sleep(d)
}

// verifyLogins re-probes a few times before a failed or slow result counts: a single slow sample
// under load is not a reason to remove the limits of a member.
func (r *Reconciler) verifyLogins(ctx context.Context, spec *sqlv1alpha1.ResourceGovernorSpec, v *memberView, baseline time.Duration) (time.Duration, string) {
	limit := time.Duration(spec.MaxLoginMillis) * time.Millisecond
	if limit <= 0 {
		limit = 2 * time.Second
	}
	var msg string
	var after time.Duration
	for attempt := range verifyAttempts {
		if attempt > 0 {
			r.sleep(verifyPause)
		}
		var err error
		after, err = r.SQL.LoginProbe(ctx, v.target, probeLogins)
		switch {
		case err != nil:
			msg = "logins fail after the change: " + err.Error()
		case after > limit || after > 3*baseline+200*time.Millisecond:
			msg = fmt.Sprintf("login median %d ms after the change (before: %d ms, limit %d ms), %d attempt(s)", after.Milliseconds(), baseline.Milliseconds(), limit.Milliseconds(), attempt+1)
		default:
			return after, ""
		}
	}
	return after, msg
}

// probeTenantPath proves the classifier's tenant path on this member with the operator's own probe
// logins (both slots) in a small local database, ProbeDatabase: a secondary cannot open a tenant
// database, so a real tenant login cannot be classified there, but the probe database is ONLINE on
// every member. The probe logins get a fresh random password and are enabled only for the probe.
func (r *Reconciler) probeTenantPath(ctx context.Context, sess Session, v *memberView) string {
	pw := "P" + nonce() + nonce() + "x!"
	var setup strings.Builder
	fmt.Fprintf(&setup, "IF DB_ID(N'%[1]s') IS NULL CREATE DATABASE [%[1]s];", ProbeDatabase)
	for _, l := range []string{ProbeLogin, ProbeLogin + logins.SlotBSuffix} {
		fmt.Fprintf(&setup, "\nIF SUSER_ID(N'%[1]s') IS NULL CREATE LOGIN [%[1]s] WITH PASSWORD = N'%[2]s', CHECK_POLICY = OFF, DEFAULT_DATABASE = [master];"+
			"\nALTER LOGIN [%[1]s] WITH PASSWORD = N'%[2]s';\nALTER LOGIN [%[1]s] ENABLE;"+
			"\nEXEC (N'USE [%[3]s]; IF USER_ID(N''%[1]s'') IS NULL CREATE USER [%[1]s] FOR LOGIN [%[1]s];');", l, pw, ProbeDatabase)
	}
	setupErr := sess.Exec(ctx, setup.String())
	// Every login statement the operator sends is logged with its reason (#58); never the password.
	probeLogins := ProbeLogin + ", " + ProbeLogin + logins.SlotBSuffix
	kv := []any{"member", v.name, "login", probeLogins, "statement", "CREATE LOGIN if missing, ALTER LOGIN PASSWORD, ALTER LOGIN ENABLE",
		"reason", "Resource Governor tenant-path probe (fresh password per probe)"}
	if setupErr != nil {
		kv = append(kv, "error", setupErr.Error())
	}
	ctrl.Log.WithName("logins").Info("Login statement sent", kv...)
	if setupErr != nil {
		return "preparing the tenant-path probe failed (" + setupErr.Error() + "); no tenant-path result, so the change is not kept"
	}
	defer func() {
		err := sess.Exec(ctx, fmt.Sprintf("ALTER LOGIN [%[1]s] DISABLE; ALTER LOGIN [%[1]s%[2]s] DISABLE;", ProbeLogin, logins.SlotBSuffix))
		kv := []any{"member", v.name, "login", probeLogins, "statement", "ALTER LOGIN DISABLE", "reason", "the tenant-path probe ended"}
		if err != nil {
			kv = append(kv, "error", err.Error())
		}
		ctrl.Log.WithName("logins").Info("Login statement sent", kv...)
	}()
	for _, l := range []string{ProbeLogin, ProbeLogin + logins.SlotBSuffix} {
		app := "sqlop-rg-probe-" + nonce()
		c, err := r.SQL.TenantProbe(ctx, v.target, l, pw, ProbeDatabase, app)
		if err != nil {
			return fmt.Sprintf("the probe login %s failed after the change: %s", l, err)
		}
		got, err := sess.QueryString(ctx, SessionGroupSQL(app))
		_ = c.Close()
		if err != nil {
			return "reading the probe session's workload group failed: " + err.Error()
		}
		if !strings.EqualFold(got, ProbeGroup) {
			return fmt.Sprintf("the probe login %s landed in workload group %q, expected %q: the classifier's tenant path is broken on this member", l, got, ProbeGroup)
		}
	}
	return ""
}

// rollback: a plan that did not touch the classifier (caps, limits, new groups) is reverted value
// by value (logins cannot have been made slow by it); otherwise, or if that fails, Resource
// Governor is disabled on this member.
func (r *Reconciler) rollback(ctx context.Context, set *sqlv1alpha1.SQLInstanceSet, st *sqlv1alpha1.ResourceGovernorStatus, sess Session, v *memberView, fail func(string, string), why string) {
	if !v.plan.ClassifierChange && v.observed.Enabled {
		ok := true
		now, _, err := r.SQL.Observe(ctx, v.target)
		if err != nil {
			ok = false
		} else {
			for _, q := range RevertPlan(*v.observed, *now) {
				if err := sess.Exec(ctx, q); err != nil {
					ok = false
					break
				}
			}
		}
		if ok {
			fail(StateRolledBack, why+"; the changed values were reverted on this member (classifier untouched, Resource Governor stays enabled)")
			return
		}
	}
	r.rescue(ctx, set, st, sess, v, fail, why)
}

func (r *Reconciler) rescue(ctx context.Context, set *sqlv1alpha1.SQLInstanceSet, st *sqlv1alpha1.ResourceGovernorStatus, sess Session, v *memberView, fail func(string, string), why string) {
	if err := sess.Exec(ctx, DisableSQL); err == nil {
		st.RolledBackMembers = append(st.RolledBackMembers, v.name)
		fail(StateRolledBack, why+"; Resource Governor DISABLED on this member through the held session")
		return
	}
	if set.Spec.ResourceGovernor.RemoteDAC {
		if dac, err := r.SQL.DAC(ctx, v.target); err == nil {
			defer func() { _ = dac.Close() }()
			if err := dac.Exec(ctx, DisableSQL); err == nil {
				st.RolledBackMembers = append(st.RolledBackMembers, v.name)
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
	// The group controller's credential Secret (SQLOP-7): sqlop-login-<group>.
	if err := r.reader().Get(ctx, types.NamespacedName{Name: "sqlop-login-" + g.Name, Namespace: g.Namespace}, s); err != nil {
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
func summarize(set *sqlv1alpha1.SQLInstanceSet, st *sqlv1alpha1.ResourceGovernorStatus, dfp, mode string) {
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
		if m.State == StatePending && strings.Contains(m.Message, "; refused: ") {
			refused = append(refused, m.Name+": "+m.Message[strings.Index(m.Message, "refused: "):])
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
	states := make([]string, 0, len(st.Members))
	for _, m := range st.Members {
		states = append(states, fmt.Sprintf("%s=%s(enabled=%v)", m.Name, m.State, m.Enabled))
	}
	switch {
	case st.FailedFingerprint == dfp && mode == modeLastGood:
		setCond(set, CondRolledBack, metav1.ConditionTrue, "ReturningToLastGood", st.FailureMessage+
			"; every member returns to the last configuration applied on all members ("+st.LastGood.Fingerprint+"); the new one is tried again when the spec changes. Members: "+strings.Join(states, ", "))
	case st.FailedFingerprint == dfp:
		why := "no configuration was ever applied on all members"
		switch {
		case st.FailedClassifierChange:
			why = "the operator's current classifier itself failed its proof (a restore never brings back an older classifier)"
		case st.RestoreFailed:
			why = "returning to the last good configuration failed as well"
		}
		setCond(set, CondRolledBack, metav1.ConditionTrue, "DisabledEverywhere", st.FailureMessage+"; "+why+
			", so Resource Governor is DISABLED on every member (consistent, no limits) until the spec changes. Members: "+strings.Join(states, ", "))
	case len(rolled) > 0:
		setCond(set, CondRolledBack, metav1.ConditionTrue, "RolledBack", strings.Join(rolled, "; "))
	default:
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
