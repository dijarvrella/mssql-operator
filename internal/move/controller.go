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
	"context"
	"fmt"
	"maps"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/group"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

// Reconciler reconciles SQLDatabaseMove objects.
type Reconciler struct {
	client.Client
	// APIReader reads the instance set, groups, Secrets (by name) and Leases from the API server.
	APIReader client.Reader
	SQL       SQL
	Runner    *Runner
	Recorder  events.EventRecorder
	Now       func() time.Time
	// HistoryEvery overrides how often the source history is re-read (tests); 0 = one minute.
	HistoryEvery time.Duration
	// Sources is a fixed allowlist of source endpoints (tests). Without it, SourcesFile is read and
	// re-read on change (--move-sources-file); an empty, missing or invalid allowlist disables every
	// source access: no move reads or writes any old-tier instance.
	Sources     map[string]SourceEndpoint
	SourcesFile string
	// MaxConcurrentReconciles is --move-concurrency: how many moves are reconciled at once (one pass
	// per move at a time; 0 = 1). SQLOP-33.
	MaxConcurrentReconciles int
	// memberLocks makes the disk budget and the restore slot one step per member (leases.go).
	memberLocks sync.Map

	tails tailResults

	srcMu      sync.RWMutex
	current    map[string]SourceEndpoint
	sourcesErr string
	sourcesSum string
	loaded     bool
	// entries holds, per move with a started cutover, the allowlist entry it held at the cutover
	// gate (in memory only): an invalid or missing file is not an instruction to stop a tail.
	entries map[types.UID]SourceEndpoint

	mu      sync.Mutex
	history map[types.UID]cachedHistory
}

type cachedHistory struct {
	h        *History
	complete bool // every history host answered
	at       time.Time
}

// +kubebuilder:rbac:groups=sqlop.digitaldisruptors.tech,resources=sqldatabasemoves,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=sqlop.digitaldisruptors.tech,resources=sqldatabasemoves/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=sqlop.digitaldisruptors.tech,resources=sqldatabasemoves/finalizers,verbs=update
// +kubebuilder:rbac:groups=sqlop.digitaldisruptors.tech,resources=sqldatabasegroups,verbs=get;list;watch;create
// +kubebuilder:rbac:groups=sqlop.digitaldisruptors.tech,resources=sqlinstancesets,verbs=get;list;watch
// +kubebuilder:rbac:groups=coordination.k8s.io,resources=leases,verbs=get;list;create;update;delete
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch
// +kubebuilder:rbac:groups="",resources=configmaps,verbs=get;create;update
// +kubebuilder:rbac:groups="",resources=pods,verbs=get
// +kubebuilder:rbac:groups=apps,resources=statefulsets,verbs=get

// Secrets: the source credential Secret is read by name through the namespaced Role in
// config/sql-namespace-rbac (no cluster-wide rule is added for it); the sa Secret of the instance
// set and the group's login credential Secret are read with the get the operator already has.

type state struct {
	orig, mv *sqlv1alpha1.SQLDatabaseMove
	set      *sqlv1alpha1.SQLInstanceSet
	members  []string
	targets  map[string]Target // members with a pod IP, as sa
	podIP    map[string]string
	source   Target
	others   []Target // HistoryHosts
	endpoint SourceEndpoint
	// ledgerOK: the operator's record exists and matches the status this pass.
	ledgerOK bool
	// lostHonoured are the members a person declared lost that the way back honoured.
	lostHonoured []string
	// rec is the operator's record as read or written in this pass (nil = read it again).
	rec *ledgerRecord
	// recordPending: a fact the way back relies on (an honoured statement) is in the status but
	// not yet in the record; it is written before any statement is sent.
	recordPending bool
	// sourceLost says why a cutover that sent REMOVE cannot reach its source this pass.
	sourceLost string
	hist       *History
	histOK     bool // every history host answered this read
	// loginProblem says why the tenant namespace of the group's login is not paired with the group
	// ("" = paired or no login); read by pre-seed, it keeps ReadyForCutover False (SQLOP-21).
	loginProblem string
	now          time.Time
	requeue      time.Duration
}

func (st *state) want(d time.Duration) {
	if d > 0 && (st.requeue == 0 || d < st.requeue) {
		st.requeue = d
	}
}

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

func (r *Reconciler) event(mv *sqlv1alpha1.SQLDatabaseMove, typ, reason, msg string) {
	if r.Recorder != nil {
		r.Recorder.Eventf(mv, nil, typ, reason, "Reconcile", "%s", msg)
	}
}

func setCond(mv *sqlv1alpha1.SQLDatabaseMove, typ string, s metav1.ConditionStatus, reason, msg string) {
	if len(msg) > 2000 {
		msg = msg[:2000]
	}
	apimeta.SetStatusCondition(&mv.Status.Conditions, metav1.Condition{Type: typ, Status: s, Reason: reason, Message: msg, ObservedGeneration: mv.Generation})
}

func mt(t time.Time) *metav1.Time { m := metav1.NewTime(t); return &m }

func jobPrefix(mv *sqlv1alpha1.SQLDatabaseMove) string {
	return mv.Namespace + "/" + mv.Name + "@"
}

func memberKey(mv *sqlv1alpha1.SQLDatabaseMove, member string) string {
	return jobPrefix(mv) + mv.Spec.InstanceSet + "/" + member
}

func sourceKey(mv *sqlv1alpha1.SQLDatabaseMove) string { return jobPrefix(mv) + "source" }

// Members are the members the move restores onto (and the group's placement members): the spec
// list, else the members recorded when the move started restoring (status.members, then
// status.cutover.members), else min(3, Active members) of the set (2 on Standard): the preferred
// primary and the next Active members in the set's order. Never every member of the set: a set may
// have up to 16 (docs/design/18-scale-out.md 5.1).
func Members(mv *sqlv1alpha1.SQLDatabaseMove, set *sqlv1alpha1.SQLInstanceSet) []string {
	if len(mv.Spec.Group.Members) > 0 {
		return mv.Spec.Group.Members
	}
	if c := mv.Status.Cutover; c != nil && len(c.Members) > 0 {
		return c.Members
	}
	if len(mv.Status.Members) > 0 {
		out := make([]string, 0, len(mv.Status.Members))
		for _, ms := range mv.Status.Members {
			out = append(out, ms.Member)
		}
		return out
	}
	n := 3
	if instanceset.Edition(set).IsStandard() {
		n = 2
	}
	pp := mv.Spec.Group.PreferredPrimary
	take := map[string]bool{}
	if group.MemberActive(set, pp) {
		take[pp] = true
	}
	// the effective members: the last valid ones until the set controller accepted the spec
	effective := instanceset.EffectiveMembers(set)
	for _, m := range effective {
		if len(take) < n && group.MemberActive(set, m.Name) {
			take[m.Name] = true
		}
	}
	out := []string{}
	for _, m := range effective { // in the set's order
		if take[m.Name] {
			out = append(out, m.Name)
		}
	}
	return out
}

func createGroup(mv *sqlv1alpha1.SQLDatabaseMove) bool {
	return mv.Spec.Group.Create == nil || *mv.Spec.Group.Create
}

func prefixes(mv *sqlv1alpha1.SQLDatabaseMove) []string {
	out := []string{mv.Spec.Backup.URLPrefix}
	if p := mv.Spec.Rollback.NewTierBackupURLPrefix; p != "" && p != mv.Spec.Backup.URLPrefix {
		out = append(out, p)
	}
	return out
}

// Validate checks the move against its instance set.
func Validate(mv *sqlv1alpha1.SQLDatabaseMove, set *sqlv1alpha1.SQLInstanceSet) []string {
	var p []string
	inSet := map[string]bool{}
	for _, m := range instanceset.EffectiveMembers(set) {
		inSet[m.Name] = true
	}
	members := Members(mv, set)
	seen := map[string]bool{}
	for _, m := range members {
		if !inSet[m] {
			p = append(p, fmt.Sprintf("member %q is not a member of SQLInstanceSet %s", m, set.Name))
		}
		if seen[m] {
			p = append(p, fmt.Sprintf("member %q is listed twice", m))
		}
		seen[m] = true
	}
	if !slices.Contains(members, mv.Spec.Group.PreferredPrimary) {
		p = append(p, fmt.Sprintf("group.preferredPrimary %q is not one of the members", mv.Spec.Group.PreferredPrimary))
	}
	// A restore starts only on an Active member (design 18): never one still Joining, Draining or
	// Drained. A member the move already restores onto stays.
	started := map[string]bool{}
	for _, m := range mv.Status.Members {
		started[m.Member] = true
	}
	for _, m := range members {
		if inSet[m] && !started[m] && !instanceset.Placeable(set, m) {
			p = append(p, fmt.Sprintf("member %q is not Active (Joining, Draining or Drained); a move restores only onto Active members", m))
		}
	}
	standard := instanceset.Edition(set).IsStandard()
	switch {
	case standard && len(members) != 2:
		p = append(p, fmt.Sprintf("Standard edition needs exactly 2 members, got %d", len(members)))
	case !standard && (len(members) < 2 || len(members) > 3):
		p = append(p, fmt.Sprintf("Enterprise needs 2 or 3 members, got %d", len(members)))
	}
	for _, pre := range prefixes(mv) {
		if IsDisk(pre) {
			continue
		}
		bc := set.Spec.BackupCredential
		if bc == nil || !strings.HasPrefix(pre, strings.TrimSuffix(bc.URL, "/")) {
			p = append(p, fmt.Sprintf("backup location %s is not covered by the instance set's backup credential (spec.backupCredential.url); the members cannot read it", pre))
		}
	}
	if c := mv.Status.Cutover; c != nil && c.PreferredPrimary != "" && (c.PreferredPrimary != mv.Spec.Group.PreferredPrimary || !slices.Equal(c.Members, members)) {
		p = append(p, fmt.Sprintf("group.preferredPrimary/members differ from the values recorded when the cutover started (%s, %v); they cannot change during a cutover", c.PreferredPrimary, c.Members))
	}
	if id := mv.Status.SourceIdentity; id != nil && id.Endpoint != mv.Spec.Source.Endpoint {
		p = append(p, fmt.Sprintf("source.endpoint differs from the endpoint pinned at the first read (%s)", id.Endpoint))
	}
	return p
}

// Reconcile drives one move. Its requeue carries the move's queue priority (priority.go).
func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (out ctrl.Result, retErr error) {
	mv := &sqlv1alpha1.SQLDatabaseMove{}
	defer func() { out.Priority = ptr.To(priorityOf(mv)) }()
	if err := r.reader().Get(ctx, req.NamespacedName, mv); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !mv.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, r.handleDeletion(ctx, mv)
	}
	if !controllerutil.ContainsFinalizer(mv, Finalizer) {
		controllerutil.AddFinalizer(mv, Finalizer)
		if err := r.Update(ctx, mv); err != nil {
			return ctrl.Result{}, err
		}
	}
	st := &state{orig: mv.DeepCopy(), mv: mv, now: r.now()}
	res, err := r.drive(ctx, st)
	if err != nil {
		if apierrors.IsConflict(err) {
			return ctrl.Result{RequeueAfter: 2 * time.Second}, nil
		}
		if outsideGroup(mv) {
			// The alarm is shown even when the pass failed for another reason.
			_ = r.Status().Patch(ctx, mv, client.MergeFromWithOptions(st.orig, client.MergeFromWithOptimisticLock{}))
		}
		return ctrl.Result{}, err
	}
	mv.Status.ObservedGeneration = mv.Generation
	if err := r.Status().Patch(ctx, mv, client.MergeFromWithOptions(st.orig, client.MergeFromWithOptimisticLock{})); err != nil {
		if apierrors.IsConflict(err) {
			return ctrl.Result{RequeueAfter: 2 * time.Second}, nil
		}
		return ctrl.Result{}, err
	}
	if st.ledgerOK {
		if err := r.writeLedger(ctx, mv, entryNote(st.endpoint)); err != nil {
			return ctrl.Result{}, err
		}
	}
	return res, nil
}

// persist writes the status now (before a statement whose start must be on record).
// The patch is sent from a copy: decoding the answer into st.mv would replace the status structs
// that the running step still holds pointers to.
func (r *Reconciler) persist(ctx context.Context, st *state) error {
	obj := st.mv.DeepCopy()
	if err := r.Status().Patch(ctx, obj, client.MergeFromWithOptions(st.orig, client.MergeFromWithOptimisticLock{})); err != nil {
		return err
	}
	st.mv.ResourceVersion = obj.ResourceVersion
	st.orig = st.mv.DeepCopy()
	st.rec = nil
	// The operator's own record follows before any statement is sent.
	if err := r.writeLedger(ctx, st.mv, entryNote(st.endpoint)); err != nil {
		return err
	}
	st.recordPending = false
	return nil
}

func (r *Reconciler) drive(ctx context.Context, st *state) (ctrl.Result, error) {
	mv := st.mv
	// The "outside its group" alarm needs nothing but the recorded REMOVE time: it is raised before
	// the record, the allowlist or the credential is consulted, and no other condition replaces it.
	outsideGroupAlarm(mv, st.now)
	set := &sqlv1alpha1.SQLInstanceSet{}
	if err := r.reader().Get(ctx, types.NamespacedName{Name: mv.Spec.InstanceSet, Namespace: mv.Namespace}, set); err != nil {
		if apierrors.IsNotFound(err) {
			r.invalid(st, fmt.Sprintf("SQLInstanceSet %s not found", mv.Spec.InstanceSet))
			return ctrl.Result{RequeueAfter: time.Minute}, nil
		}
		return ctrl.Result{}, err
	}
	st.set = set
	st.members = Members(mv, set)
	if problems := Validate(mv, set); len(problems) > 0 {
		r.invalid(st, strings.Join(problems, "; "))
		return ctrl.Result{RequeueAfter: time.Minute}, nil
	}
	if msg, err := r.conflict(ctx, mv); err != nil {
		return ctrl.Result{}, err
	} else if msg != "" {
		r.invalid(st, msg)
		return ctrl.Result{RequeueAfter: time.Minute}, nil
	}
	setCond(mv, CondValid, metav1.ConditionTrue, "SpecValid", "")
	if mv.Status.Phase == PhaseFinalized {
		return ctrl.Result{}, nil
	}
	if reason, msg, err := r.ensureLedger(ctx, mv); err != nil {
		return ctrl.Result{}, err
	} else if reason != "" {
		if reason != ReasonStatusMismatch || !mv.Spec.Rollback.Requested {
			setCond(mv, CondBlocked, metav1.ConditionTrue, reason, msg)
			return ctrl.Result{RequeueAfter: time.Minute}, nil
		}
		// SQLOP-21 (dev 2026-11-24): a mismatch must not keep the tenant's database stuck when a
		// person asked for the way back. The rollback goes on: it decides from the source and the
		// members themselves (msdb, the database states, the recorded facts are only added to),
		// and every statement it sends carries its own guard.
		r.event(mv, corev1.EventTypeWarning, reason, msg+" The requested rollback goes on; it decides from what the source and the members show")
	}
	st.ledgerOK = true
	if err := r.targets(ctx, st); err != nil {
		return ctrl.Result{}, err
	}
	if !r.allowlistLoaded() {
		// After a restart the loader's first read comes within seconds; no condition is changed.
		return ctrl.Result{RequeueAfter: 2 * time.Second}, nil
	}
	if ok, err := r.sourceTarget(ctx, st); err != nil {
		if outsideGroup(mv) {
			st.sourceLost = "the source credential cannot be read: " + err.Error()
			r.outsideAlarm(st, st.sourceLost)
			return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
		}
		return ctrl.Result{}, err
	} else if !ok {
		if st.sourceLost != "" {
			r.outsideAlarm(st, st.sourceLost)
			return ctrl.Result{RequeueAfter: 30 * time.Second}, nil
		}
		return ctrl.Result{RequeueAfter: time.Minute}, nil
	}
	r.honourAnnotations(st)

	switch {
	case mv.Spec.Finalize && (mv.Status.Phase == PhaseCutOver || mv.Status.Phase == PhaseRolledBack):
		r.finalize(st)
		return ctrl.Result{}, nil
	case mv.Spec.Finalize:
		setCond(mv, CondBlocked, metav1.ConditionTrue, "FinalizeTooEarly", "finalize is accepted only after a completed cutover (phase CutOver) or rollback (phase RolledBack); phase is "+mv.Status.Phase)
	case mv.Status.Phase == PhaseRolledBack:
		return ctrl.Result{}, nil
	}
	if mv.Spec.Rollback.Requested || mv.Status.Rollback != nil {
		if err := r.rollback(ctx, st); err != nil {
			return ctrl.Result{}, err
		}
	} else if mv.Status.Cutover != nil || mv.Spec.Cutover.Requested {
		if err := r.cutover(ctx, st); err != nil {
			return ctrl.Result{}, err
		}
	} else {
		if err := r.preseed(ctx, st, false); err != nil {
			return ctrl.Result{}, err
		}
	}
	if st.requeue == 0 {
		st.requeue = 30 * time.Second
	}
	return ctrl.Result{RequeueAfter: st.requeue}, nil
}

func (r *Reconciler) invalid(st *state, msg string) {
	// A move in the middle of a cutover or rollback keeps its phase; only the condition says why
	// nothing happens.
	if st.mv.Status.Cutover == nil && st.mv.Status.Rollback == nil {
		st.mv.Status.Phase = PhaseInvalid
	}
	setCond(st.mv, CondValid, metav1.ConditionFalse, "SpecInvalid", msg)
}

// conflict refuses a second move of the same database into the same instance set or the same
// group, and a second move of the same SOURCE database (same allowlist endpoint, or the same
// pinned source instance) whatever its target: at most one move per source database that is not
// finalized. The older object wins; the newer does nothing.
func (r *Reconciler) conflict(ctx context.Context, mv *sqlv1alpha1.SQLDatabaseMove) (string, error) {
	list := &sqlv1alpha1.SQLDatabaseMoveList{}
	if err := r.List(ctx, list); err != nil {
		return "", err
	}
	srcs, _ := r.sources()
	sameSource := func(o *sqlv1alpha1.SQLDatabaseMove) bool {
		a, b := o.Status.SourceIdentity, mv.Status.SourceIdentity
		// The same availability database (group id + group_database_id) is the same source whatever
		// the name or entry it is reached through. The family GUID alone is not: a copy restored
		// under another name (the -test replicas) shares it.
		if a != nil && b != nil && a.GroupID != "" && a.GroupDatabaseID != "" &&
			strings.EqualFold(a.GroupID, b.GroupID) && strings.EqualFold(a.GroupDatabaseID, b.GroupDatabaseID) {
			return true
		}
		if !strings.EqualFold(o.Spec.DatabaseName, mv.Spec.DatabaseName) {
			return false
		}
		if o.Spec.Source.Endpoint == mv.Spec.Source.Endpoint {
			return true
		}
		if a != nil && b != nil && (strings.EqualFold(a.BrokerGUID, b.BrokerGUID) || strings.EqualFold(a.Server, b.Server) || a.Address == b.Address) {
			return true
		}
		// The same instance under two allowlist names (any shared address).
		ea, oka := srcs[o.Spec.Source.Endpoint]
		eb, okb := srcs[mv.Spec.Source.Endpoint]
		if oka && okb {
			for _, x := range ea.Addresses() {
				if slices.Contains(eb.Addresses(), x) {
					return true
				}
			}
		}
		return false
	}
	// A move whose cutover touched the source, or whose rollback started, has precedence over any
	// other move of that source: nothing may stop its safety checks or its way back.
	if moveActive(mv) {
		return "", nil
	}
	for i := range list.Items {
		o := &list.Items[i]
		if (o.Name == mv.Name && o.Namespace == mv.Namespace) || o.Status.Phase == PhaseFinalized {
			continue
		}
		sameTarget := o.Namespace == mv.Namespace && ((o.Spec.InstanceSet == mv.Spec.InstanceSet && strings.EqualFold(o.Spec.DatabaseName, mv.Spec.DatabaseName)) || o.Spec.Group.Name == mv.Spec.Group.Name)
		if !sameTarget && !sameSource(o) {
			continue
		}
		older := o.CreationTimestamp.Before(&mv.CreationTimestamp) || (o.CreationTimestamp.Equal(&mv.CreationTimestamp) && o.Namespace+"/"+o.Name < mv.Namespace+"/"+mv.Name)
		if older || moveActive(o) {
			return fmt.Sprintf("SQLDatabaseMove %s/%s already moves database %s (source %s, group %s) and is not finalized; this move does nothing",
				o.Namespace, o.Name, o.Spec.DatabaseName, o.Spec.Source.Endpoint, o.Spec.Group.Name), nil
		}
	}
	return "", nil
}

// targets builds the sa connection of every member with a pod IP.
func (r *Reconciler) targets(ctx context.Context, st *state) error {
	st.targets, st.podIP = map[string]Target{}, map[string]string{}
	ref := st.set.Spec.SAPasswordSecretRef
	s := &corev1.Secret{}
	if err := r.reader().Get(ctx, types.NamespacedName{Name: ref.Name, Namespace: st.set.Namespace}, s); err != nil {
		if apierrors.IsNotFound(err) {
			setCond(st.mv, CondBlocked, metav1.ConditionTrue, "NoMemberCredentials", "the instance set's sa password Secret "+ref.Name+" was not found")
			return nil
		}
		return err
	}
	pw := string(s.Data[ref.Key])
	for _, ms := range st.set.Status.Members {
		if ms.PodIP == "" || !slices.Contains(st.members, ms.Name) {
			continue
		}
		st.podIP[ms.Name] = ms.PodIP
		st.targets[ms.Name] = Target{Host: ms.PodIP, Port: group.SQLPort, User: "sa", Password: pw}
	}
	return nil
}

func splitHostPort(hp string, def int) (string, int) {
	if h, p, err := net.SplitHostPort(hp); err == nil {
		if n, err := strconv.Atoi(p); err == nil {
			return h, n
		}
	}
	return hp, def
}

// sourceTarget resolves the move's source from the operator's allowlist and reads the credential
// Secret the allowlist entry names (by name, through the namespaced Role). The move object names
// only the entry.
func (r *Reconciler) sourceTarget(ctx context.Context, st *state) (bool, error) {
	srcs, bad := r.sources()
	ep, ok := srcs[st.mv.Spec.Source.Endpoint]
	if bad != "" {
		ok = false
	}
	if outsideGroup(st.mv) {
		// A cutover that sent REMOVE keeps the entry it held at the gate. An invalid or missing
		// file is not an instruction: the snapshot of this process is used. A valid file that
		// removed or changed the entry is a person's stop.
		snap, held := r.entrySnapshot(st.mv)
		switch {
		case bad != "" && held:
			ep, ok, bad = snap, true, ""
		case bad != "":
			st.sourceLost = "the source allowlist is invalid or missing and this operator process holds no snapshot of the entry (it restarted): the source cannot be reached"
			return false, nil
		case !ok:
			st.sourceLost = "the source's entry was removed from the allowlist (a person's stop): nothing more is sent"
			return false, nil
		case held && !sameEntry(snap, ep):
			st.sourceLost = "the source's allowlist entry changed during the cutover (a person's stop): nothing more is sent"
			return false, nil
		case !held:
			// After a restart: compare with the fingerprint recorded at the cutover gate.
			_, rec, err := r.readLedger(ctx, st.mv)
			if err != nil {
				return false, err
			}
			if rec == nil || rec.EntryHash == "" || rec.EntryHash != entryHash(entryNote(ep)) {
				st.sourceLost = "the source's allowlist entry differs from the one recorded at the cutover gate (or none was recorded) after an operator restart (a person's stop): nothing more is sent"
				return false, nil
			}
		}
	}
	if bad != "" {
		st.mv.Status.Phase = blockedUnlessActive(st.mv)
		if c := apimeta.FindStatusCondition(st.mv.Status.Conditions, CondBlocked); c == nil || c.Reason != "SourceAllowlistInvalid" {
			r.event(st.mv, corev1.EventTypeWarning, "SourceAllowlistInvalid", bad)
		}
		setCond(st.mv, CondBlocked, metav1.ConditionTrue, "SourceAllowlistInvalid", bad+"; the move controller has no source access until a valid file is in place (nothing is read from or sent to any old-tier instance)")
		return false, nil
	}
	if !ok {
		st.mv.Status.Phase = blockedUnlessActive(st.mv)
		why := "the operator's source allowlist (--move-sources-file) is empty: the move controller has no source access"
		if len(srcs) > 0 {
			why = fmt.Sprintf("source endpoint %q is not in the operator's source allowlist (--move-sources-file)", st.mv.Spec.Source.Endpoint)
		}
		setCond(st.mv, CondBlocked, metav1.ConditionTrue, "SourceNotAllowed", why+"; nothing is read from or sent to any old-tier instance")
		return false, nil
	}
	ref := ep.CredentialsSecret
	s := &corev1.Secret{}
	if err := r.reader().Get(ctx, types.NamespacedName{Name: ref.Name, Namespace: ref.Namespace}, s); err != nil {
		if apierrors.IsNotFound(err) || apierrors.IsForbidden(err) {
			st.mv.Status.Phase = blockedUnlessActive(st.mv)
			setCond(st.mv, CondBlocked, metav1.ConditionTrue, "SourceCredentials", fmt.Sprintf(
				"the source credential Secret %s/%s of endpoint %s cannot be read (%s); create it and the Role of config/sql-namespace-rbac that names it",
				ref.Namespace, ref.Name, ep.Name, apierrors.ReasonForError(err)))
			return false, nil
		}
		return false, err
	}
	user, pw := string(s.Data[ref.UsernameKey]), string(s.Data[ref.PasswordKey])
	if user == "" || pw == "" {
		st.mv.Status.Phase = blockedUnlessActive(st.mv)
		setCond(st.mv, CondBlocked, metav1.ConditionTrue, "SourceCredentials", fmt.Sprintf("the source credential Secret %s/%s has no %s or %s key", ref.Namespace, ref.Name, ref.UsernameKey, ref.PasswordKey))
		return false, nil
	}
	st.endpoint = ep
	if st.mv.Status.Cutover != nil {
		r.holdEntry(st.mv, ep)
	}
	st.source = ep.Target(ep.Host, ep.Port, user, pw)
	st.others = nil
	for _, hp := range ep.HistoryHosts {
		h, p := splitHostPort(hp, 1433)
		st.others = append(st.others, ep.Target(h, p, user, pw))
	}
	return true, nil
}

// blockedUnlessActive keeps CuttingOver / RollingBack / CutOver while a problem is reported.
func blockedUnlessActive(mv *sqlv1alpha1.SQLDatabaseMove) string {
	p := PhaseBlocked
	switch mv.Status.Phase {
	case PhaseCuttingOver, PhaseRollingBack, PhaseCutOver, PhaseRolledBack:
		return mv.Status.Phase
	}
	return p
}

// honourAnnotations applies the retry and reset-chain annotations once per new value.
func (r *Reconciler) honourAnnotations(st *state) {
	mv := st.mv
	if v := mv.Annotations[AnnotationRetry]; v != "" && v != mv.Status.RetryToken {
		mv.Status.RetryToken = v
		if c := mv.Status.Cutover; c != nil {
			c.Attempts = 0
			if c.HaltedAt != nil {
				// A new try of the tail inside the window gets a fresh alarm clock.
				c.HaltedAt, c.TailClockFrom = nil, mt(st.now)
			}
		}
		if rb := mv.Status.Rollback; rb != nil {
			rb.Attempts = 0
		}
		for i := range mv.Status.Members {
			m := &mv.Status.Members[i]
			m.Failures, m.Deadlocks, m.AutoResets, m.FirstError, m.LastError = 0, 0, 0, "", ""
		}
	}
	if v := mv.Annotations[AnnotationResetChain]; v != "" && v != mv.Status.ResetToken && mv.Status.Cutover == nil {
		mv.Status.ResetToken = v
		mv.Status.ChainBreak = ""
		for i := range mv.Status.Members {
			m := &mv.Status.Members[i]
			// RestoreStartedAt is kept: a copy the move created can be restored over; any other
			// copy still blocks (StaleCopy).
			m.LastApplied, m.Failures, m.Message, m.State = nil, 0, "", MemberReset
			m.Deadlocks, m.AutoResets, m.FirstError, m.LastError, m.RestartFromFull = 0, 0, "", "", true
		}
		r.event(mv, corev1.EventTypeNormal, "ChainReset", "chain break and member progress cleared by annotation; pre-seed restarts from the newest full backup")
	}
}

// readHistory reads (or reuses, at most historyEvery old) the merged history of the source group.
func (r *Reconciler) readHistory(ctx context.Context, st *state, force bool) error {
	mv := st.mv
	r.mu.Lock()
	if r.history == nil {
		r.history = map[types.UID]cachedHistory{}
	}
	c, ok := r.history[mv.UID]
	r.mu.Unlock()
	every := historyEvery
	if r.HistoryEvery > 0 {
		every = r.HistoryEvery
	}
	if ok && !force && st.now.Sub(c.at) < every {
		st.hist, st.histOK = c.h, c.complete
		return nil
	}
	from := ""
	all := true
	var lsns []string
	for _, ms := range mv.Status.Members {
		if ms.LastApplied == nil {
			all = false
			continue
		}
		lsns = append(lsns, ms.LastApplied.LastLSN)
	}
	if all && len(lsns) > 0 {
		from = MinLSN(lsns...)
	}
	days := mv.Spec.Backup.HistoryDays
	if days == 0 {
		days = 15
	}
	h, err := r.SQL.History(ctx, st.source, mv.Spec.DatabaseName, from, days, historyLimit)
	if err != nil {
		return fmt.Errorf("source history: %w", err)
	}
	hs := []*History{h}
	complete := true
	for _, o := range st.others {
		oh, err := r.SQL.History(ctx, o, mv.Spec.DatabaseName, from, days, historyLimit)
		if err != nil {
			complete = false
			continue
		}
		hs = append(hs, oh)
	}
	if mv.Status.Cutover != nil || mv.Status.Rollback != nil {
		// Log backups of this cutover that msdb does not know (ChainExtras) are part of the chain.
		if _, rec, err := r.readLedger(ctx, mv); err == nil && rec != nil && len(rec.ChainExtras) > 0 {
			hs = append(hs, &History{Logs: slices.Clone(rec.ChainExtras)})
		}
	}
	st.hist, st.histOK = Merge(hs...), complete
	mv.Status.HistoryReadAt = mt(st.now)
	r.mu.Lock()
	r.history[mv.UID] = cachedHistory{h: st.hist, complete: complete, at: st.now}
	r.mu.Unlock()
	return nil
}

func ref(b *BackupSet) *sqlv1alpha1.MoveBackupRef {
	if b == nil {
		return nil
	}
	out := &sqlv1alpha1.MoveBackupRef{Type: b.Type, Devices: b.Devices, FirstLSN: b.FirstLSN, LastLSN: b.LastLSN, Bytes: b.Bytes}
	if !b.Finished.IsZero() {
		out.Finished = mt(b.Finished)
	}
	return out
}

func memberStatus(mv *sqlv1alpha1.SQLDatabaseMove, m string) *sqlv1alpha1.MoveMemberStatus {
	for i := range mv.Status.Members {
		if mv.Status.Members[i].Member == m {
			return &mv.Status.Members[i]
		}
	}
	mv.Status.Members = append(mv.Status.Members, sqlv1alpha1.MoveMemberStatus{Member: m, State: MemberPending})
	return &mv.Status.Members[len(mv.Status.Members)-1]
}

// handleDeletion: a move is deleted freely unless it is in the middle of a cutover or rollback (or a
// statement is running), where the confirm annotation is needed. Nothing in SQL is dropped; the
// move's restore slot Leases are released.
func (r *Reconciler) handleDeletion(ctx context.Context, mv *sqlv1alpha1.SQLDatabaseMove) error {
	if !controllerutil.ContainsFinalizer(mv, Finalizer) {
		return nil
	}
	active := mv.Status.Phase == PhaseCuttingOver || mv.Status.Phase == PhaseRollingBack || (r.Runner != nil && r.Runner.Busy(jobPrefix(mv)))
	if active && mv.Annotations[AnnotationConfirmDelete] != mv.Name {
		orig := mv.DeepCopy()
		setCond(mv, CondBlocked, metav1.ConditionTrue, "DeletionNotConfirmed", fmt.Sprintf(
			"the move is %s; deleting it loses the record of the steps taken. Set annotation %s=%s to delete anyway (nothing in SQL is dropped)",
			mv.Status.Phase, AnnotationConfirmDelete, mv.Name))
		return r.Status().Patch(ctx, mv, client.MergeFrom(orig))
	}
	if err := r.releaseSlots(ctx, mv, ""); err != nil {
		return err
	}
	controllerutil.RemoveFinalizer(mv, Finalizer)
	return r.Update(ctx, mv)
}

// finalize records what a person may clean up. Nothing is dropped.
func (r *Reconciler) finalize(st *state) {
	mv := st.mv
	db := mv.Spec.DatabaseName
	var notes []string
	server := mv.Status.SourceServer
	if server == "" {
		server = mv.Spec.Source.Endpoint
	}
	if mv.Status.Phase == PhaseCutOver {
		notes = append(notes,
			fmt.Sprintf("source %s: database %s is RESTORING since the tail-log backup (%s); no tenant can write it. After the rollback window, a person may run DROP DATABASE %s there.", server, db, deviceList(mv.Status.Cutover.Tail), quoteName(db)))
		if ag := mv.Spec.Source.AvailabilityGroup; ag != "" {
			notes = append(notes, fmt.Sprintf("the old secondary of %s still has a RESTORING copy of %s (removed from the group at cutover); drop it there by hand the same way.", ag, db))
		}
		notes = append(notes, "the tail-log backup and the source's earlier backups stay in the backup store under "+mv.Spec.Backup.URLPrefix+"; keep them for the retention period.")
	} else {
		notes = append(notes, fmt.Sprintf("members %s: the copies of %s made by the move (RESTORING, or recovered and taken back WITH NORECOVERY) stay; drop them by hand before a new move of this database (the move never restores over a copy it did not create).", strings.Join(st.members, ", "), db))
		if mv.Status.Rollback != nil && mv.Status.Rollback.Path == PathAfterRecovery {
			notes = append(notes, fmt.Sprintf("the availability group of SQLDatabaseGroup %s stays on the members without the database; drop it with DROP AVAILABILITY GROUP on each member once nothing refers to it.", mv.Spec.Group.Name))
		}
		if ag := mv.Spec.Source.AvailabilityGroup; ag != "" {
			notes = append(notes, fmt.Sprintf("the old secondary of %s must rejoin %s: restore the backups taken since the removal on it WITH NORECOVERY and run ALTER DATABASE %s SET HADR AVAILABILITY GROUP = %s, or let it be re-seeded; check it before the next move.", ag, db, quoteName(db), quoteName(ag)))
		}
	}
	mv.Status.Cleanup = notes
	mv.Status.FinalizedAt = mt(st.now)
	mv.Status.Phase = PhaseFinalized
	setCond(mv, CondBlocked, metav1.ConditionFalse, "None", "")
	r.event(mv, corev1.EventTypeNormal, "Finalized", "move marked complete; status.cleanup lists what a person may clean up (nothing was dropped)")
}

func deviceList(b *sqlv1alpha1.MoveBackupRef) string {
	if b == nil {
		return "unknown"
	}
	return strings.Join(b.Devices, ", ")
}

// moveActive: the move's cutover sent (or is about to send) a statement to the source or a member's
// recovery, or its rollback started.
func moveActive(mv *sqlv1alpha1.SQLDatabaseMove) bool {
	if mv.Status.Rollback != nil {
		return true
	}
	c := mv.Status.Cutover
	return c != nil && (c.RemoveSentAt != nil || c.TailURL != "" || c.RecoverSentTo != "")
}

// outsideGroup: the cutover sent REMOVE and has no tail yet; the source may be ONLINE outside its
// group, and the alarm is driven by the recorded REMOVE time alone.
func outsideGroup(mv *sqlv1alpha1.SQLDatabaseMove) bool {
	c := mv.Status.Cutover
	return c != nil && c.RemoveSentAt != nil && c.Tail == nil && mv.Status.Rollback == nil
}

// outsideAlarm raises SourceOutsideGroup for a pass that cannot run the tail (source unreachable,
// allowlist invalid or entry removed, operator restarted).
func (r *Reconciler) outsideAlarm(st *state, why string) {
	mv := st.mv
	mv.Status.Phase = PhaseCuttingOver
	setCond(mv, CondBlocked, metav1.ConditionTrue, ReasonOutsideGroup, outsideGroupMessage(st, why))
	setCond(mv, CondCutover, metav1.ConditionFalse, ReasonOutsideGroup, "the tail cannot be taken; see condition Blocked")
}

func (r *Reconciler) entrySnapshot(mv *sqlv1alpha1.SQLDatabaseMove) (SourceEndpoint, bool) {
	r.srcMu.RLock()
	defer r.srcMu.RUnlock()
	e, ok := r.entries[mv.UID]
	return e, ok
}

func (r *Reconciler) holdEntry(mv *sqlv1alpha1.SQLDatabaseMove, e SourceEndpoint) {
	r.srcMu.Lock()
	defer r.srcMu.Unlock()
	if r.entries == nil {
		r.entries = map[types.UID]SourceEndpoint{}
	}
	if _, ok := r.entries[mv.UID]; !ok {
		r.entries[mv.UID] = e
	}
}

func sameEntry(a, b SourceEndpoint) bool {
	return a.Name == b.Name && a.Address() == b.Address() && a.CredentialsSecret == b.CredentialsSecret &&
		slices.Equal(a.Addresses(), b.Addresses()) && maps.Equal(a.Pins(), b.Pins())
}

func (r *Reconciler) dropEntry(mv *sqlv1alpha1.SQLDatabaseMove) {
	r.srcMu.Lock()
	defer r.srcMu.Unlock()
	delete(r.entries, mv.UID)
}

// CondOutsideGroup is True while REMOVE is recorded and no tail is: the source may be ONLINE and
// writable outside its availability group, with no standby.
const CondOutsideGroup = "SourceOutsideGroup"

func outsideGroupAlarm(mv *sqlv1alpha1.SQLDatabaseMove, now time.Time) {
	c := mv.Status.Cutover
	if c != nil && c.RemoveSentAt != nil && c.Tail == nil {
		setCond(mv, CondOutsideGroup, metav1.ConditionTrue, ReasonOutsideGroup, fmt.Sprintf(
			"REMOVE DATABASE was sent at %s (%ds ago) and no tail-log backup is recorded: the source database may be ONLINE and writable on the old primary, OUTSIDE its availability group %s, with NO standby",
			c.RemoveSentAt.UTC().Format(time.RFC3339), int64(now.Sub(c.RemoveSentAt.Time).Seconds()), mv.Spec.Source.AvailabilityGroup))
		return
	}
	if cur := apimeta.FindStatusCondition(mv.Status.Conditions, CondOutsideGroup); cur != nil && cur.Status == metav1.ConditionTrue {
		setCond(mv, CondOutsideGroup, metav1.ConditionFalse, "TailTaken", "the tail-log backup is recorded or the move ended")
	}
}
