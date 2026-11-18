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
	"sort"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

// Phases of SQLDatabaseGroup.status.phase.
const (
	PhasePending       = "Pending"
	PhaseBootstrapping = "Bootstrapping"
	PhaseSeeding       = "Seeding"
	PhaseHealthy       = "Healthy"
	PhaseMoving        = "Moving"
	PhaseBlocked       = "Blocked"
	PhaseInvalid       = "Invalid"
)

// Condition types.
const (
	CondValid        = "Valid"
	CondReady        = "Ready"
	CondProtected    = "Protected"
	CondBlocked      = "Blocked"
	CondSeedingQueue = "SeedingQueued"
	CondMove         = "PlannedMove"
)

// Transition kinds.
const (
	KindBootstrap      = "Bootstrap"
	KindJoin           = "Join"
	KindRequiredChange = "RequiredChange"
	KindPlannedMove    = "PlannedMove"
)

const (
	roleRESOLVING = "RESOLVING"
	roleSECONDARY = "SECONDARY"
	rolePRIMARY   = "PRIMARY"
	stateONLINE   = "ONLINE"
	stateSYNCED   = "SYNCHRONIZED"
	connCONNECTED = "CONNECTED"
)

// observedFresh is how old a member's recorded state may be for the coordinator to rely on it.
const observedFresh = 2 * time.Minute

// Reconciler reconciles SQLDatabaseGroup objects.
type Reconciler struct {
	client.Client
	// APIReader reads the group, its set, Secrets and Leases from the API server (no cache).
	APIReader client.Reader
	Snapshots *SnapshotCache
	Exec      Executor
	Recorder  events.EventRecorder
	Now       func() time.Time
}

// +kubebuilder:rbac:groups=sqlop.squiderp.net,resources=sqldatabasegroups,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=sqlop.squiderp.net,resources=sqldatabasegroups/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=sqlop.squiderp.net,resources=sqldatabasegroups/finalizers,verbs=update
// +kubebuilder:rbac:groups=sqlop.squiderp.net,resources=sqlinstancesets,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=services,verbs=get;list;watch;create;update;patch
// +kubebuilder:rbac:groups=discovery.k8s.io,resources=endpointslices,verbs=get;list;watch;create;update;patch
// +kubebuilder:rbac:groups=coordination.k8s.io,resources=leases,verbs=get;create;update;delete
// +kubebuilder:rbac:groups="",resources=secrets,verbs=get
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch

type state struct {
	orig, g *sqlv1alpha1.SQLDatabaseGroup
	set     *sqlv1alpha1.SQLInstanceSet
	members []string
	targets map[string]instanceset.Target
	snaps   map[string]*MemberSnapshot
	ag      string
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

func (r *Reconciler) event(g *sqlv1alpha1.SQLDatabaseGroup, typ, reason, msg string) {
	if r.Recorder != nil {
		r.Recorder.Eventf(g, nil, typ, reason, "Reconcile", "%s", msg)
	}
}

func setCond(g *sqlv1alpha1.SQLDatabaseGroup, typ string, s metav1.ConditionStatus, reason, msg string) {
	apimeta.SetStatusCondition(&g.Status.Conditions, metav1.Condition{Type: typ, Status: s, Reason: reason, Message: msg, ObservedGeneration: g.Generation})
}

// Reconcile drives one group.
func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	g := &sqlv1alpha1.SQLDatabaseGroup{}
	if err := r.reader().Get(ctx, req.NamespacedName, g); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !g.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, r.handleDeletion(ctx, g)
	}
	if !controllerutil.ContainsFinalizer(g, Finalizer) {
		controllerutil.AddFinalizer(g, Finalizer)
		if err := r.Update(ctx, g); err != nil {
			return ctrl.Result{}, err
		}
	}
	st := &state{orig: g.DeepCopy(), g: g, ag: AGName(g)}
	g.Status.AvailabilityGroupName = st.ag

	set := &sqlv1alpha1.SQLInstanceSet{}
	if err := r.reader().Get(ctx, types.NamespacedName{Name: g.Spec.InstanceSet, Namespace: g.Namespace}, set); err != nil {
		if apierrors.IsNotFound(err) {
			return r.invalid(ctx, st, fmt.Sprintf("SQLInstanceSet %s not found", g.Spec.InstanceSet))
		}
		return ctrl.Result{}, err
	}
	st.set = set
	st.members = Members(g, set)
	if problems := Validate(g, set); len(problems) > 0 {
		return r.invalid(ctx, st, strings.Join(problems, "; "))
	}
	setCond(g, CondValid, metav1.ConditionTrue, "SpecValid", "")

	if err := r.ensureService(ctx, g); err != nil {
		return ctrl.Result{}, err
	}
	if err := r.observe(ctx, st); err != nil {
		return ctrl.Result{}, err
	}
	requeue, err := r.drive(ctx, st)
	if err != nil {
		if apierrors.IsConflict(err) {
			return ctrl.Result{RequeueAfter: 2 * time.Second}, nil
		}
		return ctrl.Result{}, err
	}
	if err := r.syncEndpoint(ctx, st); err != nil {
		return ctrl.Result{}, err
	}
	r.summarize(st)
	g.Status.ObservedGeneration = g.Generation
	if err := r.Status().Patch(ctx, g, client.MergeFromWithOptions(st.orig, client.MergeFromWithOptimisticLock{})); err != nil {
		if apierrors.IsConflict(err) {
			return ctrl.Result{RequeueAfter: 2 * time.Second}, nil
		}
		return ctrl.Result{}, err
	}
	if requeue == 0 {
		requeue = 30 * time.Second
		if g.Status.Phase != PhaseHealthy {
			requeue = 10 * time.Second
		}
	}
	return ctrl.Result{RequeueAfter: requeue}, nil
}

func (r *Reconciler) invalid(ctx context.Context, st *state, msg string) (ctrl.Result, error) {
	st.g.Status.Phase = PhaseInvalid
	setCond(st.g, CondValid, metav1.ConditionFalse, "SpecInvalid", msg)
	return ctrl.Result{RequeueAfter: time.Minute}, r.Status().Patch(ctx, st.g, client.MergeFromWithOptions(st.orig, client.MergeFromWithOptimisticLock{}))
}

// handleDeletion lets a confirmed deletion through and never touches the availability group,
// the database or the client Service (removal is a deliberate manual step; design 4.6 is SQLOP-9).
func (r *Reconciler) handleDeletion(ctx context.Context, g *sqlv1alpha1.SQLDatabaseGroup) error {
	if !controllerutil.ContainsFinalizer(g, Finalizer) {
		return nil
	}
	if g.Annotations[AnnotationConfirmDelete] != g.Name {
		orig := g.DeepCopy()
		setCond(g, CondBlocked, metav1.ConditionTrue, "DeletionNotConfirmed",
			fmt.Sprintf("set annotation %s=%s to let the deletion through; the availability group, the database and the Service are kept either way",
				AnnotationConfirmDelete, g.Name))
		return r.Status().Patch(ctx, g, client.MergeFrom(orig))
	}
	r.event(g, corev1.EventTypeWarning, "DeletionConfirmed", "finalizer removed; availability group, database, Service and EndpointSlice are left in place")
	controllerutil.RemoveFinalizer(g, Finalizer)
	return r.Update(ctx, g)
}

// Validate checks the group against its instance set.
func Validate(g *sqlv1alpha1.SQLDatabaseGroup, set *sqlv1alpha1.SQLInstanceSet) []string {
	var p []string
	setMembers := map[string]bool{}
	for _, m := range set.Spec.Members {
		setMembers[m.Name] = true
	}
	members := Members(g, set)
	seen := map[string]bool{}
	for _, m := range members {
		if !setMembers[m] {
			p = append(p, fmt.Sprintf("placement member %q is not a member of SQLInstanceSet %s", m, set.Name))
		}
		if seen[m] {
			p = append(p, fmt.Sprintf("placement member %q is listed twice", m))
		}
		seen[m] = true
	}
	if !slices.Contains(members, g.Spec.Placement.PreferredPrimary) {
		p = append(p, fmt.Sprintf("preferredPrimary %q is not a placement member", g.Spec.Placement.PreferredPrimary))
	}
	standard := instanceset.Edition(set).IsStandard()
	switch {
	case standard && len(members) != 2:
		p = append(p, fmt.Sprintf("Standard edition (basic groups) needs exactly 2 placement members, got %d", len(members)))
	case !standard && (len(members) < 2 || len(members) > 3):
		p = append(p, fmt.Sprintf("Enterprise needs 2 or 3 placement members, got %d", len(members)))
	}
	if standard && g.Spec.ReadableSecondary {
		p = append(p, "readableSecondary is not available on Standard edition")
	}
	if Required(g) > int32(len(members)-1) {
		p = append(p, fmt.Sprintf("requiredSynchronizedSecondaries %d exceeds the number of secondaries %d", Required(g), len(members)-1))
	}
	return p
}

// observe reads each placement member's snapshot (shared cache) and builds the targets.
func (r *Reconciler) observe(ctx context.Context, st *state) error {
	ref := st.set.Spec.SAPasswordSecretRef
	s := &corev1.Secret{}
	if err := r.reader().Get(ctx, types.NamespacedName{Name: ref.Name, Namespace: st.set.Namespace}, s); err != nil {
		if !apierrors.IsNotFound(err) {
			return err // transient: retry rather than act on an empty view
		}
		setCond(st.g, CondReady, metav1.ConditionFalse, "NoCredentials", "sa password secret: "+err.Error())
		st.targets, st.snaps = map[string]instanceset.Target{}, map[string]*MemberSnapshot{}
		return nil
	}
	pw := string(s.Data[ref.Key])
	st.targets = map[string]instanceset.Target{}
	st.snaps = map[string]*MemberSnapshot{}
	byName := map[string]sqlv1alpha1.MemberStatus{}
	for _, ms := range st.set.Status.Members {
		byName[ms.Name] = ms
	}
	all := true
	for _, m := range st.members {
		ms := byName[m]
		// Only a member the instance set reports reachable and configured (endpoint, peer
		// certificates) takes part; its IP comes from the set's status.
		if ms.PodIP == "" || !ms.Reachable || !ms.Configured {
			all = false
			continue
		}
		t := instanceset.Target{Host: ms.PodIP, Port: SQLPort, User: "sa", Password: pw}
		st.targets[m] = t
		snap, err := r.Snapshots.Snapshot(ctx, t)
		if err != nil {
			all = false
			continue
		}
		st.snaps[m] = snap
	}
	if all {
		now := metav1.NewTime(r.now())
		st.g.Status.LastObserved = &now
	}
	return nil
}

// localRoles returns each observed member's own view of its role in the group ("" = not joined).
func (st *state) localRoles() map[string]string {
	out := map[string]string{}
	for m, snap := range st.snaps {
		if gi, ok := snap.Groups[st.ag]; ok {
			out[m] = gi.LocalRole
		} else {
			out[m] = ""
		}
	}
	return out
}

func (st *state) primaries() []string {
	var out []string
	for m, role := range st.localRoles() {
		if role == rolePRIMARY {
			out = append(out, m)
		}
	}
	sort.Strings(out)
	return out
}

// bump writes generation+1 and the transition with an optimistic lock BEFORE any role- or
// membership-changing statement (design 3.1). A conflict means someone else wrote: act on nothing.
func (r *Reconciler) bump(ctx context.Context, st *state, t sqlv1alpha1.GroupTransition) error {
	base := st.orig.DeepCopy()
	next := st.orig.DeepCopy()
	now := metav1.NewTime(r.now())
	t.Generation = next.Status.Generation + 1
	t.StartedAt = &now
	next.Status.Generation = t.Generation
	next.Status.Transition = t.DeepCopy()
	if err := r.Status().Patch(ctx, next, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})); err != nil {
		return err
	}
	for _, o := range []*sqlv1alpha1.SQLDatabaseGroup{st.orig, st.g} {
		o.Status.Generation = t.Generation
		o.Status.Transition = t.DeepCopy()
		o.ResourceVersion = next.ResourceVersion
	}
	return nil
}

// persistTransition records a step change (or clears the transition) with the lock.
func (r *Reconciler) persistTransition(ctx context.Context, st *state, t *sqlv1alpha1.GroupTransition) error {
	base := st.orig.DeepCopy()
	next := st.orig.DeepCopy()
	next.Status.Transition = t.DeepCopy()
	if err := r.Status().Patch(ctx, next, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})); err != nil {
		return err
	}
	for _, o := range []*sqlv1alpha1.SQLDatabaseGroup{st.orig, st.g} {
		o.Status.Transition = t.DeepCopy()
		o.ResourceVersion = next.ResourceVersion
	}
	return nil
}

func (r *Reconciler) exec(ctx context.Context, st *state, member, batch string) error {
	t, ok := st.targets[member]
	if !ok {
		return fmt.Errorf("member %s is not reachable", member)
	}
	err := r.Exec.Exec(ctx, t, batch)
	r.Snapshots.Invalidate(t.Host)
	return err
}

func (r *Reconciler) block(st *state, reason, msg string) (time.Duration, error) {
	st.g.Status.Phase = PhaseBlocked
	prev := apimeta.FindStatusCondition(st.g.Status.Conditions, CondBlocked)
	if prev == nil || prev.Status != metav1.ConditionTrue || prev.Message != msg {
		r.event(st.g, corev1.EventTypeWarning, reason, msg)
	}
	setCond(st.g, CondBlocked, metav1.ConditionTrue, reason, msg)
	return time.Minute, nil
}

// drive runs at most one changing step per reconcile.
func (r *Reconciler) drive(ctx context.Context, st *state) (time.Duration, error) {
	g := st.g
	setCond(g, CondBlocked, metav1.ConditionFalse, "None", "")
	prims := st.primaries()
	if len(prims) > 1 {
		// Two members claim PRIMARY: never route clients, never act. A person decides (design 3.7).
		return r.block(st, "TwoPrimaries", fmt.Sprintf("members %s all report PRIMARY for %s; the client address is emptied and nothing is changed",
			strings.Join(prims, ", "), st.ag))
	}
	if len(prims) == 1 {
		g.Status.Primary = prims[0]
		g.Status.PrimaryPod = instanceset.PodName(st.set, prims[0])
	}

	if t := g.Status.Transition; t != nil {
		if t.Kind == KindPlannedMove {
			return r.continueMove(ctx, st)
		}
		// One-step transitions are idempotent: re-plan from what the members report.
		if err := r.persistTransition(ctx, st, nil); err != nil {
			return 0, err
		}
	}

	exists := false
	for _, role := range st.localRoles() {
		if role != "" {
			exists = true
		}
	}
	if !exists {
		return r.bootstrap(ctx, st)
	}
	if len(prims) == 0 {
		g.Status.Phase = PhasePending
		setCond(g, CondReady, metav1.ConditionFalse, "PrimaryUnknown",
			"no reachable member reports PRIMARY; recorded primary "+g.Status.Primary+" is kept; automatic failover is SQLOP-6")
		return 15 * time.Second, nil
	}
	if msg := st.membershipDrift(); msg != "" {
		return r.block(st, "MembershipChangeNotSupported", msg)
	}
	if d, done, err := r.joinNext(ctx, st); done || err != nil {
		return d, err
	}
	if d, done, err := r.adjustRequired(ctx, st); done || err != nil {
		return d, err
	}
	if err := r.syncSeedLease(ctx, st); err != nil {
		return 0, err
	}
	return r.maybeStartMove(ctx, st)
}

// bootstrap creates the group around the existing database on the preferred primary.
func (r *Reconciler) bootstrap(ctx context.Context, st *state) (time.Duration, error) {
	g := st.g
	g.Status.Phase = PhaseBootstrapping
	pp := g.Spec.Placement.PreferredPrimary
	snap, ok := st.snaps[pp]
	if !ok {
		setCond(g, CondReady, metav1.ConditionFalse, "WaitingForMember", "preferred primary "+pp+" is not reachable and configured yet")
		return 15 * time.Second, nil
	}
	for _, m := range st.members {
		if _, ok := st.snaps[m]; !ok {
			setCond(g, CondReady, metav1.ConditionFalse, "WaitingForMember", "member "+m+" is not reachable and configured yet")
			return 15 * time.Second, nil
		}
	}
	db, ok := snap.Databases[g.Spec.DatabaseName]
	switch {
	case !ok:
		return r.block(st, "DatabaseMissing", fmt.Sprintf("database %s does not exist on preferred primary %s; restore it there first (bootstrap mode Adopt)", g.Spec.DatabaseName, pp))
	case db.State != stateONLINE:
		return r.block(st, "DatabaseNotOnline", fmt.Sprintf("database %s on %s is %s, not ONLINE", g.Spec.DatabaseName, pp, db.State))
	case !strings.EqualFold(db.RecoveryModel, "FULL"):
		return r.block(st, "NotFullRecovery", fmt.Sprintf("database %s on %s uses recovery model %s; FULL is required", g.Spec.DatabaseName, pp, db.RecoveryModel))
	case db.InGroup:
		return r.block(st, "InAnotherGroup", fmt.Sprintf("database %s on %s already belongs to an availability group", g.Spec.DatabaseName, pp))
	case !db.LogChain:
		return r.block(st, "NoLogChain", fmt.Sprintf("database %s on %s has no log backup chain yet; take a full backup (to the backup store) first", g.Spec.DatabaseName, pp))
	}
	if msg := r.staleCopies(st, pp); msg != "" {
		return r.block(st, "StaleCopy", msg)
	}
	if err := r.bump(ctx, st, sqlv1alpha1.GroupTransition{Kind: KindBootstrap, To: pp, Step: "Create"}); err != nil {
		return 0, err
	}
	defs := make([]ReplicaDef, 0, len(st.members))
	for _, m := range st.members {
		defs = append(defs, ReplicaDef{ServerName: instanceset.PodName(st.set, m), EndpointURL: instanceset.EndpointURL(st.set, m)})
	}
	stmt := CreateGroupSQL(st.ag, g.Spec.DatabaseName, instanceset.Edition(st.set).IsStandard(), string(seedingMode(g)), g.Spec.ReadableSecondary, defs)
	if err := r.exec(ctx, st, pp, stmt); err != nil {
		return r.block(st, "CreateFailed", "CREATE AVAILABILITY GROUP failed: "+err.Error())
	}
	r.event(g, corev1.EventTypeNormal, "GroupCreated", fmt.Sprintf("%s created on %s around %s", st.ag, pp, g.Spec.DatabaseName))
	g.Status.Primary, g.Status.PrimaryPod = pp, instanceset.PodName(st.set, pp)
	return 2 * time.Second, r.persistTransition(ctx, st, nil)
}

func seedingMode(g *sqlv1alpha1.SQLDatabaseGroup) sqlv1alpha1.SeedingMode {
	if g.Spec.Seeding.Mode == "" {
		return sqlv1alpha1.SeedingAutomatic
	}
	return g.Spec.Seeding.Mode
}

// staleCopies reports a same-named database on a non-primary placement member that is not part
// of this group: the silent trap of our incident history. With automatic seeding any such copy
// blocks; with manual seeding only a RESTORING copy (prepared by the migration) is expected.
func (r *Reconciler) staleCopies(st *state, primary string) string {
	var found []string
	for _, m := range st.members {
		if m == primary {
			continue
		}
		snap := st.snaps[m]
		if snap == nil {
			continue
		}
		if gi, ok := snap.Groups[st.ag]; ok && gi.LocalRole != "" {
			continue // joined: its copy belongs to the group
		}
		db, ok := snap.Databases[st.g.Spec.DatabaseName]
		if !ok {
			continue
		}
		if seedingMode(st.g) == sqlv1alpha1.SeedingManual && db.State == "RESTORING" && !db.InGroup {
			continue
		}
		found = append(found, fmt.Sprintf("%s (%s)", m, db.State))
	}
	if len(found) == 0 {
		return ""
	}
	return fmt.Sprintf("a database named %s already exists on %s and is not part of %s; the operator never drops or overwrites it. "+
		"Check it, take a copy-only backup if it matters, then drop or rename it by hand", st.g.Spec.DatabaseName, strings.Join(found, ", "), st.ag)
}

// joinNext joins at most one missing secondary per reconcile, or moves a RESOLVING one to SECONDARY.
func (r *Reconciler) joinNext(ctx context.Context, st *state) (time.Duration, bool, error) {
	g := st.g
	roles := st.localRoles()
	for _, m := range st.members {
		if m == g.Status.Primary {
			continue
		}
		if _, ok := st.snaps[m]; !ok {
			continue
		}
		switch roles[m] {
		case roleRESOLVING:
			if err := r.bump(ctx, st, sqlv1alpha1.GroupTransition{Kind: KindJoin, To: m, Step: "SetRoleSecondary"}); err != nil {
				return 0, true, err
			}
			if err := r.exec(ctx, st, m, SetRoleSecondarySQL(st.ag)); err != nil {
				d, e := r.block(st, "SetRoleFailed", "SET ROLE = SECONDARY on "+m+" failed: "+err.Error())
				return d, true, e
			}
			return 2 * time.Second, true, r.persistTransition(ctx, st, nil)
		case "":
			if msg := r.staleCopies(st, g.Status.Primary); msg != "" {
				d, e := r.block(st, "StaleCopy", msg)
				return d, true, e
			}
			if seedingMode(g) == sqlv1alpha1.SeedingAutomatic {
				if wait, why, err := r.seedingSlot(ctx, st, m); err != nil {
					return 0, true, err
				} else if wait {
					g.Status.Phase = PhaseSeeding
					setCond(g, CondSeedingQueue, metav1.ConditionTrue, "Waiting", why)
					return 30 * time.Second, true, nil
				}
			}
			setCond(g, CondSeedingQueue, metav1.ConditionFalse, "None", "")
			if err := r.bump(ctx, st, sqlv1alpha1.GroupTransition{Kind: KindJoin, To: m, Step: "Join"}); err != nil {
				return 0, true, err
			}
			if err := r.exec(ctx, st, m, JoinSQL(st.ag)); err != nil {
				d, e := r.block(st, "JoinFailed", "JOIN on "+m+" failed: "+err.Error())
				return d, true, e
			}
			if seedingMode(g) == sqlv1alpha1.SeedingManual {
				if err := r.exec(ctx, st, m, JoinRestoredDatabaseSQL(st.ag, g.Spec.DatabaseName)); err != nil {
					d, e := r.block(st, "JoinFailed", "joining the restored copy on "+m+" failed: "+err.Error())
					return d, true, e
				}
			}
			r.event(g, corev1.EventTypeNormal, "ReplicaJoined", fmt.Sprintf("%s joined %s", m, st.ag))
			return 2 * time.Second, true, r.persistTransition(ctx, st, nil)
		}
	}
	return 0, false, nil
}

// membershipDrift compares the replicas defined in the group (primary's view) with the placement
// members. Adding or removing a replica (ADD/REMOVE REPLICA, design 4.4) is not implemented in this
// version: a difference blocks instead of guessing.
func (st *state) membershipDrift() string {
	snap := st.snaps[st.g.Status.Primary]
	if snap == nil || snap.Groups[st.ag] == nil {
		return ""
	}
	defined := map[string]bool{}
	for server := range snap.Groups[st.ag].Replicas {
		defined[server] = true
	}
	var missing, extra []string
	want := map[string]bool{}
	for _, m := range st.members {
		pod := instanceset.PodName(st.set, m)
		want[pod] = true
		if !defined[pod] {
			missing = append(missing, m)
		}
	}
	for server := range defined {
		if !want[server] {
			extra = append(extra, server)
		}
	}
	if len(missing) == 0 && len(extra) == 0 {
		return ""
	}
	sort.Strings(extra)
	return fmt.Sprintf("placement members and the replicas of %s differ (not defined: %v; not in placement: %v); "+
		"adding or removing a replica is not implemented yet, nothing is changed", st.ag, missing, extra)
}

// secondaryStates returns the primary's view of each secondary.
func (st *state) secondaryStates() map[string]ReplicaInfo {
	out := map[string]ReplicaInfo{}
	snap := st.snaps[st.g.Status.Primary]
	if snap == nil {
		return out
	}
	gi := snap.Groups[st.ag]
	if gi == nil {
		return out
	}
	for _, m := range st.members {
		if m == st.g.Status.Primary {
			continue
		}
		if ri, ok := gi.Replicas[instanceset.PodName(st.set, m)]; ok {
			out[m] = ri
		}
	}
	return out
}

func synchronized(ri ReplicaInfo) bool {
	return ri.Role == roleSECONDARY && ri.Connected == connCONNECTED && ri.SyncState == stateSYNCED && !ri.Suspended
}

// adjustRequired sets REQUIRED to the spec value once that many secondaries are SYNCHRONIZED, and
// keeps it at 0 before (design 3.2: a new group is a single copy until a secondary has caught up).
func (r *Reconciler) adjustRequired(ctx context.Context, st *state) (time.Duration, bool, error) {
	g := st.g
	snap := st.snaps[g.Status.Primary]
	if snap == nil || snap.Groups[st.ag] == nil {
		return 0, false, nil
	}
	synced := int32(0)
	for _, ri := range st.secondaryStates() {
		if synchronized(ri) {
			synced++
		}
	}
	want := int32(0)
	if synced >= Required(g) {
		want = Required(g)
	}
	cur := snap.Groups[st.ag].Required
	g.Status.RequiredSynchronizedSecondaries = cur
	if cur == want {
		return 0, false, nil
	}
	// Lowering below the spec value happens only during seeding here; lowering after a loss is
	// SQLOP-6 (it needs the promotable bookkeeping first).
	if want < cur {
		return 0, false, nil
	}
	if err := r.bump(ctx, st, sqlv1alpha1.GroupTransition{Kind: KindRequiredChange, To: g.Status.Primary,
		Step: "SetRequired", Reason: fmt.Sprintf("%d -> %d", cur, want)}); err != nil {
		return 0, true, err
	}
	if err := r.exec(ctx, st, g.Status.Primary, SetRequiredSQL(st.ag, want)); err != nil {
		d, e := r.block(st, "SetRequiredFailed", err.Error())
		return d, true, e
	}
	return 2 * time.Second, true, r.persistTransition(ctx, st, nil)
}

// ensureService creates the selector-less client Service.
func (r *Reconciler) ensureService(ctx context.Context, g *sqlv1alpha1.SQLDatabaseGroup) error {
	svc := &corev1.Service{}
	err := r.Get(ctx, types.NamespacedName{Name: ServiceName(g), Namespace: g.Namespace}, svc)
	if err == nil {
		if svc.Labels[LabelGroup] != g.Name {
			setCond(g, CondBlocked, metav1.ConditionTrue, "AdoptionRequired", "Service "+svc.Name+" exists without this group's label; it is not used")
		}
		return nil
	}
	if !apierrors.IsNotFound(err) {
		return err
	}
	svc = &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: ServiceName(g), Namespace: g.Namespace,
			Labels: map[string]string{LabelGroup: g.Name, "app.kubernetes.io/managed-by": instanceset.ManagedBy}},
		Spec: corev1.ServiceSpec{
			Type:  corev1.ServiceTypeClusterIP,
			Ports: []corev1.ServicePort{{Name: "mssql", Port: SQLPort, TargetPort: intstr.FromInt32(SQLPort), Protocol: corev1.ProtocolTCP}},
		},
	}
	if err := r.Create(ctx, svc); err != nil && !apierrors.IsAlreadyExists(err) {
		return err
	}
	return nil
}

// desiredEndpoint returns the address the client slice must hold: the primary's pod IP only when
// exactly one member reports PRIMARY, it is the recorded primary, its database is ONLINE and
// READ_WRITE, and no transition is in progress. Otherwise "" (empty slice).
func (st *state) desiredEndpoint() string {
	g := st.g
	if g.Status.Transition != nil {
		return ""
	}
	prims := st.primaries()
	if len(prims) != 1 || prims[0] != g.Status.Primary {
		return ""
	}
	snap := st.snaps[prims[0]]
	db, ok := snap.Databases[g.Spec.DatabaseName]
	if !ok || db.State != stateONLINE || db.Updateability != "READ_WRITE" {
		return ""
	}
	return st.targets[prims[0]].Host
}

// syncEndpoint writes the EndpointSlice: one address or none, never two.
func (r *Reconciler) syncEndpoint(ctx context.Context, st *state) error {
	return r.setEndpoint(ctx, st, st.desiredEndpoint())
}

func (r *Reconciler) setEndpoint(ctx context.Context, st *state, ip string) error {
	g := st.g
	es := &discoveryv1.EndpointSlice{}
	key := types.NamespacedName{Name: EndpointSliceName(g), Namespace: g.Namespace}
	err := r.Get(ctx, key, es)
	create := apierrors.IsNotFound(err)
	if err != nil && !create {
		return err
	}
	if !create && es.Labels[LabelGroup] != g.Name {
		setCond(g, CondBlocked, metav1.ConditionTrue, "AdoptionRequired", "EndpointSlice "+es.Name+" exists without this group's label; it is not used")
		return nil
	}
	port := int32(SQLPort)
	proto := corev1.ProtocolTCP
	name := "mssql"
	desired := []discoveryv1.Endpoint{}
	if ip != "" {
		ready := true
		desired = append(desired, discoveryv1.Endpoint{
			Addresses:  []string{ip},
			Conditions: discoveryv1.EndpointConditions{Ready: &ready, Serving: &ready},
			TargetRef:  &corev1.ObjectReference{Kind: "Pod", Namespace: g.Namespace, Name: g.Status.PrimaryPod},
		})
	}
	if !create && len(es.Endpoints) == len(desired) && (len(desired) == 0 || es.Endpoints[0].Addresses[0] == ip) {
		g.Status.EndpointTarget = ip
		return nil
	}
	es.Name, es.Namespace = key.Name, key.Namespace
	es.Labels = map[string]string{
		discoveryv1.LabelServiceName: ServiceName(g),
		discoveryv1.LabelManagedBy:   EndpointSliceManager,
		LabelGroup:                   g.Name,
	}
	es.AddressType = discoveryv1.AddressTypeIPv4
	es.Ports = []discoveryv1.EndpointPort{{Name: &name, Port: &port, Protocol: &proto}}
	es.Endpoints = desired
	if create {
		err = r.Create(ctx, es)
	} else {
		err = r.Update(ctx, es)
	}
	if err != nil {
		return err
	}
	g.Status.EndpointTarget = ip
	return nil
}

// summarize fills replicas, phase and conditions.
func (r *Reconciler) summarize(st *state) {
	g := st.g
	roles := st.localRoles()
	sec := st.secondaryStates()
	reps := make([]sqlv1alpha1.GroupReplicaStatus, 0, len(st.members))
	allSynced := true
	for _, m := range st.members {
		rs := sqlv1alpha1.GroupReplicaStatus{Member: m}
		if snap := st.snaps[m]; snap != nil {
			if gi := snap.Groups[st.ag]; gi != nil {
				rs.Role, rs.Joined, rs.SequenceNumber = gi.LocalRole, gi.LocalRole != "", gi.Sequence
			}
		} else {
			rs.Role = "Unknown"
		}
		if m == g.Status.Primary {
			rs.Connected = roles[m] == rolePRIMARY
			if snap := st.snaps[m]; snap != nil {
				if db, ok := snap.Databases[g.Spec.DatabaseName]; ok {
					rs.SynchronizationState = db.State
				}
			}
		} else if ri, ok := sec[m]; ok {
			rs.Connected = ri.Connected == connCONNECTED
			rs.SynchronizationState = ri.SyncState
			rs.LastHardenedLSN = ri.LastHardened
			rs.Promotable = synchronized(ri) && g.Status.RequiredSynchronizedSecondaries >= 1
			if !synchronized(ri) {
				allSynced = false
			}
		} else {
			allSynced = false
		}
		reps = append(reps, rs)
	}
	g.Status.Replicas = reps
	if snap := st.snaps[g.Status.Primary]; snap != nil && snap.Groups[st.ag] != nil {
		g.Status.SequenceNumber = snap.Groups[st.ag].Sequence
	}
	if g.Status.Phase == PhaseBlocked || g.Status.Phase == PhaseInvalid {
		setCond(g, CondReady, metav1.ConditionFalse, g.Status.Phase, "see condition Blocked")
		return
	}
	if g.Status.Transition != nil && g.Status.Transition.Kind == KindPlannedMove {
		g.Status.Phase = PhaseMoving
	} else if g.Status.EndpointTarget == "" {
		if g.Status.Phase != PhaseBootstrapping {
			g.Status.Phase = PhasePending
		}
	} else if allSynced && g.Status.RequiredSynchronizedSecondaries == Required(g) {
		g.Status.Phase = PhaseHealthy
	} else {
		g.Status.Phase = PhaseSeeding
	}
	if g.Status.EndpointTarget != "" {
		setCond(g, CondReady, metav1.ConditionTrue, "PrimaryServing", "primary "+g.Status.Primary+" serves "+ServiceName(g))
	} else if apimeta.FindStatusCondition(g.Status.Conditions, CondReady) == nil || g.Status.Phase != PhasePending {
		setCond(g, CondReady, metav1.ConditionFalse, "NoPrimaryAddress", "the client Service has no address")
	}
	if g.Status.RequiredSynchronizedSecondaries >= 1 && allSynced {
		setCond(g, CondProtected, metav1.ConditionTrue, "Synchronized", fmt.Sprintf("REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT=%d, all secondaries SYNCHRONIZED", g.Status.RequiredSynchronizedSecondaries))
	} else {
		setCond(g, CondProtected, metav1.ConditionFalse, "NotProtected", fmt.Sprintf("REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT=%d; not every secondary is SYNCHRONIZED", g.Status.RequiredSynchronizedSecondaries))
	}
}
