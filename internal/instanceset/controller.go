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

package instanceset

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"maps"
	"math/big"
	"strings"
	"sync"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
)

// Condition types on SQLInstanceSet.
const (
	CondValid                = "Valid"
	CondReady                = "Ready"
	CondConfigured           = "Configured"
	CondRolloutInProgress    = "RolloutInProgress"
	CondNetworkPolicyApplied = "NetworkPolicyApplied"
	CondDeletionBlocked      = "DeletionBlocked"
	CondBackupCredential     = "BackupCredential"
	CondEndpointConflict     = "EndpointConflict"
	CondEndpointDrift        = "EndpointDrift"
	CondAdoptionRequired     = "AdoptionRequired"
	CondRolloutBlocked       = "RolloutBlocked"
	CondPlannedMoves         = "PlannedMovesAllowed"

	// CondAutomaticFailover says whether spec.failover.automatic is acted on (SQLOP-6).
	CondAutomaticFailover = "AutomaticFailover"

	// CondSizingBelowRecommended is True when a member's effective size is accepted but below a
	// recommended rule (Burstable QoS, small memory margins); its reason names each member and rule.
	CondSizingBelowRecommended = "SizingBelowRecommended"
)

// PlannedMovesRefusedMessage explains why spec.failover.plannedMoves=true is not acted on.
const PlannedMovesRefusedMessage = "spec.failover.plannedMoves=true is refused: the operator runs without --allow-planned-moves. " +
	"The planned move has not run on two real SQL Servers yet; the flag is set only after design tests T01 and T03 pass " +
	"in the test environment (docs/design/13-deployment-notes.md)"

// AutomaticFailoverNotOptedInMessage explains why a set without spec.failover.automaticOptIn has no
// automatic failover. Informational: monitors must not alert on AutomaticFailover=False.
const AutomaticFailoverNotOptedInMessage = "automatic failover is not armed for this set: spec.failover.automaticOptIn is not true " +
	"(the explicit per-set opt-in; the operator flag alone arms no set). A lost primary waits for a person " +
	"(docs/design/13-deployment-notes.md 13.4). Informational: not an alert"

// AutomaticFailoverRefusedMessage explains why spec.failover.automaticOptIn=true is not acted on.
const AutomaticFailoverRefusedMessage = "spec.failover.automaticOptIn=true is NOT active: the operator runs without --allow-automatic-failover. " +
	"A lost or restarted primary leaves its groups without a primary until a person runs the steps the group's Blocked / " +
	"PrimaryUnobserved condition names (docs/design/13-deployment-notes.md 13.4)"

// AnnotationEndpointFenced lists members (comma separated) whose database mirroring endpoint is
// stopped on purpose (fencing, SQLOP-6). The operator never starts or alters their endpoint.
const AnnotationEndpointFenced = sqlv1alpha1.AnnotationEndpointFenced

// reconcileState carries one reconcile's view of the set: orig is what the API server holds (as of
// the last successful write of this reconcile) and set is the working copy with new observations.
type reconcileState struct {
	orig, set *sqlv1alpha1.SQLInstanceSet
	// adoption lists same-named objects that exist without this set's label; never adopted.
	adoption []string
	// blocked is set when this reconcile reported RolloutBlocked/MemberUnhealthy.
	blocked bool
	// replicas is each member's number of availability group replicas from this reconcile's probe.
	replicas map[string]int32
	// standalone is each member's number of user databases outside any availability group.
	standalone map[string]int32
	// pendingRemoval: members that left spec.members and are not removed yet, with why.
	pendingRemoval map[string]string
}

func (st *reconcileState) adopt(kind, name string) {
	st.adoption = append(st.adoption, kind+"/"+name)
}

// Phases of SQLInstanceSet.status.phase.
const (
	PhaseSetPending    = "Pending"
	PhaseSetReady      = "Ready"
	PhaseSetDegraded   = "Degraded"
	PhaseSetRollingOut = "RollingOut"
	PhaseSetInvalid    = "Invalid"
)

// reconfigureEvery re-applies the (idempotent) instance configuration to repair drift.
const reconfigureEvery = 10 * time.Minute

// Reconciler reconciles SQLInstanceSet objects.
type Reconciler struct {
	client.Client
	Scheme *runtime.Scheme
	// SQL is the operator's TDS access to the members.
	SQL SQLClient
	// Coordinator decides whether a member may restart (RefuseWithPrimaries until SQLOP-5/6).
	Coordinator GroupCoordinator
	// Resolver resolves backup host names for the egress policy.
	Resolver Resolver
	// OperatorNamespace is where the operator pods run (allowed to reach 1433).
	OperatorNamespace string
	// APIReader reads Secrets and PersistentVolumes without a cache (no cluster-wide informer for
	// them); falls back to Client when nil (tests).
	APIReader client.Reader
	// Recorder emits Events; may be nil.
	Recorder events.EventRecorder
	// Now is the clock; time.Now when nil.
	Now func() time.Time
	// AllowPlannedMoves is the operator flag --allow-planned-moves. Without it
	// spec.failover.plannedMoves=true is refused (condition PlannedMovesAllowed=False) and never
	// acted on: the planned move has not run on real SQL Server yet (design tests T01, T03).
	AllowPlannedMoves bool
	// AllowAutomaticFailover is the operator flag --allow-automatic-failover. Without it
	// spec.failover.automatic=true is reported as not active (condition AutomaticFailover=False).
	AllowAutomaticFailover bool

	// conflicts counts consecutive optimistic-lock conflicts per set for a capped backoff.
	conflicts sync.Map
}

// conflictBackoff returns the requeue delay after another conflict: 1 s, 2 s, 4 s ... capped at
// maxConflictBackoff. resetConflicts is called after a reconcile that wrote its status.
func (r *Reconciler) conflictBackoff(key types.NamespacedName) time.Duration {
	n := 0
	if v, ok := r.conflicts.Load(key); ok {
		n = v.(int)
	}
	r.conflicts.Store(key, n+1)
	d := time.Second << min(n, 5)
	return min(d, maxConflictBackoff)
}

func (r *Reconciler) resetConflicts(key types.NamespacedName) { r.conflicts.Delete(key) }

// maxConflictBackoff caps the requeue delay after repeated status write conflicts.
const maxConflictBackoff = 30 * time.Second

// +kubebuilder:rbac:groups=sqlop.digitaldisruptors.tech,resources=sqlinstancesets,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=sqlop.digitaldisruptors.tech,resources=sqlinstancesets/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=sqlop.digitaldisruptors.tech,resources=sqlinstancesets/finalizers,verbs=update
// +kubebuilder:rbac:groups=apps,resources=statefulsets,verbs=get;list;watch;create;update;patch
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch;delete
// +kubebuilder:rbac:groups="",resources=services;configmaps,verbs=get;list;watch;create;update;patch
// +kubebuilder:rbac:groups="",resources=secrets,verbs=get;create
// +kubebuilder:rbac:groups="",resources=persistentvolumeclaims,verbs=get;list;watch;patch
// +kubebuilder:rbac:groups="",resources=persistentvolumes,verbs=get;patch
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch
// +kubebuilder:rbac:groups=policy,resources=poddisruptionbudgets,verbs=get;list;watch;create;update;patch
// +kubebuilder:rbac:groups=networking.k8s.io,resources=networkpolicies,verbs=get;list;watch;create;update;patch;delete

// Reconcile drives one SQLInstanceSet towards its spec. The controller never deletes a
// StatefulSet, PVC or Service and sets no owner references, so neither deleting the set nor its
// CRD can remove a database pod or volume.
func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	// The set is read from the API server, not from a cache: rollout decisions that delete pods
	// must never be made on a stale copy.
	set := &sqlv1alpha1.SQLInstanceSet{}
	if err := r.reader().Get(ctx, req.NamespacedName, set); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !set.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, r.handleDeletion(ctx, set)
	}
	if !controllerutil.ContainsFinalizer(set, Finalizer) {
		controllerutil.AddFinalizer(set, Finalizer)
		if err := r.Update(ctx, set); err != nil {
			return ctrl.Result{}, err
		}
	}

	st := &reconcileState{orig: set.DeepCopy(), set: set}
	problems := Validate(set)
	gone, err := r.membersOnlyInStatefulSets(ctx, set)
	if err != nil {
		return ctrl.Result{}, err
	}
	problems = append(problems, gone...)
	if len(problems) > 0 {
		// Review point 2 (SQLOP-19): an invalid spec stops every change of the children, never the
		// watch over what already runs. The members of the last valid state are still read and
		// probed, so the groups keep their view (pod IPs, reachability, primaries).
		set.Status.Phase = PhaseSetInvalid
		r.setCondition(set, CondValid, metav1.ConditionFalse, "SpecInvalid", strings.Join(problems, "; ")+
			"; nothing is created or changed; the members of the last valid state are still probed")
		reportRemovalRefused(set)
		r.observeOnly(ctx, set)
		return r.finish(ctx, st, 10*time.Second)
	}
	r.setCondition(set, CondValid, metav1.ConditionTrue, "SpecValid", "")
	reportRemovalRefused(set)
	r.reportSizing(set)
	switch {
	case set.Spec.Failover.PlannedMoves && !r.AllowPlannedMoves:
		r.setCondition(set, CondPlannedMoves, metav1.ConditionFalse, "RefusedWithoutFlag", PlannedMovesRefusedMessage)
	case set.Spec.Failover.PlannedMoves:
		r.setCondition(set, CondPlannedMoves, metav1.ConditionTrue, "Allowed", "planned moves enabled by spec and by --allow-planned-moves")
	default:
		r.setCondition(set, CondPlannedMoves, metav1.ConditionFalse, "Disabled", "spec.failover.plannedMoves is false")
	}
	switch {
	case set.Spec.Failover.Automatic != nil && !*set.Spec.Failover.Automatic:
		r.setCondition(set, CondAutomaticFailover, metav1.ConditionFalse, "DisabledBySpec", "spec.failover.automatic is false: a lost primary waits for a person")
	case !set.Spec.Failover.AutomaticOptIn:
		r.setCondition(set, CondAutomaticFailover, metav1.ConditionFalse, "NotOptedIn", AutomaticFailoverNotOptedInMessage)
	case !r.AllowAutomaticFailover:
		r.setCondition(set, CondAutomaticFailover, metav1.ConditionFalse, "RefusedWithoutFlag", AutomaticFailoverRefusedMessage)
	case Edition(set).IsStandard():
		r.setCondition(set, CondAutomaticFailover, metav1.ConditionFalse, "NotSupported", "Standard edition: automatic failover cannot be proven lossless (no REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT)")
	default:
		r.setCondition(set, CondAutomaticFailover, metav1.ConditionTrue, "Active",
			"automatic failover enabled by spec.failover.automaticOptIn and by --allow-automatic-failover (three-replica Enterprise groups; see each group's AutomaticFailover condition)")
	}

	if err := r.reconcileChildren(ctx, st); err != nil {
		return ctrl.Result{}, err
	}
	if err := r.removeMembers(ctx, st); err != nil {
		return ctrl.Result{}, err
	}
	stsByMember, err := r.reconcileStatefulSets(ctx, st)
	if err != nil {
		return ctrl.Result{}, err
	}
	if err := r.reconcileStorage(ctx, st); err != nil {
		return ctrl.Result{}, err
	}
	views, certsChanged, err := r.observeAndConfigure(ctx, st, stsByMember)
	if err != nil {
		return ctrl.Result{}, err
	}
	if err := r.reconcileDrain(ctx, st); err != nil {
		return ctrl.Result{}, err
	}
	requeue, err := r.reconcileRollout(ctx, st, views, stsByMember)
	if err != nil {
		if apierrors.IsConflict(err) {
			// Someone else changed the set: act on nothing, re-read and plan again (with backoff).
			return ctrl.Result{RequeueAfter: r.conflictBackoff(client.ObjectKeyFromObject(set))}, nil
		}
		return ctrl.Result{}, err
	}
	if stuck := r.reportStuck(set); !stuck && !st.blocked {
		r.setCondition(set, CondRolloutBlocked, metav1.ConditionFalse, "None", "")
	}
	r.summarize(set, views)
	if len(st.adoption) > 0 {
		r.setCondition(set, CondAdoptionRequired, metav1.ConditionTrue, "UnlabelledObjects",
			fmt.Sprintf("these objects exist without label %s=%s and are left untouched (never adopted automatically): %s; "+
				"check that they belong to this set and label them by hand, or remove them",
				LabelInstanceSet, set.Name, strings.Join(st.adoption, ", ")))
	} else {
		r.setCondition(set, CondAdoptionRequired, metav1.ConditionFalse, "None", "")
	}
	if certsChanged {
		// A member's certificate changed: reconfigure its peers now, not on the periodic tick.
		requeue = time.Second
	}
	if requeue == 0 {
		requeue = time.Minute
		if set.Status.Phase != PhaseSetReady {
			requeue = 10 * time.Second
		}
	}
	return r.finish(ctx, st, requeue)
}

// finish writes the status with an optimistic lock. On a conflict nothing more is done; the next
// reconcile re-reads the set from the API server.
func (r *Reconciler) finish(ctx context.Context, st *reconcileState, requeue time.Duration) (ctrl.Result, error) {
	key := client.ObjectKeyFromObject(st.set)
	if err := r.patchStatus(ctx, st.orig, st.set); err != nil {
		if apierrors.IsConflict(err) {
			return ctrl.Result{RequeueAfter: r.conflictBackoff(key)}, nil
		}
		return ctrl.Result{}, err
	}
	r.resetConflicts(key)
	return ctrl.Result{RequeueAfter: requeue}, nil
}

func (r *Reconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

func (r *Reconciler) event(set *sqlv1alpha1.SQLInstanceSet, typ, reason, msg string) {
	if r.Recorder != nil {
		r.Recorder.Eventf(set, nil, typ, reason, "Reconcile", "%s", msg)
	}
}

// reportSizing sets SizingBelowRecommended from the members' effective sizes and emits a Warning
// event when the set of findings changes. The reason lists member:Rule pairs (for example
// "a:GuaranteedQoS,a:ContainerHeadroom"); the message has the numbers.
func (r *Reconciler) reportSizing(set *sqlv1alpha1.SQLInstanceSet) {
	warnings := SizingWarnings(set)
	if len(warnings) == 0 {
		r.setCondition(set, CondSizingBelowRecommended, metav1.ConditionFalse, "AtOrAboveRecommended",
			"every member meets the recommended sizing")
		return
	}
	reasons := make([]string, 0, len(warnings))
	msgs := make([]string, 0, len(warnings))
	for _, w := range warnings {
		reasons = append(reasons, w.Member+":"+w.Rule)
		msgs = append(msgs, w.Message)
	}
	reason, msg := strings.Join(reasons, ","), strings.Join(msgs, "; ")
	if len(reason) > 1024 {
		reason = "BelowRecommended"
	}
	prev := apimeta.FindStatusCondition(set.Status.Conditions, CondSizingBelowRecommended)
	if prev == nil || prev.Status != metav1.ConditionTrue || prev.Message != msg {
		r.event(set, corev1.EventTypeWarning, CondSizingBelowRecommended, msg)
	}
	r.setCondition(set, CondSizingBelowRecommended, metav1.ConditionTrue, reason, msg)
}

func (r *Reconciler) setCondition(set *sqlv1alpha1.SQLInstanceSet, typ string, status metav1.ConditionStatus, reason, msg string) {
	apimeta.SetStatusCondition(&set.Status.Conditions, metav1.Condition{
		Type: typ, Status: status, Reason: reason, Message: msg, ObservedGeneration: set.Generation,
	})
}

func (r *Reconciler) patchStatus(ctx context.Context, orig, set *sqlv1alpha1.SQLInstanceSet) error {
	set.Status.ObservedGeneration = set.Generation
	return r.Status().Patch(ctx, set, client.MergeFromWithOptions(orig, client.MergeFromWithOptimisticLock{}))
}

// persistStatus writes one change of the status immediately, based on what the API server holds
// (st.orig), with an optimistic lock. The working copy keeps this reconcile's observations; only
// the changed fields and the new resourceVersion are carried over.
func (r *Reconciler) persistStatus(ctx context.Context, st *reconcileState, mutate func(*sqlv1alpha1.SQLInstanceSetStatus)) error {
	base := st.orig.DeepCopy()
	next := st.orig.DeepCopy()
	mutate(&next.Status)
	if err := r.Status().Patch(ctx, next, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})); err != nil {
		return err
	}
	mutate(&st.orig.Status)
	mutate(&st.set.Status)
	st.orig.ResourceVersion = next.ResourceVersion
	st.set.ResourceVersion = next.ResourceVersion
	return nil
}

// handleDeletion removes the finalizer only when the deletion is confirmed by annotation. The
// children are never deleted by the operator; removing them is a deliberate manual step.
func (r *Reconciler) handleDeletion(ctx context.Context, set *sqlv1alpha1.SQLInstanceSet) error {
	if !controllerutil.ContainsFinalizer(set, Finalizer) {
		return nil
	}
	if set.Annotations[AnnotationConfirmDelete] != set.Name {
		orig := set.DeepCopy()
		r.setCondition(set, CondDeletionBlocked, metav1.ConditionTrue, "NotConfirmed",
			fmt.Sprintf("set annotation %s=%s to let the deletion through; StatefulSets, volumes and Services are kept either way",
				AnnotationConfirmDelete, set.Name))
		return r.Status().Patch(ctx, set, client.MergeFrom(orig))
	}
	r.event(set, corev1.EventTypeWarning, "DeletionConfirmed",
		"finalizer removed; StatefulSets, PVCs, Services and NetworkPolicies are left in place")
	controllerutil.RemoveFinalizer(set, Finalizer)
	return r.Update(ctx, set)
}

// apply creates obj or updates it with mutate. It never sets an owner reference and never takes
// over an object that lacks this set's label: such an object is recorded for the AdoptionRequired
// condition and left untouched (no update, no AlreadyExists loop).
func (r *Reconciler) apply(ctx context.Context, st *reconcileState, kind string, obj client.Object, mutate func()) error {
	key := client.ObjectKeyFromObject(obj)
	err := r.Get(ctx, key, obj)
	if apierrors.IsNotFound(err) {
		obj.SetResourceVersion("")
		obj.SetUID("")
		mutate()
		if err := r.Create(ctx, obj); err != nil {
			if apierrors.IsAlreadyExists(err) {
				// Present but invisible to the label-scoped cache: it is not ours.
				st.adopt(kind, key.Name)
				return nil
			}
			return err
		}
		return nil
	}
	if err != nil {
		return err
	}
	if obj.GetLabels()[LabelInstanceSet] != st.set.Name {
		st.adopt(kind, key.Name)
		return nil
	}
	before := obj.DeepCopyObject()
	mutate()
	if equality.Semantic.DeepEqual(before, obj) {
		return nil
	}
	return r.Update(ctx, obj)
}

func mergeLabels(dst map[string]string, src map[string]string) map[string]string {
	if dst == nil {
		dst = map[string]string{}
	}
	maps.Copy(dst, src)
	return dst
}

// syncViews copies what the rollout planner needs from the members' statuses into their views.
func syncViews(views []MemberView, statuses []sqlv1alpha1.MemberStatus) {
	for i := range views {
		views[i].Reachable, views[i].Configured, views[i].Primaries = statuses[i].Reachable, statuses[i].Configured, statuses[i].Primaries
		views[i].Joining = statuses[i].Phase == sqlv1alpha1.MemberJoining
	}
}

// keepPendingRemovals keeps members that left the list but are not removed yet in status (and so
// in the last valid state) until their removal goes through (removeMembers).
func keepPendingRemovals(prev []sqlv1alpha1.MemberStatus, pending map[string]string, statuses []sqlv1alpha1.MemberStatus) []sqlv1alpha1.MemberStatus {
	for _, ms := range prev {
		if why, ok := pending[ms.Name]; ok {
			ms.Message = "removal pending: " + why
			statuses = append(statuses, ms)
		}
	}
	return statuses
}

// membersOnlyInStatefulSets reports members that still have one of the set's labelled
// StatefulSets but are neither in spec.members nor in status.members: a removal that the status
// check of ValidateMembers cannot see (for example a status that was lost or rewritten). Such a set
// is invalid and nothing is changed.
func (r *Reconciler) membersOnlyInStatefulSets(ctx context.Context, set *sqlv1alpha1.SQLInstanceSet) ([]string, error) {
	list := &appsv1.StatefulSetList{}
	if err := r.List(ctx, list, client.InNamespace(set.Namespace), client.MatchingLabels{LabelInstanceSet: set.Name}); err != nil {
		return nil, err
	}
	known := map[string]bool{}
	for _, m := range set.Spec.Members {
		known[m.Name] = true
	}
	for _, ms := range set.Status.Members {
		known[ms.Name] = true
	}
	for _, rm := range set.Status.RemovedMembers {
		known[rm.Name] = true // its StatefulSet stays, scaled to 0, until a person deletes it
	}
	var problems []string
	for _, sts := range list.Items {
		m := sts.Labels[LabelMember]
		if m == "" || known[m] {
			continue
		}
		problems = append(problems, fmt.Sprintf("StatefulSet %s belongs to member %q, which is not in spec.members: a member is removed only "+
			"after it was drained (SQLOP-19); put it back", sts.Name, m))
	}
	return problems, nil
}

// reconcileChildren applies the master key Secret, mssql.conf, the headless Service, the PDB and
// the NetworkPolicies.
func (r *Reconciler) reconcileChildren(ctx context.Context, st *reconcileState) error {
	set := st.set
	if err := r.ensureMasterKeySecret(ctx, set); err != nil {
		return fmt.Errorf("master key secret: %w", err)
	}
	cm := BuildConfigMap(set)
	cur := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: cm.Name, Namespace: cm.Namespace}}
	if err := r.apply(ctx, st, "ConfigMap", cur, func() {
		cur.Labels = mergeLabels(cur.Labels, cm.Labels)
		cur.Data = cm.Data
	}); err != nil {
		return fmt.Errorf("configmap: %w", err)
	}
	svc := BuildHeadlessService(set)
	curSvc := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: svc.Name, Namespace: svc.Namespace}}
	if err := r.apply(ctx, st, "Service", curSvc, func() {
		curSvc.Labels = mergeLabels(curSvc.Labels, svc.Labels)
		if curSvc.Spec.ClusterIP == "" {
			curSvc.Spec.ClusterIP = corev1.ClusterIPNone
		}
		curSvc.Spec.Selector = svc.Spec.Selector
		curSvc.Spec.Ports = svc.Spec.Ports
		curSvc.Spec.PublishNotReadyAddresses = true
	}); err != nil {
		return fmt.Errorf("headless service: %w", err)
	}
	pdb := BuildPDB(set)
	curPDB := &policyv1.PodDisruptionBudget{ObjectMeta: metav1.ObjectMeta{Name: pdb.Name, Namespace: pdb.Namespace}}
	if err := r.apply(ctx, st, "PodDisruptionBudget", curPDB, func() {
		curPDB.Labels = mergeLabels(curPDB.Labels, pdb.Labels)
		curPDB.Spec = pdb.Spec
	}); err != nil {
		return fmt.Errorf("pdb: %w", err)
	}
	return r.reconcileNetworkPolicies(ctx, st)
}

func (r *Reconciler) reconcileNetworkPolicies(ctx context.Context, st *reconcileState) error {
	set := st.set
	if set.Spec.Network.Disabled {
		return r.removeNetworkPolicies(ctx, set)
	}
	var hosts []string
	if be := set.Spec.Network.BackupEgress; be != nil {
		hosts = be.Hostnames
	}
	if r.Resolver != nil && len(hosts) > 0 {
		set.Status.BackupAddresses = ResolveBackupAddresses(ctx, r.Resolver, hosts, set.Status.BackupAddresses, r.now())
	} else if len(hosts) == 0 {
		set.Status.BackupAddresses = nil
	}
	ingress, egress := BuildNetworkPolicies(set, r.OperatorNamespace, set.Status.BackupAddresses)
	before := len(st.adoption)
	for _, desired := range []*networkingv1.NetworkPolicy{ingress, egress} {
		cur := &networkingv1.NetworkPolicy{ObjectMeta: metav1.ObjectMeta{Name: desired.Name, Namespace: desired.Namespace}}
		if err := r.apply(ctx, st, "NetworkPolicy", cur, func() {
			cur.Labels = mergeLabels(cur.Labels, desired.Labels)
			cur.Spec = desired.Spec
		}); err != nil {
			r.setCondition(set, CondNetworkPolicyApplied, metav1.ConditionFalse, "ApplyFailed", err.Error())
			return fmt.Errorf("networkpolicy %s: %w", desired.Name, err)
		}
	}
	if len(st.adoption) > before {
		r.setCondition(set, CondNetworkPolicyApplied, metav1.ConditionFalse, "AdoptionRequired",
			"a same-named NetworkPolicy without this set's label exists; see AdoptionRequired")
		return nil
	}
	r.setCondition(set, CondNetworkPolicyApplied, metav1.ConditionTrue, "Applied",
		fmt.Sprintf("%s and %s", ingress.Name, egress.Name))
	return nil
}

// removeNetworkPolicies deletes the set's two policies, but only objects that carry this set's
// label (never a same-named object someone else created), and says so in a condition and event.
func (r *Reconciler) removeNetworkPolicies(ctx context.Context, set *sqlv1alpha1.SQLInstanceSet) error {
	removed := []string{}
	for _, name := range []string{IngressPolicyName(set), EgressPolicyName(set)} {
		np := &networkingv1.NetworkPolicy{}
		err := r.Get(ctx, types.NamespacedName{Name: name, Namespace: set.Namespace}, np)
		if apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return err
		}
		if np.Labels[LabelInstanceSet] != set.Name {
			continue
		}
		uid := np.UID
		if err := r.Delete(ctx, np, client.Preconditions{UID: &uid}); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("remove networkpolicy %s: %w", name, err)
		}
		removed = append(removed, name)
	}
	if len(removed) > 0 {
		r.event(set, corev1.EventTypeWarning, "NetworkPoliciesRemoved",
			"network.disabled is true: removed "+strings.Join(removed, ", ")+"; the SQL pods are no longer isolated")
	}
	r.setCondition(set, CondNetworkPolicyApplied, metav1.ConditionFalse, "Disabled",
		"network.disabled is true: the operator's policies are removed and the SQL pods are not isolated")
	return nil
}

const passwordAlphabet = "ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz23456789"

func randomPassword(n int) (string, error) {
	b := make([]byte, n)
	max := big.NewInt(int64(len(passwordAlphabet)))
	for i := range b {
		v, err := rand.Int(rand.Reader, max)
		if err != nil {
			return "", err
		}
		b[i] = passwordAlphabet[v.Int64()]
	}
	// Satisfy SQL Server's complexity rule (upper, lower, digit) regardless of the draw.
	return "Aa1" + string(b), nil
}

func (r *Reconciler) ensureMasterKeySecret(ctx context.Context, set *sqlv1alpha1.SQLInstanceSet) error {
	s := &corev1.Secret{}
	err := r.reader().Get(ctx, types.NamespacedName{Name: MasterKeySecretName(set), Namespace: set.Namespace}, s)
	if err == nil || !apierrors.IsNotFound(err) {
		return err
	}
	pw, err := randomPassword(32)
	if err != nil {
		return err
	}
	s = &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: MasterKeySecretName(set), Namespace: set.Namespace, Labels: SetLabels(set)},
		Type:       corev1.SecretTypeOpaque,
		Data:       map[string][]byte{"password": []byte(pw)},
	}
	return r.Create(ctx, s)
}

// reconcileStatefulSets creates each member's StatefulSet or updates its pod template when the
// desired template changed. With OnDelete the update restarts nothing; the rollout does that. A
// same-named StatefulSet without this set's label is never touched (AdoptionRequired); that member
// then has no StatefulSet in the result and fails the health gate.
func (r *Reconciler) reconcileStatefulSets(ctx context.Context, st *reconcileState) (map[string]*appsv1.StatefulSet, error) {
	set := st.set
	out := map[string]*appsv1.StatefulSet{}
	for _, m := range set.Spec.Members {
		desired := BuildStatefulSet(set, m)
		cur := &appsv1.StatefulSet{}
		err := r.Get(ctx, client.ObjectKeyFromObject(desired), cur)
		switch {
		case apierrors.IsNotFound(err):
			if err := r.Create(ctx, desired); err != nil {
				if apierrors.IsAlreadyExists(err) {
					st.adopt("StatefulSet", desired.Name)
					continue
				}
				return nil, fmt.Errorf("create statefulset %s: %w", desired.Name, err)
			}
			out[m.Name] = desired
			continue
		case err != nil:
			return nil, err
		}
		if cur.Labels[LabelInstanceSet] != set.Name {
			st.adopt("StatefulSet", cur.Name)
			continue
		}
		if cur.Annotations[AnnotationTemplateHash] != desired.Annotations[AnnotationTemplateHash] {
			cur.Annotations = mergeLabels(cur.Annotations, desired.Annotations)
			cur.Labels = mergeLabels(cur.Labels, desired.Labels)
			cur.Spec.Template = desired.Spec.Template
			cur.Spec.UpdateStrategy = desired.Spec.UpdateStrategy
			cur.Spec.PersistentVolumeClaimRetentionPolicy = desired.Spec.PersistentVolumeClaimRetentionPolicy
			if err := r.Update(ctx, cur); err != nil {
				return nil, fmt.Errorf("update statefulset %s: %w", cur.Name, err)
			}
		}
		out[m.Name] = cur
	}
	return out, nil
}

// reconcileStorage grows member PVCs to spec.storage.size and applies the PV reclaim policy.
func (r *Reconciler) reconcileStorage(ctx context.Context, st *reconcileState) error {
	set := st.set
	// Only Retain is ever applied (the API accepts nothing else): a spec value can never set a
	// live data volume to Delete.
	want := corev1.PersistentVolumeReclaimRetain
	for _, m := range set.Spec.Members {
		// Read uncached: an unlabelled PVC is invisible to the label-scoped cache, and the
		// StatefulSet controller would still bind it to the member.
		pvc := &corev1.PersistentVolumeClaim{}
		err := r.reader().Get(ctx, types.NamespacedName{Name: PVCName(set, m.Name), Namespace: set.Namespace}, pvc)
		if apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return err
		}
		if pvc.Labels[LabelInstanceSet] != set.Name {
			st.adopt("PersistentVolumeClaim", pvc.Name)
			continue
		}
		cur := pvc.Spec.Resources.Requests[corev1.ResourceStorage]
		if cur.Cmp(set.Spec.Storage.Size) < 0 {
			patch := client.MergeFrom(pvc.DeepCopy())
			if pvc.Spec.Resources.Requests == nil {
				pvc.Spec.Resources.Requests = corev1.ResourceList{}
			}
			pvc.Spec.Resources.Requests[corev1.ResourceStorage] = set.Spec.Storage.Size
			if err := r.Patch(ctx, pvc, patch); err != nil {
				return fmt.Errorf("grow pvc %s: %w", pvc.Name, err)
			}
			r.event(set, corev1.EventTypeNormal, "VolumeExpansion",
				fmt.Sprintf("%s requested %s; check df inside the pod after the resize", pvc.Name, set.Spec.Storage.Size.String()))
		}
		if pvc.Spec.VolumeName == "" {
			continue
		}
		pv := &corev1.PersistentVolume{}
		if err := r.reader().Get(ctx, types.NamespacedName{Name: pvc.Spec.VolumeName}, pv); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return err
		}
		// H3: patch only a PV that is bound to exactly this PVC of this set.
		if ref := pv.Spec.ClaimRef; ref == nil || ref.Namespace != pvc.Namespace || ref.Name != pvc.Name ||
			(ref.UID != "" && ref.UID != pvc.UID) {
			st.adopt("PersistentVolume", pv.Name)
			continue
		}
		if pv.Spec.PersistentVolumeReclaimPolicy != want {
			patch := client.MergeFrom(pv.DeepCopy())
			pv.Spec.PersistentVolumeReclaimPolicy = want
			if err := r.Patch(ctx, pv, patch); err != nil {
				return fmt.Errorf("pv %s reclaim policy: %w", pv.Name, err)
			}
		}
	}
	return nil
}

func (r *Reconciler) reader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

// podReady is the pod's Ready condition; a terminating pod is never ready for the operator.
func podReady(p *corev1.Pod) bool {
	if p.DeletionTimestamp != nil {
		return false
	}
	for _, c := range p.Status.Conditions {
		if c.Type == corev1.PodReady {
			return c.Status == corev1.ConditionTrue
		}
	}
	return false
}

func (r *Reconciler) secretValue(ctx context.Context, ns, name, key string) (string, error) {
	s := &corev1.Secret{}
	if err := r.reader().Get(ctx, types.NamespacedName{Name: name, Namespace: ns}, s); err != nil {
		return "", err
	}
	v, ok := s.Data[key]
	if !ok {
		return "", fmt.Errorf("secret %s has no key %s", name, key)
	}
	return string(v), nil
}

// desiredSPConfigure maps the spec to sp_configure option names for one member; max server
// memory is the member's effective value (spec.members[].memory, else spec.memory).
func desiredSPConfigure(set *sqlv1alpha1.SQLInstanceSet, member string) map[string]int64 {
	mem := set.Spec.Memory
	if m, ok := memberByName(set, member); ok {
		mem = EffectiveMemory(set, m)
	}
	v := map[string]int64{"max server memory (MB)": mem.MaxServerMemoryMB}
	c := set.Spec.SQLConfig
	if c.MaxDegreeOfParallelism != nil {
		v["max degree of parallelism"] = int64(*c.MaxDegreeOfParallelism)
	}
	if c.CostThresholdForParallelism != nil {
		v["cost threshold for parallelism"] = int64(*c.CostThresholdForParallelism)
	}
	if c.AgentXPs != nil {
		v["Agent XPs"] = int64(*c.AgentXPs)
	}
	if rgs := set.Spec.ResourceGovernor; rgs != nil && rgs.RemoteDAC {
		// The Resource Governor rollback may use the dedicated admin connection from the operator pod.
		v["remote admin connections"] = 1
	}
	return v
}

func memberStatusByName(set *sqlv1alpha1.SQLInstanceSet) map[string]sqlv1alpha1.MemberStatus {
	out := map[string]sqlv1alpha1.MemberStatus{}
	for _, ms := range set.Status.Members {
		out[ms.Name] = ms
	}
	return out
}

// sqlAccess holds what is needed to talk to and configure members.
type sqlAccess struct {
	saPassword string
	dmk        string
	credential *Credential
	certs      *corev1.ConfigMap
	// repairUsed is set once a member's endpoint was repaired in this reconcile (R3).
	repairUsed bool
	// healthyAtStart is each member's health from the previous status (ready, reachable, configured).
	healthyAtStart map[string]bool
	// replicas is each probed member's number of availability group replicas (any role).
	replicas map[string]int32
	// versions is each probed member's SQL Server product version.
	versions map[string]string
	// standalone is each probed member's number of user databases outside any availability group.
	standalone map[string]int32
}

// repairAllowed implements R3: at most one endpoint repair per reconcile, and only while every
// other member was healthy at the last observation.
func (a *sqlAccess) repairAllowed(set *sqlv1alpha1.SQLInstanceSet, member string) bool {
	if a.repairUsed {
		return false
	}
	for _, m := range set.Spec.Members {
		if m.Name != member && !a.healthyAtStart[m.Name] && !IsJoining(set, m.Name) {
			return false
		}
	}
	return true
}

// loadSQLAccess reads the sa and master key passwords (needed to reach members at all) and the
// optional backup credential. A missing credential Secret does not stop probing or configuring the
// members; it is reported as its own condition.
func (r *Reconciler) loadSQLAccess(ctx context.Context, set *sqlv1alpha1.SQLInstanceSet) (*sqlAccess, string) {
	ref := set.Spec.SAPasswordSecretRef
	sa, err := r.secretValue(ctx, set.Namespace, ref.Name, ref.Key)
	if err != nil {
		return nil, "sa password: " + err.Error()
	}
	dmk, err := r.secretValue(ctx, set.Namespace, MasterKeySecretName(set), "password")
	if err != nil {
		return nil, "master key password: " + err.Error()
	}
	acc := &sqlAccess{saPassword: sa, dmk: dmk, healthyAtStart: map[string]bool{}, replicas: map[string]int32{}, versions: map[string]string{}, standalone: map[string]int32{}}
	for _, ms := range set.Status.Members {
		acc.healthyAtStart[ms.Name] = ms.Ready && ms.Reachable && ms.Configured
	}
	if bc := set.Spec.BackupCredential; bc != nil {
		ak, err1 := r.secretValue(ctx, set.Namespace, bc.SecretRef.Name, "AWS_ACCESS_KEY_ID")
		sk, err2 := r.secretValue(ctx, set.Namespace, bc.SecretRef.Name, "AWS_SECRET_ACCESS_KEY")
		if err1 != nil || err2 != nil {
			r.setCondition(set, CondBackupCredential, metav1.ConditionFalse, "SecretMissing",
				fmt.Sprintf("Secret %s with AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY is missing or incomplete; BACKUP/RESTORE TO URL will fail", bc.SecretRef.Name))
		} else {
			acc.credential = &Credential{URL: bc.URL, AccessKey: ak, SecretKey: sk}
		}
	} else {
		r.setCondition(set, CondBackupCredential, metav1.ConditionFalse, "NotConfigured", "spec.backupCredential is not set")
	}
	cm := &corev1.ConfigMap{}
	err = r.Get(ctx, types.NamespacedName{Name: CertConfigMapName(set), Namespace: set.Namespace}, cm)
	switch {
	case apierrors.IsNotFound(err):
		cm = &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: CertConfigMapName(set), Namespace: set.Namespace, Labels: SetLabels(set)}}
	case err != nil:
		return nil, "endpoint certificate configmap: " + err.Error()
	}
	acc.certs = cm
	return acc, ""
}

// saveCertificates stores the public endpoint certificates. A same-named ConfigMap without this
// set's label is never written (AdoptionRequired), neither by Update nor in an AlreadyExists loop.
func (r *Reconciler) saveCertificates(ctx context.Context, st *reconcileState, cm *corev1.ConfigMap) error {
	if cm.ResourceVersion == "" {
		if err := r.Create(ctx, cm); err != nil {
			if apierrors.IsAlreadyExists(err) {
				st.adopt("ConfigMap", cm.Name)
				return nil
			}
			return err
		}
		return nil
	}
	if cm.Labels[LabelInstanceSet] != st.set.Name {
		st.adopt("ConfigMap", cm.Name)
		return nil
	}
	return r.Update(ctx, cm)
}

// peerCerts returns the certificates of every other member whose certificate is known. A member
// that has not produced one yet (a Joining member whose pod is Pending) is left out, so it never
// makes the others "not configured" (design 18, 4.2); once its certificate is stored, the others'
// peer set changes and each is reconfigured once to trust it.
func peerCerts(set *sqlv1alpha1.SQLInstanceSet, member string, certs *corev1.ConfigMap) map[string][]byte {
	out := map[string][]byte{}
	for _, o := range set.Spec.Members {
		if o.Name != member && len(certs.BinaryData[o.Name]) > 0 {
			out[o.Name] = certs.BinaryData[o.Name]
		}
	}
	return out
}

// endpointDriftPrefix marks a member whose endpoint differs but was deliberately not altered.
const endpointDriftPrefix = "endpoint drift: "

// endpointFenced reports whether the member is listed in the endpoint-fenced annotation.
func endpointFenced(set *sqlv1alpha1.SQLInstanceSet, member string) bool {
	for m := range strings.SplitSeq(set.Annotations[AnnotationEndpointFenced], ",") {
		if strings.TrimSpace(m) == member {
			return true
		}
	}
	return false
}

// endpointConflictPrefix marks a member message for a foreign mirroring endpoint; such a member is
// retried only every reconfigureEvery instead of on every reconcile.
const endpointConflictPrefix = "endpoint conflict: "

func needsConfigure(ms sqlv1alpha1.MemberStatus, podUID string, generation int64, now time.Time) bool {
	if strings.HasPrefix(ms.Message, endpointConflictPrefix) && ms.ConfiguredPodUID == podUID &&
		ms.LastConfigured != nil && now.Sub(ms.LastConfigured.Time) < reconfigureEvery {
		return false
	}
	return !ms.Configured || ms.ConfiguredPodUID != podUID || ms.ConfiguredGeneration != generation ||
		ms.LastConfigured == nil || now.Sub(ms.LastConfigured.Time) > reconfigureEvery
}

// observeAndConfigure reads each member's pod, probes it over TDS and applies the instance
// configuration where needed. It fills set.Status.Members and returns the rollout view and whether
// a member's endpoint certificate changed.
func (r *Reconciler) observeAndConfigure(ctx context.Context, st *reconcileState,
	stsByMember map[string]*appsv1.StatefulSet) ([]MemberView, bool, error) {
	set := st.set
	prev := memberStatusByName(set)
	acc, accProblem := r.loadSQLAccess(ctx, set)
	now := r.now()
	certsChanged := false // a member's certificate differs from the stored one: save and requeue
	staleTrust := false   // a member still trusts an old peer certificate: requeue
	conflict := ""

	views := make([]MemberView, 0, len(set.Spec.Members))
	statuses := make([]sqlv1alpha1.MemberStatus, 0, len(set.Spec.Members))
	if acc != nil {
		st.replicas, st.standalone = acc.replicas, acc.standalone
	}
	setExisted := len(set.Status.Members) > 0
	for _, m := range set.Spec.Members {
		ms, known := prev[m.Name]
		ms.Name = m.Name
		ms.Pod = PodName(set, m.Name)
		ms.Draining = m.Drain
		initPhase(&ms, known, setExisted, now)
		sts := stsByMember[m.Name]
		view := MemberView{Name: m.Name, Primaries: -1, StatefulSetExists: sts != nil}
		view.RevisionKnown = sts != nil && sts.Status.UpdateRevision != "" && sts.Status.ObservedGeneration >= sts.Generation

		pod := &corev1.Pod{}
		err := r.Get(ctx, types.NamespacedName{Name: PodName(set, m.Name), Namespace: set.Namespace}, pod)
		if err != nil && !apierrors.IsNotFound(err) {
			return nil, false, err
		}
		if apierrors.IsNotFound(err) {
			ms.Ready, ms.Reachable, ms.UpToDate, ms.Configured = false, false, false, false
			ms.Node, ms.PodIP, ms.Image, ms.Revision, ms.Scheduling = "", "", "", "", ""
			ms.Primaries = -1
			ms.Message = "pod not created yet"
			statuses = append(statuses, ms)
			views = append(views, view)
			continue
		}
		ms.Scheduling = unschedulableReason(pod)
		view.PodExists, view.PodUID = true, string(pod.UID)
		view.Terminating = pod.DeletionTimestamp != nil
		ms.Node, ms.PodIP = pod.Spec.NodeName, pod.Status.PodIP
		if len(pod.Spec.Containers) > 0 {
			ms.Image = pod.Spec.Containers[0].Image
		}
		ms.Ready = podReady(pod)
		view.Ready = ms.Ready
		ms.Revision = pod.Labels[appsv1.ControllerRevisionHashLabelKey]
		view.UpToDate = view.RevisionKnown && ms.Revision == sts.Status.UpdateRevision
		ms.UpToDate = view.UpToDate

		changed, memberConflict := r.probeAndConfigure(ctx, set, m.Name, pod, view.Terminating, acc, accProblem, &ms, now)
		certsChanged = certsChanged || changed
		if memberConflict != "" {
			conflict = memberConflict
		}
		if ms.ConfiguredPodUID != string(pod.UID) {
			ms.Configured = false
		}
		statuses = append(statuses, ms)
		views = append(views, view)
	}

	// A member counts as configured only while it trusts the current certificate of every peer.
	if acc != nil {
		for i := range statuses {
			if statuses[i].Configured && statuses[i].PeerCertsHash != PeerCertsHash(peerCerts(set, statuses[i].Name, acc.certs)) {
				statuses[i].Configured = false
				statuses[i].Message = "a peer's endpoint certificate changed; reconfiguring"
				staleTrust = true
			}
		}
	}
	syncViews(views, statuses)
	r.updatePhases(set, statuses, views, acc, now)
	syncViews(views, statuses)
	r.reportScheduling(set, statuses)
	if conflict != "" {
		r.setCondition(set, CondEndpointConflict, metav1.ConditionTrue, "ForeignEndpoint", conflict)
	} else {
		r.setCondition(set, CondEndpointConflict, metav1.ConditionFalse, "None", "")
	}
	var drift []string
	for _, ms := range statuses {
		if rest, ok := strings.CutPrefix(ms.Message, endpointDriftPrefix); ok {
			drift = append(drift, fmt.Sprintf("member %s: %s", ms.Name, rest))
		}
	}
	if len(drift) > 0 {
		r.setCondition(set, CondEndpointDrift, metav1.ConditionTrue, "NotRepaired", strings.Join(drift, "; "))
	} else {
		r.setCondition(set, CondEndpointDrift, metav1.ConditionFalse, "None", "")
	}
	if acc != nil && acc.credential != nil {
		applied := 0
		for _, ms := range statuses {
			if ms.CredentialHash == acc.credential.Hash() {
				applied++
			}
		}
		r.setCondition(set, CondBackupCredential, metav1.ConditionTrue, "Present",
			fmt.Sprintf("credential applied on %d/%d members", applied, len(statuses)))
	}
	if certsChanged && acc != nil && len(acc.certs.BinaryData) > 0 {
		if err := r.saveCertificates(ctx, st, acc.certs); err != nil {
			return nil, false, fmt.Errorf("save endpoint certificates: %w", err)
		}
	}
	// Health bookkeeping for the RolloutBlocked condition: when a member stopped being healthy.
	now2 := metav1.NewTime(now)
	for i := range statuses {
		if views[i].healthy() {
			statuses[i].UnhealthySince = nil
		} else if statuses[i].UnhealthySince == nil {
			statuses[i].UnhealthySince = &now2
		}
	}
	set.Status.Members = keepPendingRemovals(set.Status.Members, st.pendingRemoval, statuses)
	return views, certsChanged || staleTrust, nil
}

// probeAndConfigure probes one member over TDS and applies its configuration when needed. It
// returns whether the member's endpoint certificate changed and a conflict description (foreign
// mirroring endpoint) or "".
func (r *Reconciler) probeAndConfigure(ctx context.Context, set *sqlv1alpha1.SQLInstanceSet, member string, pod *corev1.Pod,
	terminating bool, acc *sqlAccess, accProblem string, ms *sqlv1alpha1.MemberStatus, now time.Time) (bool, string) {
	ms.Reachable, ms.Primaries = false, -1
	switch {
	case acc == nil:
		ms.Message = accProblem
		return false, ""
	case terminating:
		ms.Message = "pod is terminating"
		return false, ""
	case pod.Status.PodIP == "" || !ms.Ready:
		ms.Message = "pod not ready"
		return false, ""
	}
	t := Target{Host: pod.Status.PodIP, Port: SQLPort, User: "sa", Password: acc.saPassword}
	info, perr := r.SQL.Probe(ctx, t)
	lp := metav1.NewTime(now)
	ms.LastProbe = &lp
	if perr != nil {
		ms.ConsecutiveProbeFailures++
		ms.Message = "probe: " + perr.Error()
		return false, ""
	}
	ms.ConsecutiveProbeFailures = 0
	ms.Reachable = true
	ms.Primaries = info.Primaries
	acc.replicas[member] = info.Replicas
	acc.versions[member] = info.ProductVersion
	acc.standalone[member] = info.Standalone
	if !strings.HasPrefix(ms.Message, endpointConflictPrefix) {
		ms.Message = ""
	}
	set.Status.Edition, set.Status.ProductVersion = info.Edition, info.ProductVersion
	peers := peerCerts(set, member, acc.certs)
	if !needsConfigure(*ms, string(pod.UID), set.Generation, now) && ms.PeerCertsHash == PeerCertsHash(peers) &&
		(acc.credential == nil || ms.CredentialHash == acc.credential.Hash()) {
		if rest, ok := strings.CutPrefix(ms.Message, endpointConflictPrefix); ok {
			return false, fmt.Sprintf("member %s: %s", member, rest)
		}
		return false, ""
	}
	changed, cerr := r.configureMember(ctx, set, member, string(pod.UID), t, acc, ms, info, now)
	var fe *ForeignEndpointError
	switch {
	case errors.As(cerr, &fe):
		ms.Configured = false
		ms.ConfiguredPodUID = string(pod.UID)
		lc := metav1.NewTime(now)
		ms.LastConfigured = &lc
		ms.Message = endpointConflictPrefix + fe.Error()
		return changed, fmt.Sprintf("member %s: %s", member, fe.Error())
	case cerr != nil:
		logf.FromContext(ctx).Info("configuring member failed; will retry", "member", member, "err", cerr.Error())
		ms.Configured = false
		ms.Message = "configure: " + cerr.Error()
	}
	return changed, ""
}

// configureMember applies the configuration and records the member's certificate. It returns
// whether the shared certificate ConfigMap changed.
func (r *Reconciler) configureMember(ctx context.Context, set *sqlv1alpha1.SQLInstanceSet, member, podUID string, t Target,
	acc *sqlAccess, ms *sqlv1alpha1.MemberStatus, info InstanceInfo, now time.Time) (bool, error) {
	validity := set.Spec.Endpoint.CertificateValidity.Duration
	if validity == 0 {
		validity = 8760 * time.Hour
	}
	peers := peerCerts(set, member, acc.certs)
	res, err := ConfigureMember(ctx, r.SQL, t, MemberConfig{
		Member: member, SetName: set.Name, MasterKeyPassword: acc.dmk, EndpointPort: EndpointPort(set),
		CertValidity: validity, SPConfigure: desiredSPConfigure(set, member), PeerCerts: peers,
		Credential: acc.credential, AppliedCredentialHash: ms.CredentialHash,
		Primaries: info.Primaries, Replicas: info.Replicas, EndpointFenced: endpointFenced(set, member),
		EndpointRepairAllowed: acc.repairAllowed(set, member),
	}, now)
	if res.EndpointRepaired {
		acc.repairUsed = true
	}
	changed := false
	if res.Certificate != nil {
		if string(acc.certs.BinaryData[member]) != string(res.Certificate.DER) {
			if acc.certs.BinaryData == nil {
				acc.certs.BinaryData = map[string][]byte{}
			}
			acc.certs.BinaryData[member] = res.Certificate.DER
			changed = true
		}
		ms.EndpointCertificateThumbprint = res.Certificate.Thumbprint
		na := metav1.NewTime(res.Certificate.NotAfter)
		ms.EndpointCertificateNotAfter = &na
	}
	if err != nil {
		return changed, err
	}
	ms.CredentialHash = res.CredentialHash
	if res.EndpointDrift != "" {
		ms.Configured = false
		ms.Message = endpointDriftPrefix + res.EndpointDrift
		return changed, nil
	}
	if res.PeersConfigured < len(peers) {
		ms.Configured = false
		ms.Message = fmt.Sprintf("waiting for peer certificates (%d of %d)", res.PeersConfigured, len(peers))
		return changed, nil
	}
	lc := metav1.NewTime(now)
	ms.Configured, ms.ConfiguredPodUID, ms.ConfiguredGeneration, ms.LastConfigured = true, podUID, set.Generation, &lc
	ms.PeerCertsHash = PeerCertsHash(peers)
	ms.Message = ""
	return changed, nil
}
