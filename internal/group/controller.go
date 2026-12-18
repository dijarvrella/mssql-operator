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
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
	"github.com/dijarvrella/mssql-operator/internal/rg"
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
	// CondConflict: another group of the same set already claims this database or AG name.
	CondConflict = "Conflict"
	// CondAdoption: a same-named Service or EndpointSlice exists that is not ours; nothing is written to it.
	CondAdoption = "AdoptionRequired"
	// CondPrimaryUnobserved: the recorded primary could not be read; its address is kept.
	CondPrimaryUnobserved = "PrimaryUnobserved"
	// CondWritesBlocked: REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT cannot be met, commits wait.
	CondWritesBlocked = "WritesBlocked"
	// CondJoinWaiting: a member is not joined yet because a precondition on it is not met.
	CondJoinWaiting = "JoinWaiting"
	// CondResyncIncomplete: the last planned move ended Done-degraded (a replica not SYNCHRONIZED
	// on the new primary); planned moves of the group are refused until it is cleared.
	CondResyncIncomplete = "ResyncIncomplete"
	// CondReplicaDisconnected: a replica the primary does not show connected (reported, not acted on).
	CondReplicaDisconnected = "ReplicaDisconnected"
	// CondResyncNeedsRejoin: the ladder needs a person (rejoin not allowed or stalled).
	CondResyncNeedsRejoin = "ResyncNeedsRejoin"
	// CondEpochChanged: the primary's epoch changed without an operator step.
	CondEpochChanged = "EpochChanged"
	// CondSeedLeaseReleased: a rejoin ran past the maximum seed Lease hold; the Lease was released.
	CondSeedLeaseReleased = "SeedLeaseReleased"
	// CondSeedingUnclear: a member's seeding reads unclear; the slot and the seed Lease are held
	// for it until the hold limit (reason Holding), then released (reason HoldReleased).
	CondSeedingUnclear = "SeedingUnclear"
	// CondAutomaticRemedyOff: a remedy the operator would send itself is off (flags); it reports what
	// it would send.
	CondAutomaticRemedyOff = "AutomaticRemedyOff"
	// CondResyncFlapping: a replica needed more remedy cycles than the flap limit; automatic action
	// for it stopped.
	CondResyncFlapping = "ResyncFlapping"
	// CondReplicaSuspendedNotResumed: a replica suspended for a reason the operator never resumes
	// (SUSPEND_FROM_USER, SUSPEND_FROM_RESTART: a fence or a person's act; redo/apply failures).
	CondReplicaSuspendedNotResumed = "ReplicaSuspendedNotResumed"
	// CondStaleDecisionRefused: a discard-stale-writes annotation that did not quote the pending
	// decision id was refused and removed.
	CondStaleDecisionRefused = "StaleDecisionRefused"
	// CondResumeRefused: a resume-rejoin annotation that did not quote a stopped rejoin's id was
	// refused and removed.
	CondResumeRefused = "ResumeRefused"
	// CondMemberCheckContended: a member's checks lost a lock (deadlock victim 1205, lock timeout
	// 1222) for the member-check grace or longer; the member is treated as not observed (#49, review
	// of #57). Set False once no member of the group is past its grace while contended.
	CondMemberCheckContended = "MemberCheckContended"
	// CondMemberCheckFailing: a member's check is failing. Reason HeldWithinGrace: the last pass was
	// held (SQLOP-21): the check of a member named in the message failed or lost a lock within the
	// member-check grace, so the pass decided nothing and the rest of the status (phase, REQUIRED,
	// lastObserved, ...) is as last observed. Reason PastGrace: the named members' checks have failed
	// for the grace or longer and they are not observed. Set False once no check of the group has
	// failed for failingClearAfter (SQLOP-33, prod 2026-12-18: held passes wrote nothing, and 55
	// groups showed a status up to 3 h old with nothing saying so).
	CondMemberCheckFailing = "MemberCheckFailing"
)

// reasonNotObserved: the recorded primary does not answer and still has the published IP.
const reasonNotObserved = "NotObserved"

// stickyReasons are Blocked reasons for states in which nobody may be primary. They are not
// cleared by a later reconcile until exactly one member is observed PRIMARY.
var stickyReasons = map[string]bool{
	"PlannedMoveStalled":   true,
	"StaleDemotionStalled": true,
	"OldPrimaryUnobserved": true,
	"TargetBehind":         true,
	"NoPrimary":            true,
}

// Transition kinds.
const (
	KindBootstrap      = "Bootstrap"
	KindJoin           = "Join"
	KindRequiredChange = "RequiredChange"
	KindPlannedMove    = "PlannedMove"
)

const (
	reasonTwoPrimaries = "TwoPrimaries"
	reasonRefused      = "Refused"
	syncNOT            = "NOT SYNCHRONIZING"
	syncINITIALIZING   = "INITIALIZING"
	stateRESTORING     = "RESTORING"
	updRW              = "READ_WRITE"
	stateRECOVERING    = "RECOVERING"
	sqlNULL            = "NULL"
	// ReasonWritesRefused: the primary refuses commits (msg 988) and no secondary can be brought back.
	ReasonWritesRefused = "WritesRefused"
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

// heldRecheck is when a pass held by a failed member check (within the grace) runs again.
const heldRecheck = 10 * time.Second

// Reconciler reconciles SQLDatabaseGroup objects.
type Reconciler struct {
	client.Client
	// notWrittenAt: when "Group status not written" was last logged per group (statusNotWritten)
	notWrittenMu sync.Mutex
	notWrittenAt map[string]time.Time
	// failingAt: when a pass of the group last found a member check failing (held, or past the
	// grace), on the reconciler's clock; MemberCheckFailing is cleared only failingClearAfter
	// later, so a member that answers every other check does not flip it (guarded by notWrittenMu)
	failingAt map[string]time.Time
	// foreignAt, foreignMsgs: when the group's Service's EndpointSlices were last listed and the
	// foreign ones found (foreignSlices, SQLOP-50; guarded by notWrittenMu)
	foreignAt   map[string]time.Time
	foreignMsgs map[string][]string
	// beforeDrive, when set (tests only), is called with the pass state right before drive.
	beforeDrive func(*state)
	// APIReader reads the group, its set, Secrets and Leases from the API server (no cache).
	APIReader client.Reader
	// Moves lists the SQLDatabaseMoves for cutoverWaiting, in every pass: the manager's cache
	// (SetupWithManager), so it costs no API call; nil = reader().
	Moves     client.Reader
	Snapshots *SnapshotCache
	Exec      Executor
	// Query reads rows (database users of the tenant login); the real Pool when nil in production.
	Query    Querier
	Recorder events.EventRecorder
	Now      func() time.Time
	// AllowPlannedMoves is the operator flag --allow-planned-moves; without it no planned move runs.
	AllowPlannedMoves bool
	// AllowAutomaticResync is --allow-automatic-resync: SET ROLE / RESUME outside a move the
	// operator made, and the demotion of a stale primary. Off: reported only.
	AllowAutomaticResync bool
	// AllowAutomaticRejoin is --allow-automatic-rejoin (plus spec.resync.automaticRejoin per group):
	// REMOVE REPLICA / DROP AVAILABILITY GROUP on a member / restore / ADD / JOIN / attach. Off:
	// reported only.
	AllowAutomaticRejoin bool
	// CheckGrace (--member-check-grace) and CheckSlow (--member-check-slow) configure the member
	// check of the snapshot cache SetupWithManager builds (SQLOP-21).
	CheckGrace time.Duration
	CheckSlow  time.Duration
	// CheckBackground (--member-check-background): SnapshotCache.Background (SQLOP-33).
	CheckBackground bool
	// FlapLimit / FlapWindow: more than FlapLimit remedy cycles of one replica within FlapWindow stop
	// automatic action for it (0 = 3 in an hour).
	FlapLimit  int
	FlapWindow time.Duration

	// crashAt (tests only) simulates a process stop at a named point: true = return there.
	crashAt func(point string) bool
	// AllowCopyMoves is --allow-copy-moves: copy changes (AddCopy, MoveCopy, RemoveCopy) are taken
	// and driven only with it (docs/design/18-scale-out.md 5.3); off, an open change pauses.
	AllowCopyMoves bool
	// FaultAt (SQLOP_FAULT_AT, dev failure tests T32 only) stops the process right after a copy
	// change step of that name is recorded, before its statement.
	FaultAt string

	jobsMu sync.Mutex
	jobs   *jobRunner
	// hashSeen: per group (namespace/name), per member and login, whether the stored hash last
	// seen is the slot's password (#58); dropped when the group is deleted or gone.
	hashMu   sync.Mutex
	hashSeen map[string]map[string]hashCheck
	// pressure: per member (memberID) as the target of seeds, its pressure run, I/O samples and
	// the end of its last seed (SQLOP-24, seedpressure.go).
	pressureMu sync.Mutex
	pressure   map[string]*targetPressure
	// ResumeWaits are the waits between SET (ROLE = SECONDARY) and RESUME of the ladder's attempts;
	// nil = DefaultResumeWaits. Success is only ever judged from the primary's rows.
	ResumeWaits []time.Duration
	// ResyncSettle is how long the move's exit condition must hold before Done; 0 =
	// DefaultResyncSettle.
	ResyncSettle time.Duration
	// StepsPerReconcile bounds the consecutive planned-move steps of one reconcile (0 = the default;
	// tests set 1 to observe each step).
	StepsPerReconcile int
	// MaxConcurrentReconciles is --group-concurrency: how many groups are reconciled at once (one
	// pass per group at a time; 0 = 1). SQLOP-33.
	MaxConcurrentReconciles int
	// sets serialises the cross-group sections of a pass per instance set (churn.go).
	sets setLocks
}

// +kubebuilder:rbac:groups=sqlop.digitaldisruptors.tech,resources=sqldatabasegroups,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=sqlop.digitaldisruptors.tech,resources=sqldatabasegroups/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=sqlop.digitaldisruptors.tech,resources=sqldatabasegroups/finalizers,verbs=update
// +kubebuilder:rbac:groups=sqlop.digitaldisruptors.tech,resources=sqlinstancesets,verbs=get;list;watch
// +kubebuilder:rbac:groups=sqlop.digitaldisruptors.tech,resources=sqlinstancesets/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=sqlop.digitaldisruptors.tech,resources=sqldatabasemoves,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=services,verbs=get;list;watch;create;update;patch
// +kubebuilder:rbac:groups=discovery.k8s.io,resources=endpointslices,verbs=get;list;watch;create;update;patch
// +kubebuilder:rbac:groups=coordination.k8s.io,resources=leases,verbs=get;list;create;update;delete
// +kubebuilder:rbac:groups="",resources=secrets,verbs=get;create
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch

type state struct {
	orig, g *sqlv1alpha1.SQLDatabaseGroup
	// notObserved: members of the group whose check failed past the grace or that have no pod IP,
	// with the reason (the "Group status not written" log; SQLOP-33)
	notObserved []string
	// failingPast: members of the group whose check failed past the grace (not held, not observed);
	// MemberCheckFailing names them (reason PastGrace)
	failingPast []string
	// startStatus is the status this pass started from: bump and persistPlacement write status
	// during the pass and move st.orig forward, so the pass outcome is counted against this
	startStatus *sqlv1alpha1.SQLDatabaseGroupStatus
	// startTransition is status.transition when this reconcile started (a move that ends Done in
	// this pass still explains its own promotion).
	startTransition *sqlv1alpha1.GroupTransition
	// events collected by state methods (no recorder there), emitted by the reconcile
	events [][3]string
	// unclearWhy: members whose seeding reads unclear in this pass, with why (seeding.go)
	unclearWhy map[string]string
	set        *sqlv1alpha1.SQLInstanceSet
	members    []string
	// view: what this pass read (passView); startJob, which has no context, decides through it.
	view *passView
	// setLocked: this pass holds its instance set's lock (lockSet).
	setLocked bool
	// cutover: a move's cutover or rollback waits on this group (cutoverWaiting).
	cutover bool
	// statements: how many statements this pass sent (exec).
	statements int
	// unrecorded: the group has no placement yet (status.placement and spec list empty); members
	// are then every member the set lists, read only (placement.go)
	unrecorded bool
	// extra are members read besides the placement (a copy change's target before it joins, its
	// source after it was removed): observed, never part of the group's membership
	extra   []string
	targets map[string]instanceset.Target
	snaps   map[string]*MemberSnapshot
	ag      string
	// configured: the instance set reports the member Reachable and Configured (endpoint and peer
	// certificates in place). Needed for JOIN and bootstrap, not for observing.
	configured map[string]bool
	// podIP is each member's current pod IP from the instance set ("" = no pod or no IP).
	podIP map[string]string
	// serviceOurs: the client Service carries our label and the UID we recorded.
	serviceOurs bool
	adoption    []string
	// pw is the sa password (from the set's Secret) for member connections; never logged.
	pw string
	// endpointPod overrides the EndpointSlice's pod reference (the new primary during a move).
	endpointPod string
	// withdrawnMember, withdrawnIP: the slice's AnnotationWithdrawnForMove, read by syncEndpoint
	// when no address is recorded after an aborted move (SQLOP-49).
	withdrawnMember, withdrawnIP string
	// slice is the group's own EndpointSlice as last read in this pass (readSlice, SQLOP-50).
	slice sliceState
	// addressReason, addressWhy: why the address is not (or not as recorded) on the slice, for
	// Ready (syncEndpoint, SQLOP-50); "" when nothing more than the usual text applies.
	addressReason, addressWhy string
	// held are the members whose check failed in this pass but which are within the member check
	// grace (SnapshotCache.Held): the pass decides nothing and changes no condition (SQLOP-21).
	held []string
	// contendedPast are the members whose check in this pass was contended past the grace: not
	// held, not observed (MemberCheckContended).
	contendedPast []string
	// seedPaused: the target of the group's seed is under pressure (not yet long enough for the way
	// back); the copy change's condition says so (SQLOP-24).
	seedPaused string
	// crashed (tests only): a simulated process stop; the reconcile ends without another write.
	crashed bool
	// refusalAbout is the member a refused copy request was refused for ("" = the group as a whole);
	// refusalGroupWide marks a refusal from the target check that is about the group itself.
	refusalAbout     string
	refusalGroupWide bool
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

// Reconcile drives one group. With --member-check-background the pass first runs on the members'
// last snapshots without waiting for slow checks; if it reaches a decision (a statement, a
// transition or another write that acts on what it read) having used a snapshot older than the
// TTL, it is abandoned before that write and run again on snapshots younger than the TTL, as every
// pass ran before (SQLOP-33 review of #84). A pass that only reports never waits.
func (r *Reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	if r.Snapshots == nil || !r.Snapshots.Background {
		return r.reconcileOnce(ctx, req)
	}
	if res, err, done := r.reconcileAllowingStale(ctx, req); done {
		return res, err
	}
	staleReruns.Inc()
	return r.reconcileOnce(withPassView(ctx, &passView{}), req)
}

// reconcileAllowingStale runs one pass that may use snapshots older than the TTL; done=false when
// it was abandoned at a decision (staleViewAbort), nothing having been written from that point on.
func (r *Reconciler) reconcileAllowingStale(ctx context.Context, req ctrl.Request) (res ctrl.Result, err error, done bool) {
	defer func() {
		if v := recover(); v != nil {
			if _, ok := v.(staleViewAbort); !ok {
				panic(v)
			}
			res, err, done = ctrl.Result{}, nil, false
		}
	}()
	res, err = r.reconcileOnce(withPassView(ctx, &passView{allowStale: true}), req)
	return res, err, true
}

// reconcileOnce is one pass of the group.
func (r *Reconciler) reconcileOnce(ctx context.Context, req ctrl.Request) (out ctrl.Result, retErr error) {
	g := &sqlv1alpha1.SQLDatabaseGroup{}
	var st *state
	defer func() { out = cutoverRequeue(st, out, retErr) }()
	if err := r.reader().Get(ctx, req.NamespacedName, g); err != nil {
		if apierrors.IsNotFound(err) {
			r.forgetHashes(req.NamespacedName)
		}
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !g.DeletionTimestamp.IsZero() {
		r.forgetHashes(req.NamespacedName)
		return ctrl.Result{}, r.handleDeletion(ctx, g)
	}
	if !controllerutil.ContainsFinalizer(g, Finalizer) {
		controllerutil.AddFinalizer(g, Finalizer)
		if err := r.Update(ctx, g); err != nil {
			return ctrl.Result{}, err
		}
	}
	st = &state{orig: g.DeepCopy(), startStatus: g.Status.DeepCopy(), g: g, ag: AGName(g), startTransition: g.Status.Transition.DeepCopy(), cutover: r.cutoverWaiting(ctx, g), view: passViewOf(ctx)}

	set := &sqlv1alpha1.SQLInstanceSet{}
	if err := r.reader().Get(ctx, types.NamespacedName{Name: g.Spec.InstanceSet, Namespace: g.Namespace}, set); err != nil {
		if apierrors.IsNotFound(err) {
			return r.invalid(ctx, st, fmt.Sprintf("SQLInstanceSet %s not found", g.Spec.InstanceSet))
		}
		return ctrl.Result{}, err
	}
	st.set = set
	st.setMembers(r.AllowCopyMoves)
	if problems := Validate(g, set); len(problems) > 0 {
		return r.invalid(ctx, st, strings.Join(problems, "; "))
	}
	setCond(g, CondValid, metav1.ConditionTrue, "SpecValid", "")
	if g.Status.AvailabilityGroupName != "" && SpecAGName(g) != g.Status.AvailabilityGroupName {
		setCond(g, CondValid, metav1.ConditionTrue, "RecordedNameUsed", fmt.Sprintf(
			"the spec asks for availability group %s but the group was bootstrapped as %s; the recorded name is used",
			SpecAGName(g), g.Status.AvailabilityGroupName))
	}
	if msg, err := r.conflict(ctx, g); err != nil {
		return ctrl.Result{}, err
	} else if msg != "" {
		// The newer object does nothing: no Service, no slice, no statement.
		g.Status.Phase = PhaseBlocked
		setCond(g, CondConflict, metav1.ConditionTrue, "Conflict", msg)
		setCond(g, CondReady, metav1.ConditionFalse, "Conflict", msg)
		return ctrl.Result{RequeueAfter: time.Minute}, r.Status().Patch(ctx, g, client.MergeFromWithOptions(st.orig, client.MergeFromWithOptimisticLock{}))
	}
	setCond(g, CondConflict, metav1.ConditionFalse, "None", "")

	ours, err := r.ensureService(ctx, st)
	if err != nil {
		return ctrl.Result{}, err
	}
	st.serviceOurs = ours
	// the slice is read before drive too: a planned move is not started while it is not ours
	// (SQLOP-50 SC-85)
	if err := r.readSlice(ctx, st); err != nil {
		return ctrl.Result{}, err
	}
	if err := r.observe(ctx, st); err != nil {
		return ctrl.Result{}, err
	}
	if res, err, held := r.holdPass(ctx, st); held {
		return res, err
	}
	r.contendedCondition(st)
	if err := r.recordObservedPlacement(ctx, st); err != nil {
		if apierrors.IsConflict(err) {
			r.statusNotWritten(st, "conflict_placement")
			return ctrl.Result{RequeueAfter: 2 * time.Second}, nil
		}
		return ctrl.Result{}, err
	}
	// The epoch is checked before drive as well: in the first pass after a restart the ladder
	// (rejoin, msg 4326 by position) must already see a history lost meanwhile.
	st.watchEpoch(r.now())
	if r.beforeDrive != nil {
		r.beforeDrive(st)
	}
	requeue, err := r.drive(ctx, st)
	if st.crashed {
		return ctrl.Result{}, nil // a simulated process stop: nothing more is written
	}
	if err != nil {
		if apierrors.IsConflict(err) {
			r.statusNotWritten(st, "conflict_drive")
			return ctrl.Result{RequeueAfter: 2 * time.Second}, nil
		}
		return ctrl.Result{}, err
	}
	if err := r.syncEndpoint(ctx, st); err != nil {
		if apierrors.IsConflict(err) {
			// the slice changed since it was read (a person's repair, SQLOP-50 SC-04): decide again
			r.statusNotWritten(st, "conflict_slice")
			return ctrl.Result{RequeueAfter: 2 * time.Second}, nil
		}
		return ctrl.Result{}, err
	}
	r.foreignSlices(ctx, st)
	if err := r.reconcileLogins(ctx, st); err != nil {
		if apierrors.IsConflict(err) {
			r.statusNotWritten(st, "conflict_logins")
			return ctrl.Result{RequeueAfter: 2 * time.Second}, nil
		}
		return ctrl.Result{}, err
	}
	if len(st.adoption) > 0 {
		setCond(g, CondAdoption, metav1.ConditionTrue, "AdoptionRequired", strings.Join(st.adoption, "; ")+
			"; the operator writes no address for it. Remove or rename the object, or label it for this group")
	} else {
		setCond(g, CondAdoption, metav1.ConditionFalse, "None", "")
	}
	st.syncPreferredPrimary()
	st.specDiffers()
	r.summarize(st)
	g.Status.ObservedGeneration = g.Generation
	if decisionFieldsChanged(st.orig, g) {
		decide(ctx) // primary, address, phase, transition or REQUIRED from a stale view: read again first
	}
	changed := st.statusChanged()
	if err := r.Status().Patch(ctx, g, client.MergeFromWithOptions(st.orig, client.MergeFromWithOptimisticLock{})); err != nil {
		if apierrors.IsConflict(err) {
			r.statusNotWritten(st, "conflict_status")
			return ctrl.Result{RequeueAfter: 2 * time.Second}, nil
		}
		return ctrl.Result{}, err
	}
	// counted once the patch is accepted: a refused patch is counted conflict_status only
	if changed {
		passOutcomes.WithLabelValues("written").Inc()
	} else {
		r.statusNotWritten(st, "unchanged")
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

// setMembers sets the members the pass works with: the recorded placement (plus a copy change's
// target from Join to Settle), every member the set lists while nothing is recorded, and the
// extras a copy change reads besides them.
func (st *state) setMembers(copyMoves bool) {
	g, set := st.g, st.set
	st.members = Members(g, set)
	if copyMoves {
		// a change paused by the flag joins and seeds nothing: its target stays an extra (read only)
		st.members = changeMembers(g, st.members)
	}
	if p := g.Status.Placement; p == nil || len(p.Members) == 0 {
		// no recorded placement yet: a bootstrapped group records it from its primary's replicas
		// (a fixed one too: its spec list may already differ from them); until then, and before
		// bootstrap without a spec list, every member the set lists is read, never acted on
		st.unrecorded = true
		if g.Status.AvailabilityGroupName != "" || len(st.members) == 0 {
			st.members = observationMembers(set)
		}
	}
	for _, m := range changeExtra(g) {
		if !slices.Contains(st.members, m) {
			st.extra = append(st.extra, m)
		}
	}
}

// Validate checks the group against its instance set. Only what would make the group act wrongly
// is invalid: the spec list itself (duplicates, its size, its preferred primary) and the copy count
// of the recorded placement. Members that the set no longer lists (renamed or removed in
// spec.members) do not make a group invalid: its replicas are what they are, and the group keeps
// serving from them (docs/design/18-scale-out.md 5.1).
func Validate(g *sqlv1alpha1.SQLDatabaseGroup, set *sqlv1alpha1.SQLInstanceSet) []string {
	var p []string
	standard := instanceset.Edition(set).IsStandard()
	count := func(what string, n int) {
		switch {
		case standard && n != 2:
			p = append(p, fmt.Sprintf("Standard edition (basic groups) needs exactly 2 %s, got %d", what, n))
		case !standard && (n < 2 || n > 3):
			p = append(p, fmt.Sprintf("Enterprise needs 2 or 3 %s, got %d", what, n))
		}
	}
	if spec := g.Spec.Placement.Members; len(spec) > 0 {
		seen := map[string]bool{}
		for _, m := range spec {
			if seen[m] {
				p = append(p, fmt.Sprintf("placement member %q is listed twice", m))
			}
			seen[m] = true
		}
		if !slices.Contains(spec, g.Spec.Placement.PreferredPrimary) {
			p = append(p, fmt.Sprintf("preferredPrimary %q is not a placement member", g.Spec.Placement.PreferredPrimary))
		}
		count("placement members", len(spec))
	}
	if rec := g.Status.Placement; rec != nil && len(rec.Members) > 0 {
		// a copy change adds one before it removes one: 4 during the overlap is expected
		n := len(rec.Members)
		if rec.Change == nil || n < 2 || n > 3 {
			count("recorded placement members", n)
		}
	}
	if standard && g.Spec.ReadableSecondary {
		p = append(p, "readableSecondary is not available on Standard edition")
	}
	if members := Members(g, set); len(members) > 0 && Required(g) > int32(len(members)-1) {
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
	st.pw = pw
	st.targets = map[string]instanceset.Target{}
	st.snaps = map[string]*MemberSnapshot{}
	st.configured = map[string]bool{}
	st.podIP = map[string]string{}
	byName := map[string]sqlv1alpha1.MemberStatus{}
	for _, ms := range st.set.Status.Members {
		byName[ms.Name] = ms
	}
	all := true
	for _, m := range append(slices.Clone(st.members), st.extra...) {
		extra := !slices.Contains(st.members, m)
		ms := byName[m]
		// Any member with a pod IP is observed: a member that answers SQL is read even when the
		// instance set's last probe failed or its endpoint configuration is pending. Configured
		// gates only JOIN and bootstrap.
		st.configured[m] = ms.Reachable && ms.Configured
		st.podIP[m] = ms.PodIP
		if ms.PodIP == "" {
			if !extra {
				st.notObserved = append(st.notObserved, m+": no pod IP")
			}
			all = all && (extra || st.unrecorded)
			continue
		}
		t := instanceset.Target{Host: ms.PodIP, Port: SQLPort, User: "sa", Password: pw}
		st.targets[m] = t
		if st.cutover {
			r.Snapshots.Invalidate(t.Host) // a cutover waits on this read: never a cached one
		}
		snap, err := r.Snapshots.SnapshotMember(ctx, t, st.memberID(m))
		if err != nil {
			// The failure is logged and counted by the cache. Within the grace a member of the
			// group's recorded placement that is not Joining is held, not reported unobserved
			// (SQLOP-21); extras, Joining members and an unrecorded group's set-wide list never hold.
			// A contended check (the member answered, it lost a lock; #49) holds the same way and is
			// bounded by the same grace, counted from the first failed or contended check since the
			// last success (review of #57): past it the member is not observed, as after failures,
			// and the group reports MemberCheckContended.
			if !extra && !st.unrecorded && !instanceset.IsJoining(st.set, m) {
				if r.Snapshots.Held(st.memberID(m), t.Host) {
					st.held = append(st.held, m)
				} else {
					// past the grace (only a member that could be held can be past it; a Joining
					// member or an unrecorded group's list never holds: review of #85)
					st.failingPast = append(st.failingPast, m)
					if IsContended(err) {
						st.contendedPast = append(st.contendedPast, m)
					}
				}
			}
			if !extra && !slices.Contains(st.held, m) {
				st.notObserved = append(st.notObserved, m+": "+err.Error())
			}
			all = all && (extra || st.unrecorded)
			continue
		}
		st.snaps[m] = snap
	}
	if all {
		now := metav1.NewTime(r.now())
		if v := passViewOf(ctx); v.usedStale() {
			// the age of the oldest snapshot this pass reported from, not the time of the pass
			now = metav1.NewTime(v.oldest)
		}
		st.g.Status.LastObserved = &now
	}
	return nil
}

// holdPass: held=true when the pass is held (SQLOP-21) and must end with res, err; otherwise it
// clears MemberCheckFailing and the pass goes on.
func (r *Reconciler) holdPass(ctx context.Context, st *state) (res ctrl.Result, err error, held bool) {
	if len(st.held) > 0 && st.g.Status.Transition == nil && st.holdSafe() && !r.heldSeedTargetSilent(st) {
		// SQLOP-21: a member that answered before failed its check, for less than the grace
		// (--member-check-grace). One failed check is not evidence (a CPU-throttled member answers
		// late now and then while every copy stays SYNCHRONIZED): this pass decides nothing and
		// changes no other condition (nor the recorded placement), so PrimaryUnobserved / Protected=False
		// appear only once the checks have failed for the whole grace. A transition in progress is
		// not held: its steps judge a missing reading themselves. Nor is a pass in which the members
		// that answered already show a primary question (holdSafe): drive and the endpoint act on
		// it at once. Nor is a pass whose only held member is the target of the group's seed and
		// has not answered for seedTargetSilent (SQLOP-24): the way back cancels the seed now.
		// The pass reports that it was held (MemberCheckFailing) and writes nothing else (SQLOP-33).
		r.markFailing(st)
		r.statusNotWritten(st, "held")
		// SQLOP-50 (SC-05): the address of a recorded primary that did not answer and still has
		// its IP is kept or put back even in a held pass; nothing is withdrawn here.
		if err := r.heldAddress(ctx, st); err != nil {
			if apierrors.IsConflict(err) {
				return ctrl.Result{RequeueAfter: 2 * time.Second}, nil, true
			}
			return ctrl.Result{}, err, true
		}
		if err := r.reportHeld(ctx, st); err != nil {
			if apierrors.IsConflict(err) {
				return ctrl.Result{RequeueAfter: 2 * time.Second}, nil, true
			}
			return ctrl.Result{}, err, true
		}
		return ctrl.Result{RequeueAfter: heldRecheck}, nil, true
	}
	r.failingCondition(st)
	return ctrl.Result{}, nil, false
}

// failingClearAfter is how long after the last failing check MemberCheckFailing stays True: a member
// whose checks fail and answer by turns (prod 2026-12-18: half of a's checks timed out) keeps one
// True condition with its first lastTransitionTime instead of a status write, a requeue of the
// group and of its moves on every flip (review of #85).
const failingClearAfter = time.Minute

func (r *Reconciler) markFailing(st *state) {
	key := st.g.Namespace + "/" + st.g.Name
	r.notWrittenMu.Lock()
	if r.failingAt == nil {
		r.failingAt = map[string]time.Time{}
	}
	r.failingAt[key] = r.now()
	r.notWrittenMu.Unlock()
}

// failingCondition sets MemberCheckFailing for a pass that is not held: True (PastGrace) while a
// member's checks have failed past the grace (the member is not observed: PrimaryUnobserved,
// ReplicaDisconnected or MemberCheckContended say what that means for the group); False once no
// check has failed for failingClearAfter; otherwise unchanged.
func (r *Reconciler) failingCondition(st *state) {
	if len(st.held) > 0 || len(st.failingPast) > 0 {
		// held members in a pass that goes on (a transition, holdSafe, the seed target) have
		// checks failing within the grace: the condition is not cleared meanwhile
		r.markFailing(st)
	}
	if len(st.failingPast) > 0 {
		past := slices.Clone(st.failingPast)
		slices.Sort(past)
		setCond(st.g, CondMemberCheckFailing, metav1.ConditionTrue, "PastGrace", fmt.Sprintf(
			"the member checks of %s have failed for the member-check grace (%s) or longer; the member is not observed (lastObserved stays as it was)",
			strings.Join(past, ", "), r.Snapshots.Grace))
		return
	}
	c := apimeta.FindStatusCondition(st.g.Status.Conditions, CondMemberCheckFailing)
	if c == nil || c.Status == metav1.ConditionFalse {
		return
	}
	key := st.g.Namespace + "/" + st.g.Name
	r.notWrittenMu.Lock()
	last, seen := r.failingAt[key]
	if !seen {
		// none recorded by this process (a restart, a new leader): the clear waits
		// failingClearAfter from now, so a True condition is not cleared by the first pass after a
		// restart (its own transition time may be hours old for a flaky member)
		if r.failingAt == nil {
			r.failingAt = map[string]time.Time{}
		}
		r.failingAt[key] = r.now()
		r.notWrittenMu.Unlock()
		return
	}
	if r.now().Sub(last) < failingClearAfter {
		r.notWrittenMu.Unlock()
		return
	}
	delete(r.failingAt, key)
	r.notWrittenMu.Unlock()
	setCond(st.g, CondMemberCheckFailing, metav1.ConditionFalse, "None", "")
}

// forgetPassState drops the per-group log and failing times of a deleted group.
func (r *Reconciler) forgetPassState(key types.NamespacedName) {
	k := key.Namespace + "/" + key.Name
	r.notWrittenMu.Lock()
	delete(r.notWrittenAt, k)
	delete(r.failingAt, k)
	delete(r.foreignAt, k)
	delete(r.foreignMsgs, k)
	r.notWrittenMu.Unlock()
}

// statusChanged reports whether the pass changed the status against the status it started from
// (unchanged: nothing new, not even lastObserved: a member was not observed). A status written
// during the pass (bump, persistPlacement) counts as a change. The caller counts written or
// unchanged once the final patch is accepted.
func (st *state) statusChanged() bool {
	start := st.startStatus
	if start == nil {
		start = &st.orig.Status
	}
	return !equality.Semantic.DeepEqual(*start, st.g.Status)
}

// notWrittenLogEvery bounds the "Group status not written" log to one line per group and interval.
const notWrittenLogEvery = 5 * time.Minute

// statusNotWritten counts a pass that ends without new status (outcome: held, conflict_<where>,
// unchanged) and logs it at most once per group per notWrittenLogEvery, with the members the pass
// did not observe (SQLOP-33: in prod 55 groups kept a status hours old and nothing said why).
func (r *Reconciler) statusNotWritten(st *state, outcome string) {
	passOutcomes.WithLabelValues(outcome).Inc()
	key := st.g.Namespace + "/" + st.g.Name
	now := time.Now()
	r.notWrittenMu.Lock()
	if r.notWrittenAt == nil {
		r.notWrittenAt = map[string]time.Time{}
	}
	last, seen := r.notWrittenAt[key]
	if seen && now.Sub(last) < notWrittenLogEvery {
		r.notWrittenMu.Unlock()
		return
	}
	r.notWrittenAt[key] = now
	r.notWrittenMu.Unlock()
	var lastObserved string
	if st.orig.Status.LastObserved != nil {
		lastObserved = st.orig.Status.LastObserved.UTC().Format(time.RFC3339)
	}
	checkLog.Info("Group status not written", "group", key, "outcome", outcome, "held", st.held,
		"notObserved", st.notObserved, "lastObserved", lastObserved, "phase", st.orig.Status.Phase)
}

// reportHeld writes, for a held pass, only the MemberCheckFailing condition onto the status the
// pass read (st.orig): no decision field, no lastObserved (it says when every member was last
// observed, and the move controller's cutover waits on it). The message names the members and no
// time, so a run of held passes patches once; the condition's lastTransitionTime is the start.
func (r *Reconciler) reportHeld(ctx context.Context, st *state) error {
	g := st.orig.DeepCopy()
	g.Status.EndpointTarget = st.g.Status.EndpointTarget // what heldAddress wrote to the slice (SQLOP-50)
	held := slices.Clone(st.held)
	slices.Sort(held)
	setCond(g, CondMemberCheckFailing, metav1.ConditionTrue, "HeldWithinGrace", fmt.Sprintf(
		"the member checks of %s failed or lost a lock within the member-check grace (%s); this pass decided nothing, and the rest of the status is as last observed (lastObserved)",
		strings.Join(held, ", "), r.Snapshots.Grace))
	if equality.Semantic.DeepEqual(g.Status, st.orig.Status) {
		return nil
	}
	return r.Status().Patch(ctx, g, client.MergeFromWithOptions(st.orig, client.MergeFromWithOptimisticLock{}))
}

// contendedCondition reports the members whose checks were contended for the grace or longer
// (MemberCheckContended=True); False once none is, and not added to a group that never had one.
func (r *Reconciler) contendedCondition(st *state) {
	g := st.g
	if len(st.contendedPast) > 0 {
		setCond(g, CondMemberCheckContended, metav1.ConditionTrue, "ContendedPastGrace", fmt.Sprintf(
			"the member checks of %s failed or lost a lock (deadlock victim or lock timeout) for the member-check grace (%s) or longer, the last one lost a lock; the member is treated as not observed until a check answers",
			strings.Join(st.contendedPast, ", "), r.Snapshots.Grace))
		return
	}
	if apimeta.FindStatusCondition(g.Status.Conditions, CondMemberCheckContended) != nil {
		setCond(g, CondMemberCheckContended, metav1.ConditionFalse, "None", "")
	}
}

// holdSafe says whether a pass with a held member may wait: the members that answered show no
// primary question that drive or the endpoint must act on now. Never when two or more members
// claim PRIMARY (the address is withdrawn at once), when the one PRIMARY observed is not the
// recorded primary (a primary change to accept or refuse), or when the recorded primary answered
// and is not PRIMARY (positive evidence: the address is withdrawn at once). Review of #51.
func (st *state) holdSafe() bool {
	prims := st.primaries()
	rec := st.g.Status.Primary
	switch {
	case len(prims) > 1:
		return false
	case len(prims) == 1 && prims[0] != rec:
		return false
	}
	if _, answered := st.snaps[rec]; answered && rec != "" && len(prims) == 0 {
		return false
	}
	return true
}

// memberID names a member in the member-check log and metrics: <namespace>/<set>/<member>.
func (st *state) memberID(m string) string {
	return st.set.Namespace + "/" + st.set.Name + "/" + m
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
	decide(ctx)
	base := st.orig.DeepCopy()
	next := st.orig.DeepCopy()
	now := metav1.NewTime(r.now())
	t.Generation = next.Status.Generation + 1
	t.StartedAt = &now
	t.StepStartedAt = &now
	next.Status.Generation = t.Generation
	next.Status.Transition = t.DeepCopy()
	next.Status.Primary, next.Status.PrimaryPod = st.g.Status.Primary, st.g.Status.PrimaryPod
	// The address written to the slice in this pass goes with the step (SQLOP-49): a step or an
	// abort stored without it left a withdrawn address recorded after the abort had put it back.
	next.Status.EndpointTarget = st.g.Status.EndpointTarget
	next.Status.Resync = cloneRemedies(st.g.Status.Resync)
	next.Status.ForkLSN = st.g.Status.ForkLSN
	if t.Kind == KindBootstrap {
		// The name CREATE will use is fixed before the statement runs (CEL refuses edits from here).
		next.Status.BootstrapAvailabilityGroupName = st.ag
	}
	if err := r.Status().Patch(ctx, next, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})); err != nil {
		return err
	}
	for _, o := range []*sqlv1alpha1.SQLDatabaseGroup{st.orig, st.g} {
		o.Status.Generation = t.Generation
		o.Status.Transition = t.DeepCopy()
		o.Status.Primary, o.Status.PrimaryPod = next.Status.Primary, next.Status.PrimaryPod
		o.Status.EndpointTarget = next.Status.EndpointTarget
		o.Status.Resync = cloneRemedies(next.Status.Resync)
		o.Status.ForkLSN = next.Status.ForkLSN
		o.Status.BootstrapAvailabilityGroupName = next.Status.BootstrapAvailabilityGroupName
		o.ResourceVersion = next.ResourceVersion
	}
	return nil
}

// persistTransition records a step change (or clears the transition) with the lock. A new step
// gets a new StepStartedAt. conds are written in the same patch (an abort marker must not be lost
// to a later conflict).
func (r *Reconciler) persistTransition(ctx context.Context, st *state, t *sqlv1alpha1.GroupTransition, conds ...metav1.Condition) error {
	decide(ctx)
	base := st.orig.DeepCopy()
	next := st.orig.DeepCopy()
	if t != nil {
		t = t.DeepCopy()
		if prev := st.orig.Status.Transition; prev == nil || prev.Step != t.Step || t.StepStartedAt == nil {
			now := metav1.NewTime(r.now())
			t.StepStartedAt = &now
		}
	}
	next.Status.Transition = t
	// The primary is written with every step: a planned move records the new primary when it is
	// observed PRIMARY (Resynchronize), not only at Done.
	next.Status.Primary, next.Status.PrimaryPod = st.g.Status.Primary, st.g.Status.PrimaryPod
	next.Status.Resync = cloneRemedies(st.g.Status.Resync)
	next.Status.ForkLSN = st.g.Status.ForkLSN
	next.Status.StaleDecisionID, next.Status.StaleDecision = st.g.Status.StaleDecisionID, st.g.Status.StaleDecision
	next.Status.PrimaryHistory = slices.Clone(st.g.Status.PrimaryHistory)
	next.Status.JoinAttempts = slices.Clone(st.g.Status.JoinAttempts) // a failed JOIN is recorded with the step
	for _, c := range conds {
		c.ObservedGeneration = st.g.Generation
		apimeta.SetStatusCondition(&next.Status.Conditions, c)
	}
	if err := r.Status().Patch(ctx, next, client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})); err != nil {
		return err
	}
	for _, o := range []*sqlv1alpha1.SQLDatabaseGroup{st.orig, st.g} {
		o.Status.Transition = t.DeepCopy()
		o.Status.Primary, o.Status.PrimaryPod = next.Status.Primary, next.Status.PrimaryPod
		o.Status.Resync = cloneRemedies(next.Status.Resync)
		o.Status.ForkLSN = next.Status.ForkLSN
		o.Status.StaleDecisionID, o.Status.StaleDecision = next.Status.StaleDecisionID, next.Status.StaleDecision
		o.Status.PrimaryHistory = slices.Clone(next.Status.PrimaryHistory)
		o.Status.JoinAttempts = slices.Clone(next.Status.JoinAttempts)
		for _, c := range conds {
			c.ObservedGeneration = st.g.Generation
			apimeta.SetStatusCondition(&o.Status.Conditions, c)
		}
		o.ResourceVersion = next.ResourceVersion
	}
	return nil
}

// exec runs a statement on a member and invalidates its cached snapshot. Its error never decides
// a role question: the next observation does.
func (r *Reconciler) exec(ctx context.Context, st *state, member, batch string) error {
	decide(ctx)
	t, ok := st.targets[member]
	if !ok {
		return fmt.Errorf("member %s has no address", member)
	}
	err := r.Exec.Exec(ctx, t, batch)
	r.Snapshots.Invalidate(t.Host)
	st.statements++
	return err
}

// block sets Blocked; an Event is emitted only when the stored condition differs.
func (r *Reconciler) block(st *state, reason, msg string) (time.Duration, error) {
	st.g.Status.Phase = PhaseBlocked
	prev := findCond(st.orig, CondBlocked)
	if prev == nil || prev.Status != metav1.ConditionTrue || prev.Message != msg {
		r.event(st.g, corev1.EventTypeWarning, reason, msg)
	}
	setCond(st.g, CondBlocked, metav1.ConditionTrue, reason, msg)
	return time.Minute, nil
}

// acceptPrimary records a sole PRIMARY that differs from the recorded primary, but only when the
// recorded primary itself answers and is not PRIMARY (or nothing was recorded, or it is the target
// of our own planned move). Otherwise it returns the Blocked message: an unobserved recorded
// primary may still be writable.
func (st *state) acceptPrimary(prims []string) string {
	g := st.g
	rec := g.Status.Primary
	if len(prims) != 1 || prims[0] == rec {
		return ""
	}
	recSnap, recObserved := st.snaps[rec]
	recNotPrimary := rec == "" || (recObserved && (recSnap.Groups[st.ag] == nil || recSnap.Groups[st.ag].LocalRole != rolePRIMARY))
	moving := g.Status.Transition != nil && g.Status.Transition.Kind == KindPlannedMove
	ourTarget := moving && g.Status.Transition.To == prims[0]
	if !recNotPrimary && !ourTarget {
		return fmt.Sprintf("member %s reports PRIMARY for %s but the recorded primary %s cannot be read; the client address is withdrawn and nothing is changed. "+
			"Check %s: if it is still PRIMARY this is a split; a person decides", prims[0], st.ag, rec, rec)
	}
	if !moving {
		g.Status.Primary, g.Status.PrimaryPod = prims[0], instanceset.PodName(st.set, prims[0])
	}
	return ""
}

// checkAnnotations refuses and removes the person-set annotations that do not quote a decision
// pending now (discard-stale-writes, resume-rejoin).
func (r *Reconciler) checkAnnotations(ctx context.Context, st *state) error {
	if _, err := r.checkDiscardAnnotation(ctx, st); err != nil {
		return err
	}
	return r.checkResumeAnnotation(ctx, st)
}

// clearBlocked: a Blocked state in which nobody may be primary stays until exactly one member is
// observed PRIMARY; everything else is re-derived on every reconcile, the phase with it (D2,
// docs/design/16: the phase stayed Blocked after the condition cleared; summarize derives it again
// from the replicas unless this pass blocks anew).
func clearBlocked(g *sqlv1alpha1.SQLDatabaseGroup, primaries int) {
	if prev := findCond(g, CondBlocked); prev == nil || prev.Status != metav1.ConditionTrue || !stickyReasons[prev.Reason] || primaries == 1 {
		setCond(g, CondBlocked, metav1.ConditionFalse, "None", "")
		if g.Status.Phase == PhaseBlocked {
			g.Status.Phase = ""
		}
		return
	}
	g.Status.Phase = PhaseBlocked
}

// drive runs at most one changing step per reconcile.
func (r *Reconciler) drive(ctx context.Context, st *state) (time.Duration, error) {
	g := st.g
	prims := st.primaries()
	clearBlocked(g, len(prims))
	if err := r.checkAnnotations(ctx, st); err != nil {
		return 0, err
	}
	if t := g.Status.Transition; t != nil && t.Kind == KindDemoteStale {
		return r.continueDemoteStale(ctx, st)
	}
	if len(prims) > 1 {
		// Two members claim PRIMARY: the client address is withdrawn. When the recorded generation
		// proves which one is legitimate (the operator promoted it, under a higher epoch), the
		// other is demoted with the sequence proven on real SQL Server; otherwise a person decides.
		if stale, legit := st.stalePrimary(prims); stale != "" {
			if r.AllowAutomaticResync {
				return r.startDemoteStale(ctx, st, stale, legit)
			}
			// D1: the demotion of a stale primary is automatic only with --allow-automatic-resync
			msg := fmt.Sprintf("members %s report PRIMARY for %s; %s is the legitimate primary (the operator promoted it, higher epoch) and %s is stale. "+
				"Automatic demotion is off (--allow-automatic-resync): nothing is sent; the address is withdrawn. It would send on %s: OFFLINE, then (only if %s holds nothing beyond the fork LSN %s) SET (ROLE = SECONDARY) and a gated RESUME. %s",
				strings.Join(prims, ", "), st.ag, legit, stale, stale, stale, nz(g.Status.ForkLSN, "unknown"), stalePrimaryText(st, prims))
			setCond(g, CondAutomaticRemedyOff, metav1.ConditionTrue, "ReportOnly", msg)
			return r.block(st, reasonTwoPrimaries, msg)
		}
		return r.block(st, reasonTwoPrimaries, fmt.Sprintf("members %s all report PRIMARY for %s; the client address is emptied and nothing is changed. %s",
			strings.Join(prims, ", "), st.ag, stalePrimaryText(st, prims)))
	}
	if msg := st.acceptPrimary(prims); msg != "" {
		return r.block(st, "PrimaryClaimedElsewhere", msg)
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

	if st.unrecorded && g.Status.AvailabilityGroupName != "" {
		return r.placementUnrecorded(st)
	}
	exists := false
	for _, role := range st.localRoles() {
		if role != "" {
			exists = true
		}
	}
	// The name is recorded (and the group counts as bootstrapped) only once a member is observed
	// as PRIMARY of it: a CREATE that failed leaves nothing recorded and is retried.
	if g.Status.AvailabilityGroupName == "" && len(prims) == 1 {
		g.Status.AvailabilityGroupName = st.ag
	}
	bootstrapped := g.Status.AvailabilityGroupName != ""
	unobserved := !st.membersObserved()
	switch {
	case !exists && !bootstrapped:
		return r.bootstrap(ctx, st)
	case !exists && unobserved:
		return r.primaryUnobserved(st)
	case !exists:
		return r.block(st, "GroupMissing", fmt.Sprintf("availability group %s was bootstrapped but no member reports it; the operator never re-creates it. A person checks what happened", st.ag))
	case len(prims) == 0:
		if _, recObserved := st.snaps[g.Status.Primary]; !recObserved && g.Status.Primary != "" {
			return r.primaryUnobserved(st)
		}
		return r.block(st, "NoPrimary", "no member that answered reports PRIMARY for "+st.ag+". "+manualRecovery(st, ""))
	}
	if d, done, err := r.membership(ctx, st); done || err != nil {
		return d, err
	}
	if d, done, err := r.joinNext(ctx, st); done || err != nil {
		return d, err
	}
	if d, done, err := r.resyncSteady(ctx, st); done || err != nil {
		return d, err
	}
	if d, done, err := r.adjustRequired(ctx, st); done || err != nil {
		return d, err
	}
	if d, done := r.syncSessionTimeout(ctx, st); done {
		return d, nil
	}
	if err := r.syncSeeding(ctx, st); err != nil {
		return 0, err
	}
	return r.maybeStartMove(ctx, st)
}

// membersObserved: every placement member's snapshot was read in this pass.
func (st *state) membersObserved() bool {
	for _, m := range st.members {
		if st.snaps[m] == nil {
			return false
		}
	}
	return true
}

// membership blocks on replicas that differ from the placement (outside a copy change), then runs
// the open copy change or takes a new request (copychange.go).
func (r *Reconciler) membership(ctx context.Context, st *state) (time.Duration, bool, error) {
	if msg := st.membershipDrift(); msg != "" {
		d, err := r.block(st, reasonMembershipDrift, msg)
		return d, true, err
	}
	if _, asked := st.g.Annotations[sqlv1alpha1.AnnotationPlacementRequest]; asked || st.copyChange() != nil {
		// admission and seeding of a copy read the other groups of the set (SQLOP-33, churn.go)
		defer r.lockSet(st)()
	}
	return r.runCopyChange(ctx, st)
}

func (r *Reconciler) primaryUnobserved(st *state) (time.Duration, error) {
	if c := st.copyChange(); c != nil {
		setCond(st.g, sqlv1alpha1.ConditionCopyMove, metav1.ConditionTrue, "Paused", fmt.Sprintf("%s paused at step %s: the primary %s is not observed", copyLabel(c), c.Step, st.g.Status.Primary))
	}
	st.g.Status.Phase = PhasePending
	setCond(st.g, CondReady, metav1.ConditionUnknown, "PrimaryUnobserved",
		"the recorded primary "+st.g.Status.Primary+" cannot be read; nothing is changed and the address is kept; automatic failover is SQLOP-6")
	return 15 * time.Second, nil
}

// manualRecovery tells a person what to do when the operator sees no usable primary. Its wording
// follows the observed state: "nobody is primary" only when every member answered in this
// reconcile and none reports PRIMARY. A member that cannot be read may still be PRIMARY and accept
// writes from connections it already has: the first step is then to confirm its role or make sure
// it is stopped, BEFORE any FORCE_FAILOVER. The promotion target named is never behind a copy the
// operator could read (preferred is used only when it is not behind).
func manualRecovery(st *state, preferred string) string {
	var unobserved, primaries, readings []string
	lsns := map[string]string{}
	for _, m := range st.members {
		snap := st.snaps[m]
		if snap == nil {
			unobserved = append(unobserved, m)
			continue
		}
		gi := snap.Groups[st.ag]
		if gi == nil {
			readings = append(readings, m+"=not joined")
			continue
		}
		if gi.LocalRole == rolePRIMARY {
			primaries = append(primaries, m)
		}
		l := gi.LocalHardenedLSN()
		lsns[m] = l
		if l == "" {
			l = sqlNULL
		}
		readings = append(readings, fmt.Sprintf("%s=%s (%s)", m, l, gi.LocalRole))
	}
	best := ""
	for _, m := range st.members {
		if l := lsns[m]; l != "" && (best == "" || CompareLSN(l, lsns[best]) > 0) {
			best = m
		}
	}
	target := best
	if preferred != "" && lsns[preferred] != "" && best != "" && CompareLSN(lsns[preferred], lsns[best]) >= 0 {
		target = preferred
	}
	ctxSQL := strings.ReplaceAll(externalCluster, "\n", " ")
	var b strings.Builder
	switch {
	case len(primaries) > 0:
		fmt.Fprintf(&b, "Member(s) %s report PRIMARY: do not promote another copy. ", strings.Join(primaries, ", "))
	case len(unobserved) == 0:
		b.WriteString("Nobody is primary: every member answered and none reports PRIMARY. ")
	default:
		u := strings.Join(unobserved, ", ")
		fmt.Fprintf(&b, "Member(s) %s cannot be read by the operator and may still be PRIMARY, accepting writes from connections they already have. "+
			"FIRST confirm the role on %s (SELECT role_desc FROM sys.dm_hadr_availability_replica_states WHERE is_local = 1) "+
			"or make sure %s is stopped (delete its pod and keep it from restarting, or stop and fence its node) BEFORE any FORCE_FAILOVER_ALLOW_DATA_LOSS. Only then: ", u, u, u)
	}
	if len(primaries) > 0 {
		return b.String() + "Local last_hardened_lsn read now: " + strings.Join(readings, ", ") + "."
	}
	pick := "the member whose database has the highest last_hardened_lsn (sys.dm_hadr_database_replica_states, is_local = 1, read on each member)"
	if target != "" {
		pick = fmt.Sprintf("%s (the highest last_hardened_lsn the operator could read; verify on each member first)", target)
	}
	fmt.Fprintf(&b, "Manual recovery: on %s run %sALTER AVAILABILITY GROUP %s FORCE_FAILOVER_ALLOW_DATA_LOSS; "+
		"then on EVERY other member, also one that already reports SECONDARY, run %sALTER AVAILABILITY GROUP %s SET (ROLE = SECONDARY); "+
		"wait until that member's recovery completed and the new primary shows it suspended (SUSPEND_FROM_PARTNER; a RESUME before that is lost); then ALTER DATABASE %s SET HADR RESUME on that member (RESUME alone does nothing on a replica the new primary shows SUSPEND_FROM_PARTNER, "+
		"and neither does RESUME sent right after SET ROLE; repeat with a longer wait if it stays suspended; if it never resumes, rejoin it keeping its copy: "+
		"REMOVE REPLICA on the primary, DROP AVAILABILITY GROUP on it, RESTORE LOG WITH NORECOVERY of the regular log backups since its position and a COPY_ONLY tail, "+
		"ADD REPLICA with SEEDING_MODE = MANUAL, JOIN, SET HADR AVAILABILITY GROUP; "+
		"SET ROLE is refused with 41104 for some seconds after OFFLINE: retry after about 16 s). "+
		"Done only when the new primary shows every replica CONNECTED, SYNCHRONIZED and not suspended "+
		"(with REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT = 1 it refuses writes, msg 988, until one is). "+
		"Local last_hardened_lsn read now: %s",
		pick, ctxSQL, quoteName(st.ag), ctxSQL, quoteName(st.ag), quoteName(st.g.Spec.DatabaseName), strings.Join(readings, ", "))
	if len(unobserved) > 0 {
		fmt.Fprintf(&b, "; not read: %s (compare it too before promoting)", strings.Join(unobserved, ", "))
	}
	b.WriteString(". The operator resumes once exactly one member reports PRIMARY")
	return b.String()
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
	if st.unrecorded {
		members, _, msg, err := r.choosePlacement(ctx, st)
		if err != nil {
			return 0, err
		}
		if msg != "" {
			setCond(g, CondReady, metav1.ConditionFalse, "WaitingForPlacement", msg)
			return 15 * time.Second, nil
		}
		st.members = members // recorded right before CREATE (recordBootstrapPlacement)
	}
	for _, m := range st.members {
		if msg := resourceGovernorReady(st, m); msg != "" {
			setCond(g, CondReady, metav1.ConditionFalse, "WaitingForMember", msg)
			return 15 * time.Second, nil
		}
		if _, ok := st.snaps[m]; !ok || !st.configured[m] {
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
	if msg, err := r.recordBootstrapPlacement(ctx, st); err != nil || msg != "" {
		if msg != "" {
			setCond(g, CondReady, metav1.ConditionFalse, "WaitingForPlacement", msg)
		}
		return 15 * time.Second, err
	}
	if err := r.bump(ctx, st, sqlv1alpha1.GroupTransition{Kind: KindBootstrap, To: pp, Step: "Create"}); err != nil {
		return 0, err
	}
	defs := make([]ReplicaDef, 0, len(st.members))
	for _, m := range st.members {
		defs = append(defs, ReplicaDef{ServerName: instanceset.PodName(st.set, m), EndpointURL: instanceset.EndpointURL(st.set, m), SessionTimeout: SessionTimeout(st.set)})
	}
	stmt := CreateGroupSQL(st.ag, g.Spec.DatabaseName, instanceset.Edition(st.set).IsStandard(), string(seedingMode(g)), g.Spec.ReadableSecondary, defs)
	if err := r.exec(ctx, st, pp, stmt); err != nil {
		// Nothing is recorded as bootstrapped; the next pass observes the members again and either
		// finds the group (the statement did run) or retries CREATE after the requeue (1 min).
		return r.block(st, "CreateFailed", "CREATE AVAILABILITY GROUP on "+pp+" failed: "+err.Error()+"; retried in 1 min after the members are read again")
	}
	r.event(g, corev1.EventTypeNormal, "GroupCreated", fmt.Sprintf("%s created on %s around %s", st.ag, pp, g.Spec.DatabaseName))
	g.Status.Primary, g.Status.PrimaryPod = pp, instanceset.PodName(st.set, pp)
	// created by this version: the primary history covers the group's whole life
	g.Status.PrimaryHistoryKnown = true
	st.historyStart(pp)
	return 2 * time.Second, r.persistTransition(ctx, st, nil)
}

func seedingMode(g *sqlv1alpha1.SQLDatabaseGroup) sqlv1alpha1.SeedingMode {
	if g.Spec.Seeding.Mode == "" {
		return sqlv1alpha1.SeedingAutomatic
	}
	return g.Spec.Seeding.Mode
}

// seedingModeFor is how member m is seeded when it joins: the target of a copy change (AddCopy,
// MoveCopy, until its Settle ends) is always seeded automatically, whatever spec.seeding.mode says
// (design 18, 5.3). Manual seeding means a person or the migration restored the copy WITH
// NORECOVERY, and nobody does that for a copy the planner moves: on dev (2026-11-25) a copy move of
// a group created by a SQLDatabaseMove (mode Manual) added its target with SEEDING_MODE = MANUAL and
// then waited for a restored database that never came. Every other member follows the group's mode.
func (st *state) seedingModeFor(m string) sqlv1alpha1.SeedingMode {
	if c := st.copyChange(); c != nil && c.To == m && c.Kind != sqlv1alpha1.CopyChangeRemove && copyPreRemove(c.Step) {
		return sqlv1alpha1.SeedingAutomatic
	}
	return seedingMode(st.g)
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
		if st.seedingModeFor(m) == sqlv1alpha1.SeedingManual && db.State == stateRESTORING && !db.InGroup {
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
	setCond(g, CondJoinWaiting, metav1.ConditionFalse, "None", "")
	roles := st.localRoles()
	var waitFor time.Duration // the shortest backoff of a member waiting to retry its JOIN
	for _, m := range st.members {
		if m == g.Status.Primary {
			continue
		}
		if _, ok := st.snaps[m]; !ok {
			continue
		}
		if i := st.remedyIndex(m); i >= 0 && isRejoin(g.Status.Resync[i].Rung) {
			continue // being rejoined by the ladder (ladder.go)
		}
		switch roles[m] {
		case roleRESOLVING, roleSECONDARY:
			if msg := st.foreignGroup(m); msg != "" {
				// a same-named group from an earlier CREATE never reached JOIN (it already has a
				// local role): reported, never dropped by the operator
				d, e := r.block(st, reasonForeignGroup, msg)
				return d, true, e
			}
			st.clearJoinAttempt(m) // joined (a failed JOIN that took effect, or a retry)
			continue               // suspended ones: the re-synchronization ladder (resyncSteady), bounded, only when connected
		case "":
			if !st.configured[m] {
				continue // endpoint or peer certificates not in place yet (instance set)
			}
			if !st.loginOnMember(m) {
				continue // a rebuilt member gets the tenant login before it joins
			}
			if msg := resourceGovernorReady(st, m); msg != "" {
				setCond(g, CondJoinWaiting, metav1.ConditionTrue, "ResourceGovernorPending", msg)
				continue
			}
			if msg := r.staleCopies(st, g.Status.Primary); msg != "" {
				d, e := r.block(st, "StaleCopy", msg)
				return d, true, e
			}
			// The retry gate first: no seeding slot and no seed Lease while a failed JOIN waits out
			// its backoff (the tenant's log backups run meanwhile); the other members still join.
			if d, wait, e := r.joinRetryGate(ctx, st, m); e != nil {
				return 0, true, e
			} else if wait {
				if waitFor == 0 || d < waitFor {
					waitFor = d
				}
				continue
			}
			if st.seedingModeFor(m) == sqlv1alpha1.SeedingAutomatic {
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
			st.recordJoin(m)
			if err := r.exec(ctx, st, m, JoinSQL(st.ag)); err != nil {
				if d, done, e := r.joinFailed(ctx, st, m, err); done {
					return d, true, e
				}
			}
			st.clearJoinAttempt(m)
			if st.seedingModeFor(m) == sqlv1alpha1.SeedingManual {
				if err := r.exec(ctx, st, m, JoinRestoredDatabaseSQL(st.ag, g.Spec.DatabaseName)); err != nil {
					d, e := r.block(st, "JoinFailed", "joining the restored copy on "+m+" failed: "+err.Error())
					return d, true, e
				}
			}
			r.event(g, corev1.EventTypeNormal, "ReplicaJoined", fmt.Sprintf("%s joined %s", m, st.ag))
			return 2 * time.Second, true, r.persistTransition(ctx, st, nil)
		}
	}
	if waitFor > 0 {
		// drive stops here: release what a waiting member must not hold (its slot, the seed
		// Lease) now, not after the backoff
		return waitFor, true, r.syncSeeding(ctx, st)
	}
	return 0, false, nil
}

// Join retries (SQLOP-5, run 44322899497): a JOIN returned sql error 41180 ("non-existent or
// uninitialized availability group") although the member joined (its error log: RESOLVING_NORMAL ->
// SECONDARY_NORMAL in the same 10 ms, then seeding started). On a single error the operator blocked.
// A failing JOIN is retried; the maxJoinAttempts-th failure sets Blocked JoinFailed, and the retries
// go on (a transient cause heals) at a growing interval capped at joinBackoffCap.
const (
	maxJoinAttempts    = 4
	joinBackoffCap     = 10 * time.Minute
	reasonForeignGroup = "ForeignGroupSameName"
)

// joinBackoff is the wait after the n-th failed JOIN of a member before the next one: 5 s, 15 s,
// 45 s, then doubling, at most joinBackoffCap.
func joinBackoff(n int32) time.Duration {
	switch {
	case n <= 1:
		return 5 * time.Second
	case n == 2:
		return 15 * time.Second
	}
	d := 45 * time.Second
	for i := int32(3); i < n && d < joinBackoffCap; i++ {
		d *= 2
	}
	return min(d, joinBackoffCap)
}

// joinMsg describes the failed JOINs of m with the time of the next attempt.
func joinMsg(m string, a *sqlv1alpha1.JoinAttempt) string {
	next := a.LastFailedAt.Add(joinBackoff(a.Attempts))
	return fmt.Sprintf("JOIN on %s failed %d time(s) since %s; last error: %s; next attempt at %s", m, a.Attempts,
		a.FirstFailedAt.UTC().Format(time.RFC3339), a.LastError, next.UTC().Format(time.RFC3339))
}

// joinRetryGate: after a failed JOIN of m, wait out the backoff (Blocked JoinFailed from the
// maxJoinAttempts-th failure on, with the count and the next attempt); before the retry, read the
// member again: never a second JOIN on a member that is joined. wait=false: send the JOIN.
func (r *Reconciler) joinRetryGate(ctx context.Context, st *state, m string) (time.Duration, bool, error) {
	a := st.joinAttempt(m)
	if a == nil {
		return 0, false, nil
	}
	if wait := joinBackoff(a.Attempts) - r.now().Sub(a.LastFailedAt.Time); wait > 0 {
		if a.Attempts >= maxJoinAttempts {
			_, e := r.block(st, "JoinFailed", joinMsg(m, a))
			return min(wait, time.Minute), true, e
		}
		setCond(st.g, CondJoinWaiting, metav1.ConditionTrue, "JoinRetrying", joinMsg(m, a))
		return wait, true, nil
	}
	switch js, desc := r.memberJoined(ctx, st, m); js {
	case joinForeign:
		d, e := r.block(st, reasonForeignGroup, desc)
		return d, true, e
	case joinYes, joinYesNotConnected:
		st.clearJoinAttempt(m)
		return 2 * time.Second, true, nil
	}
	return 0, false, nil
}

// joinFailed handles a JOIN that returned an error: the member's own view is read again at once; a
// member that reports this group's replica locally is joined (the error is an event, done=false:
// the join continues); otherwise the failure is recorded and retried after joinBackoff, and the
// maxJoinAttempts-th failure blocks, with the last error and both views.
func (r *Reconciler) joinFailed(ctx context.Context, st *state, m string, joinErr error) (time.Duration, bool, error) {
	g := st.g
	js, own := r.memberJoined(ctx, st, m)
	switch js {
	case joinForeign:
		d, e := r.block(st, reasonForeignGroup, own+"; the JOIN returned: "+joinErr.Error())
		return d, true, e
	case joinYes, joinYesNotConnected:
		r.event(g, corev1.EventTypeWarning, "JoinErrorButJoined", fmt.Sprintf(
			"JOIN on %s returned an error but %s reports this group's replica locally (%s); the join continues: %v", m, m, own, joinErr))
		return 0, false, nil
	}
	a := st.recordJoinFailure(m, joinErr, r.now())
	// The failure record is saved FIRST (locked status write, with the Join transition cleared):
	// whatever happens next, the next pass finds it and waits out the backoff (review of PR #38:
	// with the slot release first, a Lease API error lost the record and the JOIN was sent again
	// at once, one JOIN and one generation per pass).
	if err := r.persistTransition(ctx, st, nil); err != nil {
		return 0, true, err
	}
	// Then the slot taken for this attempt is released (no slot and no seed Lease through the
	// backoff: seedingMembers gives a member with a failed JOIN no join grace). Its error is
	// returned after the record is safe; the next pass releases the slot anyway.
	var seedErr error
	if err := r.syncSeeding(ctx, st); err != nil {
		seedErr = fmt.Errorf("releasing the seeding slot of %s after a failed JOIN: %w", m, err)
	}
	primaryView := "no row on the primary"
	if ri, ok := st.followerState(g.Status.Primary, m); ok {
		primaryView = ri.view()
	}
	msg := fmt.Sprintf("%s (attempt %d; Blocked from attempt %d on, retries continue); %s's own view: %s; the primary %s's view: %s",
		joinMsg(m, a), a.Attempts, maxJoinAttempts, m, own, g.Status.Primary, primaryView)
	if a.Attempts >= maxJoinAttempts {
		_, e := r.block(st, "JoinFailed", msg)
		return min(joinBackoff(a.Attempts), time.Minute), true, errors.Join(e, seedErr)
	}
	setCond(g, CondJoinWaiting, metav1.ConditionTrue, "JoinRetrying", msg)
	return joinBackoff(a.Attempts), true, seedErr
}

// What a fresh read of a member says about its join.
const (
	joinNo              = iota // no local replica of the group
	joinYes                    // joined: this group's id, a local role
	joinYesNotConnected        // created the local replica of this group but RESOLVING: joined, not connected yet
	joinForeign                // a local group of the same name with another group_id
)

// memberJoined reads m's own snapshot again (not the cached one) and says whether it holds this
// group's replica locally (same group_id as the primary's group), with what it shows.
func (r *Reconciler) memberJoined(ctx context.Context, st *state, m string) (int, string) {
	t, ok := st.targets[m]
	if !ok {
		return joinNo, "no address"
	}
	r.Snapshots.Invalidate(t.Host)
	snap, err := r.Snapshots.SnapshotMember(ctx, t, st.memberID(m))
	if err != nil {
		return joinNo, "not readable: " + err.Error()
	}
	st.snaps[m] = snap
	db := "absent"
	if d, ok := snap.Databases[st.g.Spec.DatabaseName]; ok {
		db = fmt.Sprintf("%s in group %v", d.State, d.InGroup)
	}
	gi := snap.Groups[st.ag]
	if gi == nil || gi.LocalRole == "" {
		return joinNo, "group not present locally, database " + db
	}
	if msg := st.foreignGroup(m); msg != "" {
		return joinForeign, msg
	}
	if gi.LocalRole == roleRESOLVING {
		return joinYesNotConnected, fmt.Sprintf("joined but not connected: local role RESOLVING, group_id %s, database %s", nz(gi.GroupID, "?"), db)
	}
	return joinYes, fmt.Sprintf("local role %s, group_id %s, database %s", gi.LocalRole, nz(gi.GroupID, "?"), db)
}

// foreignGroup: m holds a local group of this name whose group_id differs from the primary's: it
// is another group of the same name (an earlier CREATE), not this one. "" when the ids match or
// either cannot be read. The operator never drops it.
func (st *state) foreignGroup(m string) string {
	ms, ps := st.snaps[m], st.snaps[st.g.Status.Primary]
	if ms == nil || ps == nil || ms.Groups[st.ag] == nil || ps.Groups[st.ag] == nil || m == st.g.Status.Primary {
		return ""
	}
	mine, theirs := ms.Groups[st.ag].GroupID, ps.Groups[st.ag].GroupID
	if mine == "" || theirs == "" || strings.EqualFold(mine, theirs) {
		return ""
	}
	return fmt.Sprintf("%s holds another availability group of the same name %s (group_id %s, local role %s); the primary %s's group has group_id %s. "+
		"It is not this group's replica (an earlier CREATE?) and the operator does not drop it: a person checks it on %s and removes it "+
		"(ALTER AVAILABILITY GROUP %s REMOVE REPLICA / DROP AVAILABILITY GROUP on %s) before %s can join",
		m, st.ag, mine, ms.Groups[st.ag].LocalRole, st.g.Status.Primary, theirs, m, st.ag, m, m)
}

func (st *state) joinAttempt(m string) *sqlv1alpha1.JoinAttempt {
	for i := range st.g.Status.JoinAttempts {
		if st.g.Status.JoinAttempts[i].Member == m {
			return &st.g.Status.JoinAttempts[i]
		}
	}
	return nil
}

func (st *state) recordJoinFailure(m string, err error, now time.Time) *sqlv1alpha1.JoinAttempt {
	at := metav1.NewTime(now)
	a := st.joinAttempt(m)
	if a == nil {
		st.g.Status.JoinAttempts = append(st.g.Status.JoinAttempts, sqlv1alpha1.JoinAttempt{Member: m, FirstFailedAt: at})
		a = &st.g.Status.JoinAttempts[len(st.g.Status.JoinAttempts)-1]
	}
	a.Attempts++
	a.LastFailedAt = at
	a.LastError = err.Error()
	return a
}

func (st *state) clearJoinAttempt(m string) {
	st.g.Status.JoinAttempts = slices.DeleteFunc(st.g.Status.JoinAttempts, func(a sqlv1alpha1.JoinAttempt) bool { return a.Member == m })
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
	// a copy change's target and source may or may not be defined while it runs (copychange.go)
	ignore := st.copyDriftIgnores()
	for _, m := range st.members {
		pod := instanceset.PodName(st.set, m)
		want[pod] = true
		if i := st.remedyIndex(m); i >= 0 && isRejoin(st.g.Status.Resync[i].Rung) {
			continue // removed and re-added by the ladder's rejoin
		}
		if !defined[pod] && !ignore[m] {
			missing = append(missing, m)
		}
	}
	for server := range defined {
		if !want[server] && !ignore[server] {
			extra = append(extra, server)
		}
	}
	if len(missing) == 0 && len(extra) == 0 {
		return ""
	}
	sort.Strings(extra)
	return fmt.Sprintf("placement members and the replicas of %s differ (not defined: %v; not in placement: %v); "+
		"a replica is added or removed only by a copy change (status.placement.change); nothing is changed", st.ag, missing, extra)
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
	if instanceset.Edition(st.set).IsStandard() {
		return 0, false, nil // refused there (msg 41199): never sent; Protected says so
	}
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

// ensureService creates the selector-less client Service and reports whether the existing one is
// ours: our label and, once recorded, our UID. A foreign Service is never written to and gets no
// EndpointSlice from us.
func (r *Reconciler) ensureService(ctx context.Context, st *state) (bool, error) {
	g := st.g
	svc := &corev1.Service{}
	err := r.Get(ctx, types.NamespacedName{Name: ServiceName(g), Namespace: g.Namespace}, svc)
	if apierrors.IsNotFound(err) && r.APIReader != nil {
		// a Service stripped of the group label is not in the label-filtered cache (SQLOP-50 SC-85)
		if e := r.APIReader.Get(ctx, types.NamespacedName{Name: ServiceName(g), Namespace: g.Namespace}, svc); e == nil || !apierrors.IsNotFound(e) {
			err = e
		}
	}
	if err == nil {
		return st.serviceIsOurs(svc), nil
	}
	if !apierrors.IsNotFound(err) {
		return false, err
	}
	svc = &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: ServiceName(g), Namespace: g.Namespace,
			Labels: map[string]string{LabelGroup: g.Name, "app.kubernetes.io/managed-by": instanceset.ManagedBy}},
		Spec: corev1.ServiceSpec{
			Type:  corev1.ServiceTypeClusterIP,
			Ports: []corev1.ServicePort{{Name: "mssql", Port: SQLPort, TargetPort: intstr.FromInt32(SQLPort), Protocol: corev1.ProtocolTCP}},
		},
	}
	if err := r.Create(ctx, svc); err != nil {
		return false, err // AlreadyExists included: decide on the next pass with the object in hand
	}
	g.Status.ServiceUID = string(svc.UID)
	return true, nil
}

// serviceIsOurs: the client Service carries the group label and, once recorded, the group's UID,
// and has no selector (SQLOP-50 SC-84: with a selector Kubernetes publishes every matching pod,
// secondaries included, beside the operator's address). A foreign one is reported and recorded.
func (st *state) serviceIsOurs(svc *corev1.Service) bool {
	g := st.g
	if svc.Labels[LabelGroup] != g.Name || (g.Status.ServiceUID != "" && string(svc.UID) != g.Status.ServiceUID) {
		st.addAdoption("Service " + svc.Name + " exists and is not this group's (label " + LabelGroup + " or recorded UID differs)")
		return false
	}
	if len(svc.Spec.Selector) > 0 {
		st.addAdoption("Service " + svc.Name + " has a selector (" + labels.SelectorFromSet(svc.Spec.Selector).String() +
			"): Kubernetes publishes every pod it matches, not only the primary. Remove the selector")
		return false
	}
	g.Status.ServiceUID = string(svc.UID)
	return true
}

// groupBefore orders groups for conflicts: a bootstrapped group wins over one that is not, then the
// older object, then the name.
func groupBefore(a, b *sqlv1alpha1.SQLDatabaseGroup) bool {
	ab, bb := a.Status.AvailabilityGroupName != "", b.Status.AvailabilityGroupName != ""
	if ab != bb {
		return ab
	}
	if !a.CreationTimestamp.Equal(&b.CreationTimestamp) {
		return a.CreationTimestamp.Before(&b.CreationTimestamp)
	}
	return a.Name < b.Name
}

// conflict returns a message when another group of the same instance set claims the same database
// or the same availability group name (names compared case-insensitively, as SQL Server does) and
// wins: a bootstrapped group wins over one that is not, then the older object, then the name.
func (r *Reconciler) conflict(ctx context.Context, g *sqlv1alpha1.SQLDatabaseGroup) (string, error) {
	list := &sqlv1alpha1.SQLDatabaseGroupList{}
	if err := r.reader().List(ctx, list, client.InNamespace(g.Namespace)); err != nil {
		return "", err
	}
	var msgs []string
	for i := range list.Items {
		o := &list.Items[i]
		if o.Name == g.Name || o.Spec.InstanceSet != g.Spec.InstanceSet || !groupBefore(o, g) {
			continue
		}
		if strings.EqualFold(o.Spec.DatabaseName, g.Spec.DatabaseName) {
			msgs = append(msgs, fmt.Sprintf("SQLDatabaseGroup %s already protects database %s", o.Name, o.Spec.DatabaseName))
		} else if strings.EqualFold(AGName(o), AGName(g)) {
			msgs = append(msgs, fmt.Sprintf("SQLDatabaseGroup %s already uses availability group name %s", o.Name, AGName(o)))
		}
	}
	if len(msgs) == 0 {
		return "", nil
	}
	sort.Strings(msgs)
	return strings.Join(msgs, "; ") + "; this group does nothing until that is resolved (set spec.availabilityGroupName to a distinct name, or delete one of them)", nil
}

// desiredEndpoint decides the client address. The address is withdrawn ("", keep=false) only on
// positive evidence: this group's planned move is past its first step (that step withdraws it), two
// members report PRIMARY, a member other than the recorded primary reports PRIMARY, the recorded
// primary's pod no longer has the published IP (rescheduled, no pod, no IP), or the recorded
// primary itself answers and is not PRIMARY or its database is not ONLINE and READ_WRITE. Failing
// to observe the recorded primary while it still has the published IP is not evidence: keep=true
// leaves the address as it is (until SQLOP-6 a dead primary keeps its address; clients fail fast
// against it and a person acts). unobserved explains a recorded primary that did not answer.
// With keep=true, ip is the address kept (the published one, or one adopted from the slice).
func (st *state) desiredEndpoint() (ip string, keep bool, reason, unobserved string) {
	g := st.g
	// A planned move recorded at its first step has not withdrawn the address yet: the step does
	// that itself, after every check that can abort the move (SQLOP-49), so until then the usual
	// rule below decides (prod 2026-12-18: the pass that started the move emptied the slice).
	if t := g.Status.Transition; t != nil && t.Kind == KindPlannedMove && t.Step != StepEmptyEndpoint {
		// After promotion the new primary's address is published as soon as it accepts writes
		// (with REQUIRED >= 1 it refuses them, msg 988, until a secondary is SYNCHRONIZED again),
		// while the move still resynchronizes the remaining replicas.
		if (t.Step == StepOldSecondary || t.Step == StepResync || t.Step == StepResume) && len(st.primaries()) == 1 && st.acceptsWrites(t.To) {
			st.endpointPod = instanceset.PodName(st.set, t.To)
			return st.targets[t.To].Host, false, "", ""
		}
		return "", false, "", ""
	}
	prims := st.primaries()
	rec := g.Status.Primary
	if len(prims) > 1 || rec == "" {
		return "", false, "", ""
	}
	if len(prims) == 1 && prims[0] != rec {
		return "", false, "", ""
	}
	snap, observed := st.snaps[rec]
	if !observed {
		cur, pub := st.podIP[rec], g.Status.EndpointTarget
		switch {
		case cur == "":
			return "", false, reasonNoPodIP, fmt.Sprintf("recorded primary %s has no pod IP (no pod); no address is published", rec)
		case pub != "" && cur != pub:
			return "", false, "PodIPChanged", fmt.Sprintf("recorded primary %s now has pod IP %s, not the published %s, and does not answer yet; the address is withdrawn until %s answers as PRIMARY", rec, cur, pub, rec)
		case pub == "" && st.withdrawnMember == rec && st.withdrawnIP == cur && moveAborted(g):
			// SQLOP-49: the operator withdrew this address for a planned move that was then aborted
			// before any statement, and the source still has the IP it had then: that is the
			// published address, kept as when it does not answer (prod 2026-12-18: the address
			// stayed empty because the abort recorded no address).
			return cur, false, reasonNotObserved, fmt.Sprintf("recorded primary %s does not answer; its address %s was withdrawn for a planned move that was aborted and it still has that IP, so the address is put back (no evidence that it changed)", rec, cur)
		case pub == "" && st.slice.holdsOnly(cur):
			// SQLOP-50 (SC-02, SC-79): the slice holds the recorded primary's current pod IP while
			// no address is recorded: a person's repair (prod 2026-12-18, reverted within seconds),
			// or a pass that wrote the slice and then lost its status write. Withdrawing it needs
			// evidence, and there is none: it is adopted and kept.
			return cur, true, reasonAddressAdopted, fmt.Sprintf("recorded primary %s does not answer; the client EndpointSlice holds its current pod IP %s while none was recorded (a person's repair, or an earlier pass whose status write failed); it is adopted and kept (no evidence that it changed)", rec, cur)
		case pub == "":
			reason := reasonNotObserved
			if c := findCond(g, CondPrimaryUnobserved); c != nil && c.Status == metav1.ConditionTrue && c.Reason != reasonNotObserved {
				reason = c.Reason // keep why the address was withdrawn
			}
			return "", false, reason, fmt.Sprintf("recorded primary %s (pod IP %s) does not answer; no address is published until it answers as PRIMARY", rec, cur)
		}
		return pub, true, reasonNotObserved, fmt.Sprintf("recorded primary %s does not answer; it still has the published IP %s, which is kept (no evidence that it changed)", rec, pub)
	}
	gi := snap.Groups[st.ag]
	if gi == nil || gi.LocalRole != rolePRIMARY {
		return "", false, "", ""
	}
	db, ok := snap.Databases[g.Spec.DatabaseName]
	if !ok || db.State != stateONLINE || db.Updateability != updRW {
		// SQLOP-50 (SC-106): withheld, and Ready names the database state.
		st.addressReason = reasonDatabaseNotWritable
		if !ok {
			st.addressWhy = fmt.Sprintf("recorded primary %s answers PRIMARY but does not list database %s; no address is published until it is ONLINE and READ_WRITE", rec, g.Spec.DatabaseName)
		} else {
			st.addressWhy = fmt.Sprintf("recorded primary %s answers PRIMARY but database %s is %s/%s; no address is published until it is ONLINE and READ_WRITE", rec, g.Spec.DatabaseName, nz(db.State, "?"), nz(db.Updateability, "?"))
		}
		return "", false, "", ""
	}
	return st.targets[rec].Host, false, "", ""
}

// acceptsWrites: m is observed PRIMARY, its database ONLINE and READ_WRITE, and the commit rule can
// be met: REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT on m is 0 or at most the number of replicas m
// itself shows connected, SYNCHRONIZED and not suspended.
func (st *state) acceptsWrites(m string) bool {
	snap := st.snaps[m]
	if snap == nil || snap.Groups[st.ag] == nil || snap.Groups[st.ag].LocalRole != rolePRIMARY {
		return false
	}
	db, ok := snap.Databases[st.g.Spec.DatabaseName]
	if !ok || db.State != stateONLINE || db.Updateability != updRW {
		return false
	}
	req := snap.Groups[st.ag].Required
	if req <= 0 {
		return true
	}
	var synced int32
	for _, o := range st.members {
		if ri, ok := st.followerState(m, o); o != m && ok && synchronized(ri) {
			synced++
		}
	}
	return synced >= req
}

// syncEndpoint writes the EndpointSlice: one address or none, never two; kept unchanged only while
// the recorded primary cannot be observed and still has the published IP.
func (r *Reconciler) syncEndpoint(ctx context.Context, st *state) error {
	g := st.g
	if err := r.readWithdrawn(ctx, st); err != nil {
		return err
	}
	// SQLOP-50: the slice is read on every pass (SC-03: the keep path trusted status and never
	// looked; SC-02: a person's correct repair was reverted).
	if err := r.readSlice(ctx, st); err != nil {
		return err
	}
	st.addressReason, st.addressWhy = "", ""
	ip, keep, reason, why := st.desiredEndpoint()
	if keep {
		again, err := r.keepEndpoint(ctx, st, ip)
		if err != nil {
			return err
		}
		if again {
			// status recorded an address the operator itself withdrew (the slice's note says
			// so): decide again from the slice
			if err := r.readWithdrawn(ctx, st); err != nil {
				return err
			}
			ip, keep, reason, why = st.desiredEndpoint()
			if keep { // cannot happen: no address is recorded now and the slice is empty
				keep, ip = false, ""
			}
		}
	}
	if reason == reasonNoPodIP && g.Status.Primary != "" {
		if d := r.noPodIPDetail(ctx, st, g.Status.Primary); d != "" {
			why += " (" + d + ")"
		}
	}
	if why != "" {
		since := r.now()
		if c := findCond(g, CondPrimaryUnobserved); c != nil && c.Status == metav1.ConditionTrue {
			since = c.LastTransitionTime.Time
		}
		setCond(g, CondPrimaryUnobserved, metav1.ConditionTrue, reason, fmt.Sprintf(
			"since %s: %s. Automatic failover is SQLOP-6: if %s is down, a person decides",
			since.UTC().Format(time.RFC3339), why, g.Status.Primary))
	} else {
		setCond(g, CondPrimaryUnobserved, metav1.ConditionFalse, "Observed", "")
	}
	if ip == "" && !keep && st.addressReason == "" && why != "" {
		st.addressReason, st.addressWhy = reason, why
	}
	switch {
	case keep:
		return nil // keepEndpoint wrote what was needed
	case ip == "":
		return r.withdrawEndpoint(ctx, st)
	}
	return r.setEndpoint(ctx, st, ip)
}

// moveAborted: no transition is open and the last planned move was aborted (it ended with its
// source as the primary, before any role changed).
func moveAborted(g *sqlv1alpha1.SQLDatabaseGroup) bool {
	if g.Status.Transition != nil {
		return false
	}
	c := findCond(g, CondMove)
	return c != nil && c.Reason == ReasonMoveAborted
}

// readWithdrawn reads the slice's AnnotationWithdrawnForMove into st, only when it can matter: no
// address is recorded and the last planned move was aborted.
func (r *Reconciler) readWithdrawn(ctx context.Context, st *state) error {
	st.withdrawnMember, st.withdrawnIP = "", ""
	g := st.g
	if !st.serviceOurs || g.Status.EndpointTarget != "" || !moveAborted(g) {
		return nil
	}
	es := &discoveryv1.EndpointSlice{}
	if err := r.Get(ctx, types.NamespacedName{Name: EndpointSliceName(g), Namespace: g.Namespace}, es); err != nil {
		return client.IgnoreNotFound(err)
	}
	if es.Labels[LabelGroup] != g.Name || es.Labels[discoveryv1.LabelManagedBy] != EndpointSliceManager {
		return nil
	}
	st.withdrawnMember, st.withdrawnIP, _ = strings.Cut(es.Annotations[AnnotationWithdrawnForMove], "=")
	return nil
}

// withdrawForMove empties the slice for a planned move from member from and notes on it the
// address withdrawn (the one recorded, else from's pod IP), so that an abort that cannot finish in
// this process still finds what to put back (SQLOP-49).
func (r *Reconciler) withdrawForMove(ctx context.Context, st *state, from string) error {
	ip := st.g.Status.EndpointTarget
	if ip == "" {
		ip = st.podIP[from]
	}
	note := ""
	if ip != "" {
		note = from + "=" + ip
	}
	notes := map[string]string{}
	if note != "" {
		notes[AnnotationWithdrawnForMove] = note
	}
	return r.writeEndpoint(ctx, st, "", notes)
}

// setEndpoint writes the slice with one address (or none) and removes the withdrawal notes.
func (r *Reconciler) setEndpoint(ctx context.Context, st *state, ip string) error {
	return r.writeEndpoint(ctx, st, ip, nil)
}

// writeEndpoint writes the slice with one address (or none) and exactly the withdrawal notes given
// (AnnotationWithdrawnForMove, AnnotationWithdrawn; the others are removed).
func (r *Reconciler) writeEndpoint(ctx context.Context, st *state, ip string, notes map[string]string) error {
	g := st.g
	if !st.serviceOurs {
		return nil // never publish an address for a Service that is not ours
	}
	es := &discoveryv1.EndpointSlice{}
	key := types.NamespacedName{Name: EndpointSliceName(g), Namespace: g.Namespace}
	err := r.Get(ctx, key, es)
	create := apierrors.IsNotFound(err)
	if err != nil && !create {
		return err
	}
	if create && r.APIReader != nil {
		// a slice stripped of the group label is not in the label-filtered cache (SQLOP-50 SC-85)
		if err := r.APIReader.Get(ctx, key, es); err == nil {
			create = false
		} else if !apierrors.IsNotFound(err) {
			return err
		}
	}
	if !create && (es.Labels[LabelGroup] != g.Name || es.Labels[discoveryv1.LabelManagedBy] != EndpointSliceManager) {
		st.addAdoption(sliceForeignMsg(es.Name))
		return nil
	}
	port := int32(SQLPort)
	proto := corev1.ProtocolTCP
	name := "mssql"
	podName := g.Status.PrimaryPod
	if st.endpointPod != "" {
		podName = st.endpointPod
	}
	desired := []discoveryv1.Endpoint{}
	if ip != "" {
		ready := true
		desired = append(desired, discoveryv1.Endpoint{
			Addresses:  []string{ip},
			Conditions: discoveryv1.EndpointConditions{Ready: &ready, Serving: &ready},
			TargetRef:  &corev1.ObjectReference{Kind: "Pod", Namespace: g.Namespace, Name: podName},
		})
	}
	notesMatch := true
	for _, k := range []string{AnnotationWithdrawnForMove, AnnotationWithdrawn} {
		if es.Annotations[k] != notes[k] {
			notesMatch = false
		}
	}
	if !create && notesMatch && endpointMatches(es, desired) {
		g.Status.EndpointTarget = ip
		return nil
	}
	es.Name, es.Namespace = key.Name, key.Namespace
	for _, k := range []string{AnnotationWithdrawnForMove, AnnotationWithdrawn} {
		if v := notes[k]; v != "" {
			if es.Annotations == nil {
				es.Annotations = map[string]string{}
			}
			es.Annotations[k] = v
		} else {
			delete(es.Annotations, k)
		}
	}
	es.Labels = map[string]string{
		discoveryv1.LabelServiceName: ServiceName(g),
		discoveryv1.LabelManagedBy:   EndpointSliceManager,
		LabelGroup:                   g.Name,
	}
	es.AddressType = discoveryv1.AddressTypeIPv4
	es.Ports = []discoveryv1.EndpointPort{{Name: &name, Port: &port, Protocol: &proto}}
	es.Endpoints = desired
	decide(ctx) // the client address changes: never on a stale view (SQLOP-33)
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
	for _, e := range st.events {
		r.event(st.g, e[0], e[1], e[2])
	}
	st.events = nil
	standard := instanceset.Edition(st.set).IsStandard()
	g := st.g
	st.observePrimary()
	reps, allSynced, notSynced := st.replicaStatuses()
	g.Status.Replicas = reps
	cp := st.commitPath()
	st.commitPathCondition(cp)
	st.watchEpoch(r.now())
	st.writesBlocked()
	if g.Status.Phase == PhaseBlocked || g.Status.Phase == PhaseInvalid {
		setCond(g, CondReady, metav1.ConditionFalse, g.Status.Phase, "see condition Blocked")
		return
	}
	if len(st.adoption) > 0 {
		setCond(g, CondReady, metav1.ConditionFalse, "AdoptionRequired", "see condition AdoptionRequired")
		return
	}
	if g.Status.Transition != nil && g.Status.Transition.Kind == KindPlannedMove {
		g.Status.Phase = PhaseMoving
	} else if g.Status.EndpointTarget == "" {
		if g.Status.Phase != PhaseBootstrapping {
			g.Status.Phase = PhasePending
		}
	} else if (allSynced || cp.healthy()) && (g.Status.RequiredSynchronizedSecondaries == Required(g) || standard) {
		g.Status.Phase = PhaseHealthy
	} else {
		g.Status.Phase = PhaseSeeding
	}
	switch {
	case st.addressReason == reasonAddressMismatch:
		// SQLOP-50 (SC-03): Ready follows the slice clients use, not status alone
		setCond(g, CondReady, metav1.ConditionFalse, reasonAddressMismatch, st.addressWhy)
	case g.Status.EndpointTarget != "":
		setCond(g, CondReady, metav1.ConditionTrue, "PrimaryServing", "primary "+g.Status.Primary+" serves "+ServiceName(g))
	case st.addressReason != "" && st.addressWhy != "":
		// SQLOP-50 (SC-06, SC-106): no address, and the text says why (it never says "kept")
		if c := apimeta.FindStatusCondition(g.Status.Conditions, CondReady); c != nil && c.Reason == "PrimaryUnobserved" && g.Status.Phase == PhasePending {
			setCond(g, CondReady, metav1.ConditionUnknown, "PrimaryUnobserved", "the recorded primary "+g.Status.Primary+
				" cannot be read; nothing is changed; the client Service has no address: "+st.addressWhy)
		} else {
			setCond(g, CondReady, metav1.ConditionFalse, "NoPrimaryAddress", "the client Service has no address: "+st.addressWhy)
		}
	case apimeta.FindStatusCondition(g.Status.Conditions, CondReady) == nil || g.Status.Phase != PhasePending:
		setCond(g, CondReady, metav1.ConditionFalse, "NoPrimaryAddress", "the client Service has no address")
	}
	if standard {
		setCond(g, CondProtected, metav1.ConditionFalse, "EditionStandard", StandardNoGuarantee)
	} else if g.Status.RequiredSynchronizedSecondaries >= 1 && allSynced {
		setCond(g, CondProtected, metav1.ConditionTrue, "Synchronized", fmt.Sprintf("REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT=%d, all secondaries SYNCHRONIZED", g.Status.RequiredSynchronizedSecondaries))
	} else if g.Status.RequiredSynchronizedSecondaries >= 1 && cp.covered() {
		setCond(g, CondProtected, metav1.ConditionTrue, ReasonSynchronizedWithAsyncCopy, fmt.Sprintf("REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT=%d, all synchronous secondaries SYNCHRONIZED (%s); asynchronous: %s, see condition %s",
			g.Status.RequiredSynchronizedSecondaries, strings.Join(cp.synced, ", "), strings.Join(cp.async, ", "), CondCommitPathReduced))
	} else {
		reason := "NotProtected"
		if c := findCond(g, CondResyncIncomplete); c != nil && c.Status == metav1.ConditionTrue {
			reason = "ResyncIncomplete"
		}
		setCond(g, CondProtected, metav1.ConditionFalse, reason, fmt.Sprintf("REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT=%d; not SYNCHRONIZED on the primary: %s", g.Status.RequiredSynchronizedSecondaries, strings.Join(notSynced, ", ")))
	}
	if c := findCond(g, CondResyncIncomplete); c != nil && c.Status == metav1.ConditionTrue && allSynced && g.Status.Transition == nil {
		setCond(g, CondResyncIncomplete, metav1.ConditionFalse, "AllSynchronized", "every replica SYNCHRONIZED on the primary again")
	}
}

// replicaStatuses builds status.replicas: both views of every replica (its own row and the
// primary's), its sequence number, and whether every secondary is SYNCHRONIZED on the primary.
func (st *state) replicaStatuses() ([]sqlv1alpha1.GroupReplicaStatus, bool, []string) {
	g := st.g
	roles := st.localRoles()
	sec := st.secondaryStates()
	reps := make([]sqlv1alpha1.GroupReplicaStatus, 0, len(st.members))
	allSynced := true
	var notSynced []string
	for _, m := range st.members {
		rs := sqlv1alpha1.GroupReplicaStatus{Member: m}
		if snap := st.snaps[m]; snap != nil {
			if gi := snap.Groups[st.ag]; gi != nil {
				rs.Role, rs.Joined, rs.SequenceNumber = gi.LocalRole, gi.LocalRole != "", gi.Sequence
				rs.OwnView, rs.AvailabilityMode = gi.Local().view(), gi.Local().Mode
			}
			if m != g.Status.Primary {
				if ri, ok := st.followerState(g.Status.Primary, m); ok {
					rs.PrimaryView = ri.view()
				}
				rs.Seeding = st.seedingStatus(g.Status.Primary, m)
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
			// The primary's view decides (a replica's own row says not suspended while the
			// primary shows it SUSPEND_FROM_PARTNER after a forced failover).
			rs.Connected = ri.Connected == connCONNECTED
			rs.SynchronizationState = ri.SyncState
			if ri.Suspended {
				rs.SynchronizationState = "SUSPENDED"
			}
			rs.LastHardenedLSN = ri.LastHardened
			rs.AvailabilityMode = ri.Mode
			rs.Promotable = promotable(ri) && g.Status.RequiredSynchronizedSecondaries >= 1
			if !synchronized(ri) {
				allSynced = false
				notSynced = append(notSynced, fmt.Sprintf("%s (%s/%s suspended=%v%s)", m, nz(ri.Connected, "?"), nz(ri.SyncState, "?"), ri.Suspended, ri.asyncNote()))
			}
		} else {
			allSynced = false
			notSynced = append(notSynced, m+" (not seen by the primary)")
		}
		reps = append(reps, rs)
	}
	return reps, allSynced, notSynced
}

// watchEpoch checks the recorded primary's sequence number against the last one seen (persisted,
// or seen earlier in this pass) and records it. It runs before drive and again in summarize, so a
// change is never recorded without being checked.
func (st *state) watchEpoch(now time.Time) {
	snap := st.snaps[st.g.Status.Primary]
	if snap == nil || snap.Groups[st.ag] == nil {
		return // unreadable: checked on the next readable pass
	}
	seq := snap.Groups[st.ag].Sequence
	st.epochWatch(seq, now)
	st.g.Status.SequenceNumber = seq
}

// promoteSent records, on the planned move, that FORCE_FAILOVER_ALLOW_DATA_LOSS went to the target
// without an error, under the epoch recorded now. Not recorded when the epoch is unknown: the change
// then counts as unexplained (the safe side).
func (st *state) promoteSent(to string) {
	t := st.g.Status.Transition
	if t == nil || t.Kind != KindPlannedMove || t.To != to || t.PromoteSentEpoch != nil {
		return
	}
	if e, ok := epoch(st.g.Status.SequenceNumber); ok {
		v := int64(e)
		t.PromoteSentEpoch = &v
	}
}

// promotionExplains: the epoch change pe -> ne is the operator's own promotion: a planned move
// recorded (persisted) FORCE as sent without an error under epoch pe, ne is exactly pe + 1, and the
// member it promoted is observed PRIMARY under ne. Nothing else explains an epoch change: an open
// transition (a move Blocked for hours, a Join or RequiredChange, a step whose statement failed)
// or a new generation does not.
func (st *state) promotionExplains(pe, ne uint64) bool {
	for _, t := range []*sqlv1alpha1.GroupTransition{st.g.Status.Transition, st.orig.Status.Transition, st.startTransition} {
		if t == nil || t.Kind != KindPlannedMove || t.PromoteSentEpoch == nil || *t.PromoteSentEpoch < 0 {
			continue
		}
		if uint64(*t.PromoteSentEpoch) != pe || ne != pe+1 {
			continue
		}
		s := st.snaps[t.To]
		if s == nil || s.Groups[st.ag] == nil || s.Groups[st.ag].LocalRole != rolePRIMARY {
			continue
		}
		if e, ok := epoch(s.Groups[st.ag].Sequence); ok && e == ne {
			return true
		}
	}
	return false
}

// epochWatch reports an epoch change (high 32 bits of sequence_number) on the primary that the
// operator's own promotion does not explain (run 44239666531: the sequence number moved twice after
// Done, from SQL Server's own role synchronisation).
func (st *state) epochWatch(seq string, now time.Time) {
	g := st.g
	prev := g.Status.SequenceNumber
	if prev == "" || seq == "" {
		return
	}
	pe, ok1 := epoch(prev)
	ne, ok2 := epoch(seq)
	if !ok1 || !ok2 || pe == ne {
		return
	}
	if st.promotionExplains(pe, ne) {
		return // our own promotion, exactly one epoch, to the member it promoted
	}
	setCond(g, CondEpochChanged, metav1.ConditionTrue, "UnexpectedEpochChange", fmt.Sprintf(
		"the epoch of %s on the primary %s changed from %d to %d (sequence_number %s -> %s) and the operator's own promotion does not explain it: something changed roles; "+
			"see status.replicas (own and primary views)", st.ag, g.Status.Primary, pe, ne, prev, seq))
	// The primary history can no longer be complete: any member may have been primary in between
	// (a manual failover A -> B and back while the operator was down or Blocked leaves no other
	// trace). It is never set back by observation, only for a group this version creates.
	if g.Status.PrimaryHistoryKnown || g.Status.PrimaryHistoryLost == "" {
		g.Status.PrimaryHistoryKnown = false
		g.Status.PrimaryHistoryLost = fmt.Sprintf("epoch %d -> %d on %s (sequence_number %s -> %s) observed at %s, not explained by the operator's own promotion",
			pe, ne, g.Status.Primary, prev, seq, now.UTC().Format(time.RFC3339))
	}
}

// writesBlocked sets WritesBlocked when the primary's REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT
// is more than the secondaries it sees SYNCHRONIZED: every commit waits. Lowering REQUIRED after a
// loss is SQLOP-6; until then a person decides.
func (st *state) writesBlocked() {
	g := st.g
	snap := st.snaps[g.Status.Primary]
	if snap == nil || snap.Groups[st.ag] == nil || snap.Groups[st.ag].LocalRole != rolePRIMARY {
		return // unknown: leave the condition as it is
	}
	req := snap.Groups[st.ag].Required
	synced := int32(0)
	for _, ri := range st.secondaryStates() {
		if synchronized(ri) {
			synced++
		}
	}
	if req >= 1 && synced < req {
		setCond(g, CondWritesBlocked, metav1.ConditionTrue, "RequiredNotMet", fmt.Sprintf(
			"REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT=%d but %d secondary(ies) are SYNCHRONIZED: commits on %s wait. "+
				"If the secondaries cannot return soon, a person may accept a single copy on %s: %sALTER AVAILABILITY GROUP %s SET (REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT = 0); "+
				"the operator raises it again once a secondary is SYNCHRONIZED",
			req, synced, g.Spec.DatabaseName, g.Status.Primary, strings.ReplaceAll(externalCluster, "\n", " "), quoteName(st.ag)))
		return
	}
	setCond(g, CondWritesBlocked, metav1.ConditionFalse, "RequiredMet", "")
}

// resourceGovernorReady is "" when the member may host a replica of this group as far as Resource
// Governor is concerned: no configuration in the spec (or enabled: false), or the member's OBSERVED
// configuration is enabled with the operator's current classifier and already holds this group's
// workload group (named like its tenant login) in the right pool. A rebuilt member gets that before
// any group is joined or created on it; one stuck group or one refused change elsewhere does not
// block it. SQLOP-6 must apply the same check before it promotes onto a member.
func resourceGovernorReady(st *state, member string) string {
	rgs := st.set.Spec.ResourceGovernor
	if rgs == nil || !rgs.Enabled {
		return ""
	}
	snap := st.snaps[member]
	if snap == nil {
		return "member " + member + " cannot be read; its Resource Governor configuration is unknown"
	}
	if rst := st.set.Status.ResourceGovernor; rst != nil && rst.OffByOperator && !snap.RG.Enabled {
		// The operator itself switched the whole tier off after a failure: if every member this group
		// observes reports it disabled too, every member is equally unlimited and joining here changes
		// nothing about limits. Members that differ still block.
		allOff := len(st.snaps) == len(st.members)
		for _, sn := range st.snaps {
			if sn.RG.Enabled {
				allOff = false
			}
		}
		if allOff {
			return ""
		}
		return "member " + member + " has Resource Governor off while other members have it on; it is not joined until they agree"
	}
	pre := "member " + member + " has not received the Resource Governor configuration yet: "
	switch {
	case !snap.RG.Enabled:
		return pre + "Resource Governor is not enabled there; it is not joined until it is"
	case snap.RG.Pending:
		return pre + "a reconfiguration is pending there (not in effect until RECONFIGURE)"
	case !strings.EqualFold(snap.RG.Classifier, "dbo."+rg.ClassifierName) || snap.RG.ClassifierVersion != rg.ClassifierVersion():
		return pre + "the operator's current classifier is not configured there"
	}
	g := st.g
	if g.Status.Login == nil || g.Status.Login.Name == "" {
		return ""
	}
	want := rg.PoolFor(rgs, g.Spec.ResourceClass, g.Status.Login.Name)
	if got, ok := snap.RG.Groups[strings.ToLower(g.Status.Login.Name)]; !ok || !strings.EqualFold(got, want) {
		return fmt.Sprintf("%sworkload group %s in pool %s is not there yet", pre, g.Status.Login.Name, want)
	}
	return ""
}

// decisionFieldsChanged: the pass changes a status field another controller, the log backup job or
// a later pass acts on (who is primary, the client address, the phase, the transition, REQUIRED).
func decisionFieldsChanged(before, after *sqlv1alpha1.SQLDatabaseGroup) bool {
	b, a := before.Status, after.Status
	return b.Primary != a.Primary || b.PrimaryPod != a.PrimaryPod || b.EndpointTarget != a.EndpointTarget ||
		b.Phase != a.Phase || b.RequiredSynchronizedSecondaries != a.RequiredSynchronizedSecondaries ||
		b.Generation != a.Generation || !equality.Semantic.DeepEqual(b.Transition, a.Transition)
}
