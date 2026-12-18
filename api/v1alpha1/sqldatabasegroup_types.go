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

package v1alpha1

import (
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// SeedingMode selects how secondaries get their copy of the database.
// +kubebuilder:validation:Enum=Automatic;Manual
type SeedingMode string

const (
	// SeedingAutomatic streams the database over the mirroring endpoint (SEEDING_MODE = AUTOMATIC).
	SeedingAutomatic SeedingMode = "Automatic"
	// SeedingManual joins a copy that was restored WITH NORECOVERY on the secondary beforehand
	// (the migration path); the operator only runs SET HADR AVAILABILITY GROUP.
	SeedingManual SeedingMode = "Manual"
)

// BootstrapMode selects how the group comes to exist.
// +kubebuilder:validation:Enum=Adopt
type BootstrapMode string

const (
	// BootstrapAdopt builds the group around a database that already exists ONLINE on the preferred
	// primary (created by restore during the migration). The database's data is not touched.
	BootstrapAdopt BootstrapMode = "Adopt"
)

// GroupPlacement lists the members that hold a replica and the member that should be primary.
type GroupPlacement struct {
	// Members of the instance set that hold a replica (Enterprise: 2 or 3; Standard: exactly 2).
	// Set: the placement is fixed by a person and the planner never moves it. Empty: today every
	// member of the set; with SQLOP-19's recorded placement (status.placement), min(3, members)
	// members chosen and moved by the operator.
	// +optional
	// +kubebuilder:validation:MaxItems=3
	Members []string `json:"members,omitempty"`
	// PreferredPrimary is the member that holds the primary when the group is created (from the
	// placement plan). Rebalancing to it later is SQLOP-6.
	PreferredPrimary string `json:"preferredPrimary"`
}

// PlacementSource says where a group's recorded placement came from.
// +kubebuilder:validation:Enum=Spec;Planner;Observed
type PlacementSource string

// Placement sources.
const (
	// PlacementFromSpec: spec.placement.members (a fixed placement).
	PlacementFromSpec PlacementSource = "Spec"
	// PlacementFromPlanner: chosen by the operator (at bootstrap, or by a completed copy change).
	PlacementFromPlanner PlacementSource = "Planner"
	// PlacementObserved: recorded on upgrade from the replicas the primary defines (no SQL sent).
	PlacementObserved PlacementSource = "Observed"
)

// Copy change kinds (status.placement.change.kind).
const (
	CopyChangeAdd    = "AddCopy"
	CopyChangeMove   = "MoveCopy"
	CopyChangeRemove = "RemoveCopy"
)

// Copy change requesters (status.placement.change.requestedBy).
const (
	CopyChangeByPlanner = "Planner"
	CopyChangeByDrain   = "Drain"
	CopyChangeBySpec    = "Spec"
)

// Copy change steps (docs/design/18-scale-out.md 5.3 and 5.4). Each is recorded before it runs.
const (
	CopyStepPlanned        = "Planned"
	CopyStepAddReplica     = "AddReplica"
	CopyStepJoin           = "Join"
	CopyStepSeeding        = "Seeding"
	CopyStepSettle         = "Settle"
	CopyStepRemoveSource   = "RemoveSource"
	CopyStepDetachSource   = "DetachSource"
	CopyStepDropSourceCopy = "DropSourceCopy"
	CopyStepDone           = "Done"
	// The way back, allowed up to and including Settle.
	CopyStepAbortRemoveTarget   = "AbortRemoveTarget"
	CopyStepAbortDetachTarget   = "AbortDetachTarget"
	CopyStepAbortDropTargetCopy = "AbortDropTargetCopy"
)

// CopyChangeSeeding is the progress of the new copy's automatic seeding.
type CopyChangeSeeding struct {
	// +optional
	Bytes int64 `json:"bytes,omitempty"`
	// +optional
	Of int64 `json:"of,omitempty"`
	// Slot is the seeding-slot Lease held on the target member.
	// +optional
	Slot string `json:"slot,omitempty"`
}

// GroupCopyChange is one copy change in progress: a long-running membership change of the group,
// recorded before each of its steps and resumed from its step after an operator restart. It is its
// own record (not status.transition) because the join and REQUIRED transitions of the group keep
// running while the new copy seeds.
type GroupCopyChange struct {
	// Kind: AddCopy, MoveCopy or RemoveCopy.
	// +kubebuilder:validation:Enum=AddCopy;MoveCopy;RemoveCopy
	Kind string `json:"kind"`
	// From is the member whose copy is removed (MoveCopy, RemoveCopy).
	// +optional
	From string `json:"from,omitempty"`
	// To is the member that receives the new copy (AddCopy, MoveCopy).
	// +optional
	To string `json:"to,omitempty"`
	// RequestedBy: Planner, Drain or Spec.
	// +kubebuilder:validation:Enum=Planner;Drain;Spec
	RequestedBy string `json:"requestedBy"`
	// RequestID is the id of the planner's request annotation this change came from.
	// +optional
	RequestID string `json:"requestID,omitempty"`
	// Step last started (resumable).
	// +kubebuilder:validation:Enum=Planned;AddReplica;Join;Seeding;Settle;RemoveSource;DetachSource;DropSourceCopy;Done;AbortRemoveTarget;AbortDetachTarget;AbortDropTargetCopy
	Step string `json:"step"`
	// Generation the current step runs under (status.generation).
	Generation int64 `json:"generation"`
	// +optional
	StartedAt *metav1.Time `json:"startedAt,omitempty"`
	// StepStartedAt is when the current step was recorded; step timeouts are measured from it.
	// +optional
	StepStartedAt *metav1.Time `json:"stepStartedAt,omitempty"`
	// +optional
	Seeding *CopyChangeSeeding `json:"seeding,omitempty"`
	// AbortReason is set when the change is being rolled back.
	// +optional
	AbortReason string `json:"abortReason,omitempty"`
}

// CopyChangeAbort records the last rolled-back copy change; the planner does not choose the same
// target for this group again for 6 hours.
type CopyChangeAbort struct {
	To     string      `json:"to"`
	At     metav1.Time `json:"at"`
	Reason string      `json:"reason"`
}

// GroupPlacementStatus is the placement the operator records for the group: the members meant to
// hold its replicas (docs/design/18-scale-out.md 5.1).
type GroupPlacementStatus struct {
	// +kubebuilder:validation:MaxItems=3
	// +optional
	Members []string `json:"members,omitempty"`
	// +optional
	PreferredPrimary string `json:"preferredPrimary,omitempty"`
	// +optional
	Source PlacementSource `json:"source,omitempty"`
	// Change is the copy change in progress, if any.
	// +optional
	Change *GroupCopyChange `json:"change,omitempty"`
	// +optional
	LastAbort *CopyChangeAbort `json:"lastAbort,omitempty"`
	// LastRefusal records the last refused copy request: its target, or "" when the refusal was
	// about the group as a whole. The planner backs off from it for 30 minutes. Kept apart from
	// lastAbort, which a refusal never overwrites.
	// +optional
	LastRefusal *CopyChangeAbort `json:"lastRefusal,omitempty"`
}

// GroupSeedingSpec configures seeding.
type GroupSeedingSpec struct {
	// +kubebuilder:default=Automatic
	// +optional
	Mode SeedingMode `json:"mode,omitempty"`
}

// GroupServiceSpec names the client Service.
type GroupServiceSpec struct {
	// Name of the selector-less client Service; defaults to sql-<group name>.
	// +optional
	Name string `json:"name,omitempty"`
}

// SQLDatabaseGroupSpec defines one availability group for one database.
// +kubebuilder:validation:XValidation:rule="self.instanceSet == oldSelf.instanceSet",message="instanceSet is immutable"
// +kubebuilder:validation:XValidation:rule="self.databaseName == oldSelf.databaseName",message="databaseName is immutable"
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.availabilityGroupName) || size(oldSelf.availabilityGroupName) == 0 || (has(self.availabilityGroupName) && self.availabilityGroupName == oldSelf.availabilityGroupName)",message="availabilityGroupName is immutable once set"
type SQLDatabaseGroupSpec struct {
	// InstanceSet is the SQLInstanceSet (same namespace) whose members host the replicas.
	// +kubebuilder:validation:MinLength=1
	InstanceSet string `json:"instanceSet"`

	// DatabaseName is the database this group protects.
	// +kubebuilder:validation:Pattern=`^[A-Za-z0-9_][A-Za-z0-9_.-]{0,100}$`
	DatabaseName string `json:"databaseName"`

	// AvailabilityGroupName defaults to AG_ plus the database name with every character outside
	// [A-Za-z0-9_] replaced by '_'.
	// +kubebuilder:validation:Pattern=`^[A-Za-z_][A-Za-z0-9_]{0,99}$`
	// +optional
	AvailabilityGroupName string `json:"availabilityGroupName,omitempty"`

	Placement GroupPlacement `json:"placement"`

	// RequiredSynchronizedSecondaries is REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT in steady state
	// (design section 3.2: 1). It is applied only once that many secondaries are SYNCHRONIZED;
	// until then the group runs with 0 (one copy, phase Seeding).
	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=2
	// +optional
	RequiredSynchronizedSecondaries *int32 `json:"requiredSynchronizedSecondaries,omitempty"`

	// ReadableSecondary allows read-only connections on secondaries (Enterprise only; off by default).
	// +optional
	ReadableSecondary bool `json:"readableSecondary,omitempty"`

	// +optional
	Seeding GroupSeedingSpec `json:"seeding,omitempty"`

	// +kubebuilder:default=Adopt
	// +optional
	Bootstrap BootstrapMode `json:"bootstrap,omitempty"`

	// +optional
	Service GroupServiceSpec `json:"service,omitempty"`

	// Login, when set, gives the tenant its own SQL login (design section 6) instead of sa: an A/B
	// pair with the same SID and password hash on every member of the set, a user in db_owner of
	// this database only, and a Secret in the tenant namespace for the OMS pods.
	// +optional
	Login *GroupLoginSpec `json:"login,omitempty"`

	// ResourceClass is the Resource Governor class of this tenant (SQLInstanceSet
	// spec.resourceGovernor.classes); empty = the set's default class. Its workload group is named
	// like the tenant login (spec.login), so it applies only to groups with a login.
	// +kubebuilder:validation:Pattern=`^[a-z][a-z0-9-]{0,30}$`
	// +optional
	ResourceClass string `json:"resourceClass,omitempty"`

	// +optional
	Resync GroupResyncSpec `json:"resync,omitempty"`
}

// GroupResyncSpec governs the last rung of the re-synchronization ladder (docs/design/03-correctness.md
// 3.5.2): a replica the primary still shows suspended after the SET ROLE / wait / RESUME rounds is
// rejoined. The preferred rejoin keeps the replica's copy: REMOVE REPLICA, DROP AVAILABILITY GROUP
// on the replica (its database stays RESTORING), a COPY_ONLY log backup on the primary to the
// instance set's backup location, RESTORE LOG WITH NORECOVERY on the replica, ADD REPLICA (manual
// seeding), JOIN, SET HADR AVAILABILITY GROUP. It needs a backup location on the SQLInstanceSet
// (spec.backupCredential URL, or spec.rejoinBackupDisk).
type GroupResyncSpec struct {
	// AutomaticRejoin is the per-group opt-in for the operator to run the rejoin by itself; it also
	// needs the operator flag --allow-automatic-rejoin. Unset = false: the group reports
	// ResyncNeedsRejoin with the statements and a person runs them.
	// +optional
	AutomaticRejoin *bool `json:"automaticRejoin,omitempty"`
	// ReseedWithoutBackup is the explicit opt-in (default off) for groups whose instance set has no
	// backup location: the replica's database copy is DROPPED and re-created by automatic seeding,
	// under the same guards and only up to ReseedMaxSize.
	// +optional
	ReseedWithoutBackup bool `json:"reseedWithoutBackup,omitempty"`
	// ReseedMaxSize bounds ReseedWithoutBackup: the database (data + log files on the primary) must
	// be at most this size. Unset = 10Gi.
	// +optional
	ReseedMaxSize *resource.Quantity `json:"reseedMaxSize,omitempty"`
}

// TenantSecretRef names the Secret the operator writes in the tenant namespace.
type TenantSecretRef struct {
	// +kubebuilder:validation:MinLength=1
	Namespace string `json:"namespace"`
	// +kubebuilder:default=oms-sql-login
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9.]*[a-z0-9])?$`
	// +optional
	Name string `json:"name,omitempty"`
}

// GroupLoginSpec is the tenant login of a group.
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.name) || (has(self.name) && self.name == oldSelf.name)",message="login.name is immutable once set"
type GroupLoginSpec struct {
	// Name is the slot A login; slot B is Name + "__b". Defaults to "oms_" + the database name in
	// lower case with every other character mapped to '_' (OMS_SkoolKraft -> oms_skoolkraft). It is
	// the stable per-tenant key (SQLOP-14 classifies sessions by it), recorded in status and fixed.
	// +kubebuilder:validation:Pattern=`^[a-z][a-z0-9]*(_[a-z0-9]+)*$`
	// +kubebuilder:validation:MaxLength=100
	// +optional
	Name string `json:"name,omitempty"`
	// Secret in the tenant namespace that receives DB_CONNECTION and the MSSQL_* keys.
	Secret TenantSecretRef `json:"secret"`
	// HideOtherDatabases applies DENY VIEW ANY DATABASE so the login does not see other tenants'
	// database names. Off by default until the real-SQL test has shown what the tenant login sees of
	// its own database and the OMS migrate and refresh paths have been checked under it.
	// +kubebuilder:default=false
	// +optional
	HideOtherDatabases *bool `json:"hideOtherDatabases,omitempty"`
	// ConfirmAfterMinutes is the minimum time after a rotation switch before a confirmation to
	// disable the previous login is accepted: time for the tenant's pods to be restarted.
	// +kubebuilder:default=15
	// +kubebuilder:validation:Minimum=0
	// +optional
	ConfirmAfterMinutes *int32 `json:"confirmAfterMinutes,omitempty"`
}

// LoginMemberStatus is one member's state of the tenant logins.
type LoginMemberStatus struct {
	Member string `json:"member"`
	Ready  bool   `json:"ready"`
	// +optional
	Message string `json:"message,omitempty"`
}

// GroupLoginStatus is the observed state of the tenant login.
type GroupLoginStatus struct {
	// Name is the slot A login name in use (fixed once recorded).
	// +optional
	Name string `json:"name,omitempty"`
	// ActiveSlot is the slot written to the tenant Secret (A or B).
	// +optional
	ActiveSlot string `json:"activeSlot,omitempty"`
	// ActiveLogin is the login name of the active slot.
	// +optional
	ActiveLogin string `json:"activeLogin,omitempty"`
	// Secret is namespace/name of the tenant Secret.
	// +optional
	Secret string `json:"secret,omitempty"`
	// SwitchedAt is when the tenant Secret last moved to another slot.
	// +optional
	SwitchedAt *metav1.Time `json:"switchedAt,omitempty"`
	// ConfirmToken is generated by the operator at the switch; disabling the previous login is
	// accepted only with an annotation carrying it (it cannot be known before the switch).
	// +optional
	ConfirmToken string `json:"confirmToken,omitempty"`
	// PreviousSlotDisabled reports that the inactive slot is disabled on every member.
	// +optional
	PreviousSlotDisabled bool `json:"previousSlotDisabled,omitempty"`
	// UserCheckedAt and UserCheckedSequence: the database user was last verified on the primary.
	// +optional
	UserCheckedAt *metav1.Time `json:"userCheckedAt,omitempty"`
	// +optional
	UserCheckedSequence string `json:"userCheckedSequence,omitempty"`
	// +optional
	Members []LoginMemberStatus `json:"members,omitempty"`
}

// UnclearSeeding is one member's current stretch of "unclear" seeding readings.
type UnclearSeeding struct {
	Member string      `json:"member"`
	Since  metav1.Time `json:"since"`
	// Released: the 30-minute hold ended; nothing is held again in this stretch.
	// +optional
	Released bool `json:"released,omitempty"`
}

// JoinAttempt is the failed JOINs of one member that is not joined yet.
type JoinAttempt struct {
	Member   string `json:"member"`
	Attempts int32  `json:"attempts"`
	// FirstFailedAt / LastFailedAt bound the retries; LastError is the last JOIN's error.
	FirstFailedAt metav1.Time `json:"firstFailedAt"`
	LastFailedAt  metav1.Time `json:"lastFailedAt"`
	// +optional
	LastError string `json:"lastError,omitempty"`
}

// GroupReplicaStatus is the observed state of one replica.
type GroupReplicaStatus struct {
	Member string `json:"member"`
	// Role as reported by the member itself (PRIMARY, SECONDARY, RESOLVING) or by the primary.
	// +optional
	Role string `json:"role,omitempty"`
	// Joined means the replica's database is part of the group.
	// +optional
	Joined bool `json:"joined,omitempty"`
	// +optional
	Connected bool `json:"connected,omitempty"`
	// SynchronizationState of the replica's database as the primary shows it; SUSPENDED when the
	// primary shows it suspended (its own row may say otherwise).
	// +optional
	SynchronizationState string `json:"synchronizationState,omitempty"`
	// AvailabilityMode is SYNCHRONOUS_COMMIT or ASYNCHRONOUS_COMMIT, as the primary shows it (the
	// member's own row when the primary does not answer). An asynchronous copy is never SYNCHRONIZED.
	// +optional
	AvailabilityMode string `json:"availabilityMode,omitempty"`
	// Promotable: SYNCHRONIZED and connected in synchronous commit while REQUIRED >= 1 was in effect
	// at the last observation (the full continuity rule of the design is SQLOP-6).
	// +optional
	Promotable bool `json:"promotable,omitempty"`
	// +optional
	LastHardenedLSN string `json:"lastHardenedLSN,omitempty"`
	// +optional
	SequenceNumber string `json:"sequenceNumber,omitempty"`
	// OwnView is the replica's own row (role/connected/synchronization suspended=(reason) db=state),
	// PrimaryView the primary's row for it: recorded on every pass, so a surprise can be read from
	// the object (SQLOP-6: a replica's own row and the primary's can disagree).
	// +optional
	OwnView string `json:"ownView,omitempty"`
	// +optional
	PrimaryView string `json:"primaryView,omitempty"`
	// Seeding is set when the primary has an open automatic seeding row toward this replica and
	// says what the operator concludes from it: "being seeded" (its database is not joined on
	// either view), "not being seeded (database joined)" (SQL Server opens such rows toward joined
	// replicas at a forced failover, CHECK_IF_SEEDING_NEEDED / CATCHUP) or "unclear" (the views
	// disagree or one cannot be read: held as being seeded for the seeding slots and the seed
	// Lease), with the row's state and start and both views. An open row alone is not a seeding.
	// +optional
	Seeding string `json:"seeding,omitempty"`
}

// GroupTransition records a role or membership change in progress (design section 3.1, point 3).
type GroupTransition struct {
	// Kind: Bootstrap, Join, RequiredChange, PlannedMove.
	Kind string `json:"kind"`
	// +optional
	From string `json:"from,omitempty"`
	// +optional
	To string `json:"to,omitempty"`
	// Generation this transition runs under.
	Generation int64 `json:"generation"`
	// Step last started (resumable).
	// +optional
	Step string `json:"step,omitempty"`
	// +optional
	StartedAt *metav1.Time `json:"startedAt,omitempty"`
	// +optional
	Reason string `json:"reason,omitempty"`
	// StepStartedAt is when the current step was recorded; every step timeout is measured from it.
	// +optional
	StepStartedAt *metav1.Time `json:"stepStartedAt,omitempty"`
	// Candidates are the members other than the source that were connected, SYNCHRONIZED
	// secondaries when the move was last checked before OFFLINE; the target must not be behind any
	// of them before it is promoted.
	// +optional
	Candidates []string `json:"candidates,omitempty"`
	// Evidence records the hardened LSNs read before OFFLINE and before promotion.
	// +optional
	Evidence string `json:"evidence,omitempty"`
	// SettledSince is when the move's exit condition (every replica CONNECTED, SYNCHRONIZED and not
	// suspended on the new primary) was first seen in the current unbroken run; Done only after it
	// held for the settle interval.
	// +optional
	SettledSince *metav1.Time `json:"settledSince,omitempty"`
	// StaleBeyondFork (KindDemoteStale): "no" when the stale primary's own last_hardened_lsn, read
	// before its OFFLINE, is not beyond status.forkLSN; "yes" when it is; "unknown" when either
	// position cannot be read (treated as "yes"). SET ROLE, which discards what it hardened beyond
	// the fork, is sent automatically only for "no".
	// +optional
	StaleBeyondFork string `json:"staleBeyondFork,omitempty"`
	// StaleLSN / StaleObservedAt: the stale primary's own last_hardened_lsn and when it was read
	// (before OFFLINE).
	// +optional
	StaleLSN string `json:"staleLSN,omitempty"`
	// +optional
	StaleObservedAt *metav1.Time `json:"staleObservedAt,omitempty"`
	// StaleDecisionID is published when StaleHoldsBeyondFork is raised: a hash of the member, this
	// transition's generation, the fork LSN, the stale primary's last_hardened_lsn and the time it
	// was read. Only the annotation discard-stale-writes=<this id> is honoured.
	// +optional
	StaleDecisionID string `json:"staleDecisionID,omitempty"`
	// PromoteSentEpoch (KindPlannedMove) is the epoch (high 32 bits of sequence_number) recorded
	// for the primary when FORCE_FAILOVER_ALLOW_DATA_LOSS was sent to To and returned without an
	// error. Only an epoch change of exactly this epoch to this epoch + 1, observed on To as PRIMARY,
	// is the operator's own step; every other epoch change loses the primary history.
	// +optional
	PromoteSentEpoch *int64 `json:"promoteSentEpoch,omitempty"`
	// Joined (KindFailover) are the members observed SECONDARY and CONNECTED on To after To was
	// observed PRIMARY in this failover. Log beyond the fork on such a member came from To, so the
	// fork check no longer holds SET (ROLE = SECONDARY) back from it.
	// +optional
	// +listType=set
	Joined []string `json:"joined,omitempty"`
	// Observations are the last steps of the move with both views of every replica and every
	// member's sequence number (bounded).
	// +optional
	Observations []string `json:"observations,omitempty"`
}

// MemberJoin is when the operator last joined a member.
type MemberJoin struct {
	Member string      `json:"member"`
	At     metav1.Time `json:"at"`
}

// PrimaryRecord is one member's time as primary.
type PrimaryRecord struct {
	Member string `json:"member"`
	// Epoch (high 32 bits of sequence_number) while it was primary, when observed.
	// +optional
	Epoch string `json:"epoch,omitempty"`
	// Ended: it is no longer primary.
	// +optional
	Ended bool `json:"ended,omitempty"`
	// ForkLSN: the position at which it stopped being primary (the promoted copy's last_hardened_lsn
	// before the operator's FORCE); "" = unknown.
	// +optional
	ForkLSN string `json:"forkLSN,omitempty"`
}

// ReplicaCycles are the start times of the recent remedy cycles of one replica.
type ReplicaCycles struct {
	Member string        `json:"member"`
	Starts []metav1.Time `json:"starts,omitempty"`
}

// ReplicaRemedy is where one replica stands on the re-synchronization ladder.
type ReplicaRemedy struct {
	Member string `json:"member"`
	// Rung: SetRoleWait, ResumeVerify, or a Rejoin* step (docs/design/03-correctness.md 3.5.2).
	Rung string `json:"rung"`
	// BackupFile is the operator-owned COPY_ONLY log backup of a copy-preserving rejoin.
	// +optional
	BackupFile string `json:"backupFile,omitempty"`
	// FromLSN is the replica's own last_hardened_lsn read before it was detached: where its copy
	// stands, and where the restore chain must start.
	// +optional
	FromLSN string `json:"fromLSN,omitempty"`
	// RestoreFiles is the log restore set, in order: every regular log backup from the one that
	// contains FromLSN onward, then the COPY_ONLY tail (each a FROM clause: URL = N'...' or DISK = N'...').
	// +optional
	RestoreFiles []string `json:"restoreFiles,omitempty"`
	// RestoreRanges is "first_lsn-last_lsn" of each file of RestoreFiles (from msdb).
	// +optional
	RestoreRanges []string `json:"restoreRanges,omitempty"`
	// RestoreBytes is the size of each file of RestoreFiles (from msdb), for each RESTORE's bound.
	// +optional
	RestoreBytes []int64 `json:"restoreBytes,omitempty"`
	// JobID / JobKind / JobStartedAt: a long statement (BACKUP LOG tail, RESTORE LOG) running in a
	// tracked background job outside the reconcile; re-attached by ID, or declared lost (and its
	// effect read back from msdb) after an operator restart.
	// +optional
	JobID string `json:"jobID,omitempty"`
	// +optional
	JobKind string `json:"jobKind,omitempty"`
	// +optional
	JobStartedAt *metav1.Time `json:"jobStartedAt,omitempty"`
	// PausedSince: the member could not be read since then; that time does not count against its
	// attempts.
	// +optional
	PausedSince *metav1.Time `json:"pausedSince,omitempty"`
	// LeaseSince: the seed Lease is held for this rejoin's log restore since then (bounded).
	// +optional
	LeaseSince *metav1.Time `json:"leaseSince,omitempty"`
	// StopID is published with a stop: a hash of the member, the stop's reason, the rung, the
	// positions shown and the time. Only resume-rejoin=<this id> resumes it.
	// +optional
	StopID string `json:"stopID,omitempty"`
	// Stopped / StoppedMessage: the rejoin stopped for a person (e.g. CopyAheadOrDiverged,
	// RestoreChainGap at a RESTORE); nothing more is sent until the replica is SYNCHRONIZED again.
	// +optional
	Stopped string `json:"stopped,omitempty"`
	// +optional
	StoppedMessage string `json:"stoppedMessage,omitempty"`
	// History records each SET ROLE / wait / RESUME attempt with what the PRIMARY reported for the
	// replica afterwards (bounded).
	// +optional
	History []string `json:"history,omitempty"`
	// Restored counts the files of RestoreFiles already restored.
	// +optional
	Restored int32 `json:"restored,omitempty"`
	// +optional
	Attempts int32 `json:"attempts,omitempty"`
	// +optional
	RungStartedAt *metav1.Time `json:"rungStartedAt,omitempty"`
}

// SQLDatabaseGroupStatus is the observed state.
type SQLDatabaseGroupStatus struct {
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// Phase: Pending, Bootstrapping, Seeding, Healthy, Moving, Blocked, Invalid.
	// +optional
	Phase string `json:"phase,omitempty"`
	// Generation is the operator's epoch for this group, bumped (with an optimistic lock) before any
	// role-changing or membership-changing statement.
	// +optional
	Generation int64 `json:"generation,omitempty"`
	// AvailabilityGroupName is recorded once the group is first observed with a PRIMARY (not when
	// CREATE is sent) and used from then on; the spec field can no longer change once it is set.
	// +optional
	AvailabilityGroupName string `json:"availabilityGroupName,omitempty"`
	// BootstrapAvailabilityGroupName is the name CREATE AVAILABILITY GROUP was (or is about to be)
	// sent with, recorded with the bootstrap transition before the statement; from then on the name
	// is fixed even before the group is observed.
	// +optional
	BootstrapAvailabilityGroupName string `json:"bootstrapAvailabilityGroupName,omitempty"`
	// ServiceUID is the UID of the client Service this operator created; an EndpointSlice is written
	// only for that Service.
	// +optional
	ServiceUID string `json:"serviceUID,omitempty"`
	// Primary is the member recorded as primary (the generation holder).
	// +optional
	Primary string `json:"primary,omitempty"`
	// +optional
	PrimaryPod string `json:"primaryPod,omitempty"`
	// EndpointTarget is the address the client EndpointSlice holds ("" = none).
	// +optional
	EndpointTarget string `json:"endpointTarget,omitempty"`
	// +optional
	SequenceNumber string `json:"sequenceNumber,omitempty"`
	// RequiredSynchronizedSecondaries currently in effect on the primary (-1 unknown).
	// +optional
	RequiredSynchronizedSecondaries int32 `json:"requiredSynchronizedSecondaries,omitempty"`
	// +optional
	Replicas []GroupReplicaStatus `json:"replicas,omitempty"`
	// +optional
	Transition *GroupTransition `json:"transition,omitempty"`
	// ResyncCycles counts the remedy cycles per replica (kept after a remedy is cleared): more than
	// the operator's flap limit in its window stops automatic action for that replica.
	// +optional
	ResyncCycles []ReplicaCycles `json:"resyncCycles,omitempty"`
	// ForkLSN is the promoted replica's own last_hardened_lsn read immediately before the operator's
	// last FORCE_FAILOVER: a returned old primary holding log beyond it holds transactions the new
	// primary does not have.
	// +optional
	ForkLSN string `json:"forkLSN,omitempty"`
	// FormerPrimaries (PR #31; kept for compatibility, superseded by primaryHistory): members that
	// were primary; read as "fork unknown" unless primaryHistory records their fork.
	// +optional
	FormerPrimaries []string `json:"formerPrimaries,omitempty"`
	// MemberJoins records when the operator last sent JOIN for each member (the start of its current
	// incarnation in the group), as the member's own SYSUTCDATETIME() read in the pass that sent
	// the JOIN: an automatic seeding row that started before it is not this incarnation's seeding.
	// No entry (the member's time could not be read) means no time filter.
	// +optional
	MemberJoins []MemberJoin `json:"memberJoins,omitempty"`
	// JoinAttempts records failed JOINs per member while they are retried (SQLOP-5): a JOIN that
	// returns an error is not fatal by itself. The member's own view is read again at once and
	// before every retry; a member that reports the group's replica locally is joined (the error is
	// an event) and never gets a second JOIN. Otherwise the JOIN is retried with a bounded backoff;
	// Blocked JoinFailed only after the last attempt. The entry is removed once the member is joined.
	// +optional
	JoinAttempts []JoinAttempt `json:"joinAttempts,omitempty"`
	// SeedingUnclear records members whose seeding reads "unclear" (an open seeding row toward
	// them while one view disagrees or cannot be read): when the current stretch began (wall
	// clock) and whether its hold ended. The seeding slot and the seed Lease are held for such a
	// member for at most 30 minutes per stretch (the rejoin's maximum seed Lease hold), then
	// released and not taken again until a clear reading ends the stretch.
	// +optional
	SeedingUnclear []UnclearSeeding `json:"seedingUnclear,omitempty"`
	// PrimaryHistory records, per member that was primary, the epoch and the position at which it
	// stopped being primary (its fork; "" = unknown): filled at bootstrap / adoption, at a planned
	// move's promotion, at a stale-primary demotion and from observation (a primary change or an epoch
	// rise the operator did not make: fork unknown).
	// +optional
	PrimaryHistory []PrimaryRecord `json:"primaryHistory,omitempty"`
	// PrimaryHistoryKnown is true when primaryHistory covers the group's whole life: set only when
	// this version creates the group, and cleared for good by an unexplained epoch change. False:
	// every member may have been primary, fork unknown.
	// +optional
	PrimaryHistoryKnown bool `json:"primaryHistoryKnown,omitempty"`
	// PrimaryHistoryLost says why and when the history stopped counting as complete: an epoch change
	// other than the operator's own promotion (exactly one epoch, to the member a planned move sent
	// FORCE to), such as a person's failover, possibly and back while the operator was down or a
	// move sat Blocked. primaryHistoryKnown then stays false for this group.
	// +optional
	PrimaryHistoryLost string `json:"primaryHistoryLost,omitempty"`
	// StaleDecisionID is the decision id of the last honoured discard-stale-writes decision, recorded
	// (with staleDecision) in the locked status write before its SET ROLE is sent.
	// +optional
	StaleDecisionID string `json:"staleDecisionID,omitempty"`
	// StaleDecision records the last honoured discard-stale-writes decision: the annotation value,
	// when it was honoured, and the positions.
	// +optional
	StaleDecision string `json:"staleDecision,omitempty"`
	// Resync is the re-synchronization ladder per replica (during a planned move and in normal
	// operation), saved before each statement it sends.
	// +optional
	Resync []ReplicaRemedy `json:"resync,omitempty"`
	// Placement is the recorded placement and the copy change in progress (SQLOP-19). Not written
	// by this operator version.
	// +optional
	Placement *GroupPlacementStatus `json:"placement,omitempty"`
	// Login is the tenant login state (spec.login).
	// +optional
	Login *GroupLoginStatus `json:"login,omitempty"`
	// LastObserved is when every placement member's state was last read successfully.
	// +optional
	LastObserved *metav1.Time `json:"lastObserved,omitempty"`
	// PromotableObservedAt is when the recorded primary last confirmed replicas[].promotable: the
	// last pass that read it as PRIMARY. Automatic failover refuses flags older than its bound.
	// +optional
	PromotableObservedAt *metav1.Time `json:"promotableObservedAt,omitempty"`
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=sqldg
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.status) || ((!has(oldSelf.status.availabilityGroupName) || size(oldSelf.status.availabilityGroupName) == 0) && (!has(oldSelf.status.bootstrapAvailabilityGroupName) || size(oldSelf.status.bootstrapAvailabilityGroupName) == 0)) || (has(self.spec.availabilityGroupName) == has(oldSelf.spec.availabilityGroupName) && (!has(self.spec.availabilityGroupName) || self.spec.availabilityGroupName == oldSelf.spec.availabilityGroupName))",message="spec.availabilityGroupName cannot change once CREATE AVAILABILITY GROUP was attempted (status.bootstrapAvailabilityGroupName or status.availabilityGroupName is set)"
// +kubebuilder:printcolumn:name="Database",type=string,JSONPath=`.spec.databaseName`
// +kubebuilder:printcolumn:name="Primary",type=string,JSONPath=`.status.primary`
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// SQLDatabaseGroup is one availability group protecting one database on the members of an
// SQLInstanceSet, with a selector-less client Service that follows the primary.
type SQLDatabaseGroup struct {
	metav1.TypeMeta `json:",inline"`

	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// +required
	Spec SQLDatabaseGroupSpec `json:"spec"`

	// +optional
	Status SQLDatabaseGroupStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// SQLDatabaseGroupList contains a list of SQLDatabaseGroup.
type SQLDatabaseGroupList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []SQLDatabaseGroup `json:"items"`
}

func init() {
	SchemeBuilder.Register(&SQLDatabaseGroup{}, &SQLDatabaseGroupList{})
}
