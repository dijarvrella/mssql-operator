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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// MoveSource names the source. The address, the credential and the pinned server certificate
// come from the operator's allowlist of source endpoints (flag --move-sources-file, a file only
// cluster admins control), never from the move object: whoever may create a move can only pick an
// endpoint an admin listed. Immutable once the source's identity is recorded (first read).
type MoveSource struct {
	// Endpoint is the name of an entry of the operator's source allowlist.
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$`
	Endpoint string `json:"endpoint"`
	// AvailabilityGroup the source database belongs to (OMS_AG); empty when it is in none. At cutover
	// the database is removed from it on the source primary (behind allowSourceTailLogBackup).
	// +kubebuilder:validation:Pattern=`^[A-Za-z_][A-Za-z0-9_-]{0,127}$`
	// +optional
	AvailabilityGroup string `json:"availabilityGroup,omitempty"`
}

// MoveBackupSpec is where the source's backups are and where the tail-log backup goes.
type MoveBackupSpec struct {
	// URLPrefix: an S3 URL prefix (s3://host/bucket/path/), restored with FROM URL using the server
	// credential the instance set already holds (spec.backupCredential), or an absolute directory
	// shared by the source and the members (FROM DISK). Every backup of the chain must lie under it;
	// a backup elsewhere is a chain break.
	// +kubebuilder:validation:Pattern=`^(s3://[^\s']+|/[^\s']*)$`
	URLPrefix string `json:"urlPrefix"`
	// HistoryDays bounds the source history read (msdb.dbo.backupset rows finished in the last N
	// days, index on backup_finish_date). Must cover the newest full backup.
	// +kubebuilder:default=15
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=60
	// +optional
	HistoryDays int32 `json:"historyDays,omitempty"`
}

// MoveGroupSpec is the target SQLDatabaseGroup. With create=true (default) the move creates it at
// cutover, after the database is recovered on the preferred primary (bootstrap Adopt, seeding
// Manual: the other members join their restored copies without seeding). With create=false the
// group must exist with the same instance set, database, preferred primary, Adopt and Manual.
type MoveGroupSpec struct {
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	Name string `json:"name"`
	// +kubebuilder:default=true
	// +optional
	Create *bool `json:"create,omitempty"`
	// Members that are pre-seeded and hold a replica (2 or 3 Enterprise, exactly 2 Standard).
	// Empty means every member of the instance set.
	// +kubebuilder:validation:MaxItems=3
	// +optional
	Members []string `json:"members,omitempty"`
	// PreferredPrimary is the member the database is recovered on.
	// +kubebuilder:validation:MinLength=1
	PreferredPrimary string `json:"preferredPrimary"`
	// +kubebuilder:validation:Pattern=`^[A-Za-z_][A-Za-z0-9_]{0,99}$`
	// +optional
	AvailabilityGroupName string `json:"availabilityGroupName,omitempty"`
	// +optional
	RequiredSynchronizedSecondaries *int32 `json:"requiredSynchronizedSecondaries,omitempty"`
	// +optional
	Service GroupServiceSpec `json:"service,omitempty"`
	// Login of the tenant (design section 6); the group writes the tenant Secret.
	// +optional
	Login *GroupLoginSpec `json:"login,omitempty"`
}

// MoveCutoverSpec is the person's instruction for the stop. The controller never starts a cutover
// by itself.
// +kubebuilder:validation:XValidation:rule="!has(self.requested) || !self.requested || (has(self.windowStart) && has(self.windowEnd) && has(self.requestedBy) && size(self.requestedBy) > 0)",message="a cutover request needs windowStart, windowEnd and requestedBy"
// +kubebuilder:validation:XValidation:rule="!has(self.windowStart) || !has(self.windowEnd) || self.windowStart < self.windowEnd",message="windowStart must be before windowEnd"
type MoveCutoverSpec struct {
	// Requested starts the cutover, inside the planned window only.
	// +optional
	Requested bool `json:"requested,omitempty"`
	// WindowStart and WindowEnd: the planned stop. The cutover starts only inside it; once the
	// first source statement has run it is finished even after WindowEnd.
	// +optional
	WindowStart *metav1.Time `json:"windowStart,omitempty"`
	// +optional
	WindowEnd *metav1.Time `json:"windowEnd,omitempty"`
	// RequestedBy records who decided the stop.
	// +kubebuilder:validation:MaxLength=200
	// +optional
	RequestedBy string `json:"requestedBy,omitempty"`
	// TenantStopped is the marker set by the migration tooling or a person once every tenant
	// workload is scaled to zero. The move does not stop the tenant; it waits for this marker and
	// then refuses to continue while the source still shows sessions in the database.
	// +optional
	TenantStopped bool `json:"tenantStopped,omitempty"`
	// MaxLagSeconds is the lag bound: every member must be at most this far behind the source's
	// last log backup (backup finish times) for the cutover to start.
	// +kubebuilder:default=1200
	// +kubebuilder:validation:Minimum=0
	// +optional
	MaxLagSeconds int32 `json:"maxLagSeconds,omitempty"`
	// AcceptVerificationMismatch is a person's recorded decision to go on although the row counts of
	// the new copy differ from the reference read with the tail (the alternative is a rollback). It
	// is honoured only while the move shows VerificationFailed.
	// +optional
	AcceptVerificationMismatch *MoveDecision `json:"acceptVerificationMismatch,omitempty"`
	// GroupReadyTimeoutSeconds bounds the wait for the new group to be Healthy and Protected before
	// the move reports GroupNotReady (it never acts on the timeout by itself).
	// +kubebuilder:default=900
	// +kubebuilder:validation:Minimum=60
	// +optional
	GroupReadyTimeoutSeconds int32 `json:"groupReadyTimeoutSeconds,omitempty"`
}

// MoveDecision is a person's recorded decision about one observed verification mismatch.
type MoveDecision struct {
	// MismatchID must quote status.verification.mismatchID of the mismatch being accepted.
	// +kubebuilder:validation:MinLength=1
	MismatchID string `json:"mismatchID"`
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=200
	By string `json:"by"`
	// +kubebuilder:validation:MinLength=10
	// +kubebuilder:validation:MaxLength=1000
	Reason string `json:"reason"`
}

// MoveLostMember is a person's statement that a member's copy is gone for good.
type MoveLostMember struct {
	// +kubebuilder:validation:MinLength=1
	Member string `json:"member"`
	// StateID must quote status.wayBackObservations[].stateID when the member can be read (its
	// copy exists in a state the move cannot prove harmless): the statement then answers that
	// observation only, and a changed state needs a new statement. Not needed for a member that
	// cannot be read.
	// +optional
	StateID string `json:"stateID,omitempty"`
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=200
	By string `json:"by"`
	// +kubebuilder:validation:MinLength=10
	// +kubebuilder:validation:MaxLength=1000
	Reason string `json:"reason"`
	// PodPreventedFromRestarting is the person's statement that the member's pod cannot start
	// again (for example its node is cordoned and drained and nothing else matches the member's
	// nodeSelector). Required in every statement. For a member that cannot be read the statement is
	// honoured only when the operator sees no pod, sees the member's StatefulSet scaled to 0, or this
	// is true: the member's StatefulSet starts a lost pod again by itself.
	PodPreventedFromRestarting bool `json:"podPreventedFromRestarting"`
}

// MoveRollbackSpec is the person's instruction to go back to the old tier.
type MoveRollbackSpec struct {
	// +optional
	Requested bool `json:"requested,omitempty"`
	// AllowSourceRecovery permits the statements that make the source copy writable again (RESTORE
	// LOG / RESTORE DATABASE ... WITH RECOVERY and ALTER AVAILABILITY GROUP ... ADD DATABASE on the
	// source primary). Without it the rollback stops before the first of them.
	// +optional
	AllowSourceRecovery bool `json:"allowSourceRecovery,omitempty"`
	// +kubebuilder:validation:MaxLength=500
	// +optional
	Reason string `json:"reason,omitempty"`
	// LostMembers are a person's recorded statements that a member's copy is destroyed or will never
	// be started again, so that any write only it held is given up. Honoured only for a member the
	// operator currently observes unreadable, and only when a RECOVER was recorded (otherwise no
	// member can hold a writable copy and unreadable members do not block).
	// +kubebuilder:validation:MaxItems=3
	// +optional
	LostMembers []MoveLostMember `json:"lostMembers,omitempty"`
	// LostMemberMinUnreadableSeconds: a statement for a member that cannot be read is honoured only
	// after the member has been unreadable, without a readable observation in between, for at least
	// this long.
	// +kubebuilder:default=300
	// +kubebuilder:validation:Minimum=60
	// +kubebuilder:validation:Maximum=86400
	// +optional
	LostMemberMinUnreadableSeconds int32 `json:"lostMemberMinUnreadableSeconds,omitempty"`
	// NewTierBackupURLPrefix is where the new tier's log backups since the cutover are (the backup
	// job of the groups); they are shipped back to the source in a rollback after recovery. The
	// source must hold a credential for it. Defaults to backup.urlPrefix.
	// +kubebuilder:validation:Pattern=`^(s3://[^\s']+|/[^\s']*)$`
	// +optional
	NewTierBackupURLPrefix string `json:"newTierBackupURLPrefix,omitempty"`
}

// MoveVerificationSpec selects the tables whose row counts are compared at cutover. Only metadata
// is read (sys.dm_db_partition_stats), on the source in the same pass as the tail-log backup and
// on the recovered copy: no table is scanned on the shared primary.
type MoveVerificationSpec struct {
	// Tables (schema.table) compared; empty means the sampleTables largest user tables by rows.
	// +kubebuilder:validation:MaxItems=50
	// +optional
	Tables []string `json:"tables,omitempty"`
	// +kubebuilder:default=20
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=100
	// +optional
	SampleTables int32 `json:"sampleTables,omitempty"`
}

// FullTextRebuild selects the full-text step of the cutover.
// +kubebuilder:validation:Enum=Auto;Always;Never
type FullTextRebuild string

const (
	// FullTextAuto probes every catalog with a CONTAINS query and rebuilds those that fail.
	FullTextAuto FullTextRebuild = "Auto"
	// FullTextAlways rebuilds every catalog.
	FullTextAlways FullTextRebuild = "Always"
	// FullTextNever skips the step.
	FullTextNever FullTextRebuild = "Never"
)

// SQLDatabaseMoveSpec moves one database from the old tier into an SQLDatabaseGroup.
// +kubebuilder:validation:XValidation:rule="self.instanceSet == oldSelf.instanceSet",message="instanceSet is immutable"
// +kubebuilder:validation:XValidation:rule="self.databaseName == oldSelf.databaseName",message="databaseName is immutable"
// +kubebuilder:validation:XValidation:rule="self.group.name == oldSelf.group.name",message="group.name is immutable"
// +kubebuilder:validation:XValidation:rule="self.backup.urlPrefix == oldSelf.backup.urlPrefix",message="backup.urlPrefix is immutable"
// +kubebuilder:validation:XValidation:rule="!has(self.finalize) || !self.finalize || !has(self.rollback) || !has(self.rollback.requested) || !self.rollback.requested",message="finalize and rollback.requested are exclusive"
type SQLDatabaseMoveSpec struct {
	// InstanceSet (same namespace) whose members receive the database.
	// +kubebuilder:validation:MinLength=1
	InstanceSet string `json:"instanceSet"`
	// DatabaseName on the source; the new copies have the same name.
	// +kubebuilder:validation:Pattern=`^[A-Za-z0-9_][A-Za-z0-9_.-]{0,100}$`
	DatabaseName string         `json:"databaseName"`
	Source       MoveSource     `json:"source"`
	Backup       MoveBackupSpec `json:"backup"`
	Group        MoveGroupSpec  `json:"group"`
	// PreSeed starts (true) or pauses (false) restoring and following the source's backups on the
	// members. Nothing on the source changes during pre-seed; it is only read.
	// +optional
	PreSeed bool `json:"preSeed,omitempty"`
	// +optional
	Cutover MoveCutoverSpec `json:"cutover,omitempty"`
	// AllowSourceTailLogBackup permits the statements of the cutover that change the source:
	// ALTER AVAILABILITY GROUP <source group> REMOVE DATABASE and BACKUP LOG ... WITH NORECOVERY on
	// the source primary. Without it no statement that changes the source is ever sent.
	// +optional
	AllowSourceTailLogBackup bool `json:"allowSourceTailLogBackup,omitempty"`
	// +optional
	Rollback MoveRollbackSpec `json:"rollback,omitempty"`
	// Finalize marks the move complete (only after a cutover or a rollback). Nothing is dropped; the
	// status lists what a person may now clean up.
	// +optional
	Finalize bool `json:"finalize,omitempty"`
	// +kubebuilder:default=Auto
	// +optional
	FullTextRebuild FullTextRebuild `json:"fullTextRebuild,omitempty"`
	// MinFreeGiB is kept free on a member's volume after a full restore's data and log files.
	// +kubebuilder:default=5
	// +kubebuilder:validation:Minimum=0
	// +optional
	MinFreeGiB int32 `json:"minFreeGiB,omitempty"`
	// +optional
	Verification MoveVerificationSpec `json:"verification,omitempty"`
}

// MoveBackupRef identifies one backup of the chain (no secrets: device names and LSNs).
type MoveBackupRef struct {
	// Type: D (full), I (differential), L (log).
	Type string `json:"type"`
	// +optional
	Devices []string `json:"devices,omitempty"`
	// +optional
	FirstLSN string `json:"firstLSN,omitempty"`
	// +optional
	LastLSN string `json:"lastLSN,omitempty"`
	// Finished is the backup's finish time (UTC, from the source).
	// +optional
	Finished *metav1.Time `json:"finished,omitempty"`
	// +optional
	Bytes int64 `json:"bytes,omitempty"`
}

// MoveMemberStatus is the pre-seed state of one member.
type MoveMemberStatus struct {
	Member string `json:"member"`
	// State: Pending, Restoring, Following, AtTail, Recovered, Blocked.
	// +optional
	State string `json:"state,omitempty"`
	// DatabaseState as the member reports it (RESTORING, ONLINE, absent).
	// +optional
	DatabaseState string `json:"databaseState,omitempty"`
	// RestoreStartedAt is the member's own clock (UTC) when the move checked that no database of the
	// name existed and started the full restore. A copy created after it is the move's own.
	// +optional
	RestoreStartedAt *metav1.Time `json:"restoreStartedAt,omitempty"`
	// ChainStartedAt is the member's clock when the current chain's full restore started; the
	// restore history is read from this time on.
	// +optional
	ChainStartedAt *metav1.Time `json:"chainStartedAt,omitempty"`
	// LastApplied is the newest backup restored on the member (from its msdb restore history).
	// +optional
	LastApplied *MoveBackupRef `json:"lastApplied,omitempty"`
	// LagSeconds: source's last log backup finish minus the last applied backup's finish.
	// +optional
	LagSeconds int64 `json:"lagSeconds,omitempty"`
	// PendingBackups and PendingBytes still to apply (as far as the bounded history read shows).
	// +optional
	PendingBackups int32 `json:"pendingBackups,omitempty"`
	// +optional
	PendingBytes int64 `json:"pendingBytes,omitempty"`
	// ExpectedCatchUpSeconds from PendingBytes and the restore rate measured on this member.
	// +optional
	ExpectedCatchUpSeconds int64 `json:"expectedCatchUpSeconds,omitempty"`
	// RestoreBytesPerSecond measured from the move's own restores on this member.
	// +optional
	RestoreBytesPerSecond int64 `json:"restoreBytesPerSecond,omitempty"`
	// Running describes the restore in progress ("" = none).
	// +optional
	Running string `json:"running,omitempty"`
	// +optional
	RunningSince *metav1.Time `json:"runningSince,omitempty"`
	// Failures counts consecutive failed restores (reset by success).
	// +optional
	Failures int32 `json:"failures,omitempty"`
	// Deadlocks counts consecutive restores chosen as a deadlock victim (msg 1205). They are
	// retried without counting as Failures, up to a cap (reset by success).
	// +optional
	Deadlocks int32 `json:"deadlocks,omitempty"`
	// AutoResets counts the times the move restarted this member from the full backup by itself,
	// after a differential or log restore left its own copy in a state the next one cannot continue
	// (msg 3136 and the like). Capped; cleared by a later restore that continues the chain and by
	// the retry and reset-chain annotations.
	// +optional
	AutoResets int32 `json:"autoResets,omitempty"`
	// RestartFromFull: the member's chain was reset (by the move after a broken restore, or by the
	// reset-chain annotation) and its next restore is the full; the restores its copy holds are
	// never continued. Cleared when the full restore is sent.
	// +optional
	RestartFromFull bool `json:"restartFromFull,omitempty"`
	// FirstError is the error of the first failed restore of the current run of failures, and
	// LastError that of the newest; both are cleared by a successful restore.
	// +optional
	FirstError string `json:"firstError,omitempty"`
	// +optional
	LastError string `json:"lastError,omitempty"`
	// Sending is the backup the restore in flight restores (set before it is sent).
	// +optional
	Sending *MoveBackupRef `json:"sending,omitempty"`
	// RestoresConfirmed and RestoreDigest describe every restore of the current chain this move
	// sent and saw succeed, in order (a digest of type, first and last LSN of each): the member's
	// restore history since chainStartedAt must match it exactly for the "never recovered" proof.
	// +optional
	RestoresConfirmed int32 `json:"restoresConfirmed,omitempty"`
	// +optional
	RestoreDigest string `json:"restoreDigest,omitempty"`
	// CopyIdentity is the identity of the copy this chain's restores built, read on the member after
	// its full restore: a dropped and re-restored copy has another (round 7).
	// +optional
	CopyIdentity *MoveCopyIdentity `json:"copyIdentity,omitempty"`
	// +optional
	Message string `json:"message,omitempty"`
}

// MoveCopyIdentity identifies one database copy on an instance.
type MoveCopyIdentity struct {
	// DatabaseID is sys.databases.database_id.
	DatabaseID int32 `json:"databaseID"`
	// Created is sys.databases.create_date in UTC, to the millisecond.
	Created string `json:"created"`
	// DatabaseGUID is sys.database_recovery_status.database_guid ("" when not readable).
	// +optional
	DatabaseGUID string `json:"databaseGUID,omitempty"`
}

// MoveTableCheck is one verified table.
type MoveTableCheck struct {
	Table string `json:"table"`
	// SourceRows from sys.dm_db_partition_stats on the source (metadata, no scan).
	// +optional
	SourceRows int64 `json:"sourceRows"`
	// +optional
	TargetRows *int64 `json:"targetRows,omitempty"`
	// +optional
	Match bool `json:"match,omitempty"`
}

// MoveVerificationStatus is the data and login check of the cutover.
type MoveVerificationStatus struct {
	// CapturedAt: counts read on the source (tenant stopped, no sessions) before the tail backup.
	// +optional
	CapturedAt *metav1.Time `json:"capturedAt,omitempty"`
	// MismatchID identifies the observed mismatch (hash of the differing tables and counts and the
	// time it was observed); an acceptance must quote it.
	// +optional
	MismatchID string `json:"mismatchID,omitempty"`
	// +optional
	MismatchAt *metav1.Time `json:"mismatchAt,omitempty"`
	// RefusedAcceptances are mismatch ids quoted by acceptances that did not match the observed
	// mismatch; they are never honoured.
	// +optional
	RefusedAcceptances []string `json:"refusedAcceptances,omitempty"`
	// Reference says how the source counts were read (in the tail's own batch, or the fallback read
	// in the same pass just before it).
	// +optional
	Reference string `json:"reference,omitempty"`
	// +optional
	CheckedAt *metav1.Time `json:"checkedAt,omitempty"`
	// +optional
	Tables []MoveTableCheck `json:"tables,omitempty"`
	// +optional
	DataMatch bool `json:"dataMatch,omitempty"`
	// LoginTest is the result of connecting as the tenant login to the new primary.
	// +optional
	LoginTest string `json:"loginTest,omitempty"`
	// +optional
	FullTextRebuilt []string `json:"fullTextRebuilt,omitempty"`
	// +optional
	FullTextChecked []string `json:"fullTextChecked,omitempty"`
}

// MoveCutoverStatus records the stop step by step (each step is recorded before it runs).
type MoveCutoverStatus struct {
	// Step last started: Gate, WaitTenantStopped, CatchUp, Capture, RemoveFromSourceGroup,
	// TailLogBackup, ApplyTail, Recover, Group, FullText, Login, Verify, Publish, Done.
	// +optional
	Step string `json:"step,omitempty"`
	// +optional
	StepStartedAt *metav1.Time `json:"stepStartedAt,omitempty"`
	// Attempts of the current step that failed (statements are retried at most 3 times, then the
	// move is Blocked until the retry annotation changes).
	// +optional
	Attempts int32 `json:"attempts,omitempty"`
	// +optional
	RequestedBy string `json:"requestedBy,omitempty"`
	// +optional
	WindowStart *metav1.Time `json:"windowStart,omitempty"`
	// +optional
	WindowEnd *metav1.Time `json:"windowEnd,omitempty"`
	// +optional
	StartedAt *metav1.Time `json:"startedAt,omitempty"`
	// TenantStoppedAt: the marker was seen and the source showed no session in the database.
	// +optional
	TenantStoppedAt *metav1.Time `json:"tenantStoppedAt,omitempty"`
	// PreferredPrimary and Members are recorded when the cutover starts and used from then on (the
	// spec fields are immutable from then on as well).
	// +optional
	PreferredPrimary string `json:"preferredPrimary,omitempty"`
	// +optional
	Members []string `json:"members,omitempty"`
	// RemoveSentAt is recorded before REMOVE DATABASE is sent; only then may "the database is in no
	// group" be read as "already removed".
	// +optional
	RemoveSentAt *metav1.Time `json:"removeSentAt,omitempty"`
	// TailClockFrom restarts the alarm clock of the tail after a retry (default: RemoveSentAt).
	// +optional
	TailClockFrom *metav1.Time `json:"tailClockFrom,omitempty"`
	// HaltedAt: the cutover stopped after REMOVE without a tail (alarm, window over, failures). The
	// source is ONLINE outside its group; nothing more is sent until the retry annotation changes.
	// The move never adds the database back by itself.
	// +optional
	HaltedAt *metav1.Time `json:"haltedAt,omitempty"`
	// VerificationAcceptedBy and VerificationAcceptedReason record a person's decision to accept a
	// verification mismatch (spec.cutover.acceptVerificationMismatch).
	// +optional
	VerificationAcceptedBy string `json:"verificationAcceptedBy,omitempty"`
	// +optional
	VerificationAcceptedReason string `json:"verificationAcceptedReason,omitempty"`
	// OutsideGroupSeconds: time the source database spent ONLINE outside its group (REMOVE to tail).
	// +optional
	OutsideGroupSeconds int64 `json:"outsideGroupSeconds,omitempty"`
	// RecoverSentTo is the one member RESTORE ... WITH RECOVERY was (or is about to be) sent to,
	// recorded with a locked write before the statement. No other member is ever recovered.
	// +optional
	RecoverSentTo string `json:"recoverSentTo,omitempty"`
	// +optional
	RecoverSentAt *metav1.Time `json:"recoverSentAt,omitempty"`
	// RemovedFromSourceGroupAt: ALTER AVAILABILITY GROUP ... REMOVE DATABASE ran on the source.
	// +optional
	RemovedFromSourceGroupAt *metav1.Time `json:"removedFromSourceGroupAt,omitempty"`
	// TailURL is the device of the tail-log backup attempt in progress (recorded before it runs).
	// +optional
	TailURL string `json:"tailURL,omitempty"`
	// +optional
	TailAttempt int32 `json:"tailAttempt,omitempty"`
	// Tail is the tail-log backup as recorded in the source's msdb.
	// +optional
	Tail *MoveBackupRef `json:"tail,omitempty"`
	// StoppedAt: the tail-log backup finished; from here the source copy is RESTORING.
	// +optional
	StoppedAt *metav1.Time `json:"stoppedAt,omitempty"`
	// +optional
	TailAppliedAt *metav1.Time `json:"tailAppliedAt,omitempty"`
	// RecoveredAt: RESTORE ... WITH RECOVERY on the preferred primary; from here the new copy is the
	// only writable one.
	// +optional
	RecoveredAt *metav1.Time `json:"recoveredAt,omitempty"`
	// GroupCreated: the move created the SQLDatabaseGroup (it never deletes it).
	// +optional
	GroupCreated bool `json:"groupCreated,omitempty"`
	// +optional
	GroupReadyAt *metav1.Time `json:"groupReadyAt,omitempty"`
	// +optional
	VerifiedAt *metav1.Time `json:"verifiedAt,omitempty"`
	// PublishedAt: the group's client address points at the new primary and every check passed.
	// +optional
	PublishedAt *metav1.Time `json:"publishedAt,omitempty"`
	// +optional
	PublishedAddress string `json:"publishedAddress,omitempty"`
	// WriteOutageSeconds = PublishedAt - StoppedAt (SQL side of the stop; the tenant's own stop and
	// start come on top).
	// +optional
	WriteOutageSeconds int64 `json:"writeOutageSeconds,omitempty"`
}

// MoveRollbackStatus records the way back.
type MoveRollbackStatus struct {
	// Path: BeforeTail (source never stopped), AfterTail (source RESTORING, new copy not recovered),
	// AfterRecovery (new copy was writable: its log is shipped back).
	// +optional
	Path string `json:"path,omitempty"`
	// +optional
	Step string `json:"step,omitempty"`
	// +optional
	StartedAt *metav1.Time `json:"startedAt,omitempty"`
	// +optional
	Attempts int32 `json:"attempts,omitempty"`
	// NewTierPrimary is the member that held the writable new copy when the rollback started.
	// +optional
	NewTierPrimary string `json:"newTierPrimary,omitempty"`
	// NewTierTailURL: device of the tail-log backup taken WITH NORECOVERY on the new primary.
	// +optional
	NewTierTailURL string `json:"newTierTailURL,omitempty"`
	// +optional
	NewTierTail *MoveBackupRef `json:"newTierTail,omitempty"`
	// +optional
	NewTierStoppedAt *metav1.Time `json:"newTierStoppedAt,omitempty"`
	// SourceAt is the last backup applied to the source copy during the rollback.
	// +optional
	SourceAt *MoveBackupRef `json:"sourceAt,omitempty"`
	// +optional
	SourceRecoveredAt *metav1.Time `json:"sourceRecoveredAt,omitempty"`
	// OldGroupReport is what the rejoin of the old group will meet (REQUIRED, seeding modes, the
	// old secondaries' copies), read at the end of the way back. The move never adds the database
	// back to the old group: a person does (runbook 8.14).
	// +optional
	OldGroupReport string `json:"oldGroupReport,omitempty"`
	// LostMembers are the members a person declared lost that this rollback honoured.
	// +optional
	LostMembers []string `json:"lostMembers,omitempty"`
	// HardenedReadings are the positions the members of the new group reported hardened
	// (sys.dm_hadr_database_replica_states.last_hardened_lsn of their own replica), read by this
	// move while they were still in the group, immediately before its own REMOVE on the primary.
	// Recorded in the operator's record before the REMOVE is sent.
	// +optional
	HardenedReadings []MoveHardenedReading `json:"hardenedReadings,omitempty"`
	// NewGroupRemoval is this move's own REMOVE DATABASE on the new primary.
	// +optional
	NewGroupRemoval *MoveGroupRemoval `json:"newGroupRemoval,omitempty"`
	// GroupFormerPrimaries are the members the new group's status listed as former primaries
	// (primaryHistory, formerPrimaries) while the way back waited for its deletion; their hardened
	// readings prove nothing.
	// +optional
	GroupFormerPrimaries []string `json:"groupFormerPrimaries,omitempty"`
	// +optional
	CompletedAt *metav1.Time `json:"completedAt,omitempty"`
}

// MoveHardenedReading is one member's hardened position as this move read it in the group.
type MoveHardenedReading struct {
	Member string `json:"member"`
	Group  string `json:"group"`
	// Role of the member's replica at the reading (SECONDARY expected).
	Role string      `json:"role"`
	LSN  string      `json:"lsn"`
	At   metav1.Time `json:"at"`
	// PrimarySync and PrimarySuspended are the member's replica as the primary showed it at the
	// reading (sys.dm_hadr_database_replica_states on the primary); the reading proves nothing
	// unless SYNCHRONIZED and not suspended.
	// +optional
	PrimarySync string `json:"primarySync,omitempty"`
	// +optional
	PrimarySuspended bool `json:"primarySuspended,omitempty"`
}

// MoveGroupRemoval is the move's own ALTER AVAILABILITY GROUP ... REMOVE DATABASE on the new primary.
type MoveGroupRemoval struct {
	Group   string      `json:"group"`
	Primary string      `json:"primary"`
	SentAt  metav1.Time `json:"sentAt"`
	// +optional
	DoneAt *metav1.Time `json:"doneAt,omitempty"`
	// DoneInferred: the operator stopped between the REMOVE and its "done" record; DoneAt is the
	// later observation of the database out of the group ("inferred after restart").
	// +optional
	DoneInferred bool `json:"doneInferred,omitempty"`
}

// MoveReadableObservation is a member as the way back last read it.
type MoveReadableObservation struct {
	StateID string `json:"stateID"`
	// +optional
	State string `json:"state,omitempty"`
	// +optional
	Group string `json:"group,omitempty"`
	// +optional
	Role string `json:"role,omitempty"`
	// +optional
	Position string `json:"position,omitempty"`
	// +optional
	Detail string      `json:"detail,omitempty"`
	At     metav1.Time `json:"at"`
}

// MoveLostDeclaration is a statement for a member that could not be read, as the move saw it.
type MoveLostDeclaration struct {
	By     string `json:"by"`
	Reason string `json:"reason"`
	// +optional
	PodPreventedFromRestarting bool `json:"podPreventedFromRestarting,omitempty"`
	// Fingerprint identifies the statement's content; a changed statement is a new one.
	Fingerprint string `json:"fingerprint"`
	// SeenAt is when the move first saw this statement (the declaration's time).
	SeenAt metav1.Time `json:"seenAt"`
	// HonouredAt is when its conditions held (unreadable long enough, pod not running).
	// +optional
	HonouredAt *metav1.Time `json:"honouredAt,omitempty"`
	// PodSeen is what the operator saw of the member's pod when it honoured the statement.
	// +optional
	PodSeen string `json:"podSeen,omitempty"`
	// LastReadable is the member's last readable observation when the statement was honoured.
	// +optional
	LastReadable *MoveReadableObservation `json:"lastReadable,omitempty"`
	// LapsedAt: the member answered again before the source was recovered; the statement no
	// longer counts, and a new (changed) statement is needed.
	// +optional
	LapsedAt *metav1.Time `json:"lapsedAt,omitempty"`
}

// MoveWayBackMember is what the way back keeps per member between passes.
type MoveWayBackMember struct {
	Member string `json:"member"`
	// LastReadable is the last observation in which the member answered; it is never overwritten
	// by an unreadable one.
	// +optional
	LastReadable *MoveReadableObservation `json:"lastReadable,omitempty"`
	// UnreadableSince: the member has not answered since then, without a break ("" = readable).
	// +optional
	UnreadableSince *metav1.Time `json:"unreadableSince,omitempty"`
	// NoPodSince: the member's pod has been absent at every observation since then.
	// +optional
	NoPodSince *metav1.Time `json:"noPodSince,omitempty"`
	// +optional
	Declaration *MoveLostDeclaration `json:"declaration,omitempty"`
}

// MoveSourceIdentity identifies the source instance and database.
type MoveSourceIdentity struct {
	// Endpoint is the allowlist entry and Address its host:port, as pinned.
	Endpoint string `json:"endpoint"`
	Address  string `json:"address"`
	// Server is @@SERVERNAME; BrokerGUID the service_broker_guid of msdb (unique per installation).
	Server     string `json:"server"`
	BrokerGUID string `json:"brokerGUID"`
	// FamilyGUID of the database (sys.database_recovery_status).
	FamilyGUID string `json:"familyGUID"`
	// GroupName and GroupID of the availability group the database was in ("" = none).
	// +optional
	GroupName string `json:"groupName,omitempty"`
	// +optional
	GroupID string `json:"groupID,omitempty"`
	// GroupDatabaseID is the database\'s group_database_id in that group.
	// +optional
	GroupDatabaseID string      `json:"groupDatabaseID,omitempty"`
	PinnedAt        metav1.Time `json:"pinnedAt"`
}

// MoveMemberObservation is one member as the way back saw it.
type MoveMemberObservation struct {
	Member string `json:"member"`
	// Readable: the instance answered.
	Readable bool `json:"readable"`
	// +optional
	State string `json:"state,omitempty"`
	// +optional
	Group string `json:"group,omitempty"`
	// +optional
	Role string `json:"role,omitempty"`
	// Position is the highest LSN the instance reported for its copy.
	// +optional
	Position string `json:"position,omitempty"`
	// StateID identifies this observation; a lost-member statement for a readable member quotes it.
	// +optional
	StateID string `json:"stateID,omitempty"`
	// Proof says why the member holds nothing beyond what was shipped ("" = not proven).
	// +optional
	Proof string `json:"proof,omitempty"`
	// +optional
	Detail string `json:"detail,omitempty"`
}

// SQLDatabaseMoveStatus is the observed state.
type SQLDatabaseMoveStatus struct {
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// Phase: Pending, Restoring, Following, ReadyForCutover, CuttingOver, CutOver, RollingBack,
	// RolledBack, Finalized, Blocked, Invalid.
	// +optional
	Phase string `json:"phase,omitempty"`
	// SourceFamilyGUID identifies the source database's backup family; every backup applied must
	// carry it.
	// +optional
	SourceFamilyGUID string `json:"sourceFamilyGUID,omitempty"`
	// SourceServer is @@SERVERNAME of the source primary as last read.
	// +optional
	SourceServer string `json:"sourceServer,omitempty"`
	// SourceIdentity is pinned at the first read of the source; every source statement re-checks it
	// in its own batch and refuses on any difference.
	// +optional
	SourceIdentity *MoveSourceIdentity `json:"sourceIdentity,omitempty"`
	// WayBackObservations are the members as the last pass of the way back saw them, with the
	// proof (or why there is none) that each holds nothing beyond what was shipped to the source.
	// +optional
	WayBackObservations []MoveMemberObservation `json:"wayBackObservations,omitempty"`
	// WayBackMembers keep per member the last readable observation, since when it cannot be read,
	// and a lost-member statement made while it could not be read.
	// +optional
	WayBackMembers []MoveWayBackMember `json:"wayBackMembers,omitempty"`
	// MembersSeenWithCopy are the members on which this move has seen a copy of the database (its
	// own restores or a later observation). Kept in the operator's record; a member listed here
	// that later reports no copy is not proven (detached files are invisible to SQL Server).
	// +optional
	MembersSeenWithCopy []string `json:"membersSeenWithCopy,omitempty"`
	// CutoverAttempt counts the cutover attempts that ended without touching the source; the
	// operator's record compares against the current attempt.
	// +optional
	CutoverAttempt int32 `json:"cutoverAttempt,omitempty"`
	// AbortedWindowStart: a cutover in this window was aborted after REMOVE (the database was
	// re-added); a new cutover needs a new window.
	// +optional
	AbortedWindowStart *metav1.Time `json:"abortedWindowStart,omitempty"`
	// +optional
	SourceDatabaseState string `json:"sourceDatabaseState,omitempty"`
	// +optional
	SourceSessions int32 `json:"sourceSessions,omitempty"`
	// SourceLastLogBackup is the newest log backup in the source's history.
	// +optional
	SourceLastLogBackup *MoveBackupRef `json:"sourceLastLogBackup,omitempty"`
	// +optional
	HistoryReadAt *metav1.Time `json:"historyReadAt,omitempty"`
	// Full and Differential are the base of the restore chain.
	// +optional
	Full *MoveBackupRef `json:"full,omitempty"`
	// +optional
	Differential *MoveBackupRef `json:"differential,omitempty"`
	// ChainBreak, once set, stops pre-seed until a person resets it (annotation
	// sqlop.digitaldisruptors.tech/reset-chain).
	// +optional
	ChainBreak string `json:"chainBreak,omitempty"`
	// +optional
	ResetToken string `json:"resetToken,omitempty"`
	// RetryToken is the value of the retry annotation last honoured (resets failure counters).
	// +optional
	RetryToken string `json:"retryToken,omitempty"`
	// +optional
	Members []MoveMemberStatus `json:"members,omitempty"`
	// +optional
	Cutover *MoveCutoverStatus `json:"cutover,omitempty"`
	// +optional
	Verification *MoveVerificationStatus `json:"verification,omitempty"`
	// +optional
	Rollback *MoveRollbackStatus `json:"rollback,omitempty"`
	// FinalizedAt and Cleanup: what a person may clean up by hand (nothing is dropped).
	// +optional
	FinalizedAt *metav1.Time `json:"finalizedAt,omitempty"`
	// +optional
	Cleanup []string `json:"cleanup,omitempty"`
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=sqlmove
// +kubebuilder:printcolumn:name="Database",type=string,JSONPath=`.spec.databaseName`
// +kubebuilder:printcolumn:name="Group",type=string,JSONPath=`.spec.group.name`
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Step",type=string,JSONPath=`.status.cutover.step`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.status) || !has(oldSelf.status.sourceIdentity) || (self.spec.source.endpoint == oldSelf.spec.source.endpoint && has(self.spec.source.availabilityGroup) == has(oldSelf.spec.source.availabilityGroup) && (!has(self.spec.source.availabilityGroup) || self.spec.source.availabilityGroup == oldSelf.spec.source.availabilityGroup))",message="spec.source cannot change once the source's identity is recorded"
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.status) || !has(oldSelf.status.cutover) || (self.spec.group.preferredPrimary == oldSelf.spec.group.preferredPrimary && has(self.spec.group.members) == has(oldSelf.spec.group.members) && (!has(self.spec.group.members) || self.spec.group.members == oldSelf.spec.group.members))",message="spec.group.preferredPrimary and members cannot change once the cutover has started"

// SQLDatabaseMove moves one database from the old tier (OMS_AG) into an SQLDatabaseGroup:
// pre-seed from the source's backups, a cutover only on a person's instruction, and a way back.
type SQLDatabaseMove struct {
	metav1.TypeMeta `json:",inline"`
	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`
	// +required
	Spec SQLDatabaseMoveSpec `json:"spec"`
	// +optional
	Status SQLDatabaseMoveStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// SQLDatabaseMoveList contains a list of SQLDatabaseMove.
type SQLDatabaseMoveList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []SQLDatabaseMove `json:"items"`
}

func init() {
	SchemeBuilder.Register(&SQLDatabaseMove{}, &SQLDatabaseMoveList{})
}
