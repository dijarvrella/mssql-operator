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
	"time"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
)

// Keys, from the API group's key prefix (api/v1alpha1/keys.go); never written as literals.
const (
	// Finalizer keeps a move from disappearing in the middle of a cutover or rollback.
	Finalizer = sqlv1alpha1.KeyPrefix + "move"
	// LabelMove marks the SQLDatabaseGroup and the restore slot Leases a move created.
	LabelMove = sqlv1alpha1.KeyPrefix + "move"
	// AnnotationRetry: a new value lets a step that failed three times be tried again.
	AnnotationRetry = sqlv1alpha1.KeyPrefix + "retry"
	// AnnotationResetChain: a new value clears a recorded chain break and the members' progress, so
	// pre-seed starts again from the newest full backup. It never drops a database: the members'
	// copies must be dropped by hand first (or are restored over only when the move created them).
	AnnotationResetChain = sqlv1alpha1.KeyPrefix + "reset-chain"
	// AnnotationConfirmDelete must equal the move's name to delete it during a cutover or rollback.
	AnnotationConfirmDelete = sqlv1alpha1.AnnotationConfirmDelete
	// annotationRestoreBytes on a restore slot Lease: bytes the restore will allocate (disk budget).
	annotationRestoreBytes = sqlv1alpha1.KeyPrefix + "restore-bytes"
	labelMember            = sqlv1alpha1.LabelMember
	labelSeedSlot          = sqlv1alpha1.LabelSeedSlot
)

// Phases.
const (
	PhasePending         = "Pending"
	PhaseRestoring       = "Restoring"
	PhaseFollowing       = "Following"
	PhaseReadyForCutover = "ReadyForCutover"
	PhaseCuttingOver     = "CuttingOver"
	PhaseCutOver         = "CutOver"
	PhaseRollingBack     = "RollingBack"
	PhaseRolledBack      = "RolledBack"
	PhaseFinalized       = "Finalized"
	PhaseBlocked         = "Blocked"
	PhaseInvalid         = "Invalid"
)

// Member states.
const (
	MemberPending   = "Pending"
	MemberRestoring = "Restoring"
	MemberFollowing = "Following"
	MemberAtTail    = "AtTail"
	MemberRecovered = "Recovered"
	MemberBlocked   = "Blocked"
	// MemberReset: the reset annotation cleared the member's progress; its own copy (if any) is
	// restored over from the newest full once.
	MemberReset = "Reset"
)

// ReasonSourceIdentity: the source no longer is the pinned instance or database.
const ReasonSourceIdentity = "SourceIdentityChanged"

// ReasonOutsideGroup: the cutover stopped after REMOVE without a tail; the source is ONLINE outside
// its availability group with no standby.
const ReasonOutsideGroup = "SourceOutsideGroup"

// ReasonLoginNotPaired: the group has spec.login and its tenant namespace is not paired with the
// group (config/tenant-rbac); ReadyForCutover stays False and the cutover does not stop the tenant.
const ReasonLoginNotPaired = "LoginNotPaired"

// Conditions.
const (
	CondValid           = "Valid"
	CondReadyForCutover = "ReadyForCutover"
	CondBlocked         = "Blocked"
	CondCutover         = "Cutover"
	CondTenantMayStart  = "TenantMayStart"
	CondRollback        = "Rollback"
	// CondVerificationDecision reports a refused acceptance of a verification mismatch.
	CondVerificationDecision = "VerificationDecision"
)

// Cutover steps, in order.
const (
	StepWaitTenantStopped     = "WaitTenantStopped"
	StepCatchUp               = "CatchUp"
	StepCapture               = "Capture"
	StepRemoveFromSourceGroup = "RemoveFromSourceGroup"
	StepTailLogBackup         = "TailLogBackup"
	StepApplyTail             = "ApplyTail"
	StepRecover               = "Recover"
	StepGroup                 = "Group"
	StepFullText              = "FullText"
	StepLogin                 = "Login"
	StepVerify                = "Verify"
	StepPublish               = "Publish"
	StepDone                  = "Done"
)

// Rollback paths and steps.
const (
	PathBeforeTail    = "BeforeTail"
	PathAfterTail     = "AfterTail"
	PathAfterRecovery = "AfterRecovery"

	RStepWaitGroupDeleted   = "WaitGroupDeleted"
	RStepWaitTenantStopped  = "WaitTenantStopped"
	RStepRemoveFromNewGroup = "RemoveFromNewGroup"
	RStepNewTierTail        = "NewTierTail"
	RStepShipBack           = "ShipBack"
	RStepRecoverSource      = "RecoverSource"
	RStepReportOldGroup     = "ReportOldGroup"
	RStepDone               = "Done"
)

const (
	// maxAttempts: a failed statement step is retried this often, then the move is Blocked until
	// the retry annotation changes.
	maxAttempts = 3
	// maxMemberFailures: consecutive failed restores on a member before it is Blocked.
	maxMemberFailures = 5
	// maxDeadlockRetries: consecutive deadlock-victim restores (msg 1205) on a member retried
	// without counting as a failure; beyond it a 1205 counts like any other failure.
	maxDeadlockRetries = 10
	// maxAutoResets: times the move restarts a member from the full by itself after a broken
	// differential or log restore, until a restore continues the chain again.
	maxAutoResets = 3
	// historyEvery is how often the source's backup history is read while following.
	historyEvery = time.Minute
	// historyLimit bounds the log rows of one history read (a week of 15-minute log backups is 672).
	historyLimit = 1000
	// restoreSlotDuration is the validity of a restore slot Lease; renewed every pass.
	restoreSlotDuration = 2 * time.Minute
	// maxJobsPerMember bounds the restore statements running at once on one member over all moves.
	maxJobsPerMember = 4
	// longFloor and floorRate size the bound of a RESTORE or BACKUP: longFloor plus the backup's
	// size at floorRate (a 67 GB full: about 3.9 h; measured seeding ran at 220 MB/s). A stalled
	// statement is cancelled much earlier by the progress watch (tds.go).
	longFloor = 15 * time.Minute
	floorRate = 5 << 20 // bytes per second
	maxBound  = 12 * time.Hour
	// tailBound bounds a tail-log backup and a recovery (at most one log interval of log).
	tailBound = time.Hour
	// statementTimeout bounds the short statements (REMOVE DATABASE, ADD DATABASE, rebuild).
	statementTimeout = 2 * time.Minute
)

// longBound is the time allowed for restoring or backing up bytes.
func longBound(bytes int64) time.Duration {
	return min(maxBound, longFloor+time.Duration(bytes/floorRate)*time.Second)
}
