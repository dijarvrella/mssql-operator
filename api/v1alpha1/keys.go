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

// GroupName is the API group of every kind of this operator and the prefix of every label,
// annotation and finalizer key it writes. It is the only place the group is spelled in Go code
// (the +groupName marker in groupversion_info.go must repeat it as a literal).
const GroupName = "sqlop.digitaldisruptors.tech"

// KeyPrefix starts every label, annotation and finalizer key of the operator.
const KeyPrefix = GroupName + "/"

// Label keys.
const (
	LabelInstanceSet    = KeyPrefix + "instance-set"
	LabelMember         = KeyPrefix + "member"
	LabelRole           = KeyPrefix + "role"
	LabelGroup          = KeyPrefix + "group"
	LabelGroupNamespace = KeyPrefix + "group-namespace"
	LabelSeedSlot       = KeyPrefix + "seed-slot"
	// LabelAGRole is used by the inherited (legacy) availability group controller only.
	LabelAGRole = KeyPrefix + "ag-role"
)

// Annotation keys.
const (
	AnnotationTemplateHash   = KeyPrefix + "template-hash"
	AnnotationConfigHash     = KeyPrefix + "mssql-conf-hash"
	AnnotationConfirmDelete  = KeyPrefix + "confirm-delete"
	AnnotationEndpointFenced = KeyPrefix + "endpoint-fenced"
	AnnotationMovePrimaryTo  = KeyPrefix + "move-primary-to"
	AnnotationMovePrimaryOff = KeyPrefix + "move-primary-off"
	// AnnotationDiscardStaleWrites, set by a person to the decision id the operator publishes with a
	// StaleHoldsBeyondFork (status.transition.staleDecisionID), is the recorded instruction to discard
	// what a returned stale primary hardened beyond the fork (SET ROLE). Any other value is refused.
	AnnotationDiscardStaleWrites = KeyPrefix + "discard-stale-writes"
	// AnnotationResumeRejoin, set by a person to a member's name, resumes that member's stopped rejoin
	// (after the checks its condition names): the restore set is rebuilt from msdb.
	AnnotationResumeRejoin         = KeyPrefix + "resume-rejoin"
	AnnotationRotateLogin          = KeyPrefix + "rotate-login"
	AnnotationLoginSlot            = KeyPrefix + "login-slot"
	AnnotationLoginRotated         = KeyPrefix + "login-rotated"
	AnnotationDisablePreviousLogin = KeyPrefix + "disable-previous-login"
	AnnotationLoginFor             = KeyPrefix + "login-for"
)

// Annotation keys of scale-out (SQLOP-19, docs/design/18-scale-out.md). Accepted by the API; acted
// on only once the instance-set and planner behaviour is built.
const (
	// AnnotationRebalanceNow on a SQLInstanceSet, set by a person to an RFC 3339 time, lets the
	// planner move copies and primaries outside a maintenance window for one hour from that time.
	AnnotationRebalanceNow = KeyPrefix + "rebalance-now"
	// AnnotationPlacementRequest on a SQLDatabaseGroup, written by the planner:
	// <kind>:<from>:<to>:<id>. The group reconciler takes it and records status.placement.change.
	AnnotationPlacementRequest = KeyPrefix + "placement-request"
	// AnnotationAbortCopyMove on a SQLDatabaseGroup, set by a person to the generation of the running
	// copy change, rolls it back (allowed until its Settle step ends).
	AnnotationAbortCopyMove = KeyPrefix + "abort-copy-move"
	// AnnotationInitialMembers on a SQLDatabaseGroup created by a SQLDatabaseMove: the members the
	// move restored onto (comma separated), recorded as the group's placement at bootstrap.
	AnnotationInitialMembers = KeyPrefix + "initial-members"
)

// Condition types of scale-out on SQLInstanceSet (SQLOP-19).
const (
	// ConditionMemberUnschedulable: a member's pod cannot be scheduled; the message is the
	// scheduler's reason.
	ConditionMemberUnschedulable = "MemberUnschedulable"
	// ConditionMembersShareNode: two members run on one node (spread Preferred).
	ConditionMembersShareNode = "MembersShareNode"
	// ConditionLayoutUneven: an Active member's copies or primaries are outside the mean +-1.
	ConditionLayoutUneven = "LayoutUneven"
	// ConditionRebalanceOff: the planner would act but is off (flag, spec, edition), with the reason.
	ConditionRebalanceOff = "RebalanceOff"
	// ConditionScaleOutRecommended: SQLOP-20's capacity rule fired; numbers in the message.
	ConditionScaleOutRecommended = "ScaleOutRecommended"
	// ConditionMemberRemovalRefused: a member was removed from spec.members while it still holds
	// copies or primaries (or before it was drained).
	ConditionMemberRemovalRefused = "MemberRemovalRefused"
)

// Condition types of slow-member detection on SQLInstanceSet (SQLOP-48).
const (
	// ConditionMemberSlow: a member's log disk is slow and commits elsewhere wait for it (reason
	// Slow), or the disks of all members are (reason TierSlow).
	ConditionMemberSlow = "MemberSlow"
	// ConditionCommitPathReduced: copies on some member are in asynchronous commit. SQLDatabaseGroup
	// has a condition of the same name for its own copies.
	ConditionCommitPathReduced = "CommitPathReduced"
)

// ConditionCopyMove on SQLDatabaseGroup reports the group's copy change (SQLOP-19).
const ConditionCopyMove = "CopyMove"

// Finalizers.
const (
	FinalizerInstanceSet = KeyPrefix + "instance-set"
	FinalizerGroup       = KeyPrefix + "group"
	// FinalizerAG is used by the inherited (legacy) availability group controller only.
	FinalizerAG = KeyPrefix + "ag-finalizer"
)

// EndpointSliceManager is the endpointslice.kubernetes.io/managed-by value of the operator's
// EndpointSlices.
const EndpointSliceManager = GroupName

// LeaderElectionID is the manager's leader-election lock name.
const LeaderElectionID = "mssql-operator." + GroupName
