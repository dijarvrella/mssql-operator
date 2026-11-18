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
