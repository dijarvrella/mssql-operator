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
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// SQLEdition selects the SQL Server edition (MSSQL_PID) and the operator mode.
// Enterprise editions run advanced availability groups with three replicas (the default and
// production mode); Standard editions run basic availability groups with two replicas.
// +kubebuilder:validation:Enum=EnterpriseCore;EnterpriseDeveloper;Standard;StandardDeveloper
type SQLEdition string

const (
	EditionEnterpriseCore      SQLEdition = "EnterpriseCore"
	EditionEnterpriseDeveloper SQLEdition = "EnterpriseDeveloper"
	EditionStandard            SQLEdition = "Standard"
	EditionStandardDeveloper   SQLEdition = "StandardDeveloper"
)

// IsStandard reports whether the edition runs basic (two-replica) availability groups.
func (e SQLEdition) IsStandard() bool {
	return e == EditionStandard || e == EditionStandardDeveloper
}

// InstanceSetMember is one SQL Server instance of the set.
type InstanceSetMember struct {
	// Name of the member (a, b, c, d, ...). Permanent: it is part of the pod, PVC and replica names.
	// A removed member's name is never used again (status.removedMembers).
	// +kubebuilder:validation:Pattern=`^[a-z]([a-z0-9]{0,7})$`
	// +kubebuilder:validation:MaxLength=8
	Name string `json:"name"`

	// NodeSelector of this member's pod. Without spec.placement it is required and pins the member
	// to its own node, for example {sqlop.digitaldisruptors.tech/member: a}. With spec.placement it is
	// optional and merged over spec.placement.nodeSelector (the member's keys win).
	// +kubebuilder:validation:MinProperties=1
	// +optional
	NodeSelector map[string]string `json:"nodeSelector,omitempty"`

	// Drain asks the operator to move every primary and every copy off this member
	// (docs/design/18-scale-out.md section 7); a drained member may then be removed from the list.
	// +optional
	Drain bool `json:"drain,omitempty"`

	// Resources overrides spec.resources for this member's SQL container. The member's effective
	// resources are this block when it is set (as a whole, not field by field), else spec.resources.
	// Changing it restarts only this member, through the staged rollout.
	// +optional
	Resources *corev1.ResourceRequirements `json:"resources,omitempty"`

	// Memory overrides spec.memory for this member (memory.memorylimitmb in its mssql.conf and its
	// sp_configure 'max server memory (MB)'). The member's effective memory is this block when it is
	// set (as a whole), else spec.memory. A memoryLimitMB change restarts only this member.
	// +optional
	Memory *InstanceMemorySpec `json:"memory,omitempty"`
}

// InstanceMemorySpec sets the memory SQL Server sees and uses. Only a value SQL Server itself cannot
// start with is refused (decided 2026-11-23, OQ-06/OQ-08): memoryLimitMB below 2048 and
// maxServerMemoryMB below 1024. Everything else is taken as given. Below the recommended margins
// (a container memory limit set and >= memoryLimitMB + 4096 MiB, maxServerMemoryMB <=
// memoryLimitMB - 8192) the set is accepted with condition SizingBelowRecommended=True.
type InstanceMemorySpec struct {
	// MemoryLimitMB is written to mssql.conf as memory.memorylimitmb (what SQL Server treats as
	// physical memory). SQL Server needs at least 2048. A container memory limit at least 4096 MiB
	// above it is recommended, not required.
	// +kubebuilder:validation:Minimum=2048
	MemoryLimitMB int64 `json:"memoryLimitMB"`

	// MaxServerMemoryMB is applied with sp_configure 'max server memory (MB)'. At least 1024;
	// memoryLimitMB - 8192 or less is recommended (above memoryLimitMB, SQL Server caps it).
	// +kubebuilder:validation:Minimum=1024
	MaxServerMemoryMB int64 `json:"maxServerMemoryMB"`
}

// InstanceSQLConfig holds sp_configure values applied on every member.
type InstanceSQLConfig struct {
	// +optional
	// +kubebuilder:validation:Minimum=0
	MaxDegreeOfParallelism *int32 `json:"maxDegreeOfParallelism,omitempty"`
	// +optional
	// +kubebuilder:validation:Minimum=0
	CostThresholdForParallelism *int32 `json:"costThresholdForParallelism,omitempty"`
	// +optional
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=1
	AgentXPs *int32 `json:"agentXPs,omitempty"`
}

// InstanceStorageSpec describes each member's data volume.
type InstanceStorageSpec struct {
	// +optional
	StorageClassName *string `json:"storageClassName,omitempty"`
	// Size of each member's data volume. Grow-only.
	Size resource.Quantity `json:"size"`
	// ReclaimPolicy applied to the bound PersistentVolumes. Only Retain is accepted: the operator never
	// sets a live data volume to Delete. Releasing volumes is a manual step.
	// +kubebuilder:validation:Enum=Retain
	// +kubebuilder:default=Retain
	// +optional
	ReclaimPolicy corev1.PersistentVolumeReclaimPolicy `json:"reclaimPolicy,omitempty"`
}

// InstanceEndpointSpec configures the database mirroring endpoint shared by all groups.
// +kubebuilder:validation:XValidation:rule="self.port == oldSelf.port",message="endpoint port is immutable"
type InstanceEndpointSpec struct {
	// +kubebuilder:default=5022
	// +kubebuilder:validation:Minimum=1024
	// +kubebuilder:validation:Maximum=65535
	// +optional
	Port int32 `json:"port,omitempty"`
	// CertificateValidity of each member's endpoint certificate.
	// +kubebuilder:default="8760h"
	// +optional
	CertificateValidity metav1.Duration `json:"certificateValidity,omitempty"`
}

// BackupCredentialSpec creates the BACKUP/RESTORE TO URL credential on every member.
type BackupCredentialSpec struct {
	// URL is the credential name, for example s3://host/bucket.
	// +kubebuilder:validation:Pattern=`^s3://[^\s']+$`
	URL string `json:"url"`
	// SecretRef names a Secret with keys AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY.
	SecretRef corev1.LocalObjectReference `json:"secretRef"`
}

// ServerLoginSpec is a non-tenant login kept identical on every member (reconciled in SQLOP-7).
type ServerLoginSpec struct {
	Name string `json:"name"`
	// SecretRef holds the password (key "password").
	SecretRef corev1.LocalObjectReference `json:"secretRef"`
	// +optional
	ServerPermissions []string `json:"serverPermissions,omitempty"`
}

// FailoverSpec holds detection and fencing settings (used by SQLOP-6).
type FailoverSpec struct {
	// +kubebuilder:default=true
	// +optional
	Automatic *bool `json:"automatic,omitempty"`
	// +kubebuilder:default=2
	// +optional
	ProbeIntervalSeconds int32 `json:"probeIntervalSeconds,omitempty"`
	// +kubebuilder:default=3
	// +optional
	ProbeFailureThreshold int32 `json:"probeFailureThreshold,omitempty"`
	// SessionTimeoutSeconds is the SESSION_TIMEOUT of every replica of every group on this set:
	// how long a replica waits for a ping from its partner before it treats the connection as
	// failed. A synchronous-commit primary holds commits for about this long when a secondary
	// disappears. Set at CREATE / ADD REPLICA and corrected on the primary (MODIFY REPLICA) when
	// sys.availability_replicas.session_timeout differs. SQL Server's minimum is 5 and its default
	// 10; Microsoft advises 10 or more. The maximum of 600 is the operator's own bound.
	// +kubebuilder:default=10
	// +kubebuilder:validation:Minimum=5
	// +kubebuilder:validation:Maximum=600
	// +optional
	SessionTimeoutSeconds int32 `json:"sessionTimeoutSeconds,omitempty"`
	// +kubebuilder:default=8
	// +optional
	MaxParallelRoleChanges int32 `json:"maxParallelRoleChanges,omitempty"`
	// PlannedMoves allows the operator to move a primary to another synchronized replica with the
	// planned sequence (OFFLINE on the old primary, FORCE_FAILOVER on the target, SET ROLE =
	// SECONDARY, RESUME): for a member restart or an explicit move request. Off by default because
	// that sequence is unverified on EXTERNAL groups (design tests T01, T03). Without it a member
	// that holds primaries is never restarted by the operator.
	// +optional
	PlannedMoves bool `json:"plannedMoves,omitempty"`
}

// SeedingSpec bounds automatic seeding.
type SeedingSpec struct {
	// MaxConcurrentPerInstance is the number of databases seeded at the same time onto one member.
	// +kubebuilder:default=2
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=5
	// +optional
	MaxConcurrentPerInstance int32 `json:"maxConcurrentPerInstance,omitempty"`
}

// MaintenanceWindow is a weekly time range in which primaries may be moved automatically.
type MaintenanceWindow struct {
	// +kubebuilder:validation:MinItems=1
	Days []string `json:"days"`
	// Start in HH:MM.
	// +kubebuilder:validation:Pattern=`^([01][0-9]|2[0-3]):[0-5][0-9]$`
	Start string `json:"start"`
	// End in HH:MM; must be after Start (windows do not cross midnight).
	// +kubebuilder:validation:Pattern=`^([01][0-9]|2[0-3]):[0-5][0-9]$`
	End string `json:"end"`
	// +kubebuilder:default=UTC
	// +optional
	TimeZone string `json:"timeZone,omitempty"`
}

// MaintenanceSpec lists the windows for automatic primary and copy moves.
type MaintenanceSpec struct {
	// +optional
	Windows []MaintenanceWindow `json:"windows,omitempty"`
	// MaxPrimaryMovesPerWindow bounds the planner's primary moves in one window.
	// +kubebuilder:default=30
	// +kubebuilder:validation:Minimum=0
	// +optional
	MaxPrimaryMovesPerWindow *int32 `json:"maxPrimaryMovesPerWindow,omitempty"`
	// MaxCopyMovesPerWindow bounds the planner's copy moves in one window.
	// +kubebuilder:default=100
	// +kubebuilder:validation:Minimum=0
	// +optional
	MaxCopyMovesPerWindow *int32 `json:"maxCopyMovesPerWindow,omitempty"`
}

// PlacementSpread says how members are spread over nodes.
// +kubebuilder:validation:Enum=OnePerNode;Preferred
type PlacementSpread string

const (
	// SpreadOnePerNode never puts two members of the set on one node (required pod anti-affinity).
	// The default and the production setting.
	SpreadOnePerNode PlacementSpread = "OnePerNode"
	// SpreadPreferred lets two members share a node when no other node has room (preferred pod
	// anti-affinity); reported with condition MembersShareNode. For dev clusters.
	SpreadPreferred PlacementSpread = "Preferred"
)

// InstanceSetPlacement puts the members on a pool of nodes instead of pinning each to a named node
// (docs/design/18-scale-out.md section 3). Members may be in any pool whose nodes match the
// selector; the operator only keeps one member per node (OnePerNode).
type InstanceSetPlacement struct {
	// NodeSelector that every SQL node pool carries, for example {workload: sql-ag}.
	// +kubebuilder:validation:MinProperties=1
	NodeSelector map[string]string `json:"nodeSelector"`
	// Tolerations of the member pods; when empty, spec.tolerations is used.
	// +optional
	Tolerations []corev1.Toleration `json:"tolerations,omitempty"`
	// Spread of the members over nodes.
	// +kubebuilder:default=OnePerNode
	// +optional
	Spread PlacementSpread `json:"spread,omitempty"`
}

// RebalanceSpec configures the planner that keeps copies and primaries even over the members
// (docs/design/18-scale-out.md section 6). It acts only when enabled here and the operator runs
// with --allow-copy-moves; primary moves also need the planned-move switches. Moves run inside
// spec.maintenance.windows or on the rebalance-now annotation.
type RebalanceSpec struct {
	// Enabled switches the planner on for this set.
	// +optional
	Enabled bool `json:"enabled,omitempty"`
	// MaxConcurrentMoves is the number of copy changes and planned moves open in the set at once.
	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=4
	// +optional
	MaxConcurrentMoves int32 `json:"maxConcurrentMoves,omitempty"`
	// SettleSeconds a new copy must stay SYNCHRONIZED before the old copy is removed.
	// +kubebuilder:default=30
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=600
	// +optional
	SettleSeconds *int32 `json:"settleSeconds,omitempty"`
	// MaxDataVolumePercent: a member whose data volume is fuller than this never receives a copy.
	// +kubebuilder:default=75
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=100
	// +optional
	MaxDataVolumePercent int32 `json:"maxDataVolumePercent,omitempty"`
	// MaxCopiesPerMember: a member holding this many copies never receives another.
	// +kubebuilder:default=100
	// +kubebuilder:validation:Minimum=1
	// +optional
	MaxCopiesPerMember int32 `json:"maxCopiesPerMember,omitempty"`
}

// ScaleOutSpec bounds scale-out (SQLOP-20 decides when to recommend or add a member).
type ScaleOutSpec struct {
	// MaxMembers is the most members the set may have.
	// +kubebuilder:default=16
	// +kubebuilder:validation:Minimum=2
	// +kubebuilder:validation:Maximum=16
	// +optional
	MaxMembers int32 `json:"maxMembers,omitempty"`
}

// SlowMemberSpec configures the detection of a member whose disk is slow while the others' are not
// (SQLOP-48). Detection only: the operator reports and changes nothing in SQL Server.
type SlowMemberSpec struct {
	// Detection: Report = judge every member once a minute and write status.memberHealth, the
	// conditions MemberSlow and CommitPathReduced, events and metrics. Needs the operator flag
	// --slow-member-detection.
	// +kubebuilder:validation:Enum=Off;Report
	// +kubebuilder:default=Off
	// +optional
	Detection string `json:"detection,omitempty"`
	// LogWriteFloorMs: a log write faster than this is never slow, whatever the other members do.
	// +kubebuilder:default=4
	// +kubebuilder:validation:Minimum=1
	// +optional
	LogWriteFloorMs int32 `json:"logWriteFloorMs,omitempty"`
	// PeerRatio: slow is at least this many times the median of the other members.
	// +kubebuilder:default=3
	// +kubebuilder:validation:Minimum=2
	// +optional
	PeerRatio int32 `json:"peerRatio,omitempty"`
	// CommitWaitMs: commits on a member wait for other members from this average HADR_SYNC_COMMIT wait.
	// +kubebuilder:default=50
	// +kubebuilder:validation:Minimum=1
	// +optional
	CommitWaitMs int32 `json:"commitWaitMs,omitempty"`
	// SlowWindows of the last five one-minute windows must be slow before the member is Slow.
	// +kubebuilder:default=4
	// +kubebuilder:validation:Minimum=3
	// +kubebuilder:validation:Maximum=5
	// +optional
	SlowWindows int32 `json:"slowWindows,omitempty"`
	// HealthyFor is how long a member that was Slow stays Recovering.
	// +kubebuilder:default="30m"
	// +optional
	HealthyFor *metav1.Duration `json:"healthyFor,omitempty"`
	// BusyRatio: a member that writes more than this many times the median of the others is Busy, not
	// slow, unless its latency is further from theirs than its work is.
	// +kubebuilder:default=2
	// +kubebuilder:validation:Minimum=1
	// +optional
	BusyRatio int32 `json:"busyRatio,omitempty"`
	// TierLogWriteMs: when every member needs at least this much per log write, the whole tier is slow
	// and no member is singled out. SQL Server's own log write latency, not the node's disk latency.
	// The stall rule uses it too: a member's short stall is not recorded while every other member is
	// at or above it. A value at or below ordinary latency (about 1.5 ms) therefore turns stall
	// reports off.
	// +kubebuilder:default=5
	// +kubebuilder:validation:Minimum=1
	// +optional
	TierLogWriteMs int32 `json:"tierLogWriteMs,omitempty"`
}

// SlowMemberSpec detection modes.
const (
	SlowMemberDetectionOff    = "Off"
	SlowMemberDetectionReport = "Report"
)

// NetworkClient is one allowed source of client connections on 1433.
type NetworkClient struct {
	Name string `json:"name"`
	// +optional
	NamespaceSelector *metav1.LabelSelector `json:"namespaceSelector,omitempty"`
	// +optional
	PodSelector *metav1.LabelSelector `json:"podSelector,omitempty"`
}

// BackupEgressSpec allows the SQL pods to reach the backup endpoint (BACKUP/RESTORE TO URL).
type BackupEgressSpec struct {
	// CIDRs allowed on Port, e.g. the provider's object storage range.
	// +optional
	CIDRs []string `json:"cidrs,omitempty"`
	// Hostnames resolved by the operator; every address seen in the last 24 h is allowed as /32.
	// +optional
	Hostnames []string `json:"hostnames,omitempty"`
	// +kubebuilder:default=443
	// +optional
	Port int32 `json:"port,omitempty"`
}

// InstanceNetworkSpec drives the generated NetworkPolicies.
type InstanceNetworkSpec struct {
	// Disabled removes the operator's two NetworkPolicies for this set (only objects it labelled) and
	// stops generating them. The pods are then not isolated. Meant as an incident switch; the
	// condition NetworkPolicyApplied=False/Disabled and a Warning event record it.
	// +optional
	Disabled bool `json:"disabled,omitempty"`
	// Clients allowed to connect on 1433, in addition to the operator and the set's jobs.
	// +optional
	Clients []NetworkClient `json:"clients,omitempty"`
	// +optional
	BackupEgress *BackupEgressSpec `json:"backupEgress,omitempty"`
}

// SQLInstanceSetSpec defines the desired state of SQLInstanceSet.
// +kubebuilder:validation:XValidation:rule="self.edition == oldSelf.edition",message="edition is immutable: create a new set and move the databases"
// +kubebuilder:validation:XValidation:rule="!has(self.scaleOut) || !has(self.scaleOut.maxMembers) || self.scaleOut.maxMembers >= size(self.members)",message="spec.scaleOut.maxMembers is below the number of members"
type SQLInstanceSetSpec struct {
	// Edition (MSSQL_PID). EnterpriseCore is the production default.
	// +kubebuilder:default=EnterpriseCore
	// +optional
	Edition SQLEdition `json:"edition,omitempty"`

	// ProductKeySecretRef optionally holds a product key (key "productKey"); when set it is
	// passed as MSSQL_PID instead of the edition name.
	// +optional
	ProductKeySecretRef *corev1.LocalObjectReference `json:"productKeySecretRef,omitempty"`

	// AcceptEULA must be true.
	// +kubebuilder:validation:XValidation:rule="self == true",message="acceptEula must be true"
	AcceptEULA bool `json:"acceptEula"`

	// Image by digest.
	// +kubebuilder:validation:Pattern=`^[^\s@]+@sha256:[a-f0-9]{64}$`
	Image string `json:"image"`

	// +optional
	ImagePullSecrets []corev1.LocalObjectReference `json:"imagePullSecrets,omitempty"`

	// SAPasswordSecretRef is the sa password, used by the operator only.
	SAPasswordSecretRef corev1.SecretKeySelector `json:"saPasswordSecretRef"`

	// Members: 2 to 16. A member is added by appending it; it is removed only after it was drained,
	// and its name is never used again. The controller enforces both from status (CEL cannot see it).
	// +kubebuilder:validation:MinItems=2
	// +kubebuilder:validation:MaxItems=16
	// +kubebuilder:validation:XValidation:rule="self.all(m, self.exists_one(n, n.name == m.name))",message="member names must be unique"
	Members []InstanceSetMember `json:"members"`

	// Placement puts the members on a pool of nodes (selector, tolerations, spread). Unset: every
	// member is pinned by its own nodeSelector and spec.tolerations apply, as before SQLOP-19.
	// +optional
	Placement *InstanceSetPlacement `json:"placement,omitempty"`

	// Tolerations of the member pods (spec.placement.tolerations replaces them when set).
	// +optional
	Tolerations []corev1.Toleration `json:"tolerations,omitempty"`

	// Resources of the SQL container: the default of every member (spec.members[].resources
	// overrides it per member). limits.memory is required. A request above its limit is refused;
	// requests equal to limits (Guaranteed QoS) are recommended, not required: Burstable members
	// are accepted with condition SizingBelowRecommended=True.
	Resources corev1.ResourceRequirements `json:"resources"`

	// Memory of SQL Server: the default of every member
	// (spec.members[].memory overrides it per member).
	Memory InstanceMemorySpec `json:"memory"`

	// +optional
	SQLConfig InstanceSQLConfig `json:"sqlConfig,omitempty"`

	// MSSQLConf holds extra mssql.conf entries as "section.key": "value".
	// hadr.hadrenabled and memory.memorylimitmb are set by the operator.
	// +optional
	MSSQLConf map[string]string `json:"mssqlConf,omitempty"`

	Storage InstanceStorageSpec `json:"storage"`

	// Endpoint is always present (defaulted), so its immutability rule applies even when it was
	// omitted at creation.
	// +kubebuilder:default={port:5022,certificateValidity:"8760h"}
	// +optional
	Endpoint InstanceEndpointSpec `json:"endpoint"`

	// +optional
	BackupCredential *BackupCredentialSpec `json:"backupCredential,omitempty"`

	// RejoinBackupDisk is a directory every member can read and write (a shared volume), used for
	// the operator's COPY_ONLY log backups of a copy-preserving rejoin when spec.backupCredential is
	// not set (CI and test sets). Production uses the backup URL.
	// +kubebuilder:validation:Pattern=`^/[A-Za-z0-9_./-]+$`
	// +optional
	RejoinBackupDisk string `json:"rejoinBackupDisk,omitempty"`

	// ServerLogins are reconciled in SQLOP-7 (accepted and stored, not acted on yet).
	// +optional
	ServerLogins []ServerLoginSpec `json:"serverLogins,omitempty"`

	// +optional
	Failover FailoverSpec `json:"failover,omitempty"`

	// +optional
	Maintenance MaintenanceSpec `json:"maintenance,omitempty"`

	// +optional
	Seeding SeedingSpec `json:"seeding,omitempty"`

	// Rebalance configures the planner that spreads copies and primaries evenly (SQLOP-19).
	// +optional
	Rebalance *RebalanceSpec `json:"rebalance,omitempty"`

	// ScaleOut bounds the number of members (SQLOP-20).
	// +optional
	ScaleOut *ScaleOutSpec `json:"scaleOut,omitempty"`

	// SlowMember configures the detection of a member with a slow disk (SQLOP-48). Unset: off.
	// +optional
	SlowMember *SlowMemberSpec `json:"slowMember,omitempty"`

	// +optional
	Network InstanceNetworkSpec `json:"network,omitempty"`

	// ResourceGovernor, when set, is installed and kept identical on every member (SQLOP-14,
	// docs/design/15-resource-governor.md). Unset: the operator does not touch Resource Governor.
	// +optional
	ResourceGovernor *ResourceGovernorSpec `json:"resourceGovernor,omitempty"`
}

// ResourcePoolSpec is one resource pool. Percent values are of all schedulers / of the query
// workspace memory, as in CREATE RESOURCE POOL.
type ResourcePoolSpec struct {
	// +kubebuilder:validation:Pattern=`^rgp_[a-z0-9_]{1,60}$`
	Name string `json:"name"`
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=100
	// +optional
	MinCPUPercent int32 `json:"minCPUPercent,omitempty"`
	// +kubebuilder:default=100
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=100
	// +optional
	MaxCPUPercent int32 `json:"maxCPUPercent,omitempty"`
	// CapCPUPercent is the hard ceiling (applies only with stages.capCPU).
	// +kubebuilder:default=100
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=100
	// +optional
	CapCPUPercent int32 `json:"capCPUPercent,omitempty"`
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=100
	// +optional
	MinMemoryPercent int32 `json:"minMemoryPercent,omitempty"`
	// +kubebuilder:default=100
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=100
	// +optional
	MaxMemoryPercent int32 `json:"maxMemoryPercent,omitempty"`
}

// ResourceClassSpec is a class of tenants (tier): where their workload groups live and the
// per-group limits of the per-query and requests-at-once stages.
type ResourceClassSpec struct {
	// +kubebuilder:validation:Pattern=`^[a-z][a-z0-9-]{0,30}$`
	// +kubebuilder:validation:MaxLength=31
	Name string `json:"name"`
	// Pool shared by every group of the class (a name from pools).
	// +optional
	Pool string `json:"pool,omitempty"`
	// OwnPool gives every group of the class its own pool rgp_<login name> with these limits
	// (large tenants). Exactly one of pool and ownPool.
	// +optional
	OwnPool *ResourcePoolSpec `json:"ownPool,omitempty"`
	// MaxDOP per request (stage perQueryLimits; 0 = the server setting). Never above the server's
	// max degree of parallelism unless allowRaiseAboveServerMaxDOP.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=64
	// +optional
	MaxDOP int32 `json:"maxDOP,omitempty"`
	// RequestMaxMemoryGrantPercent (stage perQueryLimits; 0 = default 25).
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=100
	// +optional
	RequestMaxMemoryGrantPercent int32 `json:"requestMaxMemoryGrantPercent,omitempty"`
	// GroupMaxRequests (stage requestsAtOnce; 0 = unlimited).
	// +kubebuilder:validation:Minimum=0
	// +optional
	GroupMaxRequests int32 `json:"groupMaxRequests,omitempty"`
}

// ResourceGovernorStages switches each limit stage independently. All off = labels only.
type ResourceGovernorStages struct {
	// +optional
	CapCPU bool `json:"capCPU,omitempty"`
	// +optional
	PerQueryLimits bool `json:"perQueryLimits,omitempty"`
	// +optional
	RequestsAtOnce bool `json:"requestsAtOnce,omitempty"`
}

// ResourceGovernorSpec is the Resource Governor configuration of every member.
// +kubebuilder:validation:XValidation:rule="self.classes.exists(c, c.name == self.defaultClass)",message="defaultClass must name a class"
type ResourceGovernorSpec struct {
	// Enabled false runs ALTER RESOURCE GOVERNOR DISABLE on every member (objects are kept).
	Enabled bool `json:"enabled"`
	// EnforceEnabled re-enables a member a person disabled by hand. Off (default): such a member is
	// reported (condition ResourceGovernorDrift) and nothing is changed on it.
	// +optional
	EnforceEnabled bool `json:"enforceEnabled,omitempty"`
	// +optional
	Stages ResourceGovernorStages `json:"stages,omitempty"`
	// +kubebuilder:validation:MaxItems=40
	// +optional
	Pools []ResourcePoolSpec `json:"pools,omitempty"`
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=10
	Classes []ResourceClassSpec `json:"classes"`
	// DefaultClass for groups that name none.
	// +kubebuilder:validation:MaxLength=31
	DefaultClass string `json:"defaultClass"`
	// +optional
	AllowRaiseAboveServerMaxDOP bool `json:"allowRaiseAboveServerMaxDOP,omitempty"`
	// MaxLoginMillis: after installing on a member, a login that takes longer (or fails) rolls that
	// member back.
	// +kubebuilder:default=2000
	// +kubebuilder:validation:Minimum=100
	// +optional
	MaxLoginMillis int32 `json:"maxLoginMillis,omitempty"`
	// RemoteDAC enables "remote admin connections" on every member and opens port 1434 to the
	// operator, so a rollback can also go through the dedicated admin connection. Off by default:
	// the rollback uses a session the operator opened before the change.
	// +optional
	RemoteDAC bool `json:"remoteDAC,omitempty"`
	// DropLeftoverPools drops a pool rgp_* that the spec no longer wants once it has no workload
	// group (and so no session). Off by default: leftovers are only reported.
	// +optional
	DropLeftoverPools bool `json:"dropLeftoverPools,omitempty"`
}

// ResourceGovernorPoolRecord is a pool of a recorded configuration.
type ResourceGovernorPoolRecord struct {
	Name      string `json:"name"`
	MinCPU    int32  `json:"minCPU"`
	MaxCPU    int32  `json:"maxCPU"`
	CapCPU    int32  `json:"capCPU"`
	MinMemory int32  `json:"minMemory"`
	MaxMemory int32  `json:"maxMemory"`
}

// ResourceGovernorGroupRecord is a workload group of a recorded configuration.
type ResourceGovernorGroupRecord struct {
	Name             string `json:"name"`
	Pool             string `json:"pool"`
	MaxDOP           int32  `json:"maxDOP"`
	RequestMaxMemory int32  `json:"requestMaxMemory"`
	MaxRequests      int32  `json:"maxRequests"`
}

// ResourceGovernorConfigRecord is a whole configuration as rendered for every member.
type ResourceGovernorConfigRecord struct {
	Fingerprint string `json:"fingerprint"`
	Enabled     bool   `json:"enabled"`
	Classifier  string `json:"classifier"`
	// +optional
	Pools []ResourceGovernorPoolRecord `json:"pools,omitempty"`
	// +optional
	Groups []ResourceGovernorGroupRecord `json:"groups,omitempty"`
}

// ResourceGovernorMemberStatus is one member's Resource Governor state.
type ResourceGovernorMemberStatus struct {
	Name string `json:"name"`
	// State: Applied, Pending, RolledBack, DisabledByHand, Unreadable, Refused.
	State string `json:"state"`
	// Fingerprint of the observed configuration (pools, groups, enabled, classifier version).
	// +optional
	Fingerprint string `json:"fingerprint,omitempty"`
	// +optional
	Enabled bool `json:"enabled,omitempty"`
	// +optional
	ClassifierVersion string `json:"classifierVersion,omitempty"`
	// LoginMillis: mean login time measured after the last change on this member.
	// +optional
	LoginMillis int32 `json:"loginMillis,omitempty"`
	// +optional
	Message string `json:"message,omitempty"`
	// +optional
	ChangedAt *metav1.Time `json:"changedAt,omitempty"`
	// LeftoverPools are pools rgp_* the spec no longer wants that have no workload group.
	// +optional
	LeftoverPools []string `json:"leftoverPools,omitempty"`
	// ClassifierChanges counts the classifier installs/replacements on this member for
	// ClassifierChangesFor (spec fingerprint / operator classifier version); after one, the
	// classifier is not changed again on this member until either changes.
	// +optional
	ClassifierChanges int32 `json:"classifierChanges,omitempty"`
	// +optional
	ClassifierChangesFor string `json:"classifierChangesFor,omitempty"`
}

// ResourceGovernorStatus is the Resource Governor state of the set.
type ResourceGovernorStatus struct {
	// DesiredFingerprint is what every member must report.
	// +optional
	DesiredFingerprint string `json:"desiredFingerprint,omitempty"`
	// +optional
	ClassifierVersion string `json:"classifierVersion,omitempty"`
	// FailedFingerprint: the desired configuration that was rolled back on a member; it is not
	// tried again (on any member) until the spec changes.
	// +optional
	FailedFingerprint string `json:"failedFingerprint,omitempty"`
	// FailureMessage says why FailedFingerprint failed and on which member.
	// +optional
	FailureMessage string `json:"failureMessage,omitempty"`
	// LastGood is the last configuration that was applied on ALL members; after a failure the
	// members return to it so the tier is consistent again.
	// +optional
	LastGood *ResourceGovernorConfigRecord `json:"lastGood,omitempty"`
	// RestoreFailed: returning to LastGood failed too; every member is then disabled (consistent off).
	// +optional
	RestoreFailed bool `json:"restoreFailed,omitempty"`
	// FailedClassifierChange: the failed change installed or replaced the classifier, so the
	// operator's current classifier itself failed its proof; the restore target is then "off".
	// +optional
	FailedClassifierChange bool `json:"failedClassifierChange,omitempty"`
	// OffByOperator: the operator itself switched the tier off after a failure (no last good
	// configuration, a failed restore, or a failed classifier) and every member reports Resource
	// Governor disabled. Joins and bootstraps proceed meanwhile; tenants run without limits.
	// +optional
	OffByOperator bool `json:"offByOperator,omitempty"`
	// RolledBackMembers were disabled by the operator's own rollback (not by hand).
	// +optional
	RolledBackMembers []string `json:"rolledBackMembers,omitempty"`
	// +optional
	Members []ResourceGovernorMemberStatus `json:"members,omitempty"`
}

// MemberStatus is the observed state of one member.
type MemberStatus struct {
	Name string `json:"name"`
	// +optional
	Pod string `json:"pod,omitempty"`
	// +optional
	Node string `json:"node,omitempty"`
	// +optional
	PodIP string `json:"podIP,omitempty"`
	// +optional
	Image string `json:"image,omitempty"`
	// Ready is the pod's Ready condition.
	// +optional
	Ready bool `json:"ready,omitempty"`
	// Reachable means the operator's last SQL probe over TDS succeeded.
	// +optional
	Reachable bool `json:"reachable,omitempty"`
	// UpToDate means the pod runs the StatefulSet's current revision.
	// +optional
	UpToDate bool `json:"upToDate,omitempty"`
	// Configured means instance-level configuration (endpoint, certificates, sp_configure,
	// credential) was applied after the pod's last start.
	// +optional
	Configured bool `json:"configured,omitempty"`
	// Primaries is the number of availability groups for which this member is primary
	// (-1 when unknown).
	// +optional
	Primaries int32 `json:"primaries,omitempty"`
	// +optional
	LastProbe *metav1.Time `json:"lastProbe,omitempty"`
	// +optional
	ConsecutiveProbeFailures int32 `json:"consecutiveProbeFailures,omitempty"`
	// +optional
	EndpointCertificateThumbprint string `json:"endpointCertificateThumbprint,omitempty"`
	// +optional
	EndpointCertificateNotAfter *metav1.Time `json:"endpointCertificateNotAfter,omitempty"`
	// +optional
	Draining bool `json:"draining,omitempty"`
	// ConfiguredPodUID is the pod UID the instance configuration was last applied to.
	// +optional
	ConfiguredPodUID string `json:"configuredPodUID,omitempty"`
	// ConfiguredGeneration is the set generation the configuration was last applied for.
	// +optional
	ConfiguredGeneration int64 `json:"configuredGeneration,omitempty"`
	// +optional
	LastConfigured *metav1.Time `json:"lastConfigured,omitempty"`
	// PeerCertsHash is the hash of the peer certificates installed on this member; when a peer's
	// certificate changes, the member is reconfigured at once and is not counted as configured.
	// +optional
	PeerCertsHash string `json:"peerCertsHash,omitempty"`
	// CredentialHash is the hash of the backup credential last applied (the secret itself cannot be
	// read back from SQL Server).
	// +optional
	CredentialHash string `json:"credentialHash,omitempty"`
	// +optional
	Message string `json:"message,omitempty"`
	// Revision is the StatefulSet revision the member's pod runs (controller-revision-hash).
	// +optional
	Revision string `json:"revision,omitempty"`
	// UnhealthySince is when the member last stopped passing the health gate (cleared when healthy).
	// +optional
	UnhealthySince *metav1.Time `json:"unhealthySince,omitempty"`
	// Phase of the member's life (docs/design/18-scale-out.md section 4): Joining (added, never
	// Active yet), Active, Draining (spec.members[].drain), Drained (holds no copy and no primary).
	// Empty on a set whose operator predates SQLOP-19.
	// +kubebuilder:validation:Enum=Joining;Active;Draining;Drained
	// +optional
	Phase MemberPhase `json:"phase,omitempty"`
	// ActiveSince is when the member first passed the add-member gate.
	// +optional
	ActiveSince *metav1.Time `json:"activeSince,omitempty"`
	// Pool is the node pool of the member's node (informational, not used for scheduling).
	// +optional
	Pool string `json:"pool,omitempty"`
	// Scheduling is the scheduler's reason while the member's pod cannot be scheduled.
	// +optional
	Scheduling string `json:"scheduling,omitempty"`
	// Copies is the number of availability group replicas placed on this member (recorded placement).
	// +optional
	Copies *int32 `json:"copies,omitempty"`
}

// MemberPhase is a member's place in its life cycle.
type MemberPhase string

// Member phases.
const (
	MemberJoining  MemberPhase = "Joining"
	MemberActive   MemberPhase = "Active"
	MemberDraining MemberPhase = "Draining"
	MemberDrained  MemberPhase = "Drained"
)

// RemovedMember is a member that was removed from the set; its name is never used again and its
// PVC is kept until a person releases it.
type RemovedMember struct {
	Name      string      `json:"name"`
	RemovedAt metav1.Time `json:"removedAt"`
	// +optional
	PVC string `json:"pvc,omitempty"`
}

// LayoutAction is the planner's change or move that is running now.
type LayoutAction struct {
	Group string `json:"group"`
	// Kind: AddCopy, MoveCopy, RemoveCopy or MovePrimary.
	// +kubebuilder:validation:Enum=AddCopy;MoveCopy;RemoveCopy;MovePrimary
	Kind string `json:"kind"`
	// +optional
	From string `json:"from,omitempty"`
	// +optional
	To    string      `json:"to,omitempty"`
	Since metav1.Time `json:"since"`
}

// LayoutWindow is the maintenance window the planner works in.
type LayoutWindow struct {
	Open bool `json:"open"`
	// +optional
	Until *metav1.Time `json:"until,omitempty"`
	// +optional
	CopyMoves int32 `json:"copyMoves,omitempty"`
	// +optional
	PrimaryMoves int32 `json:"primaryMoves,omitempty"`
}

// LayoutStatus is how copies and primaries are spread over the members, written by the planner.
type LayoutStatus struct {
	// Copies per member (recorded placement of every group).
	// +optional
	Copies map[string]int32 `json:"copies,omitempty"`
	// Primaries per member (recorded primary of every group).
	// +optional
	Primaries map[string]int32 `json:"primaries,omitempty"`
	// +optional
	Current []LayoutAction `json:"current,omitempty"`
	// +optional
	Window *LayoutWindow `json:"window,omitempty"`
	// +optional
	LastAction string `json:"lastAction,omitempty"`
}

// RolloutStatus records the member currently being restarted by the staged rollout.
type RolloutStatus struct {
	// Member being restarted.
	Member string `json:"member"`
	// Revision the member is being moved to.
	Revision string `json:"revision"`
	// Phase: Preparing, Restarting, Verifying.
	Phase string `json:"phase"`
	// PodUID of the member pod that is being replaced.
	// +optional
	PodUID string `json:"podUID,omitempty"`
	// +optional
	StartedAt *metav1.Time `json:"startedAt,omitempty"`
	// PhaseSince is when the current phase was entered (stuck detection measures from it).
	// +optional
	PhaseSince *metav1.Time `json:"phaseSince,omitempty"`
	// +optional
	Message string `json:"message,omitempty"`
}

// ResolvedAddress is one address seen for a backup host name.
type ResolvedAddress struct {
	Hostname string      `json:"hostname"`
	Address  string      `json:"address"`
	LastSeen metav1.Time `json:"lastSeen"`
}

// MemberHealthStatus is the detector's view of one member's log disk (SQLOP-48). Latencies are
// averages over the last one-minute window, in milliseconds.
type MemberHealthStatus struct {
	Name string `json:"name"`
	// Verdict: Healthy, Suspect, Slow, Recovering or Unknown.
	Verdict string `json:"verdict"`
	// Since is when the verdict was reached.
	Since metav1.Time `json:"since"`
	// Before is Slow when the member became Unknown while it was Slow or Recovering.
	// +optional
	Before string `json:"before,omitempty"`
	// Windows are the last five windows, newest last: S slow, s suspect, B busy, e elevated,
	// H healthy, U unknown.
	// +optional
	Windows string `json:"windows,omitempty"`
	// WindowAt is the end of the last window.
	// +optional
	WindowAt *metav1.Time `json:"windowAt,omitempty"`
	// Reason of the last window, when it was not healthy.
	// +optional
	Reason string `json:"reason,omitempty"`
	// LogWriteMs per write on the log files of the member's secondary copies.
	// +optional
	LogWriteMs string `json:"logWriteMs,omitempty"`
	// PeerMedianMs is the median of the other members' LogWriteMs, Ratio the member's over it.
	// +optional
	PeerMedianMs string `json:"peerMedianMs,omitempty"`
	// +optional
	Ratio string `json:"ratio,omitempty"`
	// CommitWaitMs per member whose commits wait for this one (HADR_SYNC_COMMIT on that member).
	// +optional
	CommitWaitMs map[string]int64 `json:"commitWaitMs,omitempty"`
	// WriteLogMs is the member's own average WRITELOG wait (informative).
	// +optional
	WriteLogMs string `json:"writeLogMs,omitempty"`
	// Stalls of the member's log disk, seconds long, in the last hour.
	// +optional
	Stalls int32 `json:"stalls,omitempty"`
	// AsyncCopies on this member: copies of other members' primaries in asynchronous commit.
	// +optional
	AsyncCopies int32 `json:"asyncCopies,omitempty"`
}

// SQLInstanceSetStatus defines the observed state of SQLInstanceSet.
type SQLInstanceSetStatus struct {
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	// Phase: Pending, Ready, Degraded, RollingOut, Invalid.
	// +optional
	Phase string `json:"phase,omitempty"`
	// +optional
	Edition string `json:"edition,omitempty"`
	// +optional
	ProductVersion string `json:"productVersion,omitempty"`
	// +optional
	Members []MemberStatus `json:"members,omitempty"`
	// +optional
	Rollout *RolloutStatus `json:"rollout,omitempty"`
	// +optional
	BackupAddresses []ResolvedAddress `json:"backupAddresses,omitempty"`
	// Layout of copies and primaries over the members (SQLOP-19 planner).
	// +optional
	Layout *LayoutStatus `json:"layout,omitempty"`
	// RemovedMembers are names that may never come back (their PVC is kept).
	// +optional
	RemovedMembers []RemovedMember `json:"removedMembers,omitempty"`
	// MemberHealth is written by the slow-member detector only (SQLOP-48).
	// +listType=map
	// +listMapKey=name
	// +optional
	MemberHealth []MemberHealthStatus `json:"memberHealth,omitempty"`
	// ResourceGovernor is written by the Resource Governor controller only.
	// +optional
	ResourceGovernor *ResourceGovernorStatus `json:"resourceGovernor,omitempty"`
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=sqlis
// +kubebuilder:printcolumn:name="Edition",type=string,JSONPath=`.spec.edition`
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// SQLInstanceSet is a set of 2 to 16 SQL Server instances, one pod per node, that host the
// per-database availability groups.
type SQLInstanceSet struct {
	metav1.TypeMeta `json:",inline"`

	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// +required
	Spec SQLInstanceSetSpec `json:"spec"`

	// +optional
	Status SQLInstanceSetStatus `json:"status,omitzero"`
}

// +kubebuilder:object:root=true

// SQLInstanceSetList contains a list of SQLInstanceSet.
type SQLInstanceSetList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []SQLInstanceSet `json:"items"`
}

func init() {
	SchemeBuilder.Register(&SQLInstanceSet{}, &SQLInstanceSetList{})
}
