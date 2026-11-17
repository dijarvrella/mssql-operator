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

// Package instanceset implements the SQLInstanceSet controller: three SQL Server instances,
// one single-pod StatefulSet per member pinned to its node, their shared configuration,
// endpoint certificates, NetworkPolicies and the staged rollout. See docs/design/01-resources.md.
package instanceset

import (
	"fmt"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
)

const (
	// LabelInstanceSet marks every object that belongs to a set. Children are found by this
	// label; there are no owner references (deleting the set must never delete a database pod).
	LabelInstanceSet = "sqlop.squiderp.net/instance-set"
	// LabelMember marks the member (a, b, c) of a StatefulSet, pod or PVC.
	LabelMember = "sqlop.squiderp.net/member"
	// LabelRole distinguishes the SQL pods ("sql") from the set's jobs ("sql-job").
	LabelRole = "sqlop.squiderp.net/role"
	// RoleSQL is the LabelRole value of SQL Server pods.
	RoleSQL = "sql"
	// RoleSQLJob is the LabelRole value of job pods (backups) that may reach the SQL pods.
	RoleSQLJob = "sql-job"

	// AnnotationTemplateHash on a StatefulSet records the hash of the desired pod template.
	AnnotationTemplateHash = "sqlop.squiderp.net/template-hash"
	// AnnotationConfigHash on the pod template records the hash of mssql.conf, so a change of
	// the configuration produces a new revision that the staged rollout applies.
	AnnotationConfigHash = "sqlop.squiderp.net/mssql-conf-hash"
	// AnnotationConfirmDelete must equal the set's name before the finalizer lets a deletion
	// through. Even then the children (StatefulSets, PVCs, Services) are left in place.
	AnnotationConfirmDelete = "sqlop.squiderp.net/confirm-delete"

	// Finalizer guards SQLInstanceSet deletion.
	Finalizer = "sqlop.squiderp.net/instance-set"

	// ContainerName is the SQL Server container in every member pod.
	ContainerName = "mssql"
	// SQLPort is the client port.
	SQLPort = 1433
	// DefaultEndpointPort is the database mirroring endpoint port.
	DefaultEndpointPort = 5022
	// EndpointName is the T-SQL name of the database mirroring endpoint on every member.
	EndpointName = "sqlop_hadr"
	// DataVolumeName is the volume claim template name.
	DataVolumeName = "data"
	// ManagedBy is the app.kubernetes.io/managed-by value.
	ManagedBy = "mssql-operator"
)

func prefix(set *sqlv1alpha1.SQLInstanceSet) string { return "sqlop-" + set.Name }

// StatefulSetName is the single-pod StatefulSet of one member.
func StatefulSetName(set *sqlv1alpha1.SQLInstanceSet, member string) string {
	return prefix(set) + "-" + member
}

// PodName is the only pod of a member's StatefulSet; it is also the SQL Server name.
func PodName(set *sqlv1alpha1.SQLInstanceSet, member string) string {
	return StatefulSetName(set, member) + "-0"
}

// PVCName is the data volume claim of a member.
func PVCName(set *sqlv1alpha1.SQLInstanceSet, member string) string {
	return DataVolumeName + "-" + PodName(set, member)
}

// HeadlessServiceName gives every member a stable DNS name for the endpoint URLs.
func HeadlessServiceName(set *sqlv1alpha1.SQLInstanceSet) string { return prefix(set) + "-hadr" }

// ConfigMapName holds mssql.conf for all members.
func ConfigMapName(set *sqlv1alpha1.SQLInstanceSet) string { return prefix(set) + "-mssql-conf" }

// MasterKeySecretName holds the database master key password (operator generated).
func MasterKeySecretName(set *sqlv1alpha1.SQLInstanceSet) string { return prefix(set) + "-dmk" }

// CertConfigMapName holds each member's public endpoint certificate (DER, base64).
func CertConfigMapName(set *sqlv1alpha1.SQLInstanceSet) string {
	return prefix(set) + "-endpoint-certs"
}

// PDBName is the PodDisruptionBudget that blocks evictions of SQL pods.
func PDBName(set *sqlv1alpha1.SQLInstanceSet) string { return prefix(set) }

// IngressPolicyName and EgressPolicyName are the two generated NetworkPolicies. Each holds the
// default deny for its direction together with every allow, so a single apply changes the
// direction atomically (lesson from GOV-129: a policy that selects the pods isolates them at once).
func IngressPolicyName(set *sqlv1alpha1.SQLInstanceSet) string { return prefix(set) + "-ingress" }

// EgressPolicyName see IngressPolicyName.
func EgressPolicyName(set *sqlv1alpha1.SQLInstanceSet) string { return prefix(set) + "-egress" }

// EndpointCertName is the member's own endpoint certificate in its master database.
func EndpointCertName(member string) string { return "sqlop_ep_" + member }

// PeerCertName is the certificate (public part) of a peer member, and PeerLoginName the login
// mapped to it that is granted CONNECT on the endpoint.
func PeerCertName(member string) string { return "sqlop_peer_" + member }

// PeerLoginName see PeerCertName.
func PeerLoginName(member string) string { return "sqlop_peer_" + member + "_login" }

// EndpointPort returns the configured endpoint port or the default.
func EndpointPort(set *sqlv1alpha1.SQLInstanceSet) int32 {
	if set.Spec.Endpoint.Port != 0 {
		return set.Spec.Endpoint.Port
	}
	return DefaultEndpointPort
}

// EndpointURL is the replica endpoint URL of a member, used by availability groups (SQLOP-5).
func EndpointURL(set *sqlv1alpha1.SQLInstanceSet, member string) string {
	return fmt.Sprintf("TCP://%s.%s.%s.svc.cluster.local:%d",
		PodName(set, member), HeadlessServiceName(set), set.Namespace, EndpointPort(set))
}

// SetLabels are carried by every child object of the set.
func SetLabels(set *sqlv1alpha1.SQLInstanceSet) map[string]string {
	return map[string]string{
		LabelInstanceSet:               set.Name,
		"app.kubernetes.io/managed-by": ManagedBy,
	}
}

// PodSelectorLabels select the SQL pods of the whole set.
func PodSelectorLabels(set *sqlv1alpha1.SQLInstanceSet) map[string]string {
	return map[string]string{LabelInstanceSet: set.Name, LabelRole: RoleSQL}
}

// MemberLabels select one member's pod.
func MemberLabels(set *sqlv1alpha1.SQLInstanceSet, member string) map[string]string {
	return map[string]string{LabelInstanceSet: set.Name, LabelRole: RoleSQL, LabelMember: member}
}
