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
	"fmt"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
)

const (
	// LabelGroup marks the client Service and EndpointSlice of a group.
	LabelGroup = sqlv1alpha1.LabelGroup
	// Finalizer guards SQLDatabaseGroup deletion.
	Finalizer = sqlv1alpha1.FinalizerGroup
	// AnnotationConfirmDelete must equal the group's name before deletion is let through; the
	// availability group, the database and the client Service are left in place either way.
	AnnotationConfirmDelete = sqlv1alpha1.AnnotationConfirmDelete
	// AnnotationMovePrimaryTo requests a planned move of the primary to the named member (only
	// with SQLInstanceSet spec.failover.plannedMoves). Removed when done or refused.
	AnnotationMovePrimaryTo = sqlv1alpha1.AnnotationMovePrimaryTo
	// AnnotationMovePrimaryOff is set by the restart coordinator: move the primary off this member.
	AnnotationMovePrimaryOff = sqlv1alpha1.AnnotationMovePrimaryOff
	// AnnotationDiscardStaleWrites is a person's recorded instruction to demote a stale primary that
	// holds (or may hold) log beyond the fork.
	AnnotationDiscardStaleWrites = sqlv1alpha1.AnnotationDiscardStaleWrites
	// AnnotationResumeRejoin resumes a member's stopped rejoin (rebuilding its restore set).
	AnnotationResumeRejoin = sqlv1alpha1.AnnotationResumeRejoin
	// EndpointSliceManager is the managed-by value of the operator's EndpointSlices.
	EndpointSliceManager = sqlv1alpha1.EndpointSliceManager
	// SQLPort is the client port.
	SQLPort = 1433
)

// AGName returns the availability group name in use: the name recorded at bootstrap, else the
// spec value, else the default derived from the database name.
func AGName(g *sqlv1alpha1.SQLDatabaseGroup) string {
	if g.Status.AvailabilityGroupName != "" {
		return g.Status.AvailabilityGroupName
	}
	if g.Status.BootstrapAvailabilityGroupName != "" {
		return g.Status.BootstrapAvailabilityGroupName
	}
	return SpecAGName(g)
}

// SpecAGName is the name the spec asks for (spec value or default).
func SpecAGName(g *sqlv1alpha1.SQLDatabaseGroup) string {
	if g.Spec.AvailabilityGroupName != "" {
		return g.Spec.AvailabilityGroupName
	}
	return DefaultAGName(g.Spec.DatabaseName)
}

// ServiceName is the client Service of the group.
func ServiceName(g *sqlv1alpha1.SQLDatabaseGroup) string {
	if g.Spec.Service.Name != "" {
		return g.Spec.Service.Name
	}
	return "sql-" + g.Name
}

// EndpointSliceName is the operator-managed slice of the client Service.
func EndpointSliceName(g *sqlv1alpha1.SQLDatabaseGroup) string { return ServiceName(g) + "-primary" }

// SeedLeaseName is held by the operator while a secondary of the group is being seeded; the log
// backup job skips the database while it is held (design 5.4).
func SeedLeaseName(g *sqlv1alpha1.SQLDatabaseGroup) string { return "sqlop-seed-" + g.Name }

// BackupLeaseName is held by the backup job while it backs the database up; the operator does not
// start seeding while it is held.
func BackupLeaseName(g *sqlv1alpha1.SQLDatabaseGroup) string { return "sqlop-backup-" + g.Name }

// SeedSlotLeaseName is one of the per-member seeding slots of an instance set: a group takes a
// slot (creates or takes over an expired Lease) before it JOINs a member with automatic seeding.
func SeedSlotLeaseName(set, member string, slot int) string {
	return fmt.Sprintf("sqlop-seedslot-%s-%s-%d", set, member, slot)
}

// Members returns the placement members, defaulting to every member of the set.
func Members(g *sqlv1alpha1.SQLDatabaseGroup, set *sqlv1alpha1.SQLInstanceSet) []string {
	if len(g.Spec.Placement.Members) > 0 {
		return g.Spec.Placement.Members
	}
	out := make([]string, 0, len(set.Spec.Members))
	for _, m := range set.Spec.Members {
		out = append(out, m.Name)
	}
	return out
}

// Required returns the steady-state REQUIRED_SYNCHRONIZED_SECONDARIES_TO_COMMIT.
func Required(g *sqlv1alpha1.SQLDatabaseGroup) int32 {
	if g.Spec.RequiredSynchronizedSecondaries != nil {
		return *g.Spec.RequiredSynchronizedSecondaries
	}
	return 1
}
