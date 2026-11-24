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
	"fmt"
	"net"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
)

// reservedConfKeys are rendered by the operator and may not be set in spec.mssqlConf.
var reservedConfKeys = map[string]bool{"hadr.hadrenabled": true, "memory.memorylimitmb": true}

// Sizing limits. The hard ones are values SQL Server itself cannot start with; the recommended ones
// are the margins the operator used to require (before 2026-11-23, OQ-06/OQ-08) and are now only
// reported with condition SizingBelowRecommended, never refused or acted on.
const (
	// MinMemoryLimitMB is SQL Server's minimum memory (memory.memorylimitmb); the CRD has it too.
	MinMemoryLimitMB = 2048
	// MinMaxServerMemoryMB is the lowest accepted max server memory; the CRD has it too.
	MinMaxServerMemoryMB = 1024
	// RecommendedContainerHeadroomMB is the recommended distance between memory.memorylimitmb and
	// the container memory limit.
	RecommendedContainerHeadroomMB = 4096
	// RecommendedMaxServerMemoryGapMB is the recommended distance between max server memory and
	// memory.memorylimitmb (memory SQL Server uses outside the buffer pool).
	RecommendedMaxServerMemoryGapMB = 8192
)

// Sizing rules named in condition SizingBelowRecommended.
const (
	RuleGuaranteedQoS     = "GuaranteedQoS"
	RuleResourcesSet      = "ResourcesSet"
	RuleContainerHeadroom = "ContainerHeadroom"
	RuleMaxServerMemory   = "MaxServerMemoryGap"
)

// EffectiveResources is the member's resources: its override when set, else spec.resources.
func EffectiveResources(set *sqlv1alpha1.SQLInstanceSet, member sqlv1alpha1.InstanceSetMember) corev1.ResourceRequirements {
	if member.Resources != nil {
		return *member.Resources.DeepCopy()
	}
	return *set.Spec.Resources.DeepCopy()
}

// EffectiveMemory is the member's memory settings: its override when set, else spec.memory.
func EffectiveMemory(set *sqlv1alpha1.SQLInstanceSet, member sqlv1alpha1.InstanceSetMember) sqlv1alpha1.InstanceMemorySpec {
	if member.Memory != nil {
		return *member.Memory
	}
	return set.Spec.Memory
}

// memberByName returns the named member of the set.
func memberByName(set *sqlv1alpha1.SQLInstanceSet, name string) (sqlv1alpha1.InstanceSetMember, bool) {
	for _, m := range set.Spec.Members {
		if m.Name == name {
			return m, true
		}
	}
	return sqlv1alpha1.InstanceSetMember{}, false
}

func mib(mb int64) *resource.Quantity { return resource.NewQuantity(mb*1024*1024, resource.BinarySI) }

// sizingProblems returns the hard refusals for one size (a member's effective size): a value SQL
// Server itself cannot start with (memoryLimitMB below 2048, maxServerMemoryMB below 1024, which
// sp_configure rejects) and a spec that cannot be scheduled (a request above its limit). Nothing
// else is refused (OQ-08): a missing container memory limit, a container limit close to or below
// memoryLimitMB, and maxServerMemoryMB above memoryLimitMB (SQL Server caps it) are SizingWarnings.
// resWhere and memWhere name the fields in the messages, for example
// "member a: spec.members[0].resources".
func sizingProblems(res corev1.ResourceRequirements, mem sqlv1alpha1.InstanceMemorySpec, resWhere, memWhere string) []string {
	var problems []string
	add := func(format string, args ...any) { problems = append(problems, fmt.Sprintf(format, args...)) }
	if mem.MemoryLimitMB < MinMemoryLimitMB {
		add("%s.memoryLimitMB (%d) is below %d, the minimum SQL Server runs with", memWhere, mem.MemoryLimitMB, MinMemoryLimitMB)
	}
	if mem.MaxServerMemoryMB < MinMaxServerMemoryMB {
		add("%s.maxServerMemoryMB (%d) is below %d", memWhere, mem.MaxServerMemoryMB, MinMaxServerMemoryMB)
	}
	for _, name := range []corev1.ResourceName{corev1.ResourceCPU, corev1.ResourceMemory} {
		req, hasReq := res.Requests[name]
		lim, hasLim := res.Limits[name]
		if hasReq && hasLim && req.Cmp(lim) > 0 {
			add("%s.requests.%s (%s) is above its limit (%s)", resWhere, name, req.String(), lim.String())
		}
	}
	return problems
}

// validateSizing checks the set-wide default (spec.resources with spec.memory) and every member
// that overrides it. The default is checked even when every member overrides it: it is still part
// of the spec, and it becomes the effective size of any member whose override is removed. Members
// without an override use the default, which is checked (and reported) once.
func validateSizing(set *sqlv1alpha1.SQLInstanceSet) []string {
	problems := sizingProblems(set.Spec.Resources, set.Spec.Memory, "spec.resources", "spec.memory")
	for i, m := range set.Spec.Members {
		if m.Resources == nil && m.Memory == nil {
			continue
		}
		resWhere, memWhere := "spec.resources", "spec.memory"
		if m.Resources != nil {
			resWhere = fmt.Sprintf("spec.members[%d].resources", i)
		}
		if m.Memory != nil {
			memWhere = fmt.Sprintf("spec.members[%d].memory", i)
		}
		prefix := fmt.Sprintf("member %s: ", m.Name)
		problems = append(problems, sizingProblems(EffectiveResources(set, m), EffectiveMemory(set, m), prefix+resWhere, prefix+memWhere)...)
	}
	return problems
}

// SizingWarning is one member below a recommended sizing rule: accepted, reported with condition
// SizingBelowRecommended and an event.
type SizingWarning struct {
	Member  string
	Rule    string
	Message string
}

// SizingWarnings returns, for every member's effective size, the recommended rules it does not meet.
func SizingWarnings(set *sqlv1alpha1.SQLInstanceSet) []SizingWarning {
	var out []SizingWarning
	for _, m := range set.Spec.Members {
		res, mem := EffectiveResources(set, m), EffectiveMemory(set, m)
		warn := func(rule, format string, args ...any) {
			msg := fmt.Sprintf("member %s: %s", m.Name, fmt.Sprintf(format, args...))
			out = append(out, SizingWarning{Member: m.Name, Rule: rule, Message: msg})
		}
		var missing []string
		guaranteed := true
		for _, name := range []corev1.ResourceName{corev1.ResourceCPU, corev1.ResourceMemory} {
			req, hasReq := res.Requests[name]
			lim, hasLim := res.Limits[name]
			if !hasLim {
				missing = append(missing, string(name))
				guaranteed = false
				continue
			}
			// A limit without a request is Guaranteed for that resource: the API server defaults
			// a container's missing request to its limit when the pod is created.
			if hasReq && req.Cmp(lim) != 0 {
				guaranteed = false
			}
		}
		if len(missing) > 0 {
			warn(RuleResourcesSet, "limits should set %s", strings.Join(missing, " and "))
		}
		if !guaranteed {
			warn(RuleGuaranteedQoS, "requests below limits (Burstable QoS): the pod is evicted before Guaranteed pods under node memory pressure; requests = limits is recommended")
		}
		recLimit := mib(mem.MemoryLimitMB + RecommendedContainerHeadroomMB)
		if lim, ok := res.Limits[corev1.ResourceMemory]; ok && lim.Cmp(*recLimit) < 0 {
			warn(RuleContainerHeadroom, "limits.memory (%s) is less than memoryLimitMB (%d) + %d MiB recommended",
				lim.String(), mem.MemoryLimitMB, RecommendedContainerHeadroomMB)
		}
		if mem.MaxServerMemoryMB > mem.MemoryLimitMB {
			warn(RuleMaxServerMemory, "maxServerMemoryMB (%d) is above memoryLimitMB (%d): SQL Server caps it at memoryLimitMB; memoryLimitMB - %d (%d) or less is recommended",
				mem.MaxServerMemoryMB, mem.MemoryLimitMB, RecommendedMaxServerMemoryGapMB, mem.MemoryLimitMB-RecommendedMaxServerMemoryGapMB)
		} else if mem.MaxServerMemoryMB > mem.MemoryLimitMB-RecommendedMaxServerMemoryGapMB {
			warn(RuleMaxServerMemory, "maxServerMemoryMB (%d) is above memoryLimitMB - %d (%d) recommended",
				mem.MaxServerMemoryMB, RecommendedMaxServerMemoryGapMB, mem.MemoryLimitMB-RecommendedMaxServerMemoryGapMB)
		}
	}
	return out
}

// Validate checks the rules that the CRD schema cannot express. A set that fails validation is
// not acted on: no child object is created or changed. Sizing is refused only for a value SQL
// Server cannot start with or a request above its limit (see sizingProblems); everything else
// about the size is taken as given and at most reported by SizingWarnings.
func Validate(set *sqlv1alpha1.SQLInstanceSet) []string {
	var problems []string
	add := func(format string, args ...any) { problems = append(problems, fmt.Sprintf(format, args...)) }

	problems = append(problems, validateSizing(set)...)
	if set.Spec.Storage.Size.IsZero() {
		add("storage.size must be set")
	}
	for k := range set.Spec.MSSQLConf {
		if reservedConfKeys[strings.ToLower(k)] {
			add("mssqlConf key %q is set by the operator", k)
		}
	}

	problems = append(problems, ValidateMembers(set)...)
	problems = append(problems, NotActedOnYet(set)...)

	for _, c := range set.Spec.Network.Clients {
		if c.NamespaceSelector == nil && c.PodSelector == nil {
			add("network client %q needs a namespaceSelector or a podSelector", c.Name)
		}
		if emptySelector(c.NamespaceSelector) || emptySelector(c.PodSelector) {
			add("network client %q has an empty selector ({}), which matches every namespace or pod; name the clients explicitly", c.Name)
		}
	}
	if be := set.Spec.Network.BackupEgress; be != nil {
		for _, cidr := range be.CIDRs {
			if msg := checkBackupCIDR(cidr); msg != "" {
				add("network.backupEgress.cidrs: %s", msg)
			}
		}
	}
	if set.Spec.BackupCredential != nil && strings.ContainsAny(set.Spec.BackupCredential.URL, "]'") {
		add("backupCredential.url must not contain ] or '")
	}
	return problems
}

// Member counts of a set (SQLOP-19, docs/design/18-scale-out.md).
const (
	MinMembers = 2
	MaxMembers = 16
	// ActedOnMembers is the only member count this operator version runs: the instance-set
	// behaviour of scale-out (Joining members, recorded group placement, copy changes) is not built
	// yet, so a set with another count, or with spec.placement, is accepted by the API and reported
	// invalid here, exactly as before SQLOP-19.
	ActedOnMembers = 3
)

// ValidateMembers checks the member list against the scale-out rules the CRD schema cannot express:
// 2..16 members within spec.scaleOut.maxMembers, unique names, no name of status.removedMembers, no
// member removed from the list (removal needs a drained member, which this version cannot tell),
// and node selection: without spec.placement every member needs its own nodeSelector (pinned to its
// own node); with spec.placement a member's nodeSelector is an optional override.
func ValidateMembers(set *sqlv1alpha1.SQLInstanceSet) []string {
	var problems []string
	add := func(format string, args ...any) { problems = append(problems, fmt.Sprintf(format, args...)) }
	n := len(set.Spec.Members)
	if n < MinMembers || n > MaxMembers {
		add("a set has %d to %d members, got %d", MinMembers, MaxMembers, n)
	}
	if limit := MaxMembersOf(set); n > int(limit) {
		add("%d members exceed spec.scaleOut.maxMembers (%d)", n, limit)
	}
	removed := map[string]bool{}
	for _, r := range set.Status.RemovedMembers {
		removed[r.Name] = true
	}
	inSpec := map[string]bool{}
	seenSelectors := map[string]string{}
	for _, m := range set.Spec.Members {
		if inSpec[m.Name] {
			add("member name %q is used twice", m.Name)
		}
		inSpec[m.Name] = true
		if removed[m.Name] {
			add("member name %q belonged to a removed member (status.removedMembers); its PVC still holds old copies and a name is never used again", m.Name)
		}
		if set.Spec.Placement != nil {
			continue
		}
		if len(m.NodeSelector) == 0 {
			add("member %q needs a nodeSelector (or the set needs spec.placement)", m.Name)
			continue
		}
		key := hashOf(m.NodeSelector)
		if other, dup := seenSelectors[key]; dup {
			add("members %q and %q have the same nodeSelector; each member needs its own node", other, m.Name)
		}
		seenSelectors[key] = m.Name
	}
	for _, ms := range set.Status.Members {
		if !inSpec[ms.Name] {
			add("member %q was removed from spec.members; a member is removed only after it was drained (spec.members[].drain, "+
				"status.members[].phase Drained): put it back", ms.Name)
		}
	}
	return problems
}

// NotActedOnYet lists the scale-out fields the API accepts but this operator version does not act
// on in a way that changes the children: a member count other than ActedOnMembers and
// spec.placement. Such a set is reported invalid (nothing is created or changed), so behaviour is
// exactly that of the version before SQLOP-19. spec.rebalance, spec.scaleOut and the window
// counters are read by nobody yet and are not refused.
func NotActedOnYet(set *sqlv1alpha1.SQLInstanceSet) []string {
	var problems []string
	if n := len(set.Spec.Members); n != ActedOnMembers {
		problems = append(problems, fmt.Sprintf("this operator version runs exactly %d members, got %d; 2..16 members are accepted by the API "+
			"and acted on once the scale-out instance-set behaviour is installed (SQLOP-19)", ActedOnMembers, n))
	}
	if set.Spec.Placement != nil {
		problems = append(problems, "spec.placement is accepted by the API but not acted on by this operator version; "+
			"pin each member with spec.members[].nodeSelector until the scale-out instance-set behaviour is installed (SQLOP-19)")
	}
	return problems
}

// Spread returns the set's spread with the default applied (OnePerNode).
func Spread(set *sqlv1alpha1.SQLInstanceSet) sqlv1alpha1.PlacementSpread {
	if set.Spec.Placement == nil || set.Spec.Placement.Spread == "" {
		return sqlv1alpha1.SpreadOnePerNode
	}
	return set.Spec.Placement.Spread
}

// MaxMembersOf returns spec.scaleOut.maxMembers with the default applied (MaxMembers).
func MaxMembersOf(set *sqlv1alpha1.SQLInstanceSet) int32 {
	if set.Spec.ScaleOut == nil || set.Spec.ScaleOut.MaxMembers == 0 {
		return MaxMembers
	}
	return set.Spec.ScaleOut.MaxMembers
}

// Rebalance returns spec.rebalance with every default applied (disabled when unset).
func Rebalance(set *sqlv1alpha1.SQLInstanceSet) sqlv1alpha1.RebalanceSpec {
	out := sqlv1alpha1.RebalanceSpec{}
	if set.Spec.Rebalance != nil {
		out = *set.Spec.Rebalance.DeepCopy()
	}
	if out.MaxConcurrentMoves == 0 {
		out.MaxConcurrentMoves = 1
	}
	if out.SettleSeconds == nil {
		v := int32(30)
		out.SettleSeconds = &v
	}
	if out.MaxDataVolumePercent == 0 {
		out.MaxDataVolumePercent = 75
	}
	if out.MaxCopiesPerMember == 0 {
		out.MaxCopiesPerMember = 100
	}
	return out
}

// WindowMoveLimits returns spec.maintenance.maxPrimaryMovesPerWindow and maxCopyMovesPerWindow with
// the defaults applied (30, 100).
func WindowMoveLimits(set *sqlv1alpha1.SQLInstanceSet) (primaries, copies int32) {
	primaries, copies = 30, 100
	if v := set.Spec.Maintenance.MaxPrimaryMovesPerWindow; v != nil {
		primaries = *v
	}
	if v := set.Spec.Maintenance.MaxCopyMovesPerWindow; v != nil {
		copies = *v
	}
	return primaries, copies
}

// emptySelector reports a selector that is present but selects everything.
func emptySelector(sel *metav1.LabelSelector) bool {
	return sel != nil && len(sel.MatchLabels) == 0 && len(sel.MatchExpressions) == 0
}

// MinBackupPrefixLength is the widest backup egress range accepted: a /16. The live rule on the old
// tier (GOV-129) is the object storage provider's 51.81.0.0/16; anything wider spans several
// providers' allocations and is effectively "the internet" for this purpose.
const MinBackupPrefixLength = 16

// nonPublicRanges may never be backup egress targets: they cover the cluster's pod and service
// networks (10.2.0.0/16 and 10.3.0.0/16 on OVH MKS) and other non-routable space, where an
// allow on 443 would reach in-cluster services instead of the object store.
var nonPublicRanges = func() []*net.IPNet {
	cidrs := []string{"0.0.0.0/8", "10.0.0.0/8", "100.64.0.0/10", "127.0.0.0/8", "169.254.0.0/16",
		"172.16.0.0/12", "192.168.0.0/16", "224.0.0.0/4", "240.0.0.0/4"}
	out := make([]*net.IPNet, 0, len(cidrs))
	for _, c := range cidrs {
		_, n, _ := net.ParseCIDR(c)
		out = append(out, n)
	}
	return out
}()

func overlaps(a, b *net.IPNet) bool { return a.Contains(b.IP) || b.Contains(a.IP) }

// checkBackupCIDR returns a problem description, or "" when the CIDR is acceptable.
func checkBackupCIDR(cidr string) string {
	ip, n, err := net.ParseCIDR(cidr)
	if err != nil {
		return fmt.Sprintf("%q is not a CIDR", cidr)
	}
	if ip.To4() == nil {
		return fmt.Sprintf("%q is IPv6; the SQL pods have IPv4 only", cidr)
	}
	if ones, _ := n.Mask.Size(); ones < MinBackupPrefixLength {
		return fmt.Sprintf("%q is wider than /%d", cidr, MinBackupPrefixLength)
	}
	for _, p := range nonPublicRanges {
		if overlaps(n, p) {
			return fmt.Sprintf("%q overlaps non-public range %s (cluster or reserved addresses)", cidr, p.String())
		}
	}
	return ""
}

// PublicIPv4 reports whether a resolved backup address may be allowed.
func PublicIPv4(ip net.IP) bool {
	v4 := ip.To4()
	if v4 == nil {
		return false
	}
	for _, p := range nonPublicRanges {
		if p.Contains(v4) {
			return false
		}
	}
	return true
}
