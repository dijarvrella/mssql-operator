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

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
)

// reservedConfKeys are rendered by the operator and may not be set in spec.mssqlConf.
var reservedConfKeys = map[string]bool{"hadr.hadrenabled": true, "memory.memorylimitmb": true}

// headroom between memory.memorylimitmb and the container memory limit.
const memoryHeadroomMB = 4096

// Validate checks the rules that the CRD schema cannot express. A set that fails validation is
// not acted on: no child object is created or changed.
func Validate(set *sqlv1alpha1.SQLInstanceSet) []string {
	var problems []string
	add := func(format string, args ...any) { problems = append(problems, fmt.Sprintf(format, args...)) }

	res := set.Spec.Resources
	for _, name := range []corev1.ResourceName{corev1.ResourceCPU, corev1.ResourceMemory} {
		req, hasReq := res.Requests[name]
		lim, hasLim := res.Limits[name]
		if !hasReq || !hasLim {
			add("resources.requests and resources.limits must both set %s", name)
			continue
		}
		if req.Cmp(lim) != 0 {
			add("resources.requests.%s must equal resources.limits.%s (Guaranteed QoS)", name, name)
		}
	}
	if lim, ok := res.Limits[corev1.ResourceMemory]; ok {
		need := resource.NewQuantity((set.Spec.Memory.MemoryLimitMB+memoryHeadroomMB)*1024*1024, resource.BinarySI)
		if lim.Cmp(*need) < 0 {
			add("memory.memoryLimitMB (%d) must be at least %d MB below resources.limits.memory (%s)",
				set.Spec.Memory.MemoryLimitMB, memoryHeadroomMB, lim.String())
		}
	}
	if set.Spec.Memory.MaxServerMemoryMB > set.Spec.Memory.MemoryLimitMB-8192 {
		add("memory.maxServerMemoryMB must be at most memoryLimitMB - 8192")
	}
	if set.Spec.Storage.Size.IsZero() {
		add("storage.size must be set")
	}
	for k := range set.Spec.MSSQLConf {
		if reservedConfKeys[strings.ToLower(k)] {
			add("mssqlConf key %q is set by the operator", k)
		}
	}

	if len(set.Spec.Members) != 3 {
		add("exactly 3 members are required, got %d", len(set.Spec.Members))
	}
	seenNames := map[string]bool{}
	seenSelectors := map[string]string{}
	for _, m := range set.Spec.Members {
		if seenNames[m.Name] {
			add("member name %q is used twice", m.Name)
		}
		seenNames[m.Name] = true
		if len(m.NodeSelector) == 0 {
			add("member %q needs a nodeSelector", m.Name)
			continue
		}
		key := hashOf(m.NodeSelector)
		if other, dup := seenSelectors[key]; dup {
			add("members %q and %q have the same nodeSelector; each member needs its own node", other, m.Name)
		}
		seenSelectors[key] = m.Name
	}

	for _, c := range set.Spec.Network.Clients {
		if c.NamespaceSelector == nil && c.PodSelector == nil {
			add("network client %q needs a namespaceSelector or a podSelector", c.Name)
		}
	}
	if be := set.Spec.Network.BackupEgress; be != nil {
		for _, cidr := range be.CIDRs {
			if _, _, err := net.ParseCIDR(cidr); err != nil {
				add("network.backupEgress.cidrs: %q is not a CIDR", cidr)
			}
		}
	}
	if set.Spec.BackupCredential != nil && strings.ContainsAny(set.Spec.BackupCredential.URL, "]'") {
		add("backupCredential.url must not contain ] or '")
	}
	return problems
}
