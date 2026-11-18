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
	"context"
	"net"
	"sort"
	"time"

	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
)

// DefaultBackupPort is the HTTPS port of the object storage endpoint.
const DefaultBackupPort = 443

// backupAddressTTL keeps an address resolved for a backup host allowed for this long after it was
// last seen, so a host that alternates between addresses does not flap the policy.
const backupAddressTTL = 24 * time.Hour

// OperatorPodLabels select the operator's own pods (config/manager/manager.yaml).
var OperatorPodLabels = map[string]string{"control-plane": "controller-manager", "app.kubernetes.io/name": "mssql-operator"}

// Resolver looks up host names; net.DefaultResolver satisfies it.
type Resolver interface {
	LookupIPAddr(ctx context.Context, host string) ([]net.IPAddr, error)
}

// ResolveBackupAddresses merges fresh IPv4 lookups of the backup host names into the previously
// seen addresses and drops addresses not seen for backupAddressTTL. A failed lookup keeps the
// previous addresses (a DNS hiccup must not close the backup path).
func ResolveBackupAddresses(ctx context.Context, r Resolver, hostnames []string,
	previous []sqlv1alpha1.ResolvedAddress, now time.Time) []sqlv1alpha1.ResolvedAddress {
	type key struct{ host, addr string }
	seen := map[key]metav1.Time{}
	for _, p := range previous {
		seen[key{p.Hostname, p.Address}] = p.LastSeen
	}
	wanted := map[string]bool{}
	for _, h := range hostnames {
		wanted[h] = true
		addrs, err := r.LookupIPAddr(ctx, h)
		if err != nil {
			continue
		}
		for _, a := range addrs {
			if v4 := a.IP.To4(); v4 != nil && PublicIPv4(v4) {
				seen[key{h, v4.String()}] = metav1.NewTime(now)
			}
		}
	}
	out := make([]sqlv1alpha1.ResolvedAddress, 0, len(seen))
	for k, t := range seen {
		if !wanted[k.host] || now.Sub(t.Time) > backupAddressTTL {
			continue
		}
		out = append(out, sqlv1alpha1.ResolvedAddress{Hostname: k.host, Address: k.addr, LastSeen: t})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Hostname != out[j].Hostname {
			return out[i].Hostname < out[j].Hostname
		}
		return out[i].Address < out[j].Address
	})
	return out
}

func tcp(port int32) networkingv1.NetworkPolicyPort {
	p := corev1.ProtocolTCP
	v := intstr.FromInt32(port)
	return networkingv1.NetworkPolicyPort{Protocol: &p, Port: &v}
}

func udp(port int32) networkingv1.NetworkPolicyPort {
	p := corev1.ProtocolUDP
	v := intstr.FromInt32(port)
	return networkingv1.NetworkPolicyPort{Protocol: &p, Port: &v}
}

func nsSelector(name string) *metav1.LabelSelector {
	return &metav1.LabelSelector{MatchLabels: map[string]string{"kubernetes.io/metadata.name": name}}
}

// DACPort is SQL Server's dedicated administrator connection port on Linux (default instance).
const DACPort = 1434

// BuildNetworkPolicies returns the ingress and the egress policy for the set's SQL pods. Each
// object is the default deny for its direction plus every allow, so applying it changes that
// direction in one step. Rules (docs/design/12-network-isolation.md, refined by GOV-129):
//
//	ingress 1433 from the declared clients, from the operator pods and from the set's job pods;
//	ingress endpoint port from the set's SQL pods;
//	egress DNS to kube-dns, endpoint port to the set's SQL pods, backup port to the backup CIDRs
//	and to every address the backup host names resolved to in the last 24 h.
//
// Exec probes and the kubelet need no rule. Established flows survive a change on Calico, so a
// wrong rule shows only on new connections.
func BuildNetworkPolicies(set *sqlv1alpha1.SQLInstanceSet, operatorNamespace string,
	backupAddrs []sqlv1alpha1.ResolvedAddress) (ingress, egress *networkingv1.NetworkPolicy) {
	selector := metav1.LabelSelector{MatchLabels: PodSelectorLabels(set)}
	peers := []networkingv1.NetworkPolicyPeer{{PodSelector: &metav1.LabelSelector{MatchLabels: PodSelectorLabels(set)}}}
	endpointPort := EndpointPort(set)

	clients := []networkingv1.NetworkPolicyPeer{
		{NamespaceSelector: nsSelector(operatorNamespace), PodSelector: &metav1.LabelSelector{MatchLabels: OperatorPodLabels}},
		{PodSelector: &metav1.LabelSelector{MatchLabels: map[string]string{LabelInstanceSet: set.Name, LabelRole: RoleSQLJob}}},
	}
	for _, c := range set.Spec.Network.Clients {
		if (c.NamespaceSelector == nil && c.PodSelector == nil) || emptySelector(c.NamespaceSelector) || emptySelector(c.PodSelector) {
			continue // refused by Validate; never turn an empty peer into "allow all"
		}
		clients = append(clients, networkingv1.NetworkPolicyPeer{
			NamespaceSelector: c.NamespaceSelector.DeepCopy(),
			PodSelector:       c.PodSelector.DeepCopy(),
		})
	}

	ingress = &networkingv1.NetworkPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: IngressPolicyName(set), Namespace: set.Namespace, Labels: SetLabels(set)},
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: selector,
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress},
			Ingress: []networkingv1.NetworkPolicyIngressRule{
				{From: clients, Ports: []networkingv1.NetworkPolicyPort{tcp(SQLPort)}},
				{From: peers, Ports: []networkingv1.NetworkPolicyPort{tcp(endpointPort)}},
			},
		},
	}
	if rgs := set.Spec.ResourceGovernor; rgs != nil && rgs.RemoteDAC {
		// The dedicated admin connection (TCP 1434), from the operator pods only.
		ingress.Spec.Ingress = append(ingress.Spec.Ingress, networkingv1.NetworkPolicyIngressRule{
			From:  []networkingv1.NetworkPolicyPeer{clients[0]},
			Ports: []networkingv1.NetworkPolicyPort{tcp(DACPort)},
		})
	}

	egressRules := []networkingv1.NetworkPolicyEgressRule{
		{
			To: []networkingv1.NetworkPolicyPeer{{
				NamespaceSelector: nsSelector("kube-system"),
				PodSelector:       &metav1.LabelSelector{MatchLabels: map[string]string{"k8s-app": "kube-dns"}},
			}},
			Ports: []networkingv1.NetworkPolicyPort{udp(53), tcp(53)},
		},
		{To: peers, Ports: []networkingv1.NetworkPolicyPort{tcp(endpointPort)}},
	}
	if be := set.Spec.Network.BackupEgress; be != nil {
		port := be.Port
		if port == 0 {
			port = DefaultBackupPort
		}
		cidrs := map[string]bool{}
		for _, c := range be.CIDRs {
			cidrs[c] = true
		}
		for _, a := range backupAddrs {
			cidrs[a.Address+"/32"] = true
		}
		sorted := make([]string, 0, len(cidrs))
		for c := range cidrs {
			sorted = append(sorted, c)
		}
		sort.Strings(sorted)
		if len(sorted) > 0 {
			to := make([]networkingv1.NetworkPolicyPeer, 0, len(sorted))
			for _, c := range sorted {
				to = append(to, networkingv1.NetworkPolicyPeer{IPBlock: &networkingv1.IPBlock{CIDR: c}})
			}
			egressRules = append(egressRules, networkingv1.NetworkPolicyEgressRule{To: to, Ports: []networkingv1.NetworkPolicyPort{tcp(port)}})
		}
	}
	egress = &networkingv1.NetworkPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: EgressPolicyName(set), Namespace: set.Namespace, Labels: SetLabels(set)},
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: selector,
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeEgress},
			Egress:      egressRules,
		},
	}
	return ingress, egress
}
