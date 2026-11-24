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
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/yaml"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
)

func envValue(c corev1.Container, name string) (string, *corev1.EnvVarSource) {
	for _, e := range c.Env {
		if e.Name == name {
			return e.Value, e.ValueFrom
		}
	}
	return "<missing>", nil
}

func TestBuildStatefulSetPinnedOnDeleteNoOwner(t *testing.T) {
	set := newTestSet("sqlop")
	for _, m := range set.Spec.Members {
		sts := BuildStatefulSet(set, m)
		if sts.Name != "sqlop-tier1-"+m.Name {
			t.Fatalf("name %s", sts.Name)
		}
		if len(sts.OwnerReferences) != 0 {
			t.Fatalf("statefulset must have no owner references")
		}
		if *sts.Spec.Replicas != 1 {
			t.Fatalf("replicas %d", *sts.Spec.Replicas)
		}
		if sts.Spec.UpdateStrategy.Type != appsv1.OnDeleteStatefulSetStrategyType {
			t.Fatalf("update strategy %s", sts.Spec.UpdateStrategy.Type)
		}
		ret := sts.Spec.PersistentVolumeClaimRetentionPolicy
		if ret == nil || ret.WhenDeleted != appsv1.RetainPersistentVolumeClaimRetentionPolicyType ||
			ret.WhenScaled != appsv1.RetainPersistentVolumeClaimRetentionPolicyType {
			t.Fatalf("PVC retention must be Retain/Retain: %+v", ret)
		}
		ps := sts.Spec.Template.Spec
		if ps.NodeSelector["sqlop.digitaldisruptors.tech/member"] != m.Name || len(ps.NodeSelector) != 1 {
			t.Fatalf("member %s node selector %v", m.Name, ps.NodeSelector)
		}
		aa := ps.Affinity.PodAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution
		if len(aa) != 1 || aa[0].TopologyKey != "kubernetes.io/hostname" {
			t.Fatalf("required anti-affinity missing: %+v", aa)
		}
		if len(ps.ImagePullSecrets) != 1 || ps.ImagePullSecrets[0].Name != "ghcr-pull-secret" {
			t.Fatalf("pull secrets %v", ps.ImagePullSecrets)
		}
		c := ps.Containers[0]
		if c.Image != testDigest {
			t.Fatalf("image %s", c.Image)
		}
		if v, _ := envValue(c, "MSSQL_PID"); v != "EnterpriseCore" {
			t.Fatalf("default edition must be EnterpriseCore, got %s", v)
		}
		if _, src := envValue(c, "MSSQL_SA_PASSWORD"); src == nil || src.SecretKeyRef.Name != "sqlop-tier1-sa" {
			t.Fatalf("sa password must come from the secret")
		}
		if v, _ := envValue(c, "MSSQL_ENABLE_HADR"); v != "1" {
			t.Fatalf("hadr env %s", v)
		}
		if c.Resources.Limits.Memory().String() != fixtureMemoryLimit {
			t.Fatalf("resources %v", c.Resources)
		}
		if c.LivenessProbe != nil {
			t.Fatalf("no liveness probe: the kubelet must never restart SQL Server on its own")
		}
		if c.StartupProbe != nil {
			t.Fatalf("no startup probe: without liveness it only adds a kill path for slow starts")
		}
		if c.ReadinessProbe.Exec == nil {
			t.Fatalf("readiness must be an exec probe (no network rule needed)")
		}
		for _, pr := range []*corev1.Probe{c.ReadinessProbe} {
			cmd := strings.Join(pr.Exec.Command, " ")
			if strings.Contains(cmd, "SA_PASSWORD") || strings.Contains(cmd, "sqlcmd") || strings.Contains(cmd, "-U sa") {
				t.Fatalf("probes must not depend on the sa password: %s", cmd)
			}
		}
		if sts.Spec.VolumeClaimTemplates[0].Spec.Resources.Requests.Storage().String() != "3Ti" {
			t.Fatalf("storage")
		}
		if sts.Annotations[AnnotationTemplateHash] == "" {
			t.Fatalf("template hash annotation missing")
		}
	}
}

func TestEditionAndProductKey(t *testing.T) {
	set := newTestSet("sqlop")
	set.Spec.Edition = sqlv1alpha1.EditionStandard
	c := BuildStatefulSet(set, set.Spec.Members[0]).Spec.Template.Spec.Containers[0]
	if v, _ := envValue(c, "MSSQL_PID"); v != "Standard" {
		t.Fatalf("standard edition env %s", v)
	}
	if !Edition(set).IsStandard() || Edition(newTestSet("x")).IsStandard() {
		t.Fatalf("IsStandard wrong")
	}
	set.Spec.ProductKeySecretRef = &corev1.LocalObjectReference{Name: "pk"}
	c = BuildStatefulSet(set, set.Spec.Members[0]).Spec.Template.Spec.Containers[0]
	if _, src := envValue(c, "MSSQL_PID"); src == nil || src.SecretKeyRef.Name != "pk" || src.SecretKeyRef.Key != "productKey" {
		t.Fatalf("product key must come from the secret")
	}
}

func TestTemplateHashFollowsConfig(t *testing.T) {
	set := newTestSet("sqlop")
	h1 := BuildStatefulSet(set, set.Spec.Members[0]).Annotations[AnnotationTemplateHash]
	if h1 != BuildStatefulSet(set, set.Spec.Members[0]).Annotations[AnnotationTemplateHash] {
		t.Fatalf("hash must be stable")
	}
	set.Spec.Memory.MemoryLimitMB = 200000
	h2 := BuildStatefulSet(set, set.Spec.Members[0]).Annotations[AnnotationTemplateHash]
	if h1 == h2 {
		t.Fatalf("a mssql.conf change must change the template (and so the revision)")
	}
}

func TestMSSQLConf(t *testing.T) {
	conf := MSSQLConf(newTestSet("sqlop"))
	for _, want := range []string{"[hadr]\nhadrenabled = 1", "[memory]\nmemorylimitmb = 237568", "[telemetry]\ncustomerfeedback = false"} {
		if !strings.Contains(conf, want) {
			t.Fatalf("mssql.conf missing %q:\n%s", want, conf)
		}
	}
	// telemetry is off by default even when spec.mssqlConf does not mention it (design 12.5).
	set := newTestSet("sqlop")
	set.Spec.MSSQLConf = nil
	if !strings.Contains(MSSQLConf(set), "[telemetry]\ncustomerfeedback = false") {
		t.Fatalf("telemetry.customerfeedback must default to false")
	}
}

func TestHeadlessServicePDBConfigMap(t *testing.T) {
	set := newTestSet("sqlop")
	svc := BuildHeadlessService(set)
	if svc.Spec.ClusterIP != corev1.ClusterIPNone || !svc.Spec.PublishNotReadyAddresses || len(svc.Spec.Ports) != 2 {
		t.Fatalf("headless service %+v", svc.Spec)
	}
	pdb := BuildPDB(set)
	if pdb.Spec.MaxUnavailable.IntValue() != 0 {
		t.Fatalf("pdb must block all evictions")
	}
	if BuildConfigMap(set).Data["mssql.conf"] == "" {
		t.Fatalf("configmap")
	}
	if EndpointURL(set, "a") != "TCP://sqlop-tier1-a-0.sqlop-tier1-hadr.sqlop.svc.cluster.local:5022" {
		t.Fatalf("endpoint url %s", EndpointURL(set, "a"))
	}
}

func TestValidate(t *testing.T) {
	if p := Validate(newTestSet("sqlop")); len(p) != 0 {
		t.Fatalf("valid set rejected: %v", p)
	}
	cases := map[string]func(s *sqlv1alpha1.SQLInstanceSet){
		"cpu request above its limit": func(s *sqlv1alpha1.SQLInstanceSet) {
			s.Spec.Resources.Requests[corev1.ResourceCPU] = resource.MustParse("32")
		},
		"reserved conf key": func(s *sqlv1alpha1.SQLInstanceSet) {
			s.Spec.MSSQLConf = map[string]string{"memory.memorylimitmb": "1"}
		},
		"same node selector": func(s *sqlv1alpha1.SQLInstanceSet) {
			s.Spec.Members[1].NodeSelector = map[string]string{"sqlop.digitaldisruptors.tech/member": "a"}
		},
		"duplicate member":      func(s *sqlv1alpha1.SQLInstanceSet) { s.Spec.Members[2].Name = "a" },
		"one member":            func(s *sqlv1alpha1.SQLInstanceSet) { s.Spec.Members = s.Spec.Members[:1] },
		"client without select": func(s *sqlv1alpha1.SQLInstanceSet) { s.Spec.Network.Clients[0].NamespaceSelector = nil },
		"bad cidr":              func(s *sqlv1alpha1.SQLInstanceSet) { s.Spec.Network.BackupEgress.CIDRs = []string{"51.81/16"} },
		"no storage":            func(s *sqlv1alpha1.SQLInstanceSet) { s.Spec.Storage.Size = resource.Quantity{} },
		"empty namespace selector": func(s *sqlv1alpha1.SQLInstanceSet) {
			s.Spec.Network.Clients[0].NamespaceSelector = &metav1.LabelSelector{}
		},
		"empty pod selector": func(s *sqlv1alpha1.SQLInstanceSet) {
			s.Spec.Network.Clients[1].PodSelector = &metav1.LabelSelector{}
		},
		"0.0.0.0/0":         func(s *sqlv1alpha1.SQLInstanceSet) { s.Spec.Network.BackupEgress.CIDRs = []string{"0.0.0.0/0"} },
		"wider than /16":    func(s *sqlv1alpha1.SQLInstanceSet) { s.Spec.Network.BackupEgress.CIDRs = []string{"51.80.0.0/15"} },
		"cluster pod range": func(s *sqlv1alpha1.SQLInstanceSet) { s.Spec.Network.BackupEgress.CIDRs = []string{"10.2.0.0/16"} },
		"private /24":       func(s *sqlv1alpha1.SQLInstanceSet) { s.Spec.Network.BackupEgress.CIDRs = []string{"192.168.1.0/24"} },
		"ipv6":              func(s *sqlv1alpha1.SQLInstanceSet) { s.Spec.Network.BackupEgress.CIDRs = []string{"2604:2dc0::/32"} },
	}
	for name, mutate := range cases {
		s := newTestSet("sqlop")
		mutate(s)
		if p := Validate(s); len(p) == 0 {
			t.Errorf("%s: expected a validation problem", name)
		}
	}
}

func ruleAllows(rules []networkingv1.NetworkPolicyIngressRule, port int32) [][]networkingv1.NetworkPolicyPeer {
	var out [][]networkingv1.NetworkPolicyPeer
	for _, r := range rules {
		for _, p := range r.Ports {
			if p.Port.IntValue() == int(port) {
				out = append(out, r.From)
			}
		}
	}
	return out
}

func TestNetworkPolicies(t *testing.T) {
	set := newTestSet("sqlop")
	now := time.Now()
	addrs := ResolveBackupAddresses(context.Background(),
		fakeResolver{"s3.us-east-va.io.cloud.ovh.us": {"51.81.92.24", "2604:2dc0:101:500::1", "10.3.0.10"}}, set.Spec.Network.BackupEgress.Hostnames, nil, now)
	if len(addrs) != 1 || addrs[0].Address != "51.81.92.24" {
		t.Fatalf("public IPv4 only expected (no IPv6, no cluster address): %+v", addrs)
	}
	in, eg := BuildNetworkPolicies(set, "sqlop-system", addrs)
	for _, np := range []*networkingv1.NetworkPolicy{in, eg} {
		if len(np.OwnerReferences) != 0 {
			t.Fatalf("no owner references on policies")
		}
		if np.Spec.PodSelector.MatchLabels[LabelInstanceSet] != testSetName || np.Spec.PodSelector.MatchLabels[LabelRole] != RoleSQL {
			t.Fatalf("policy must select only the set's SQL pods: %v", np.Spec.PodSelector)
		}
	}
	if len(in.Spec.PolicyTypes) != 1 || in.Spec.PolicyTypes[0] != networkingv1.PolicyTypeIngress {
		t.Fatalf("ingress policy types %v", in.Spec.PolicyTypes)
	}
	if len(eg.Spec.PolicyTypes) != 1 || eg.Spec.PolicyTypes[0] != networkingv1.PolicyTypeEgress {
		t.Fatalf("egress policy types %v", eg.Spec.PolicyTypes)
	}
	sql := ruleAllows(in.Spec.Ingress, 1433)
	if len(sql) != 1 || len(sql[0]) != 4 {
		t.Fatalf("1433 must allow operator, jobs and 2 clients: %+v", sql)
	}
	op := sql[0][0]
	if op.NamespaceSelector.MatchLabels["kubernetes.io/metadata.name"] != "sqlop-system" || op.PodSelector.MatchLabels["control-plane"] != "controller-manager" {
		t.Fatalf("operator peer %+v", op)
	}
	for _, peer := range sql[0] {
		if peer.NamespaceSelector == nil && peer.PodSelector == nil {
			t.Fatalf("an empty peer would allow everything")
		}
	}
	hadr := ruleAllows(in.Spec.Ingress, 5022)
	if len(hadr) != 1 || hadr[0][0].NamespaceSelector != nil || hadr[0][0].PodSelector.MatchLabels[LabelInstanceSet] != testSetName {
		t.Fatalf("5022 only from the set's pods: %+v", hadr)
	}
	var dns, peer, s3 bool
	for _, r := range eg.Spec.Egress {
		for _, p := range r.Ports {
			switch p.Port.IntValue() {
			case 53:
				dns = r.To[0].PodSelector.MatchLabels["k8s-app"] == "kube-dns"
			case 5022:
				peer = r.To[0].PodSelector.MatchLabels[LabelInstanceSet] == "tier1"
			case 443:
				cidrs := make([]string, 0, len(r.To))
				for _, to := range r.To {
					cidrs = append(cidrs, to.IPBlock.CIDR)
				}
				s3 = strings.Join(cidrs, ",") == "51.81.0.0/16,51.81.92.24/32"
			}
		}
	}
	if !dns || !peer || !s3 {
		t.Fatalf("egress dns=%v peer=%v s3=%v: %+v", dns, peer, s3, eg.Spec.Egress)
	}
	// Without backup egress there is no 443 rule at all.
	set.Spec.Network.BackupEgress = nil
	_, eg = BuildNetworkPolicies(set, "sqlop-system", nil)
	if len(eg.Spec.Egress) != 2 {
		t.Fatalf("expected only DNS and peer egress, got %d rules", len(eg.Spec.Egress))
	}
}

func TestResolveBackupAddressesKeepsAndExpires(t *testing.T) {
	t0 := time.Date(2026, 11, 17, 0, 0, 0, 0, time.UTC)
	hosts := []string{"s3.example"}
	a := ResolveBackupAddresses(context.Background(), fakeResolver{"s3.example": {"1.2.3.4"}}, hosts, nil, t0)
	// Lookup fails: the previous address is kept.
	b := ResolveBackupAddresses(context.Background(), fakeResolver{}, hosts, a, t0.Add(time.Hour))
	if len(b) != 1 {
		t.Fatalf("failed lookup must keep addresses: %+v", b)
	}
	// Address changes: both kept within the TTL.
	c := ResolveBackupAddresses(context.Background(), fakeResolver{"s3.example": {"5.6.7.8"}}, hosts, b, t0.Add(2*time.Hour))
	if len(c) != 2 {
		t.Fatalf("expected old and new address: %+v", c)
	}
	// After the TTL the old one is dropped.
	d := ResolveBackupAddresses(context.Background(), fakeResolver{"s3.example": {"5.6.7.8"}}, hosts, c, t0.Add(25*time.Hour))
	if len(d) != 1 || d[0].Address != "5.6.7.8" {
		t.Fatalf("expected only the fresh address: %+v", d)
	}
	// A host removed from the spec is dropped.
	if e := ResolveBackupAddresses(context.Background(), fakeResolver{}, nil, d, t0.Add(26*time.Hour)); len(e) != 0 {
		t.Fatalf("removed host must be dropped")
	}
}

func healthyView(name string, primaries int32, upToDate bool) MemberView {
	return MemberView{Name: name, StatefulSetExists: true, PodExists: true, PodUID: "uid-" + name, Ready: true, Reachable: true,
		Configured: true, RevisionKnown: true, UpToDate: upToDate, Primaries: primaries}
}

func TestPlanRolloutOrderingAndGate(t *testing.T) {
	all := []MemberView{healthyView("a", 28, true), healthyView("b", 28, true), healthyView("c", 28, true)}
	if d := PlanRollout(all, nil); d.Action != ActionNone {
		t.Fatalf("nothing to do: %+v", d)
	}
	outdated := []MemberView{healthyView("a", 28, false), healthyView("b", 3, false), healthyView("c", 0, false)}
	if d := PlanRollout(outdated, nil); d.Action != ActionStart || d.Member != "c" {
		t.Fatalf("fewest primaries first: %+v", d)
	}
	unknown := []MemberView{healthyView("a", -1, false), healthyView("b", 5, false), healthyView("c", 9, true)}
	if d := PlanRollout(unknown, nil); d.Member != "b" {
		t.Fatalf("unknown primaries sort last: %+v", d)
	}
	gated := []MemberView{healthyView("a", 0, false), healthyView("b", 0, true), healthyView("c", 0, true)}
	gated[2].Reachable = false
	if d := PlanRollout(gated, nil); d.Action != ActionWait || !strings.Contains(d.Reason, "health gate") {
		t.Fatalf("health gate must hold: %+v", d)
	}
	// Preparing re-checks the gate.
	cur := &sqlv1alpha1.RolloutStatus{Member: "a", Phase: PhasePreparing, PodUID: "uid-a"}
	if d := PlanRollout(gated, cur); d.Action != ActionWait {
		t.Fatalf("preparing must wait while another member is unhealthy: %+v", d)
	}
	gated[2].Reachable = true
	if d := PlanRollout(gated, cur); d.Action != ActionPrepare {
		t.Fatalf("prepare: %+v", d)
	}
	// Restarting: old pod still there -> re-evaluate through Prepare (never delete blindly);
	// new pod not healthy -> wait; healthy -> verify.
	cur = &sqlv1alpha1.RolloutStatus{Member: "a", Phase: PhaseRestarting, PodUID: "uid-a"}
	if d := PlanRollout(gated, cur); d.Action != ActionPrepare {
		t.Fatalf("recorded but not deleted: expected Prepare, got %+v", d)
	}
	newPod := []MemberView{{Name: "a", StatefulSetExists: true, PodExists: true, PodUID: "new", RevisionKnown: true, UpToDate: true},
		healthyView("b", 0, true), healthyView("c", 0, true)}
	if d := PlanRollout(newPod, cur); d.Action != ActionWait {
		t.Fatalf("wait for new pod health: %+v", d)
	}
	newPod[0] = healthyView("a", 0, true)
	newPod[0].PodUID = "new"
	if d := PlanRollout(newPod, cur); d.Action != ActionVerify {
		t.Fatalf("verify: %+v", d)
	}
	// One member at a time: while a is in progress, b is not started.
	if d := PlanRollout([]MemberView{healthyView("a", 0, false), healthyView("b", 0, false), healthyView("c", 0, true)},
		&sqlv1alpha1.RolloutStatus{Member: "a", Phase: PhaseVerifying}); d.Member != "a" {
		t.Fatalf("only the member in progress: %+v", d)
	}
}

// Adapted from the review of PR #8 (F2): Preparing must not proceed for a replaced or current pod.
func TestPlanRolloutPreparingAborts(t *testing.T) {
	views := []MemberView{healthyView("a", 0, true), healthyView("b", 0, true), healthyView("c", 0, true)}
	views[1].PodUID = "b2-new"
	if d := PlanRollout(views, &sqlv1alpha1.RolloutStatus{Member: "b", Phase: PhasePreparing, PodUID: "b1-old"}); d.Action != ActionAbort {
		t.Fatalf("replaced pod: expected Abort, got %+v", d)
	}
	views[1].PodUID = "uid-b"
	if d := PlanRollout(views, &sqlv1alpha1.RolloutStatus{Member: "b", Phase: PhasePreparing, PodUID: "uid-b"}); d.Action != ActionAbort {
		t.Fatalf("member no longer outdated: expected Abort, got %+v", d)
	}
	views[1].UpToDate = false
	if d := PlanRollout(views, &sqlv1alpha1.RolloutStatus{Member: "b", Phase: PhasePreparing, PodUID: "uid-b"}); d.Action != ActionPrepare {
		t.Fatalf("still outdated, same pod: expected Prepare, got %+v", d)
	}
	// Unknown revision (StatefulSet status lagging) never counts as outdated.
	views[1].RevisionKnown = false
	if d := PlanRollout(views, nil); d.Action != ActionNone {
		t.Fatalf("unknown revision must not start a rollout: %+v", d)
	}
}

func TestPlanRolloutTerminatingAndRevisionChange(t *testing.T) {
	views := []MemberView{healthyView("a", 0, false), healthyView("b", 0, true), healthyView("c", 0, true)}
	views[2].Terminating = true // still Ready and answering, but going away
	if d := PlanRollout(views, nil); d.Action != ActionWait {
		t.Fatalf("a terminating pod must fail the health gate: %+v", d)
	}
	// Restarting: the old pod is terminating -> wait, do not delete again.
	views[2].Terminating = false
	views[0].Terminating = true
	cur := &sqlv1alpha1.RolloutStatus{Member: "a", Phase: PhaseRestarting, PodUID: "uid-a"}
	if d := PlanRollout(views, cur); d.Action != ActionWait {
		t.Fatalf("terminating old pod: expected Wait, got %+v", d)
	}
	// New pod at an older revision (spec changed again mid-restart): re-plan.
	views[0] = healthyView("a", 0, false)
	views[0].PodUID = "new"
	if d := PlanRollout(views, cur); d.Action != ActionAbort {
		t.Fatalf("revision changed mid-restart: expected Abort, got %+v", d)
	}
	// A member whose StatefulSet does not exist is never healthy.
	views[0] = healthyView("a", 0, true)
	views[1].StatefulSetExists = false
	views[2].UpToDate = false
	if d := PlanRollout(views, nil); d.Action != ActionWait {
		t.Fatalf("missing StatefulSet must fail the gate: %+v", d)
	}
}

// rbacMarkerFiles are the files of this package allowed to carry RBAC markers. A marker in any
// other file fails the test, so a new permission cannot slip in unreviewed.
var rbacMarkerFiles = map[string]bool{"controller.go": true}

// RBAC: render the rules declared by this package's markers (every file) and check the deletion surface.
func TestControllerRBACMarkersHaveNoDestructiveVerbs(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	verbs := map[string]map[string]bool{} // resource -> verbs
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".go") {
			continue
		}
		src, err := os.ReadFile(e.Name())
		if err != nil {
			t.Fatal(err)
		}
		for line := range strings.SplitSeq(string(src), "\n") {
			line = strings.TrimSpace(line)
			if !strings.HasPrefix(line, "// +kubebuilder:rbac:") {
				continue
			}
			if !rbacMarkerFiles[e.Name()] {
				t.Errorf("RBAC marker in %s, which is not in rbacMarkerFiles: %s", e.Name(), line)
			}
			var resources, vs []string
			for kv := range strings.SplitSeq(strings.TrimPrefix(line, "// +kubebuilder:rbac:"), ",") {
				k, v, _ := strings.Cut(kv, "=")
				switch k {
				case "resources":
					resources = strings.Split(v, ";")
				case "verbs":
					vs = strings.Split(v, ";")
				}
			}
			for _, r := range resources {
				if verbs[r] == nil {
					verbs[r] = map[string]bool{}
				}
				for _, v := range vs {
					verbs[r][v] = true
				}
			}
		}
	}
	for _, r := range []string{"statefulsets", "persistentvolumeclaims", "persistentvolumes", "services", "configmaps", "secrets", "sqlinstancesets"} {
		if verbs[r] == nil {
			t.Fatalf("no marker for %s", r)
		}
		for _, bad := range []string{"delete", "deletecollection", "*"} {
			if verbs[r][bad] {
				t.Errorf("%s must not have verb %s", r, bad)
			}
		}
	}
	if !verbs["pods"]["delete"] || !verbs["networkpolicies"]["delete"] {
		t.Errorf("pods (rollout) and networkpolicies (network.disabled) need delete")
	}
	if verbs["secrets"]["list"] || verbs["secrets"]["watch"] {
		t.Errorf("secrets are read directly by name; no list/watch")
	}
}

// Adapted from review round 2 (N3): the endpoint is never altered on a member holding primaries,
// with an unknown primary count, or fenced; it is created only on a member without replicas.
func TestEndpointNeverTouchedWithPrimariesOrFence(t *testing.T) {
	stopped := []EndpointInfo{{Name: EndpointName, Port: 5022, State: endpointStateStopped, CertName: EndpointCertName("a")}}
	for name, cfg := range map[string]MemberConfig{
		"primaries": {Member: "a", SetName: "s", EndpointPort: 5022, Primaries: 5},
		"unknown":   {Member: "a", SetName: "s", EndpointPort: 5022, Primaries: -1},
		"fenced":    {Member: "a", SetName: "s", EndpointPort: 5022, EndpointFenced: true},
	} {
		f := newFakeSQL()
		f.endpoints["h"] = append([]EndpointInfo(nil), stopped...)
		res, err := ConfigureMember(context.Background(), f, Target{Host: "h"}, cfg, time.Now())
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if strings.Contains(f.all("h"), "ALTER ENDPOINT") {
			t.Errorf("%s: ALTER ENDPOINT issued: %q", name, f.all("h"))
		}
		if res.EndpointDrift == "" {
			t.Errorf("%s: drift must be reported", name)
		}
	}
	// Missing endpoint on a member that has replicas (or is fenced): not created.
	for name, cfg := range map[string]MemberConfig{
		"replicas": {Member: "a", EndpointPort: 5022, Replicas: 3},
		"fenced":   {Member: "a", EndpointPort: 5022, EndpointFenced: true},
	} {
		f := newFakeSQL()
		res, err := ConfigureMember(context.Background(), f, Target{Host: "h"}, cfg, time.Now())
		if err != nil || strings.Contains(f.all("h"), "CREATE ENDPOINT") || res.EndpointDrift == "" {
			t.Errorf("%s: endpoint must not be created: %v %q", name, err, f.all("h"))
		}
	}
	// No primaries, not fenced: repaired; no replicas: created.
	f := newFakeSQL()
	f.endpoints["h"] = append([]EndpointInfo(nil), stopped...)
	if _, err := ConfigureMember(context.Background(), f, Target{Host: "h"}, MemberConfig{Member: "a", EndpointPort: 5022, EndpointRepairAllowed: true}, time.Now()); err != nil ||
		!strings.Contains(f.all("h"), "STATE = STARTED") {
		t.Errorf("a member without primaries must be repaired: %v %q", err, f.all("h"))
	}
	// R3: not allowed in this reconcile (another member repaired, or a member unhealthy): deferred.
	f = newFakeSQL()
	f.endpoints["h"] = append([]EndpointInfo(nil), stopped...)
	res, err := ConfigureMember(context.Background(), f, Target{Host: "h"}, MemberConfig{Member: "a", EndpointPort: 5022}, time.Now())
	if err != nil || strings.Contains(f.all("h"), "ALTER ENDPOINT") || !strings.Contains(res.EndpointDrift, "deferred") {
		t.Errorf("repair must be deferred when not allowed: %v %q %q", err, f.all("h"), res.EndpointDrift)
	}
}

func TestPlanRolloutRestartingRetryReevaluates(t *testing.T) {
	cur := &sqlv1alpha1.RolloutStatus{Member: "b", Phase: PhaseRestarting, PodUID: "uid-b"}
	views := []MemberView{healthyView("a", 0, true), healthyView("b", 0, false), healthyView("c", 0, true)}
	if d := PlanRollout(views, cur); d.Action != ActionPrepare {
		t.Fatalf("retry must go through Prepare (coordinator again): %+v", d)
	}
	views[2].Reachable = false
	if d := PlanRollout(views, cur); d.Action != ActionRevert {
		t.Fatalf("gate fails on retry: expected Revert, got %+v", d)
	}
	views[2].Reachable = true
	views[1].UpToDate = true
	if d := PlanRollout(views, cur); d.Action != ActionAbort {
		t.Fatalf("no longer outdated on retry: expected Abort, got %+v", d)
	}
}

func TestPlanRolloutBlockedNeverDeletes(t *testing.T) {
	views := []MemberView{healthyView("a", 0, true), healthyView("b", -1, false), healthyView("c", 0, true)}
	views[1].Reachable = false // the only unhealthy member, outdated
	if d := PlanRollout(views, nil); d.Action != ActionBlocked || d.Member != "b" {
		t.Fatalf("expected Blocked b, got %+v", d)
	}
	views[2].Ready = false
	if d := PlanRollout(views, nil); d.Action != ActionWait {
		t.Fatalf("two unhealthy members: expected Wait, got %+v", d)
	}
	views[2].Ready = true
	views[1].UpToDate = true
	if d := PlanRollout(views, nil); d.Action != ActionNone {
		t.Fatalf("unhealthy but current: expected None, got %+v", d)
	}
}

// An unknown primary count (-1) is never treated as zero at any decision point.
func TestUnknownPrimariesNeverReadAsZero(t *testing.T) {
	if ready, _, _ := (RefuseWithPrimaries{}).PrepareRestart(context.Background(), nil, MemberView{Name: "a", Primaries: -1}); ready {
		t.Fatalf("coordinator stub accepted an unknown primary count")
	}
	views := []MemberView{healthyView("a", -1, false), healthyView("b", 0, false), healthyView("c", 7, false)}
	if d := PlanRollout(views, nil); d.Member != "b" {
		t.Fatalf("unknown must sort after every known count: %+v", d)
	}
	f := newFakeSQL()
	f.endpoints["h"] = []EndpointInfo{{Name: EndpointName, Port: 5022, State: endpointStateStopped, CertName: EndpointCertName("a")}}
	res, err := ConfigureMember(context.Background(), f, Target{Host: "h"}, MemberConfig{Member: "a", EndpointPort: 5022, Primaries: -1}, time.Now())
	if err != nil || strings.Contains(f.all("h"), "ALTER ENDPOINT") || !strings.Contains(res.EndpointDrift, "unknown") {
		t.Fatalf("endpoint repaired with an unknown primary count: %v %q %q", err, f.all("h"), res.EndpointDrift)
	}
	// The package has no code that derives a member's primary count from its peers.
	for _, file := range []string{"controller.go", "controller_rollout.go", "rollout.go", "sqlconfig.go", "tds.go"} {
		src, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		for _, banned := range []string{"PrimariesOf", "primariesByPeers", "replica_server_name = @p1"} {
			if strings.Contains(string(src), banned) {
				t.Fatalf("%s contains %q: a peer's view must not decide anything", file, banned)
			}
		}
	}
}

func TestRefuseWithPrimaries(t *testing.T) {
	c := RefuseWithPrimaries{}
	for _, tc := range []struct {
		primaries int32
		ready     bool
	}{{-1, false}, {1, false}, {28, false}, {0, true}} {
		ready, reason, err := c.PrepareRestart(context.Background(), nil, MemberView{Name: "a", Primaries: tc.primaries})
		if err != nil || ready != tc.ready || (!ready && reason == "") {
			t.Fatalf("primaries %d: ready=%v reason=%q err=%v", tc.primaries, ready, reason, err)
		}
	}
	if done, _, _ := c.RestartComplete(context.Background(), nil, MemberView{}); !done {
		t.Fatalf("restart complete")
	}
}

func TestSQLBuilders(t *testing.T) {
	if got := quoteName("a]b"); got != "[a]]b]" {
		t.Fatalf("quoteName %s", got)
	}
	if got := quoteString("o'k"); got != "N'o''k'" {
		t.Fatalf("quoteString %s", got)
	}
	mk := MasterKeySQL("p'w")
	if !strings.Contains(mk, "N'p''w'") || !strings.Contains(mk, "IF NOT EXISTS") {
		t.Fatalf("master key %s", mk)
	}
	ep := CreateEndpointSQL("sqlop_ep_a", 5022)
	for _, want := range []string{"CREATE ENDPOINT [sqlop_hadr]", "LISTENER_PORT = 5022", "AUTHENTICATION = CERTIFICATE [sqlop_ep_a]", "ENCRYPTION = REQUIRED ALGORITHM AES"} {
		if !strings.Contains(ep, want) {
			t.Fatalf("endpoint missing %q", want)
		}
	}
	if fix := EndpointRepairSQL(EndpointInfo{Name: EndpointName, Port: 5022, State: "STARTED", CertName: "sqlop_ep_a"}, "sqlop_ep_a", 5022); fix != "" {
		t.Fatalf("no repair expected: %s", fix)
	}
	fix := EndpointRepairSQL(EndpointInfo{Name: EndpointName, Port: 6022, State: endpointStateStopped, CertName: "old"}, "sqlop_ep_a", 5022)
	for _, want := range []string{"LISTENER_PORT = 5022", "AUTHENTICATION = CERTIFICATE [sqlop_ep_a]", "STATE = STARTED"} {
		if !strings.Contains(fix, want) {
			t.Fatalf("repair missing %q:\n%s", want, fix)
		}
	}
	peer := PeerSQL("b", []byte{0x30, 0x82})
	for _, want := range []string{"FROM BINARY = 0x3082", "CREATE LOGIN [sqlop_peer_b_login] FROM CERTIFICATE [sqlop_peer_b]",
		"GRANT CONNECT ON ENDPOINT::[sqlop_hadr]", "DROP CERTIFICATE [sqlop_peer_b]"} {
		if !strings.Contains(peer, want) {
			t.Fatalf("peer sql missing %q:\n%s", want, peer)
		}
	}
	sp := SPConfigureSQL(map[string]int64{"max server memory (MB)": 221184, "max degree of parallelism": 2})
	if !strings.Contains(sp, "N'max server memory (MB)', 221184") || strings.Index(sp, "max degree") > strings.Index(sp, "max server") {
		t.Fatalf("sp_configure sorted and complete:\n%s", sp)
	}
	cred := CredentialSQL("s3://h/b", "AK", "S'K")
	if !strings.Contains(cred, "SECRET = N'AK:S''K'") || !strings.Contains(cred, "ALTER CREDENTIAL [s3://h/b]") {
		t.Fatalf("credential %s", cred)
	}
	cert := EndpointCertificateSQL("sqlop_ep_a", "s", time.Date(2027, 1, 2, 0, 0, 0, 0, time.UTC))
	if !strings.Contains(cert, "EXPIRY_DATE = '20270102'") {
		t.Fatalf("cert %s", cert)
	}
}

func TestConfigureMemberOrderDiffsAndSteadyState(t *testing.T) {
	f := newFakeSQL()
	tg := Target{Host: "10.0.0.1", Port: 1433, User: "sa", Password: "x"}
	cred := &Credential{URL: "s3://h/b", AccessKey: "a", SecretKey: "s"}
	cfg := MemberConfig{
		Member: "a", SetName: "tier1", MasterKeyPassword: "pw", EndpointPort: 5022, CertValidity: time.Hour,
		SPConfigure: map[string]int64{"max server memory (MB)": 1, "max degree of parallelism": 2},
		PeerCerts:   map[string][]byte{"b": {1}, "c": nil},
		Credential:  cred,
		// R3 allows the repair in this test.
		EndpointRepairAllowed: true,
	}
	res, err := ConfigureMember(context.Background(), f, tg, cfg, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if res.PeersConfigured != 1 || res.Certificate == nil || res.CredentialHash != cred.Hash() || res.Statements != 3 {
		t.Fatalf("result %+v", res)
	}
	all := f.all(tg.Host)
	order := []string{"CREATE MASTER KEY", "CREATE CERTIFICATE [sqlop_ep_a]", "CREATE ENDPOINT", "sqlop_peer_b", "sp_configure", "CREDENTIAL"}
	last := -1
	for _, o := range order {
		i := strings.Index(all, o)
		if i < 0 || i < last {
			t.Fatalf("step %q out of order or missing", o)
		}
		last = i
	}
	if strings.Contains(all, "sqlop_peer_c") {
		t.Fatalf("a peer without a known certificate must be skipped")
	}

	// Steady state: nothing changes, so no sp_configure, no RECONFIGURE, no ALTER CREDENTIAL, no endpoint DDL.
	cfg.AppliedCredentialHash = res.CredentialHash
	before := f.count(tg.Host)
	res, err = ConfigureMember(context.Background(), f, tg, cfg, time.Now())
	if err != nil || res.Statements != 0 {
		t.Fatalf("steady state must change nothing: %+v %v", res, err)
	}
	for _, b := range f.batches[tg.Host][before:] {
		if strings.Contains(b, "sp_configure") || strings.Contains(b, "CREDENTIAL") || strings.Contains(b, "ENDPOINT [") && !strings.Contains(b, "GRANT CONNECT") {
			t.Fatalf("unexpected change in steady state:\n%s", b)
		}
	}

	// One sp_configure value drifts: only that option is set.
	f.configs[tg.Host]["max degree of parallelism"] = 8
	before = f.count(tg.Host)
	if _, err := ConfigureMember(context.Background(), f, tg, cfg, time.Now()); err != nil {
		t.Fatal(err)
	}
	changed := strings.Join(f.batches[tg.Host][before:], "\n")
	if !strings.Contains(changed, "N'max degree of parallelism', 2") || strings.Contains(changed, "max server memory") {
		t.Fatalf("only the drifted option must be set:\n%s", changed)
	}

	// Rotated credential (hash differs): ALTER/CREATE runs again.
	cfg.Credential = &Credential{URL: "s3://h/b", AccessKey: "a", SecretKey: "s2"}
	before = f.count(tg.Host)
	res, _ = ConfigureMember(context.Background(), f, tg, cfg, time.Now())
	if !strings.Contains(strings.Join(f.batches[tg.Host][before:], "\n"), "CREDENTIAL") || res.CredentialHash != cfg.Credential.Hash() {
		t.Fatalf("a changed credential must be applied")
	}

	// Endpoint drift (port and state) is repaired, not ignored.
	f.endpoints[tg.Host][0].Port, f.endpoints[tg.Host][0].State = 6022, "STOPPED"
	if _, err := ConfigureMember(context.Background(), f, tg, cfg, time.Now()); err != nil {
		t.Fatal(err)
	}
	if ep := f.endpoints[tg.Host][0]; ep.Port != 5022 || ep.State != "STARTED" {
		t.Fatalf("endpoint not repaired: %+v", ep)
	}

	// A credential failure must not leak the secret into the error.
	f.failExec = "CREDENTIAL"
	cfg.Credential = &Credential{URL: "s3://h/b", AccessKey: "a", SecretKey: "TOPSECRET"}
	_, err = ConfigureMember(context.Background(), f, tg, cfg, time.Now())
	if err == nil || strings.Contains(err.Error(), "TOPSECRET") {
		t.Fatalf("credential error must be generic: %v", err)
	}
}

func TestConfigureMemberForeignEndpoint(t *testing.T) {
	f := newFakeSQL()
	tg := Target{Host: "10.0.0.9"}
	f.endpoints[tg.Host] = []EndpointInfo{{Name: "Hadr_endpoint", Port: 5022, State: "STARTED", CertName: "x"}}
	_, err := ConfigureMember(context.Background(), f, tg, MemberConfig{Member: "a", EndpointPort: 5022}, time.Now())
	var fe *ForeignEndpointError
	if !errors.As(err, &fe) || fe.Name != "Hadr_endpoint" {
		t.Fatalf("foreign endpoint must be reported, got %v", err)
	}
	if strings.Contains(f.all(tg.Host), "ENDPOINT [") {
		t.Fatalf("a foreign endpoint must not be altered or replaced")
	}
}

func TestNeedsConfigure(t *testing.T) {
	now := time.Now()
	lc := metav1.NewTime(now.Add(-time.Minute))
	ms := sqlv1alpha1.MemberStatus{Configured: true, ConfiguredPodUID: "u", ConfiguredGeneration: 2, LastConfigured: &lc}
	if needsConfigure(ms, "u", 2, now) {
		t.Fatalf("fresh configuration must not be re-applied")
	}
	if !needsConfigure(ms, "v", 2, now) || !needsConfigure(ms, "u", 3, now) || !needsConfigure(ms, "u", 2, now.Add(time.Hour)) {
		t.Fatalf("new pod, new generation or age must trigger configuration")
	}
}

func TestSampleIsValid(t *testing.T) {
	raw, err := os.ReadFile("../../config/samples/sqlop_v1alpha1_sqlinstanceset.yaml")
	if err != nil {
		t.Fatal(err)
	}
	set := &sqlv1alpha1.SQLInstanceSet{}
	if err := yaml.UnmarshalStrict(raw, set); err != nil {
		t.Fatalf("sample does not match the API: %v", err)
	}
	if p := Validate(set); len(p) != 0 {
		t.Fatalf("sample fails validation: %v", p)
	}
	if Edition(set) != sqlv1alpha1.EditionEnterpriseCore {
		t.Fatalf("sample must use the production edition")
	}
}

// SQLOP-14: remoteDAC opens TCP 1434 to the operator pods only and sets remote admin connections;
// without it neither exists.
func TestRemoteDACOnlyWhenAsked(t *testing.T) {
	set := newTestSet("ns")
	in, _ := BuildNetworkPolicies(set, "sqlop-system", nil)
	for _, r := range in.Spec.Ingress {
		for _, p := range r.Ports {
			if p.Port.IntValue() == DACPort {
				t.Fatalf("no DAC port without remoteDAC")
			}
		}
	}
	if _, ok := desiredSPConfigure(set, "a")["remote admin connections"]; ok {
		t.Fatalf("remote admin connections untouched without remoteDAC")
	}
	set.Spec.ResourceGovernor = &sqlv1alpha1.ResourceGovernorSpec{RemoteDAC: true}
	in, _ = BuildNetworkPolicies(set, "sqlop-system", nil)
	found := false
	for _, r := range in.Spec.Ingress {
		for _, p := range r.Ports {
			if p.Port.IntValue() == DACPort {
				found = true
				if len(r.From) != 1 || r.From[0].NamespaceSelector == nil || r.From[0].NamespaceSelector.MatchLabels["kubernetes.io/metadata.name"] != "sqlop-system" {
					t.Fatalf("the DAC port only from the operator pods: %+v", r.From)
				}
			}
		}
	}
	if !found || desiredSPConfigure(set, "a")["remote admin connections"] != 1 {
		t.Fatalf("remoteDAC: port and setting expected")
	}
}

// Memory sizes used by the sizing tests: newTestSet's container memory limit and the planned dev
// member's memory request and limit (SQLOP-18).
const (
	fixtureMemoryLimit = "238Gi"
	devMemory          = "6Gi"
	devCPURequest      = "400m"
	devCPULimit        = "1"
)

// sizedSet is the planned dev size (2026-11-23): Burstable 400m/6Gi requests, 1/6Gi limits,
// memoryLimitMB 4608, maxServerMemoryMB 3584. Accepted, with every member below the recommendations.
func sizedSet() *sqlv1alpha1.SQLInstanceSet {
	set := newTestSet("sqlop")
	set.Spec.Resources = corev1.ResourceRequirements{
		Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(devCPURequest), corev1.ResourceMemory: resource.MustParse(devMemory)},
		Limits:   corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(devCPULimit), corev1.ResourceMemory: resource.MustParse(devMemory)},
	}
	set.Spec.Memory = sqlv1alpha1.InstanceMemorySpec{MemoryLimitMB: 4608, MaxServerMemoryMB: 3584}
	return set
}

func warningRules(ws []SizingWarning) map[string]bool {
	out := map[string]bool{}
	for _, w := range ws {
		out[w.Member+":"+w.Rule] = true
	}
	return out
}

// SQLOP-18 (OQ-08): only a value SQL Server cannot start with, or a request above its limit, is
// refused; each refusal is tested at its boundary.
func TestValidateSizingHardRefusals(t *testing.T) {
	if p := Validate(sizedSet()); len(p) != 0 {
		t.Fatalf("the planned dev size must be accepted: %v", p)
	}
	cases := map[string]struct {
		mutate func(s *sqlv1alpha1.SQLInstanceSet)
		want   string
	}{
		"memoryLimitMB below 2048": {func(s *sqlv1alpha1.SQLInstanceSet) {
			s.Spec.Memory = sqlv1alpha1.InstanceMemorySpec{MemoryLimitMB: 2047, MaxServerMemoryMB: 1024}
		}, "below 2048"},
		"maxServerMemoryMB below 1024": {func(s *sqlv1alpha1.SQLInstanceSet) { s.Spec.Memory.MaxServerMemoryMB = 1023 }, "below 1024"},
		"memory request above limit": {func(s *sqlv1alpha1.SQLInstanceSet) {
			s.Spec.Resources.Requests[corev1.ResourceMemory] = resource.MustParse("7Gi")
		}, "requests.memory (7Gi) is above its limit"},
		"cpu request above limit": {func(s *sqlv1alpha1.SQLInstanceSet) {
			s.Spec.Resources.Requests[corev1.ResourceCPU] = resource.MustParse("2")
		}, "requests.cpu (2) is above its limit"},
		"member override below 2048": {func(s *sqlv1alpha1.SQLInstanceSet) {
			s.Spec.Members[1].Memory = &sqlv1alpha1.InstanceMemorySpec{MemoryLimitMB: 1024, MaxServerMemoryMB: 1024}
		}, "member b: spec.members[1].memory.memoryLimitMB (1024)"},
		"member resources override with request above limit": {func(s *sqlv1alpha1.SQLInstanceSet) {
			r := s.Spec.Resources.DeepCopy()
			r.Requests[corev1.ResourceMemory] = resource.MustParse("8Gi")
			s.Spec.Members[2].Resources = r
		}, "member c: spec.members[2].resources.requests.memory"},
	}
	for name, c := range cases {
		s := sizedSet()
		c.mutate(s)
		p := Validate(s)
		if len(p) == 0 || !strings.Contains(strings.Join(p, "; "), c.want) {
			t.Errorf("%s: want a problem containing %q, got %v", name, c.want, p)
		}
	}
	// Exactly at each boundary is accepted.
	s := sizedSet()
	s.Spec.Memory = sqlv1alpha1.InstanceMemorySpec{MemoryLimitMB: 2048, MaxServerMemoryMB: 1024}
	if p := Validate(s); len(p) != 0 {
		t.Fatalf("memoryLimitMB 2048 and maxServerMemoryMB 1024 must be accepted: %v", p)
	}
	s = sizedSet()
	s.Spec.Resources.Limits[corev1.ResourceMemory] = resource.MustParse("2560Mi")
	s.Spec.Resources.Requests[corev1.ResourceMemory] = resource.MustParse("2560Mi")
	s.Spec.Memory = sqlv1alpha1.InstanceMemorySpec{MemoryLimitMB: 2048, MaxServerMemoryMB: 1024}
	if p := Validate(s); len(p) != 0 {
		t.Fatalf("the smallest member SQL Server runs with must be accepted: %v", p)
	}
	// A shared default is reported once, not once per member.
	s = sizedSet()
	s.Spec.Memory.MaxServerMemoryMB = 1000
	if p := Validate(s); len(p) != 1 {
		t.Fatalf("one problem for the shared default expected, got %v", p)
	}
	// SQLOP-18: the set-wide default is checked even when every member overrides it.
	s = sizedSet()
	for i := range s.Spec.Members {
		s.Spec.Members[i].Resources = s.Spec.Resources.DeepCopy()
		s.Spec.Members[i].Memory = &sqlv1alpha1.InstanceMemorySpec{MemoryLimitMB: 4608, MaxServerMemoryMB: 3584}
	}
	if p := Validate(s); len(p) != 0 {
		t.Fatalf("valid default and valid overrides must be accepted: %v", p)
	}
	s.Spec.Memory = sqlv1alpha1.InstanceMemorySpec{MemoryLimitMB: 4608, MaxServerMemoryMB: 1023}
	if p := Validate(s); len(p) != 1 || !strings.Contains(p[0], "spec.memory.maxServerMemoryMB (1023)") || strings.Contains(p[0], "member ") {
		t.Fatalf("an invalid default must be refused even when every member overrides it: %v", p)
	}
	s.Spec.Memory = sizedSet().Spec.Memory
	s.Spec.Resources.Requests[corev1.ResourceCPU] = resource.MustParse("2")
	if p := Validate(s); len(p) != 1 || !strings.Contains(p[0], "spec.resources.requests.cpu (2) is above its limit") {
		t.Fatalf("an unschedulable default must be refused even when every member overrides it: %v", p)
	}
	// Burstable QoS, missing cpu and small margins are not refusals.
	s = sizedSet()
	delete(s.Spec.Resources.Requests, corev1.ResourceCPU)
	delete(s.Spec.Resources.Limits, corev1.ResourceCPU)
	if p := Validate(s); len(p) != 0 {
		t.Fatalf("missing cpu is a recommendation, not a refusal: %v", p)
	}
}

// SQLOP-18 (OQ-08): the operator's own margins are never refusals. A missing container memory
// limit, a container limit at or below memoryLimitMB, and maxServerMemoryMB above memoryLimitMB
// (SQL Server caps it) are accepted and reported as SizingWarnings.
func TestValidateSizingTakenAsGiven(t *testing.T) {
	cases := map[string]struct {
		mutate func(s *sqlv1alpha1.SQLInstanceSet)
		want   []string
	}{
		"maxServerMemoryMB above memoryLimitMB": {func(s *sqlv1alpha1.SQLInstanceSet) { s.Spec.Memory.MaxServerMemoryMB = 4609 },
			[]string{RuleMaxServerMemory}},
		"container limit within 512 MiB of memoryLimitMB": {func(s *sqlv1alpha1.SQLInstanceSet) {
			s.Spec.Memory = sqlv1alpha1.InstanceMemorySpec{MemoryLimitMB: 5633, MaxServerMemoryMB: 3584} // 6Gi = 6144 MiB
		}, []string{RuleContainerHeadroom}},
		"container limit below memoryLimitMB": {func(s *sqlv1alpha1.SQLInstanceSet) {
			s.Spec.Memory = sqlv1alpha1.InstanceMemorySpec{MemoryLimitMB: 8192, MaxServerMemoryMB: 3584}
		}, []string{RuleContainerHeadroom}},
		"no memory limit": {func(s *sqlv1alpha1.SQLInstanceSet) { delete(s.Spec.Resources.Limits, corev1.ResourceMemory) },
			[]string{RuleResourcesSet, RuleGuaranteedQoS}},
		"no resources at all": {func(s *sqlv1alpha1.SQLInstanceSet) { s.Spec.Resources = corev1.ResourceRequirements{} },
			[]string{RuleResourcesSet, RuleGuaranteedQoS}},
		"member resources override smaller than the default memory": {func(s *sqlv1alpha1.SQLInstanceSet) {
			s.Spec.Members[0].Resources = &corev1.ResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("4Gi")},
				Limits:   corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("4Gi")},
			}
		}, []string{RuleContainerHeadroom}},
	}
	for name, c := range cases {
		s := sizedSet()
		c.mutate(s)
		if p := Validate(s); len(p) != 0 {
			t.Errorf("%s: must be accepted as given, got %v", name, p)
		}
		got := warningRules(SizingWarnings(s))
		member := "b"
		if s.Spec.Members[0].Resources != nil {
			member = "a"
		}
		for _, rule := range c.want {
			if !got[member+":"+rule] {
				t.Errorf("%s: want warning %s:%s, got %v", name, member, rule, got)
			}
		}
	}
	// The cap is named in the warning.
	s := sizedSet()
	s.Spec.Memory.MaxServerMemoryMB = 4609
	found := false
	for _, w := range SizingWarnings(s) {
		if w.Rule == RuleMaxServerMemory && strings.Contains(w.Message, "SQL Server caps it at memoryLimitMB") {
			found = true
		}
	}
	if !found {
		t.Fatalf("maxServerMemoryMB above memoryLimitMB must say SQL Server caps it: %+v", SizingWarnings(s))
	}
}

// SQLOP-18: the old rules are warnings, per member, on the member's effective size.
func TestSizingWarnings(t *testing.T) {
	if w := SizingWarnings(newTestSet("sqlop")); len(w) != 0 {
		t.Fatalf("the production-sized fixture meets every recommendation: %+v", w)
	}
	got := warningRules(SizingWarnings(sizedSet()))
	for _, m := range []string{"a", "b", "c"} {
		for _, rule := range []string{RuleGuaranteedQoS, RuleContainerHeadroom, RuleMaxServerMemory} {
			if !got[m+":"+rule] {
				t.Errorf("planned dev size: want %s:%s, got %v", m, rule, got)
			}
		}
		if got[m+":"+RuleResourcesSet] {
			t.Errorf("cpu and memory are both set: %v", got)
		}
	}

	// Each rule alone, starting from the fixture that meets them all.
	cases := map[string]struct {
		mutate func(s *sqlv1alpha1.SQLInstanceSet)
		want   []string
	}{
		"burstable": {func(s *sqlv1alpha1.SQLInstanceSet) {
			s.Spec.Resources.Requests[corev1.ResourceCPU] = resource.MustParse("16")
		}, []string{RuleGuaranteedQoS}},
		"no cpu": {func(s *sqlv1alpha1.SQLInstanceSet) {
			delete(s.Spec.Resources.Requests, corev1.ResourceCPU)
			delete(s.Spec.Resources.Limits, corev1.ResourceCPU)
		}, []string{RuleResourcesSet, RuleGuaranteedQoS}},
		"container headroom under 4096": {func(s *sqlv1alpha1.SQLInstanceSet) {
			s.Spec.Memory.MemoryLimitMB = 239617 // 243712 - 4095
		}, []string{RuleContainerHeadroom}},
		"max server memory gap under 8192": {func(s *sqlv1alpha1.SQLInstanceSet) {
			s.Spec.Memory.MaxServerMemoryMB = 229377 // 237568 - 8191
		}, []string{RuleMaxServerMemory}},
	}
	for name, c := range cases {
		s := newTestSet("sqlop")
		c.mutate(s)
		if p := Validate(s); len(p) != 0 {
			t.Fatalf("%s: a recommendation must not be refused: %v", name, p)
		}
		ws := SizingWarnings(s)
		got := warningRules(ws)
		if len(ws) != 3*len(c.want) {
			t.Errorf("%s: want %v on every member, got %+v", name, c.want, ws)
		}
		for _, m := range []string{"a", "b", "c"} {
			for _, rule := range c.want {
				if !got[m+":"+rule] {
					t.Errorf("%s: want %s:%s, got %v", name, m, rule, got)
				}
			}
		}
	}
	// Limits without requests: the API server defaults the requests to the limits, so the member
	// is Guaranteed and nothing is reported (SQLOP-18).
	s0 := newTestSet("sqlop")
	s0.Spec.Resources.Requests = nil
	if w := SizingWarnings(s0); len(w) != 0 {
		t.Fatalf("limits without requests are Guaranteed (requests default to limits): %+v", w)
	}
	s0 = newTestSet("sqlop")
	delete(s0.Spec.Resources.Requests, corev1.ResourceCPU)
	if w := SizingWarnings(s0); len(w) != 0 {
		t.Fatalf("a cpu limit without a cpu request is Guaranteed for cpu: %+v", w)
	}
	// A request without a limit is Burstable.
	s0 = newTestSet("sqlop")
	delete(s0.Spec.Resources.Limits, corev1.ResourceCPU)
	got = warningRules(SizingWarnings(s0))
	if !got["a:"+RuleGuaranteedQoS] || !got["a:"+RuleResourcesSet] {
		t.Fatalf("a cpu request without a cpu limit is Burstable: %v", got)
	}

	// Exactly at the recommended margins: no warning.
	s := newTestSet("sqlop")
	s.Spec.Memory = sqlv1alpha1.InstanceMemorySpec{MemoryLimitMB: 239616, MaxServerMemoryMB: 231424} // 239616 - 8192
	if w := SizingWarnings(s); len(w) != 0 {
		t.Fatalf("at the recommended margins: %+v", w)
	}

	// Per member: only the member whose effective size is below is reported.
	s = newTestSet("sqlop")
	small := sizedSet()
	s.Spec.Members[1].Resources = small.Spec.Resources.DeepCopy()
	s.Spec.Members[1].Memory = &small.Spec.Memory
	ws := SizingWarnings(s)
	for _, w := range ws {
		if w.Member != "b" || !strings.HasPrefix(w.Message, "member b: ") {
			t.Fatalf("only member b is below the recommendations: %+v", ws)
		}
	}
	if len(ws) != 3 {
		t.Fatalf("member b: three rules expected, got %+v", ws)
	}
}

// SQLOP-18: a member override wins over the set default, as a whole block; without one the
// member uses the default.
func TestEffectiveSizePrecedence(t *testing.T) {
	set := newTestSet("sqlop")
	a := set.Spec.Members[0]
	if r := EffectiveResources(set, a); r.Limits.Memory().String() != fixtureMemoryLimit {
		t.Fatalf("default resources expected, got %v", r)
	}
	if m := EffectiveMemory(set, a); m != set.Spec.Memory {
		t.Fatalf("default memory expected, got %+v", m)
	}
	over := corev1.ResourceRequirements{Limits: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse(devMemory)}}
	a.Resources = &over
	a.Memory = &sqlv1alpha1.InstanceMemorySpec{MemoryLimitMB: 4608, MaxServerMemoryMB: 3584}
	r := EffectiveResources(set, a)
	if r.Limits.Memory().String() != devMemory || len(r.Requests) != 0 || r.Limits.Cpu().String() != "0" {
		t.Fatalf("the override replaces the default as a whole: %v", r)
	}
	if m := EffectiveMemory(set, a); m.MemoryLimitMB != 4608 || m.MaxServerMemoryMB != 3584 {
		t.Fatalf("memory override expected, got %+v", m)
	}
	// The returned resources are a copy: changing them never changes the spec.
	r.Limits[corev1.ResourceMemory] = resource.MustParse("1Gi")
	if a.Resources.Limits.Memory().String() != devMemory {
		t.Fatalf("EffectiveResources must return a copy")
	}
	set.Spec.Members[0] = a
	if v := desiredSPConfigure(set, "a")["max server memory (MB)"]; v != 3584 {
		t.Fatalf("member a sp_configure max server memory %d, want 3584", v)
	}
	if v := desiredSPConfigure(set, "b")["max server memory (MB)"]; v != 221184 {
		t.Fatalf("member b sp_configure max server memory %d, want the default 221184", v)
	}
}

func confVolume(sts *appsv1.StatefulSet) *corev1.ConfigMapVolumeSource {
	for _, v := range sts.Spec.Template.Spec.Volumes {
		if v.Name == "mssql-conf" {
			return v.ConfigMap
		}
	}
	return nil
}

// SQLOP-18: the builder gives each member its effective size; an override changes only that
// member's template, so the staged rollout restarts only that member.
func TestBuilderPerMemberEffectiveSize(t *testing.T) {
	base := newTestSet("sqlop")
	before := map[string]string{}
	for _, m := range base.Spec.Members {
		sts := BuildStatefulSet(base, m)
		before[m.Name] = sts.Annotations[AnnotationTemplateHash]
		if v := confVolume(sts); v == nil || len(v.Items) != 0 {
			t.Fatalf("without overrides every member mounts the default key: %+v", v)
		}
	}
	cm := BuildConfigMap(base)
	for _, m := range []string{"a", "b", "c"} {
		if cm.Data[MemberConfigMapKey(m)] != cm.Data[ConfigMapKeyDefault] {
			t.Fatalf("member key %s must hold the default conf when there is no override", m)
		}
	}

	set := newTestSet("sqlop")
	small := sizedSet()
	set.Spec.Members[1].Resources = small.Spec.Resources.DeepCopy()
	set.Spec.Members[1].Memory = &small.Spec.Memory
	for _, m := range set.Spec.Members {
		sts := BuildStatefulSet(set, m)
		c := sts.Spec.Template.Spec.Containers[0]
		v := confVolume(sts)
		if m.Name != "b" {
			if sts.Annotations[AnnotationTemplateHash] != before[m.Name] {
				t.Fatalf("member %s: another member's override must not change its template", m.Name)
			}
			if c.Resources.Limits.Memory().String() != fixtureMemoryLimit || len(v.Items) != 0 {
				t.Fatalf("member %s keeps the default size: %v %+v", m.Name, c.Resources, v)
			}
			continue
		}
		if sts.Annotations[AnnotationTemplateHash] == before["b"] {
			t.Fatalf("member b's override must change its template (and so restart it)")
		}
		if c.Resources.Requests.Cpu().String() != devCPURequest || c.Resources.Limits.Cpu().String() != devCPULimit ||
			c.Resources.Requests.Memory().String() != devMemory || c.Resources.Limits.Memory().String() != devMemory {
			t.Fatalf("member b resources %v", c.Resources)
		}
		if len(v.Items) != 1 || v.Items[0].Key != MemberConfigMapKey("b") || v.Items[0].Path != "mssql.conf" {
			t.Fatalf("member b mounts its own mssql.conf: %+v", v)
		}
		if sts.Spec.Template.Annotations[AnnotationConfigHash] != hashOf(MemberMSSQLConf(set, m)) {
			t.Fatalf("member b config hash must follow its own mssql.conf")
		}
	}
	cm = BuildConfigMap(set)
	if !strings.Contains(cm.Data[MemberConfigMapKey("b")], "memorylimitmb = 4608") {
		t.Fatalf("member b conf:\n%s", cm.Data[MemberConfigMapKey("b")])
	}
	for _, k := range []string{ConfigMapKeyDefault, MemberConfigMapKey("a"), MemberConfigMapKey("c")} {
		if !strings.Contains(cm.Data[k], "memorylimitmb = 237568") {
			t.Fatalf("%s keeps the default memorylimitmb:\n%s", k, cm.Data[k])
		}
	}

	// A resources-only override changes the container but mounts the default conf.
	set = newTestSet("sqlop")
	set.Spec.Members[2].Resources = small.Spec.Resources.DeepCopy()
	sts := BuildStatefulSet(set, set.Spec.Members[2])
	if v := confVolume(sts); len(v.Items) != 0 {
		t.Fatalf("a resources-only override keeps the default conf key: %+v", v)
	}
	if sts.Spec.Template.Spec.Containers[0].Resources.Limits.Cpu().String() != devCPULimit {
		t.Fatalf("member c resources override not applied")
	}
	// A memory override equal to the default is no change at all.
	set = newTestSet("sqlop")
	same := set.Spec.Memory
	set.Spec.Members[0].Memory = &same
	if BuildStatefulSet(set, set.Spec.Members[0]).Annotations[AnnotationTemplateHash] != before["a"] {
		t.Fatalf("an override equal to the default must not restart the member")
	}
}
