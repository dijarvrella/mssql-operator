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
		if ps.NodeSelector["sqlop.squiderp.net/member"] != m.Name || len(ps.NodeSelector) != 1 {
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
		if c.Resources.Limits.Memory().String() != "238Gi" {
			t.Fatalf("resources %v", c.Resources)
		}
		if c.ReadinessProbe.Exec == nil || c.LivenessProbe.Exec == nil || c.StartupProbe.Exec == nil {
			t.Fatalf("probes must be exec probes (no network rule needed)")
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
		"requests != limits": func(s *sqlv1alpha1.SQLInstanceSet) {
			s.Spec.Resources.Requests[corev1.ResourceCPU] = resource.MustParse("30")
		},
		"memoryLimitMB too close to the limit": func(s *sqlv1alpha1.SQLInstanceSet) { s.Spec.Memory.MemoryLimitMB = 243000 },
		"maxServerMemory too high":             func(s *sqlv1alpha1.SQLInstanceSet) { s.Spec.Memory.MaxServerMemoryMB = 237000 },
		"reserved conf key": func(s *sqlv1alpha1.SQLInstanceSet) {
			s.Spec.MSSQLConf = map[string]string{"memory.memorylimitmb": "1"}
		},
		"same node selector": func(s *sqlv1alpha1.SQLInstanceSet) {
			s.Spec.Members[1].NodeSelector = map[string]string{"sqlop.squiderp.net/member": "a"}
		},
		"duplicate member":      func(s *sqlv1alpha1.SQLInstanceSet) { s.Spec.Members[2].Name = "a" },
		"two members":           func(s *sqlv1alpha1.SQLInstanceSet) { s.Spec.Members = s.Spec.Members[:2] },
		"client without select": func(s *sqlv1alpha1.SQLInstanceSet) { s.Spec.Network.Clients[0].NamespaceSelector = nil },
		"bad cidr":              func(s *sqlv1alpha1.SQLInstanceSet) { s.Spec.Network.BackupEgress.CIDRs = []string{"51.81/16"} },
		"no storage":            func(s *sqlv1alpha1.SQLInstanceSet) { s.Spec.Storage.Size = resource.Quantity{} },
		"no memory limit": func(s *sqlv1alpha1.SQLInstanceSet) {
			delete(s.Spec.Resources.Limits, corev1.ResourceMemory)
		},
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
		fakeResolver{"s3.us-east-va.io.cloud.ovh.us": {"51.81.92.24", "2604:2dc0:101:500::1"}}, set.Spec.Network.BackupEgress.Hostnames, nil, now)
	if len(addrs) != 1 || addrs[0].Address != "51.81.92.24" {
		t.Fatalf("IPv4 only expected: %+v", addrs)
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
	return MemberView{Name: name, PodExists: true, PodUID: "uid-" + name, Ready: true, Reachable: true,
		Configured: true, UpToDate: upToDate, Primaries: primaries}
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
	// Restarting: old pod still there -> delete; new pod not healthy -> wait; healthy -> verify.
	cur = &sqlv1alpha1.RolloutStatus{Member: "a", Phase: PhaseRestarting, PodUID: "uid-a"}
	if d := PlanRollout(gated, cur); d.Action != ActionDeletePod {
		t.Fatalf("delete old pod: %+v", d)
	}
	newPod := []MemberView{{Name: "a", PodExists: true, PodUID: "new", UpToDate: true}, healthyView("b", 0, true), healthyView("c", 0, true)}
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
	ep := EndpointSQL("sqlop_ep_a", 5022)
	for _, want := range []string{"LISTENER_PORT = 5022", "AUTHENTICATION = CERTIFICATE [sqlop_ep_a]", "ENCRYPTION = REQUIRED ALGORITHM AES", "IF NOT EXISTS"} {
		if !strings.Contains(ep, want) {
			t.Fatalf("endpoint missing %q", want)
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

func TestConfigureMemberOrderAndPeers(t *testing.T) {
	f := newFakeSQL()
	tg := Target{Host: "10.0.0.1", Port: 1433, User: "sa", Password: "x"}
	res, err := ConfigureMember(context.Background(), f, tg, MemberConfig{
		Member: "a", SetName: "tier1", MasterKeyPassword: "pw", EndpointPort: 5022, CertValidity: time.Hour,
		SPConfigure: map[string]int64{"max server memory (MB)": 1},
		PeerCerts:   map[string][]byte{"b": {1}, "c": nil},
		Credential:  &Credential{URL: "s3://h/b", AccessKey: "a", SecretKey: "s"},
	}, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if res.PeersConfigured != 1 || res.Certificate == nil {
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

	// A credential failure must not leak the secret into the error.
	f.failExec = "CREDENTIAL"
	_, err = ConfigureMember(context.Background(), f, tg, MemberConfig{Member: "a", Credential: &Credential{URL: "s3://h/b", AccessKey: "a", SecretKey: "TOPSECRET"}}, time.Now())
	if err == nil || strings.Contains(err.Error(), "TOPSECRET") {
		t.Fatalf("credential error must be generic: %v", err)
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
