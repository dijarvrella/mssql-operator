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

package setup

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/yaml"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/health"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

type doc struct {
	Kind     string `json:"kind"`
	Metadata struct {
		Name string `json:"name"`
	} `json:"metadata"`
}

func readDocs(t *testing.T, path string) [][]byte {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var out [][]byte
	r := utilyaml.NewYAMLReader(bufio.NewReader(bytes.NewReader(raw)))
	for {
		b, err := r.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if len(bytes.TrimSpace(b)) > 0 {
			out = append(out, b)
		}
	}
	return out
}

// destructive lists what the default ClusterRole must never grant.
var destructive = map[string][]string{
	"statefulsets":           {"delete", "deletecollection", "*"},
	"persistentvolumeclaims": {"delete", "deletecollection", "*"},
	"services":               {"delete", "deletecollection", "*"},
	"configmaps":             {"delete", "deletecollection", "*"},
	"endpointslices":         {"delete", "deletecollection", "*"},
	"sqldatabasegroups":      {"delete", "deletecollection", "*"},
	"pods/exec":              {"create", "get", "*"},
}

func checkRole(t *testing.T, role *rbacv1.ClusterRole) {
	t.Helper()
	for _, rule := range role.Rules {
		for _, res := range rule.Resources {
			if res == "*" {
				t.Errorf("%s grants all resources", role.Name)
			}
			for _, bad := range destructive[res] {
				for _, v := range rule.Verbs {
					if v == bad {
						t.Errorf("%s grants %s on %s", role.Name, v, res)
					}
				}
			}
			if strings.HasPrefix(res, "sqlserver") {
				t.Errorf("%s grants access to legacy resource %s", role.Name, res)
			}
		}
	}
}

// The generated default role and the installer carry only the SQLInstanceSet controller.
func TestDefaultInstallationHasNoLegacyPieces(t *testing.T) {
	role := &rbacv1.ClusterRole{}
	raw, err := os.ReadFile(filepath.Join("..", "..", "config", "rbac", "role.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	if err := yaml.Unmarshal(raw, role); err != nil {
		t.Fatal(err)
	}
	checkRole(t, role)

	var crds, roles []string
	for _, b := range readDocs(t, filepath.Join("..", "..", "dist", "install.yaml")) {
		var d doc
		if err := yaml.Unmarshal(b, &d); err != nil {
			t.Fatal(err)
		}
		switch d.Kind {
		case "CustomResourceDefinition":
			crds = append(crds, d.Metadata.Name)
		case "ValidatingWebhookConfiguration", "MutatingWebhookConfiguration", "Certificate", "Issuer":
			t.Errorf("default installer contains %s/%s", d.Kind, d.Metadata.Name)
		case "ClusterRole", "Role":
			r := &rbacv1.ClusterRole{}
			if err := yaml.Unmarshal(b, r); err != nil {
				t.Fatal(err)
			}
			roles = append(roles, r.Name)
			checkRole(t, r)
		}
	}
	slices.Sort(crds)
	if !slices.Equal(crds, []string{"sqldatabasegroups." + sqlv1alpha1.GroupVersion.Group, "sqldatabasemoves." + sqlv1alpha1.GroupVersion.Group, "sqlinstancesets." + sqlv1alpha1.GroupVersion.Group}) {
		t.Errorf("default installer CRDs: %v", crds)
	}
	for _, r := range roles {
		if strings.Contains(r, "legacy") || strings.Contains(r, "sqlserver") {
			t.Errorf("default installer contains legacy role %s", r)
		}
	}
}

// The legacy role exists separately, so the split is real (and keeps its old permissions).
func TestLegacyRoleIsSeparate(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "..", "config", "legacy", "rbac", "role.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	role := &rbacv1.ClusterRole{}
	if err := yaml.Unmarshal(raw, role); err != nil {
		t.Fatal(err)
	}
	if role.Name != "legacy-manager-role" {
		t.Fatalf("legacy role name %q", role.Name)
	}
	execFound := false
	for _, r := range role.Rules {
		for _, res := range r.Resources {
			if res == "pods/exec" {
				execFound = true
			}
		}
	}
	if !execFound {
		t.Fatalf("expected the legacy role to hold pods/exec (sanity check of the split)")
	}
}

// ---- envtest: what the default manager actually lists and watches ----

type recorder struct {
	mu   sync.Mutex
	reqs []string
}

type recordingRT struct {
	next http.RoundTripper
	rec  *recorder
}

func (r recordingRT) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Method == http.MethodGet {
		r.rec.mu.Lock()
		r.rec.reqs = append(r.rec.reqs, req.URL.Path+"?"+req.URL.RawQuery)
		r.rec.mu.Unlock()
	}
	return r.next.RoundTrip(req)
}

// podCollectionReads returns list/watch requests on pod collections and whether each was filtered.
func (r *recorder) podCollectionReads() (unfiltered, filtered []string) {
	return r.collectionReads("/pods", "instance-set", true)
}

// collectionReads returns list/watch requests on a collection: filtered carry a label selector
// naming label; unfiltered carry none (strict: or one not naming label).
func (r *recorder) collectionReads(suffix, label string, strict bool) (unfiltered, filtered []string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, q := range r.reqs {
		path, query, _ := strings.Cut(q, "?")
		if !strings.HasSuffix(path, suffix) {
			continue
		}
		if strings.Contains(query, "labelSelector=") && strings.Contains(query, label) {
			filtered = append(filtered, q)
		} else if strict || !strings.Contains(query, "labelSelector=") {
			unfiltered = append(unfiltered, q)
		}
	}
	return unfiltered, filtered
}

type noSQL struct{}

func (noSQL) Probe(context.Context, instanceset.Target) (instanceset.InstanceInfo, error) {
	return instanceset.InstanceInfo{}, errors.New("no SQL in this test")
}
func (noSQL) Exec(context.Context, instanceset.Target, string) error { return errors.New("no SQL") }
func (noSQL) Certificate(context.Context, instanceset.Target, string) (*instanceset.CertificateInfo, error) {
	return nil, errors.New("no SQL")
}
func (noSQL) MirroringEndpoints(context.Context, instanceset.Target) ([]instanceset.EndpointInfo, error) {
	return nil, errors.New("no SQL")
}
func (noSQL) Configurations(context.Context, instanceset.Target, []string) (map[string]int64, error) {
	return nil, errors.New("no SQL")
}
func (noSQL) CredentialExists(context.Context, instanceset.Target, string) (bool, error) {
	return false, errors.New("no SQL")
}

type noDNS struct{}

func (noDNS) LookupIPAddr(context.Context, string) ([]net.IPAddr, error) {
	return nil, errors.New("no DNS")
}

func startManager(t *testing.T, legacy bool) (*recorder, client.Client) {
	t.Helper()
	return startManagerWith(t, Options{EnableLegacyControllers: legacy})
}

func startManagerWith(t *testing.T, opts Options) (*recorder, client.Client) {
	t.Helper()
	if os.Getenv("KUBEBUILDER_ASSETS") == "" {
		t.Skip("KUBEBUILDER_ASSETS not set; run via make test")
	}
	env := &envtest.Environment{CRDDirectoryPaths: []string{filepath.Join("..", "..", "config", "crd", "bases")}, ErrorIfCRDPathMissing: true}
	cfg, err := env.Start()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = env.Stop() })
	scheme := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(scheme)
	_ = sqlv1alpha1.AddToScheme(scheme)

	rec := &recorder{}
	mgrCfg := *cfg
	mgrCfg.Wrap(func(rt http.RoundTripper) http.RoundTripper { return recordingRT{next: rt, rec: rec} })
	skip := true // two managers in one test binary register the same controller names
	mgr, err := ctrl.NewManager(&mgrCfg, ctrl.Options{Scheme: scheme, Metrics: metricsserver.Options{BindAddress: "0"},
		Controller: config.Controller{SkipNameValidation: &skip}})
	if err != nil {
		t.Fatal(err)
	}
	opts.OperatorNamespace = "sqlop-system"
	opts.InstanceSet = &instanceset.Reconciler{SQL: noSQL{}, Resolver: noDNS{}}
	if err := Controllers(mgr, opts); err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	go func() { _ = mgr.Start(ctx) }()
	c, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatal(err)
	}
	return rec, c
}

func createSetAndWait(t *testing.T, c client.Client) {
	t.Helper()
	ctx := t.Context()
	ns := "sqlop"
	if err := c.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}); err != nil {
		t.Fatal(err)
	}
	res := corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("2"), corev1.ResourceMemory: resource.MustParse("32Gi")}
	set := &sqlv1alpha1.SQLInstanceSet{
		ObjectMeta: metav1.ObjectMeta{Name: "tier1", Namespace: ns},
		Spec: sqlv1alpha1.SQLInstanceSetSpec{
			AcceptEULA:          true,
			Image:               "ghcr.io/x/mssql@sha256:" + strings.Repeat("a", 64),
			SAPasswordSecretRef: corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: "sa"}, Key: "password"},
			Members: []sqlv1alpha1.InstanceSetMember{
				{Name: "a", NodeSelector: map[string]string{"m": "a"}},
				{Name: "b", NodeSelector: map[string]string{"m": "b"}},
				{Name: "c", NodeSelector: map[string]string{"m": "c"}},
			},
			Resources: corev1.ResourceRequirements{Requests: res, Limits: res.DeepCopy()},
			Memory:    sqlv1alpha1.InstanceMemorySpec{MemoryLimitMB: 20000, MaxServerMemoryMB: 10000},
			Storage:   sqlv1alpha1.InstanceStorageSpec{Size: resource.MustParse("1Gi")},
		},
	}
	if err := c.Create(ctx, set); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(20 * time.Second)
	for {
		sts := &appsv1.StatefulSet{}
		if err := c.Get(ctx, types.NamespacedName{Name: "sqlop-tier1-c", Namespace: ns}, sts); err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("manager did not reconcile the set")
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// The default manager never lists or watches pods cluster-wide: every pod read carries the
// instance-set label selector.
func TestDefaultManagerHasNoClusterWidePodWatch(t *testing.T) {
	rec, c := startManager(t, false)
	createSetAndWait(t, c)
	time.Sleep(time.Second)
	unfiltered, filtered := rec.podCollectionReads()
	if len(unfiltered) != 0 {
		t.Fatalf("unfiltered pod list/watch requests: %v", unfiltered)
	}
	if len(filtered) == 0 {
		t.Fatalf("expected the label-scoped pod watch to be present")
	}
	// The group controller caches only labelled Services and EndpointSlices.
	for _, coll := range []string{"/services", "/endpointslices"} {
		unf, fil := rec.collectionReads(coll, "%2Fgroup", false)
		if len(unf) != 0 {
			t.Fatalf("unfiltered %s list/watch requests: %v", coll, unf)
		}
		// The Service informer starts on the first group's read; the EndpointSlice one is a watch.
		if len(fil) == 0 && coll == "/endpointslices" {
			t.Fatalf("expected the label-scoped %s watch to be present", coll)
		}
	}
	// No controller (the move included) lists or watches Secrets: they are read by name.
	if unf, fil := rec.collectionReads("/secrets", "", true); len(unf)+len(fil) != 0 {
		t.Fatalf("Secret list/watch requests: %v %v", unf, fil)
	}
	rec.mu.Lock()
	defer rec.mu.Unlock()
	for _, q := range rec.reqs {
		if strings.Contains(q, "sqlserverinstances") || strings.Contains(q, "sqlserveravailabilitygroups") {
			t.Fatalf("default manager reads a legacy resource: %s", q)
		}
	}
}

// Control: with the legacy controllers enabled the unfiltered pod watch appears, so the test above
// would catch a regression.
func TestLegacyControllersBringTheClusterWidePodWatch(t *testing.T) {
	rec, c := startManager(t, true)
	createSetAndWait(t, c)
	deadline := time.Now().Add(10 * time.Second)
	for {
		if unfiltered, _ := rec.podCollectionReads(); len(unfiltered) > 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("expected an unfiltered pod watch from the legacy controllers")
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// SQLOP-7: Secret rights. The default ClusterRole may only create and get Secrets (no update,
// patch, list, watch, delete anywhere); writing a tenant's login Secret needs the per-tenant Role,
// whose update/patch are limited to the one Secret name; the credential Role is confined to the
// SQL namespace and grants only update/patch.
const kindRole = "Role"

func TestSecretRightsAreNarrow(t *testing.T) {
	role := &rbacv1.ClusterRole{}
	raw, err := os.ReadFile(filepath.Join("..", "..", "config", "rbac", "role.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	if err := yaml.Unmarshal(raw, role); err != nil {
		t.Fatal(err)
	}
	for _, rule := range role.Rules {
		if !slices.Contains(rule.Resources, "secrets") {
			continue
		}
		for _, v := range rule.Verbs {
			if v != "get" && v != "create" {
				t.Errorf("default ClusterRole grants %s on secrets", v)
			}
		}
	}
	for _, b := range readDocs(t, filepath.Join("..", "..", "config", "tenant-rbac", "role.yaml")) {
		r := &rbacv1.Role{}
		if err := yaml.Unmarshal(b, r); err != nil {
			t.Fatal(err)
		}
		if r.Kind != kindRole {
			t.Fatalf("tenant grant must be a namespaced Role, got %s", r.Kind)
		}
		if r.Annotations["sqlop.digitaldisruptors.tech/login-for"] == "" {
			t.Errorf("the tenant Role must carry the pairing annotation")
		}
		for _, rule := range r.Rules {
			if slices.Contains(rule.Resources, "roles") {
				if !slices.Equal(rule.Verbs, []string{"get"}) || !slices.Equal(rule.ResourceNames, []string{"mssql-operator-tenant-login"}) {
					t.Errorf("the only RBAC read is get on the tenant Role itself: %+v", rule)
				}
				continue
			}
			for _, v := range rule.Verbs {
				switch v {
				case "create":
					// resourceNames cannot restrict create
				case "get", "update", "patch":
					if !slices.Equal(rule.ResourceNames, []string{"oms-sql-login"}) {
						t.Errorf("%s on tenant Secrets must be limited to the login Secret name: %v", v, rule.ResourceNames)
					}
				default:
					t.Errorf("tenant Role grants %s", v)
				}
			}
		}
	}
	for _, b := range readDocs(t, filepath.Join("..", "..", "config", "sql-namespace-rbac", "role.yaml")) {
		var d doc
		_ = yaml.Unmarshal(b, &d)
		if d.Kind != kindRole {
			continue
		}
		r := &rbacv1.Role{}
		_ = yaml.Unmarshal(b, r)
		for _, rule := range r.Rules {
			if len(rule.ResourceNames) == 0 {
				t.Errorf("credential Role must name the credential Secrets: %+v", rule)
			}
			for _, v := range rule.Verbs {
				if v != "update" && v != "patch" {
					t.Errorf("credential Role grants %s", v)
				}
			}
		}
	}
}

// SQLOP-9: the move controller adds no Secret right to the ClusterRole (get and create stay the
// only verbs, checked above); the source credential is read through a namespaced Role that names
// the Secret and grants get only.
func TestMoveSourceSecretRoleIsNarrow(t *testing.T) {
	docs := readDocs(t, filepath.Join("..", "..", "config", "sql-namespace-rbac", "move-source-role.yaml"))
	roles := 0
	for _, b := range docs {
		var d doc
		_ = yaml.Unmarshal(b, &d)
		if d.Kind == "ClusterRole" || d.Kind == "ClusterRoleBinding" {
			t.Fatalf("the source credential must not be granted cluster-wide: %s", d.Kind)
		}
		if d.Kind != kindRole {
			continue
		}
		roles++
		r := &rbacv1.Role{}
		_ = yaml.Unmarshal(b, r)
		if r.Namespace == "" {
			t.Errorf("Role without namespace")
		}
		for _, rule := range r.Rules {
			if !slices.Equal(rule.Resources, []string{"secrets"}) || len(rule.ResourceNames) == 0 || !slices.Equal(rule.Verbs, []string{"get"}) {
				t.Errorf("source credential rule must be get on named Secrets only: %+v", rule)
			}
		}
	}
	if roles != 1 {
		t.Fatalf("want one Role, got %d", roles)
	}
	// The move's generated rules: no delete anywhere, create only on groups (and Leases), never on
	// moves themselves; Secrets untouched.
	role := &rbacv1.ClusterRole{}
	raw, err := os.ReadFile(filepath.Join("..", "..", "config", "rbac", "role.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	if err := yaml.Unmarshal(raw, role); err != nil {
		t.Fatal(err)
	}
	for _, rule := range role.Rules {
		if slices.Contains(rule.Resources, "sqldatabasemoves") && (slices.Contains(rule.Verbs, "create") || slices.Contains(rule.Verbs, "delete")) {
			t.Errorf("the operator must not create or delete moves: %+v", rule)
		}
		if slices.Contains(rule.Resources, "sqldatabasegroups") && slices.Contains(rule.Verbs, "delete") {
			t.Errorf("the operator must not delete groups: %+v", rule)
		}
	}
}

// SQLOP-33: --group-concurrency and --move-concurrency reach the controllers (the gauge
// controller-runtime exports per controller); the other controllers keep one worker.
func TestConcurrencyOptionsReachTheControllers(t *testing.T) {
	startManagerWith(t, Options{GroupConcurrency: 4, MoveConcurrency: 6})
	want := map[string]float64{"sqldatabasegroup": 4, "sqldatabasemove": 6, "sqlinstanceset": 1}
	deadline := time.Now().Add(30 * time.Second)
	for {
		got := map[string]float64{}
		mfs, err := ctrlmetrics.Registry.Gather()
		if err != nil {
			t.Fatal(err)
		}
		for _, mf := range mfs {
			if mf.GetName() != "controller_runtime_max_concurrent_reconciles" {
				continue
			}
			for _, m := range mf.GetMetric() {
				for _, l := range m.GetLabel() {
					if l.GetName() == "controller" {
						got[l.GetValue()] = m.GetGauge().GetValue()
					}
				}
			}
		}
		ok := true
		for c, v := range want {
			if got[c] != v {
				ok = false
			}
		}
		if ok {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("max_concurrent_reconciles %v, want %v", got, want)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// SQLOP-48: the slow-member detector runs only with --slow-member-detection, and then only on a set
// whose spec asks for it.
func TestSlowMemberDetectionNeedsTheFlag(t *testing.T) {
	for _, on := range []bool{false, true} {
		t.Run(map[bool]string{false: "flag off", true: "flag on"}[on], func(t *testing.T) {
			_, c := startManagerWith(t, Options{EnableSlowMemberDetection: on, Health: &health.Runner{Interval: 20 * time.Millisecond}})
			createSetAndWait(t, c)
			set := &sqlv1alpha1.SQLInstanceSet{}
			key := types.NamespacedName{Name: "tier1", Namespace: "sqlop"}
			if err := c.Get(t.Context(), key, set); err != nil {
				t.Fatal(err)
			}
			orig := set.DeepCopy()
			set.Spec.SlowMember = &sqlv1alpha1.SlowMemberSpec{Detection: sqlv1alpha1.SlowMemberDetectionReport}
			if err := c.Patch(t.Context(), set, client.MergeFrom(orig)); err != nil {
				t.Fatal(err)
			}
			judged := func() bool {
				if err := c.Get(t.Context(), key, set); err != nil {
					t.Fatal(err)
				}
				return apimeta.FindStatusCondition(set.Status.Conditions, sqlv1alpha1.ConditionMemberSlow) != nil
			}
			deadline := time.Now().Add(5 * time.Second)
			for !judged() && time.Now().Before(deadline) {
				time.Sleep(100 * time.Millisecond)
			}
			if judged() != on {
				t.Errorf("condition MemberSlow written: %v, want %v", !on, on)
			}
		})
	}
}
