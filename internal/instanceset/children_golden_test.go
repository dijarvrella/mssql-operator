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
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
)

// goldenChildren renders every child object the set controller builds from the spec alone (one
// StatefulSet per member, the mssql.conf ConfigMap, the headless Service, the PodDisruptionBudget,
// both NetworkPolicies) and returns the SHA-256 of each one's JSON.
func goldenChildren(t *testing.T, set *sqlv1alpha1.SQLInstanceSet) map[string]string {
	t.Helper()
	out := map[string]string{}
	add := func(name string, obj any) {
		raw, err := json.Marshal(obj)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		sum := sha256.Sum256(raw)
		out[name] = hex.EncodeToString(sum[:])
	}
	for _, m := range set.Spec.Members {
		add("statefulset-"+m.Name, BuildStatefulSet(set, m))
	}
	add("configmap", BuildConfigMap(set))
	add("headless-service", BuildHeadlessService(set))
	add("pdb", BuildPDB(set))
	seen := metav1.NewTime(time.Date(2026, 11, 24, 12, 0, 0, 0, time.UTC))
	in, eg := BuildNetworkPolicies(set, "sqlop-system", []sqlv1alpha1.ResolvedAddress{
		{Hostname: "s3.us-east-va.io.cloud.ovh.us", Address: "51.81.1.1", LastSeen: seen},
	})
	add("netpol-ingress", in)
	add("netpol-egress", eg)
	return out
}

// childrenGoldenMain are the hashes of the children of newTestSet as rendered by main 57def6f
// (before SQLOP-19), recorded by running this test there (fork CI run 45407010014, branch
// sqlop-19-golden-main = 57def6f plus this file). A set that does not use the SQLOP-19
// fields must render exactly these bytes, so the operator upgrade restarts no member and changes
// no Service, PDB or NetworkPolicy.
var childrenGoldenMain = map[string]string{
	"configmap":        "8971c8269971befcd0eea519962bac021e37caa607b67f5cbf7683881d66cac5",
	"headless-service": "23170cf33ede7ea9312bd7ef74b2a30b4c430816943019f52d9b179c1764ea11",
	"netpol-egress":    "8e1274f78a210d4ab8dc79af2e478371b0173de950642e0120971a0834c7c837",
	"netpol-ingress":   "bd71072f2970355b5d1a67b74847cd748db735ea8bc5c707b0900c357982fa98",
	"pdb":              "324afe95a24e15336433398666b168d849249c7296a73b8b881f5e0fb4ead6b5",
	"statefulset-a":    "5e5ea118556dce278403fbe8c3c36075ccb75432e983af404ee08d1cff69e082",
	"statefulset-b":    "85c0533655acad1fcd88a69b4a78930c1b28575d8e54a1f6ebe595f5fd166ebb",
	"statefulset-c":    "0762fb88a1495b21cc67a37c068d2627bc3a8a3ac8bfbc04542dd1381a53d3b4",
}

func compareGolden(t *testing.T, what string, got map[string]string) {
	t.Helper()
	if len(childrenGoldenMain) == 0 {
		keys := make([]string, 0, len(got))
		for k := range got {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		var b strings.Builder
		for _, k := range keys {
			fmt.Fprintf(&b, "\t%q: %q,\n", k, got[k])
		}
		t.Fatalf("no golden hashes recorded yet; %s renders:\n%s", what, b.String())
	}
	for k, want := range childrenGoldenMain {
		if got[k] != want {
			t.Errorf("%s: child %s renders %s, main rendered %s", what, k, got[k], want)
		}
	}
	for k := range got {
		if _, ok := childrenGoldenMain[k]; !ok {
			t.Errorf("%s: unexpected child %s", what, k)
		}
	}
}

func TestChildrenByteIdenticalToMain(t *testing.T) {
	compareGolden(t, "newTestSet", goldenChildren(t, newTestSet("sqlop")))
}
