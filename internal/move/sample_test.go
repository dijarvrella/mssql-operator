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

package move

import (
	"os"
	"testing"

	"sigs.k8s.io/yaml"
)

// The sample allowlist (config/samples/move-sources.yaml, SQLOP-18) must be accepted by the parser the
// operator uses, as a dev (production: false) entry whose history hosts are named through the old
// tier's headless Service oms-ag-headless.
func TestSampleMoveSourcesParses(t *testing.T) {
	raw, err := os.ReadFile("../../config/samples/move-sources.yaml")
	if err != nil {
		t.Fatal(err)
	}
	cm := struct {
		Data map[string]string `json:"data"`
	}{}
	if err := yaml.Unmarshal(raw, &cm); err != nil {
		t.Fatal(err)
	}
	doc, ok := cm.Data["move-sources.yaml"]
	if !ok {
		t.Fatal("the sample ConfigMap has no data key move-sources.yaml")
	}
	src, err := ParseSources([]byte(doc))
	if err != nil {
		t.Fatalf("the sample allowlist is refused: %v", err)
	}
	e, ok := src["oms-ag"]
	if !ok {
		t.Fatal("the sample has no entry oms-ag")
	}
	if e.Production == nil || *e.Production {
		t.Fatalf("the sample entry must state production: false, got %v", e.Production)
	}
	want := []string{
		"oms-ag-listener.sql-ag.svc.cluster.local:1433",
		"oms-ag-0.oms-ag-headless.sql-ag.svc.cluster.local:1433",
		"oms-ag-1.oms-ag-headless.sql-ag.svc.cluster.local:1433",
	}
	got := e.Addresses()
	if len(got) != len(want) {
		t.Fatalf("addresses %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("addresses %v, want %v", got, want)
		}
	}
	if tg := e.Target("oms-ag-listener.sql-ag.svc.cluster.local", 1433, "u", "p"); tg.Production || tg.Pin != "" {
		t.Fatalf("dev target must be non-production and unpinned, got production=%v pin=%q", tg.Production, tg.Pin)
	}
}
