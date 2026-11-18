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

package rg

import (
	"os"
	"strings"
	"testing"
)

// The Resource Governor controller only reads (sets, groups, Secrets by name) and writes the set's
// status and Events: no create, update or delete on anything else.
func TestRBACMarkersReadOnly(t *testing.T) {
	src, err := os.ReadFile("controller.go")
	if err != nil {
		t.Fatal(err)
	}
	for line := range strings.SplitSeq(string(src), "\n") {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, "// +kubebuilder:rbac:") {
			continue
		}
		write := strings.Contains(line, "create") || strings.Contains(line, "update") || strings.Contains(line, "patch") || strings.Contains(line, "delete")
		if write && !strings.Contains(line, "resources=sqlinstancesets/status") && !strings.Contains(line, "resources=events") {
			t.Errorf("write verb outside the set status and Events: %s", line)
		}
		if strings.Contains(line, "resources=secrets") && (strings.Contains(line, "list") || strings.Contains(line, "watch")) {
			t.Errorf("secrets by name only: %s", line)
		}
	}
}
