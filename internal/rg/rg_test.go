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
	"strings"
	"testing"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

func spec() *sqlv1alpha1.ResourceGovernorSpec {
	return &sqlv1alpha1.ResourceGovernorSpec{
		Enabled: true,
		Pools: []sqlv1alpha1.ResourcePoolSpec{
			{Name: "rgp_medium", CapCPUPercent: 50},
			{Name: "rgp_small", CapCPUPercent: 25},
		},
		Classes: []sqlv1alpha1.ResourceClassSpec{
			{Name: "large", OwnPool: &sqlv1alpha1.ResourcePoolSpec{Name: "rgp_x", CapCPUPercent: 30}, MaxDOP: 2, RequestMaxMemoryGrantPercent: 10, GroupMaxRequests: 40},
			{Name: "medium", Pool: "rgp_medium", MaxDOP: 2, RequestMaxMemoryGrantPercent: 10, GroupMaxRequests: 20},
			{Name: "small", Pool: "rgp_small", MaxDOP: 2, GroupMaxRequests: 10},
		},
		DefaultClass: "small",
	}
}

var tenants = []Tenant{
	{Group: "skoolkraft", Login: "oms_skoolkraft", Class: "large"},
	{Group: "crusters", Login: "oms_crusters", Class: "medium"},
	{Group: "blutub", Login: "oms_blutub"},
}

func TestClassifierIsAPureRule(t *testing.T) {
	sql := ClassifierSQL()
	for _, want := range []string{"WITH SCHEMABINDING", "SUSER_SNAME()", "ORIGINAL_DB_NAME()", "N'__b'", "RETURN N'default'", "version: " + ClassifierVersion()} {
		if !strings.Contains(sql, want) {
			t.Errorf("classifier lacks %q", want)
		}
	}
	for _, bad := range []string{"FROM ", "SELECT", "oms_skoolkraft", "WAITFOR"} {
		if strings.Contains(sql, bad) {
			t.Errorf("classifier must not contain %q (no table access, no per-tenant branch)", bad)
		}
	}
	if v := ClassifierVersion(); len(v) != 12 || !strings.Contains(ClassifierSQL(), v) {
		t.Fatalf("stable 12-hex version")
	}
}

func TestDesiredStages(t *testing.T) {
	s := spec()
	cfg, probs := Desired(s, tenants, 2)
	if len(probs) != 0 {
		t.Fatalf("problems: %v", probs)
	}
	// Labels only: every pool at defaults, every group at defaults, one group per tenant, own pool for large.
	if len(cfg.Pools) != 3 || len(cfg.Groups) != 4 { // three tenants + the operator's probe group
		t.Fatalf("pools %v groups %v", cfg.Pools, cfg.Groups)
	}
	for _, p := range cfg.Pools {
		if p.CapCPU != 100 || p.MaxCPU != 100 {
			t.Fatalf("no caps without stages.capCPU: %+v", p)
		}
	}
	for _, g := range cfg.Groups {
		if g.MaxDOP != 0 || g.RequestMaxMemory != 25 || g.MaxRequests != 0 {
			t.Fatalf("no limits without the stages: %+v", g)
		}
		if g.Name == "oms_skoolkraft" && g.Pool != "rgp_oms_skoolkraft" || g.Name == "oms_blutub" && g.Pool != "rgp_small" || g.Name == ProbeGroup && g.Pool != DefaultPool {
			t.Fatalf("pool placement: %+v", g)
		}
	}
	labels := cfg.Fingerprint()
	s.Stages = sqlv1alpha1.ResourceGovernorStages{CapCPU: true, PerQueryLimits: true, RequestsAtOnce: true}
	cfg2, _ := Desired(s, tenants, 2)
	if cfg2.Fingerprint() == labels || cfg2.Classifier != cfg.Classifier {
		t.Fatalf("limits change the fingerprint, never the classifier")
	}
	for _, p := range cfg2.Pools {
		if p.Name == "rgp_oms_skoolkraft" && p.CapCPU != 30 {
			t.Fatalf("own pool cap: %+v", p)
		}
	}
	// MaxDOP above the server setting is refused unless allowed.
	s.Classes[0].MaxDOP = 4
	if _, probs := Desired(s, tenants, 2); len(probs) == 0 || !strings.Contains(probs[0], "maxDOP 4") {
		t.Fatalf("maxDOP guard: %v", probs)
	}
	s.AllowRaiseAboveServerMaxDOP = true
	if _, probs := Desired(s, tenants, 2); len(probs) != 0 {
		t.Fatalf("allowed: %v", probs)
	}
}

func TestDesiredProblems(t *testing.T) {
	s := spec()
	s.Classes = append(s.Classes, sqlv1alpha1.ResourceClassSpec{Name: "bad", Pool: "rgp_none"})
	_, probs := Desired(s, append(tenants, Tenant{Group: "dup", Login: "oms_blutub"}, Tenant{Group: "x", Login: "oms_x", Class: "nope"}), 2)
	joined := strings.Join(probs, "; ")
	for _, want := range []string{"rgp_none is not in pools", "share login oms_blutub", "resourceClass nope"} {
		if !strings.Contains(joined, want) {
			t.Errorf("problems lack %q: %s", want, joined)
		}
	}
}

func member(c Config) Member {
	c.Pools = append([]Pool(nil), c.Pools...)
	c.Groups = append([]Group(nil), c.Groups...)
	return Member{Config: c, FunctionVersion: c.Classifier}
}

func TestPlanFreshInstallThenNothing(t *testing.T) {
	d, _ := Desired(spec(), tenants, 2)
	r := Plan(d, Member{}, Options{})
	text := strings.Join(r.Statements, "\n")
	if !r.ClassifierChange || !strings.Contains(text, "CREATE RESOURCE POOL [rgp_medium]") || !strings.Contains(text, "CREATE WORKLOAD GROUP [oms_skoolkraft]") ||
		!strings.Contains(text, "CREATE FUNCTION dbo.sqlop_rg_classifier") || r.Statements[len(r.Statements)-1] != ReconfigureSQL {
		t.Fatalf("fresh install: %s", text)
	}
	if strings.Contains(text, "DROP") || strings.Contains(text, "CLASSIFIER_FUNCTION = NULL") {
		t.Fatalf("nothing to drop on a fresh member: %s", text)
	}
	// Same configuration observed: nothing at all, no RECONFIGURE.
	if r := Plan(d, member(d), Options{Enforce: false}); len(r.Statements) != 0 {
		t.Fatalf("compare before altering: %v", r.Statements)
	}
	if Expected(d, member(d)).Fingerprint() != d.Fingerprint() {
		t.Fatalf("expected equals desired on a clean member")
	}
}

func TestPlanCapChangeNeverTouchesClassifier(t *testing.T) {
	s := spec()
	d, _ := Desired(s, tenants, 2)
	s.Stages.CapCPU = true
	d2, _ := Desired(s, tenants, 2)
	r := Plan(d2, member(d), Options{Enforce: false})
	text := strings.Join(r.Statements, "\n")
	if r.ClassifierChange || strings.Contains(text, "FUNCTION") || strings.Contains(text, "CLASSIFIER") {
		t.Fatalf("a cap change must not touch the classifier: %s", text)
	}
	if !strings.Contains(text, "ALTER RESOURCE POOL [rgp_medium] WITH (MIN_CPU_PERCENT = 0, MAX_CPU_PERCENT = 100, CAP_CPU_PERCENT = 50") || r.Statements[len(r.Statements)-1] != ReconfigureSQL {
		t.Fatalf("cap change: %s", text)
	}
}

func TestPlanNewTenantOnlyCreatesItsGroup(t *testing.T) {
	d, _ := Desired(spec(), tenants, 2)
	d2, _ := Desired(spec(), append(tenants, Tenant{Group: "new", Login: "oms_new"}), 2)
	r := Plan(d2, member(d), Options{Enforce: false})
	if r.ClassifierChange || len(r.Statements) != 2 || !strings.HasPrefix(r.Statements[0], "CREATE WORKLOAD GROUP [oms_new]") {
		t.Fatalf("a new tenant needs only its group: %v", r.Statements)
	}
}

func TestPlanDisabledByHandIsRespected(t *testing.T) {
	d, _ := Desired(spec(), tenants, 2)
	o := member(d)
	o.Enabled = false
	if r := Plan(d, o, Options{Enforce: false}); !r.DisabledByHand || len(r.Statements) != 0 {
		t.Fatalf("a manual DISABLE is reported, not reverted: %+v", r)
	}
	if r := Plan(d, o, Options{Enforce: true}); len(r.Statements) != 1 || r.Statements[0] != ReconfigureSQL {
		t.Fatalf("enforce re-enables with RECONFIGURE only: %v", r.Statements)
	}
	// Even a cap change is held on a member disabled by hand (RECONFIGURE would re-enable it).
	s := spec()
	s.Stages.CapCPU = true
	d2, _ := Desired(s, tenants, 2)
	if r := Plan(d2, o, Options{Enforce: false}); len(r.Statements) != 0 {
		t.Fatalf("no change on a member disabled by hand: %v", r.Statements)
	}
}

func TestPlanSpecDisabled(t *testing.T) {
	d, _ := Desired(spec(), tenants, 2)
	s := spec()
	s.Enabled = false
	off, _ := Desired(s, tenants, 2)
	if r := Plan(off, member(d), Options{Enforce: false}); len(r.Statements) != 1 || r.Statements[0] != DisableSQL {
		t.Fatalf("enabled false: DISABLE only: %v", r.Statements)
	}
	o := member(d)
	o.Enabled = false
	if r := Plan(off, o, Options{Enforce: false}); len(r.Statements) != 0 {
		t.Fatalf("already disabled: nothing: %v", r.Statements)
	}
}

func TestPlanRefusals(t *testing.T) {
	d, _ := Desired(spec(), tenants, 2)
	o := member(d)
	o.Classifier = "foreign:dbo.rg_classifier"
	if r := Plan(d, o, Options{Enforce: false}); len(r.Statements) != 0 || len(r.Problems) != 1 {
		t.Fatalf("foreign classifier: %+v", r)
	}
	o = member(d)
	for i := range o.Groups {
		if o.Groups[i].Name == "oms_blutub" {
			o.Groups[i].Pool = "rgp_medium"
		}
	}
	r := Plan(d, o, Options{Enforce: false})
	if len(r.Problems) != 1 || !strings.Contains(r.Problems[0], "never moved") || strings.Contains(strings.Join(r.Statements, " "), "oms_blutub") {
		t.Fatalf("pool move refused: %+v", r)
	}
}

func TestPlanClassifierUpgrade(t *testing.T) {
	d, _ := Desired(spec(), tenants, 2)
	o := member(d)
	o.Classifier, o.FunctionVersion = "000000000000", "000000000000"
	r := Plan(d, o, Options{Enforce: false})
	text := strings.Join(r.Statements, "\n")
	iNull, iDrop, iCreate := strings.Index(text, "CLASSIFIER_FUNCTION = NULL"), strings.Index(text, "DROP FUNCTION"), strings.Index(text, "CREATE FUNCTION")
	if !r.ClassifierChange || iNull < 0 || iDrop < iNull || iCreate < iDrop {
		t.Fatalf("detach, drop, create in that order: %s", text)
	}
}

// Every per-read cap is above its call's own bound (SQLOP-8: a 5 s cap cut longer statements).
func TestReadCapsAboveCallBounds(t *testing.T) {
	if capSeconds(sessionBound) <= int(sessionBound.Seconds()) || capSeconds(observeBound) <= int(observeBound.Seconds()) {
		t.Fatalf("caps must exceed the call bounds: %d %d", capSeconds(sessionBound), capSeconds(observeBound))
	}
	if !strings.Contains(dsn(instanceset.Target{Host: "h", Port: 1, User: "u", Password: "p"}, "h:1", "master", "a", capSeconds(sessionBound)), "connection+timeout=65") {
		t.Fatalf("the session DSN carries the 65 s cap")
	}
}
