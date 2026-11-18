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
	"fmt"
	"strings"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
)

// Member is what one member reports (normalized), plus what the plan needs beyond the fingerprint.
type Member struct {
	Config
	ReconfigurePending bool
	// FunctionVersion is the version of dbo.sqlop_rg_classifier if the function exists ("" = no
	// such function; "unknown" = exists without a version line).
	FunctionVersion string
	ServerMaxDOP    int32
}

// Statements of the off switch and of the rescue.
const (
	DisableSQL     = "ALTER RESOURCE GOVERNOR DISABLE;"
	ReconfigureSQL = "ALTER RESOURCE GOVERNOR RECONFIGURE;"
)

// Options of a plan.
type Options struct {
	// Enforce re-enables a member disabled by hand (spec, or the operator's own rollback).
	Enforce bool
	// DropLeftoverPools drops rgp_* pools that are not wanted and have no workload group.
	DropLeftoverPools bool
}

// Result is a plan for one member.
type Result struct {
	// Leftover are rgp_* pools not wanted and without a workload group (no session can be in them).
	Leftover []string
	// Statements are separate batches, in order, all in master.
	Statements []string
	// ClassifierChange: the plan replaces or installs the classifier (cap or limit changes never do).
	ClassifierChange bool
	// DisabledByHand: the operator's classifier is configured but Resource Governor is disabled and
	// the spec wants it enabled: someone ran DISABLE. Nothing is planned unless enforce.
	DisabledByHand bool
	// Problems are refusals for a person (a pool move, a foreign classifier); refused objects are
	// left out, the rest of the plan stands.
	Problems []string
	// AdditionsOnly: the plan only creates pools and workload groups (plus RECONFIGURE) on an
	// enabled member with no reconfiguration pending, and touches no existing object and not the
	// classifier.
	AdditionsOnly bool
}

func q(s string) string  { return "[" + strings.ReplaceAll(s, "]", "]]") + "]" }
func qs(s string) string { return "N'" + strings.ReplaceAll(s, "'", "''") + "'" }

func poolWith(p Pool) string {
	return fmt.Sprintf("WITH (MIN_CPU_PERCENT = %d, MAX_CPU_PERCENT = %d, CAP_CPU_PERCENT = %d, MIN_MEMORY_PERCENT = %d, MAX_MEMORY_PERCENT = %d)",
		p.MinCPU, p.MaxCPU, p.CapCPU, p.MinMemory, p.MaxMemory)
}

func groupWith(g Group) string {
	return fmt.Sprintf("WITH (IMPORTANCE = MEDIUM, REQUEST_MAX_MEMORY_GRANT_PERCENT = %d, MAX_DOP = %d, GROUP_MAX_REQUESTS = %d)",
		g.RequestMaxMemory, g.MaxDOP, g.MaxRequests)
}

// Plan compares the desired configuration with a member and returns the statements that make the
// member equal to it. It compares before altering: nothing differs, nothing is planned (no
// RECONFIGURE either unless one is pending). It never drops a pool or a group, never moves a group
// to another pool (a group with sessions cannot move; a person drops it when it has none), never
// replaces a classifier it did not create, and never re-enables a member someone disabled by hand
// unless enforce.
func Plan(d Config, o Member, opts Options) Result {
	var r Result
	enforce := opts.Enforce
	if !d.Enabled {
		if o.Enabled {
			r.Statements = []string{DisableSQL}
		}
		return r
	}
	if name, ok := strings.CutPrefix(o.Classifier, "foreign:"); ok {
		r.Problems = append(r.Problems, fmt.Sprintf("another classifier function (%s) is configured; the operator never replaces it", name))
		return r
	}
	if !o.Enabled && o.Classifier != "" {
		r.DisabledByHand = true
		if !enforce {
			return r
		}
	}
	obsPools := map[string]Pool{}
	for _, p := range o.Pools {
		obsPools[strings.ToLower(p.Name)] = p
	}
	for _, p := range d.Pools {
		op, ok := obsPools[strings.ToLower(p.Name)]
		switch {
		case !ok:
			r.Statements = append(r.Statements, fmt.Sprintf("CREATE RESOURCE POOL %s %s;", q(p.Name), poolWith(p)))
		case op.key() != p.key():
			r.Statements = append(r.Statements, fmt.Sprintf("ALTER RESOURCE POOL %s %s;", q(p.Name), poolWith(p)))
		}
	}
	obsGroups := map[string]Group{}
	for _, g := range o.Groups {
		obsGroups[strings.ToLower(g.Name)] = g
	}
	for _, g := range d.Groups {
		og, ok := obsGroups[strings.ToLower(g.Name)]
		switch {
		case !ok:
			r.Statements = append(r.Statements, fmt.Sprintf("CREATE WORKLOAD GROUP %s %s USING %s;", q(g.Name), groupWith(g), q(g.Pool)))
		case !strings.EqualFold(og.Pool, g.Pool):
			r.Problems = append(r.Problems, fmt.Sprintf("workload group %s is in pool %s, the spec wants %s: a group is never moved (drop it by hand when it has no sessions)", g.Name, og.Pool, g.Pool))
		case og.key() != g.key():
			r.Statements = append(r.Statements, fmt.Sprintf("ALTER WORKLOAD GROUP %s %s;", q(g.Name), groupWith(g)))
		}
	}
	var drops []string
	var total int
	r.Leftover, drops, total = leftovers(d, o, opts)
	if total > maxPools {
		r.Problems = append(r.Problems, fmt.Sprintf("%d pools would exist (with %d not wanted any more: %v), SQL Server allows %d; nothing is created. "+
			"Drop leftover pools (spec.resourceGovernor.dropLeftoverPools) or reduce own-pool classes", total, len(r.Leftover), r.Leftover, maxPools))
		r.Statements = nil
		return r
	}
	r.Statements = append(r.Statements, drops...)
	if o.Classifier != d.Classifier || o.FunctionVersion != d.Classifier {
		r.ClassifierChange = true
		if o.Classifier != "" {
			// Detach the configured (older) version first; it cannot be dropped while configured.
			r.Statements = append(r.Statements, "ALTER RESOURCE GOVERNOR WITH (CLASSIFIER_FUNCTION = NULL);", ReconfigureSQL)
		}
		if o.FunctionVersion != "" {
			r.Statements = append(r.Statements, "DROP FUNCTION dbo."+ClassifierName+";")
		}
		r.Statements = append(r.Statements, "EXEC ("+qs(ClassifierSQL())+");",
			fmt.Sprintf("ALTER RESOURCE GOVERNOR WITH (CLASSIFIER_FUNCTION = dbo.%s);", ClassifierName))
	}
	if len(r.Statements) > 0 || o.ReconfigurePending || !o.Enabled {
		r.Statements = append(r.Statements, ReconfigureSQL)
	}
	// A pending reconfiguration would be activated by the RECONFIGURE at the end: not an addition.
	r.AdditionsOnly = o.Enabled && !o.ReconfigurePending && !r.ClassifierChange && additionsOnly(r.Statements)
	return r
}

func additionsOnly(stmts []string) bool {
	for _, st := range stmts {
		if st != ReconfigureSQL && !strings.HasPrefix(st, "CREATE RESOURCE POOL ") && !strings.HasPrefix(st, "CREATE WORKLOAD GROUP ") {
			return false
		}
	}
	return len(stmts) > 0
}

// leftovers returns the rgp_* pools not wanted and without a workload group, the DROP statements
// for them when allowed, and the number of pools that will exist on the member (the 64-pool limit).
func leftovers(d Config, o Member, opts Options) ([]string, []string, int) {
	wantPool := map[string]bool{"default": true, "internal": true}
	for _, p := range d.Pools {
		wantPool[strings.ToLower(p.Name)] = true
	}
	used := map[string]bool{}
	for _, g := range o.Groups {
		used[strings.ToLower(g.Pool)] = true
	}
	total := len(d.Pools) + 2
	var left, drops []string
	for _, p := range o.Pools {
		if wantPool[strings.ToLower(p.Name)] {
			continue
		}
		if strings.HasPrefix(strings.ToLower(p.Name), "rgp_") && !used[strings.ToLower(p.Name)] {
			left = append(left, p.Name)
			if opts.DropLeftoverPools {
				drops = append(drops, fmt.Sprintf("DROP RESOURCE POOL %s;", q(p.Name)))
				continue
			}
		}
		total++
	}
	return left, drops, total
}

// PoolFor returns the pool a tenant's workload group belongs to under spec ("" when the class is
// unknown): the class's shared pool, or rgp_<login> for an own-pool class.
func PoolFor(spec *sqlv1alpha1.ResourceGovernorSpec, class, login string) string {
	if class == "" {
		class = spec.DefaultClass
	}
	for _, c := range spec.Classes {
		if c.Name == class {
			if c.OwnPool != nil {
				return "rgp_" + login
			}
			return c.Pool
		}
	}
	return ""
}

// Expected returns the configuration a member has after a successful plan: the desired one, with
// the member's own extra (undeclared) pools and groups and refused moves kept.
func Expected(d Config, o Member) Config {
	if !d.Enabled {
		e := o.Config
		e.Enabled = false
		return e
	}
	e := Config{Enabled: true, Classifier: d.Classifier}
	want := map[string]bool{}
	for _, p := range d.Pools {
		e.Pools = append(e.Pools, p)
		want["p:"+strings.ToLower(p.Name)] = true
	}
	for _, p := range o.Pools {
		if !want["p:"+strings.ToLower(p.Name)] {
			e.Pools = append(e.Pools, p)
		}
	}
	obsGroups := map[string]Group{}
	for _, g := range o.Groups {
		obsGroups[strings.ToLower(g.Name)] = g
	}
	for _, g := range d.Groups {
		if og, ok := obsGroups[strings.ToLower(g.Name)]; ok && !strings.EqualFold(og.Pool, g.Pool) {
			e.Groups = append(e.Groups, og) // refused move: stays as it is
		} else {
			e.Groups = append(e.Groups, g)
		}
		want["g:"+strings.ToLower(g.Name)] = true
	}
	for _, g := range o.Groups {
		if !want["g:"+strings.ToLower(g.Name)] {
			e.Groups = append(e.Groups, g)
		}
	}
	return e
}

// Record renders a configuration for status (last good).
func Record(c Config) sqlv1alpha1.ResourceGovernorConfigRecord {
	rec := sqlv1alpha1.ResourceGovernorConfigRecord{Fingerprint: c.Fingerprint(), Enabled: c.Enabled, Classifier: c.Classifier}
	for _, p := range c.Pools {
		rec.Pools = append(rec.Pools, sqlv1alpha1.ResourceGovernorPoolRecord{Name: p.Name, MinCPU: p.MinCPU, MaxCPU: p.MaxCPU, CapCPU: p.CapCPU, MinMemory: p.MinMemory, MaxMemory: p.MaxMemory})
	}
	for _, g := range c.Groups {
		rec.Groups = append(rec.Groups, sqlv1alpha1.ResourceGovernorGroupRecord{Name: g.Name, Pool: g.Pool, MaxDOP: g.MaxDOP, RequestMaxMemory: g.RequestMaxMemory, MaxRequests: g.MaxRequests})
	}
	return rec
}

// FromRecord turns a recorded configuration back into a Config. The classifier is not part of what
// a restore brings back: the operator can only create its CURRENT classifier text, so the restore
// target carries the current version (the controller keeps a member's own installed classifier).
func FromRecord(rec *sqlv1alpha1.ResourceGovernorConfigRecord) Config {
	c := Config{Enabled: rec.Enabled, Classifier: ClassifierVersion()}
	for _, p := range rec.Pools {
		c.Pools = append(c.Pools, Pool{Name: p.Name, MinCPU: p.MinCPU, MaxCPU: p.MaxCPU, CapCPU: p.CapCPU, MinMemory: p.MinMemory, MaxMemory: p.MaxMemory})
	}
	for _, g := range rec.Groups {
		c.Groups = append(c.Groups, Group{Name: g.Name, Pool: g.Pool, MaxDOP: g.MaxDOP, RequestMaxMemory: g.RequestMaxMemory, MaxRequests: g.MaxRequests})
	}
	return c
}

// RevertPlan returns the statements that put the values of pools and groups back to what the member
// had before (prev), for a plan that did not touch the classifier: groups and pools it created are
// left (empty, harmless), the changed values are restored, then RECONFIGURE.
func RevertPlan(prev Member, now Member) []string {
	r := Plan(prev.Config, now, Options{Enforce: true})
	return r.Statements
}
