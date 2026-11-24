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
	"sort"
	"strings"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

// Tenant is one SQLDatabaseGroup with a tenant login, as far as Resource Governor is concerned.
type Tenant struct {
	Group string // SQLDatabaseGroup name (for messages)
	Login string // slot A login name = workload group name
	Class string // "" = default class
}

// maxPools is SQL Server's documented maximum of user + internal + default pools.
const maxPools = 64

// ProbeGroup is the operator's own workload group (in the default pool, never limited) that the
// probe logins ProbeLogin and ProbeLogin + "__b" are classified into: they prove the classifier's
// tenant path on every member, including a secondary whose tenant databases cannot be opened.
const (
	ProbeGroup    = "oms_sqlop_rgprobe"
	ProbeLogin    = ProbeGroup
	ProbeDatabase = instanceset.RGProbeDatabase
	// DefaultPool is SQL Server's built-in default pool (never limited by the operator).
	DefaultPool = "default"
)

// Desired builds the configuration every member must have. serverMaxDOP is the set's max degree of
// parallelism (0 = unknown / not set). Problems are spec errors; the returned configuration then
// must not be applied.
func Desired(spec *sqlv1alpha1.ResourceGovernorSpec, tenants []Tenant, serverMaxDOP int32) (Config, []string) {
	var problems []string
	cfg := Config{Enabled: spec.Enabled, Classifier: ClassifierVersion()}
	caps := spec.Stages.CapCPU
	poolOf := func(p sqlv1alpha1.ResourcePoolSpec, name string) Pool {
		out := defaultPoolLimits
		out.Name = name
		if caps {
			out.MinCPU, out.MaxCPU, out.CapCPU = p.MinCPUPercent, nz(p.MaxCPUPercent, 100), nz(p.CapCPUPercent, 100)
			out.MinMemory, out.MaxMemory = p.MinMemoryPercent, nz(p.MaxMemoryPercent, 100)
		}
		return out
	}
	pools := map[string]Pool{}
	for _, p := range spec.Pools {
		if _, dup := pools[strings.ToLower(p.Name)]; dup {
			problems = append(problems, fmt.Sprintf("pool %s is listed twice", p.Name))
		}
		pools[strings.ToLower(p.Name)] = poolOf(p, p.Name)
	}
	classes := map[string]sqlv1alpha1.ResourceClassSpec{}
	for _, c := range spec.Classes {
		classes[c.Name] = c
		switch {
		case (c.Pool == "") == (c.OwnPool == nil):
			problems = append(problems, fmt.Sprintf("class %s: exactly one of pool and ownPool", c.Name))
		case c.Pool != "":
			if _, ok := pools[strings.ToLower(c.Pool)]; !ok {
				problems = append(problems, fmt.Sprintf("class %s: pool %s is not in pools", c.Name, c.Pool))
			}
		}
		if spec.Stages.PerQueryLimits && c.MaxDOP > 0 && serverMaxDOP > 0 && c.MaxDOP > serverMaxDOP && !spec.AllowRaiseAboveServerMaxDOP {
			problems = append(problems, fmt.Sprintf("class %s: maxDOP %d is above the server's max degree of parallelism %d (a workload group MAX_DOP overrides it); set allowRaiseAboveServerMaxDOP to allow", c.Name, c.MaxDOP, serverMaxDOP))
		}
	}
	if _, ok := classes[spec.DefaultClass]; !ok {
		problems = append(problems, fmt.Sprintf("defaultClass %s is not a class", spec.DefaultClass))
	}
	seen := map[string]string{}
	for _, t := range tenants {
		cname := t.Class
		if cname == "" {
			cname = spec.DefaultClass
		}
		c, ok := classes[cname]
		if !ok {
			problems = append(problems, fmt.Sprintf("SQLDatabaseGroup %s: resourceClass %s is not a class", t.Group, cname))
			continue
		}
		key := strings.ToLower(t.Login)
		if key == ProbeGroup {
			problems = append(problems, fmt.Sprintf("SQLDatabaseGroup %s: login %s is reserved for the operator's probe", t.Group, t.Login))
			continue
		}
		if other, dup := seen[key]; dup {
			problems = append(problems, fmt.Sprintf("SQLDatabaseGroups %s and %s share login %s", other, t.Group, t.Login))
			continue
		}
		seen[key] = t.Group
		pool := c.Pool
		if c.OwnPool != nil {
			pool = "rgp_" + t.Login
			own := *c.OwnPool
			pools[strings.ToLower(pool)] = poolOf(own, pool)
		}
		g := defaultGroup
		g.Name, g.Pool = t.Login, pool
		if spec.Stages.PerQueryLimits {
			g.MaxDOP = c.MaxDOP
			if c.RequestMaxMemoryGrantPercent > 0 {
				g.RequestMaxMemory = c.RequestMaxMemoryGrantPercent
			}
		}
		if spec.Stages.RequestsAtOnce {
			g.MaxRequests = c.GroupMaxRequests
		}
		cfg.Groups = append(cfg.Groups, g)
	}
	probe := defaultGroup
	probe.Name, probe.Pool = ProbeGroup, DefaultPool
	cfg.Groups = append(cfg.Groups, probe)
	if len(pools)+2 > maxPools {
		problems = append(problems, fmt.Sprintf("%d pools plus internal and default exceed SQL Server's %d", len(pools), maxPools))
	}
	var minSum int32
	for _, p := range pools {
		cfg.Pools = append(cfg.Pools, p)
		minSum += p.MinCPU
	}
	if minSum > 100 {
		problems = append(problems, fmt.Sprintf("the pools' minCPUPercent add up to %d (> 100)", minSum))
	}
	sort.Slice(cfg.Pools, func(i, j int) bool { return cfg.Pools[i].Name < cfg.Pools[j].Name })
	sort.Slice(cfg.Groups, func(i, j int) bool { return cfg.Groups[i].Name < cfg.Groups[j].Name })
	sort.Strings(problems)
	return cfg, problems
}

func nz(v, d int32) int32 {
	if v == 0 {
		return d
	}
	return v
}
