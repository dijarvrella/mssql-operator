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

package capacity

import (
	"sync"

	"github.com/prometheus/client_golang/prometheus"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
)

// Collector exports each set's newest sample per member and the recommendation. Values are
// replaced every pass; a set that is gone is removed.
type Collector struct {
	mu   sync.Mutex
	sets map[[2]string]setMetrics // {namespace, set}

	cpuUsed, cpuLimit, ple, grants, copies, dataVolume, workers, maxWorkers, hadr *prometheus.Desc
	setCPU, recommended                                                           *prometheus.Desc
}

type setMetrics struct {
	tick        Tick
	setCPU      float64
	hasSetCPU   bool
	recommended bool
	reason      string
}

// NewCollector returns an empty collector.
func NewCollector() *Collector {
	ml := []string{"namespace", "set", "member"}
	sl := []string{"namespace", "set"}
	return &Collector{
		sets:        map[[2]string]setMetrics{},
		cpuUsed:     prometheus.NewDesc("sqlop_capacity_cpu_used_cores", "CPU SQL Server used over the last sample interval, in cores.", ml, nil),
		cpuLimit:    prometheus.NewDesc("sqlop_capacity_cpu_limit_cores", "The member's CPU limit, in cores (0 = no limit).", ml, nil),
		ple:         prometheus.NewDesc("sqlop_capacity_page_life_expectancy_seconds", "Page life expectancy (Buffer Manager).", ml, nil),
		grants:      prometheus.NewDesc("sqlop_capacity_memory_grants_pending", "Memory grants pending (Memory Manager).", ml, nil),
		copies:      prometheus.NewDesc("sqlop_capacity_copies", "Availability group replicas on the member.", ml, nil),
		dataVolume:  prometheus.NewDesc("sqlop_capacity_data_volume_used_percent", "Fullest volume holding a data file, percent used.", ml, nil),
		workers:     prometheus.NewDesc("sqlop_capacity_worker_threads", "Worker threads in use on the online schedulers.", ml, nil),
		maxWorkers:  prometheus.NewDesc("sqlop_capacity_max_worker_threads", "max worker threads in effect.", ml, nil),
		hadr:        prometheus.NewDesc("sqlop_capacity_hadr_requests", "Requests running availability group work now.", ml, nil),
		setCPU:      prometheus.NewDesc("sqlop_capacity_set_cpu_percent", "CPU used by all members as a percentage of the sum of their limits.", sl, nil),
		recommended: prometheus.NewDesc("sqlop_capacity_scale_out_recommended", "1 while condition ScaleOutRecommended is True; reason = the rule, or why not.", append(sl, "reason"), nil),
	}
}

// Set replaces a set's numbers.
func (c *Collector) Set(namespace, set string, t Tick, r Result) {
	c.mu.Lock()
	defer c.mu.Unlock()
	p, ok := setCPU(t)
	c.sets[[2]string{namespace, set}] = setMetrics{tick: t, setCPU: p, hasSetCPU: ok, recommended: r.Recommended, reason: r.Reason}
}

// Keep drops every set not in keep ({namespace, set}).
func (c *Collector) Keep(keep map[[2]string]bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for k := range c.sets {
		if !keep[k] {
			delete(c.sets, k)
		}
	}
}

// Describe implements prometheus.Collector.
func (c *Collector) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{c.cpuUsed, c.cpuLimit, c.ple, c.grants, c.copies, c.dataVolume, c.workers, c.maxWorkers, c.hadr, c.setCPU, c.recommended} {
		ch <- d
	}
}

// Collect implements prometheus.Collector.
func (c *Collector) Collect(ch chan<- prometheus.Metric) {
	c.mu.Lock()
	defer c.mu.Unlock()
	g := func(d *prometheus.Desc, v float64, l ...string) {
		ch <- prometheus.MustNewConstMetric(d, prometheus.GaugeValue, v, l...)
	}
	for k, s := range c.sets {
		for _, n := range memberNames(s.tick) {
			m := s.tick.Members[n]
			if m.HasCPU {
				g(c.cpuUsed, m.CPUCores, k[0], k[1], n)
			}
			g(c.cpuLimit, m.CPULimitCores, k[0], k[1], n)
			if m.PLE >= 0 {
				g(c.ple, float64(m.PLE), k[0], k[1], n)
			}
			if m.GrantsPending >= 0 {
				g(c.grants, float64(m.GrantsPending), k[0], k[1], n)
			}
			g(c.copies, float64(m.Copies), k[0], k[1], n)
			if m.DataVolumePercent >= 0 {
				g(c.dataVolume, m.DataVolumePercent, k[0], k[1], n)
			}
			g(c.workers, float64(m.Workers), k[0], k[1], n)
			g(c.maxWorkers, float64(m.MaxWorkers), k[0], k[1], n)
			g(c.hadr, float64(m.HADRRequests), k[0], k[1], n)
		}
		if s.hasSetCPU {
			g(c.setCPU, s.setCPU, k[0], k[1])
		}
		v := 0.0
		if s.recommended {
			v = 1
		}
		g(c.recommended, v, k[0], k[1], s.reason)
	}
}

var (
	// DefaultCollector is the operator's collector (registered with the controller-runtime registry).
	DefaultCollector = NewCollector()
	sampleFailures   = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "sqlop_capacity_sample_failures_total",
		Help: "Capacity samples of a member that failed (no reading for that minute).",
	}, []string{"namespace", "set", "member"})
)

func init() { metrics.Registry.MustRegister(DefaultCollector, sampleFailures) }
