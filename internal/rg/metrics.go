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
	"sync"

	"github.com/prometheus/client_golang/prometheus"
)

// Collector exports the Resource Governor counters the controller read last, per set, member, pool
// and workload group. Counters come straight from SQL Server's DMVs (they restart at zero when
// the instance restarts; rate() handles that). Status carries none of them.
type Collector struct {
	mu   sync.Mutex
	data map[[2]string]*Stats // {set, member}

	poolCPU, poolViolation                                    *prometheus.Desc
	groupCPU, groupRequests, groupQueuedTotal                 *prometheus.Desc
	groupQueuedNow, groupActiveNow, groupLimit, groupMemgrant *prometheus.Desc
}

// NewCollector returns an empty collector.
func NewCollector() *Collector {
	pl := []string{"set", "member", "pool"}
	gl := []string{"set", "member", "group", "pool"}
	return &Collector{
		data:             map[[2]string]*Stats{},
		poolCPU:          prometheus.NewDesc("sqlop_rg_pool_cpu_usage_ms_total", "CPU used by the resource pool (ms, since SQL Server start).", pl, nil),
		poolViolation:    prometheus.NewDesc("sqlop_rg_pool_cpu_violation_delay_ms_total", "CPU delay caused by the pool's cap (ms).", pl, nil),
		groupCPU:         prometheus.NewDesc("sqlop_rg_group_cpu_usage_ms_total", "CPU used by the workload group (ms).", gl, nil),
		groupRequests:    prometheus.NewDesc("sqlop_rg_group_requests_total", "Requests completed in the workload group.", gl, nil),
		groupQueuedTotal: prometheus.NewDesc("sqlop_rg_group_queued_requests_total", "Requests that had to queue (GROUP_MAX_REQUESTS).", gl, nil),
		groupQueuedNow:   prometheus.NewDesc("sqlop_rg_group_queued_requests", "Requests queued now.", gl, nil),
		groupActiveNow:   prometheus.NewDesc("sqlop_rg_group_active_requests", "Requests running now.", gl, nil),
		groupLimit:       prometheus.NewDesc("sqlop_rg_group_cpu_limit_violations_total", "Requests that exceeded the CPU limit.", gl, nil),
		groupMemgrant:    prometheus.NewDesc("sqlop_rg_group_reduced_memgrants_total", "Queries that got a reduced memory grant.", gl, nil),
	}
}

// Set replaces a member's counters (nil removes them).
func (c *Collector) Set(set, member string, s *Stats) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if s == nil {
		delete(c.data, [2]string{set, member})
		return
	}
	c.data[[2]string{set, member}] = s
}

// Describe implements prometheus.Collector.
func (c *Collector) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{c.poolCPU, c.poolViolation, c.groupCPU, c.groupRequests, c.groupQueuedTotal, c.groupQueuedNow, c.groupActiveNow, c.groupLimit, c.groupMemgrant} {
		ch <- d
	}
}

// Collect implements prometheus.Collector.
func (c *Collector) Collect(ch chan<- prometheus.Metric) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for k, s := range c.data {
		for _, p := range s.Pools {
			ch <- prometheus.MustNewConstMetric(c.poolCPU, prometheus.CounterValue, float64(p.CPUUsageMs), k[0], k[1], p.Name)
			ch <- prometheus.MustNewConstMetric(c.poolViolation, prometheus.CounterValue, float64(p.CPUViolationDelayMs), k[0], k[1], p.Name)
		}
		for _, g := range s.Groups {
			l := []string{k[0], k[1], g.Name, g.Pool}
			ch <- prometheus.MustNewConstMetric(c.groupCPU, prometheus.CounterValue, float64(g.CPUUsageMs), l...)
			ch <- prometheus.MustNewConstMetric(c.groupRequests, prometheus.CounterValue, float64(g.Requests), l...)
			ch <- prometheus.MustNewConstMetric(c.groupQueuedTotal, prometheus.CounterValue, float64(g.QueuedTotal), l...)
			ch <- prometheus.MustNewConstMetric(c.groupQueuedNow, prometheus.GaugeValue, float64(g.QueuedNow), l...)
			ch <- prometheus.MustNewConstMetric(c.groupActiveNow, prometheus.GaugeValue, float64(g.ActiveNow), l...)
			ch <- prometheus.MustNewConstMetric(c.groupLimit, prometheus.CounterValue, float64(g.CPULimitViolations), l...)
			ch <- prometheus.MustNewConstMetric(c.groupMemgrant, prometheus.CounterValue, float64(g.ReducedMemgrants), l...)
		}
	}
}
