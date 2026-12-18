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

package health

import (
	"sync"

	"github.com/prometheus/client_golang/prometheus"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	sqlv1alpha1 "github.com/dijarvrella/mssql-operator/api/v1alpha1"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

// Collector exports each set's last window. A set's numbers are replaced as a whole, so a scrape
// never sees half a window; a set that is gone or no longer judged is removed.
type Collector struct {
	mu   sync.Mutex
	sets map[[2]string][]prometheus.Metric // {namespace, set}
}

// NewCollector returns an empty collector.
func NewCollector() *Collector { return &Collector{sets: map[[2]string][]prometheus.Metric{}} }

var (
	memberLabels = []string{"namespace", "set", "member"}

	descLogWrite = prometheus.NewDesc("sqlop_member_log_write_ms", "Average log write latency of the last one-minute window in milliseconds, by the role of the written databases (tempdb: all its files).", []string{"namespace", "set", "member", "kind"}, nil)
	descRatio    = prometheus.NewDesc("sqlop_member_log_write_peer_ratio", "The member's log write latency on its secondary copies over the median of the other members'.", memberLabels, nil)
	descCommit   = prometheus.NewDesc("sqlop_member_commit_wait_ms", "Average HADR_SYNC_COMMIT wait on the member as a primary host in the last window, in milliseconds.", memberLabels, nil)
	descWriteLog = prometheus.NewDesc("sqlop_member_writelog_wait_ms", "Average WRITELOG wait on the member in the last window, in milliseconds.", memberLabels, nil)
	descVerdict  = prometheus.NewDesc("sqlop_member_health", "1 for the member's current verdict.", []string{"namespace", "set", "member", "verdict"}, nil)
	descSlow     = prometheus.NewDesc("sqlop_member_health_slow_windows", "Slow windows of the last five.", memberLabels, nil)
	descStalls   = prometheus.NewDesc("sqlop_member_log_stalls_last_hour", "Seconds-long stalls of the member's log disk that commits elsewhere waited for, in the last hour.", memberLabels, nil)
	descAsync    = prometheus.NewDesc("sqlop_member_async_copies", "Copies on the member that are in asynchronous commit.", memberLabels, nil)
	descTier     = prometheus.NewDesc("sqlop_tier_slow", "1 while the log disks of the whole set are slow, or several members' at once.", []string{"namespace", "set"}, nil)
	descSync     = prometheus.NewDesc("sqlop_group_sync_standbys", "Synchronous copies of the availability group that are SYNCHRONIZED.", []string{"namespace", "set", "group"}, nil)

	// DefaultCollector is the operator's collector (registered with the controller-runtime registry).
	DefaultCollector = NewCollector()
	readFailures     = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "sqlop_member_health_read_failures_total",
		Help: "Reads of a member by the slow-member detector that failed.",
	}, memberLabels)
	panics = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "sqlop_member_health_panics_total",
		Help: "Panics in the slow-member detector, caught and logged; the operator carried on.",
	})
)

func init() { metrics.Registry.MustRegister(DefaultCollector, readFailures, panics) }

func (c *Collector) set(namespace, set string, m []prometheus.Metric) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.sets[[2]string{namespace, set}] = m
}

// keep drops every set not in keep.
func (c *Collector) keep(keep map[[2]string]bool) {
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
	for _, d := range []*prometheus.Desc{descLogWrite, descRatio, descCommit, descWriteLog, descVerdict, descSlow, descStalls, descAsync, descTier, descSync} {
		ch <- d
	}
}

// Collect implements prometheus.Collector.
func (c *Collector) Collect(ch chan<- prometheus.Metric) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, ms := range c.sets {
		for _, m := range ms {
			ch <- m
		}
	}
}

func gauge(d *prometheus.Desc, v float64, labels ...string) prometheus.Metric {
	return prometheus.MustNewConstMetric(d, prometheus.GaugeValue, v, labels...)
}

// metricsOf builds a set's metrics from its members' last windows.
func metricsOf(s *sqlv1alpha1.SQLInstanceSet, st *setState) []prometheus.Metric {
	ns, set := s.Namespace, s.Name
	out := []prometheus.Metric{gauge(descTier, b2f(st.tier.Slow), ns, set)}
	async := st.asyncOn()
	for name, m := range st.members {
		for _, k := range []struct {
			kind string
			f    File
		}{{"secondary", m.closed.secondary}, {"primary", m.closed.primary}, {"tempdb", m.closed.tempdb}} {
			if k.f.Writes > 0 {
				out = append(out, gauge(descLogWrite, k.f.ms(), ns, set, name, k.kind))
			}
		}
		if m.window.Ratio > 0 {
			out = append(out, gauge(descRatio, m.window.Ratio, ns, set, name))
		}
		if m.closed.commit.N > 0 {
			out = append(out, gauge(descCommit, m.closed.commit.ms(), ns, set, name))
		}
		if m.closed.logWait.N > 0 {
			out = append(out, gauge(descWriteLog, m.closed.logWait.ms(), ns, set, name))
		}
		for _, v := range Verdicts {
			out = append(out, gauge(descVerdict, b2f(m.track.Verdict == v), ns, set, name, string(v)))
		}
		out = append(out, gauge(descSlow, float64(m.track.SlowWindows()), ns, set, name),
			gauge(descStalls, float64(len(m.stalls.starts)), ns, set, name),
			gauge(descAsync, float64(async[instanceset.PodName(s, name)]), ns, set, name))
	}
	for g, n := range st.syncStandbys() {
		out = append(out, gauge(descSync, float64(n), ns, set, g))
	}
	return out
}

func b2f(b bool) float64 {
	if b {
		return 1
	}
	return 0
}
