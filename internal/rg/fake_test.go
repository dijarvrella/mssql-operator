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
	"context"
	"errors"
	"io"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

// fakeInstance simulates the Resource Governor of one SQL Server.
type fakeInstance struct {
	m            Member
	down         bool
	slow         bool // the installed classifier makes every new login slow
	loginErr     bool // logins fail once the classifier is installed
	disableFails bool // DISABLE fails on a normal (held) session
	misclassify  bool // tenant sessions land in default
	slowProbes   int  // the next n login probes after an installed classifier are slow (jitter)
	lastProbe    string
	probeSetups  int
}

type fakeSQL struct {
	mu    sync.Mutex
	hosts map[string]*fakeInstance
	log   []string // "host: statement" (dac: prefix for the dedicated admin connection)
}

func newFakeSQL(hosts ...string) *fakeSQL {
	f := &fakeSQL{hosts: map[string]*fakeInstance{}}
	for _, h := range hosts {
		f.hosts[h] = &fakeInstance{m: Member{ServerMaxDOP: 2}}
	}
	return f
}

var (
	rePoolCreate  = regexp.MustCompile(`^(CREATE|ALTER) RESOURCE POOL \[([^\]]+)\] WITH \(MIN_CPU_PERCENT = (\d+), MAX_CPU_PERCENT = (\d+), CAP_CPU_PERCENT = (\d+), MIN_MEMORY_PERCENT = (\d+), MAX_MEMORY_PERCENT = (\d+)\);$`)
	reGroupCreate = regexp.MustCompile(`^CREATE WORKLOAD GROUP \[([^\]]+)\] WITH \(IMPORTANCE = MEDIUM, REQUEST_MAX_MEMORY_GRANT_PERCENT = (\d+), MAX_DOP = (\d+), GROUP_MAX_REQUESTS = (\d+)\) USING \[([^\]]+)\];$`)
	reGroupAlter  = regexp.MustCompile(`^ALTER WORKLOAD GROUP \[([^\]]+)\] WITH \(IMPORTANCE = MEDIUM, REQUEST_MAX_MEMORY_GRANT_PERCENT = (\d+), MAX_DOP = (\d+), GROUP_MAX_REQUESTS = (\d+)\);$`)
	reVersion     = regexp.MustCompile(`version: ([0-9a-f]{12})`)
)

func atoi(s string) int32 { n, _ := strconv.Atoi(s); return int32(n) }

func (f *fakeSQL) exec(host, stmt string, dac bool) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	in := f.hosts[host]
	if in == nil || in.down {
		return errors.New("connection failed")
	}
	prefix := host + ": "
	if dac {
		prefix = "dac:" + prefix
	}
	f.log = append(f.log, prefix+stmt)
	m := &in.m
	switch {
	case stmt == DisableSQL:
		if in.disableFails && !dac {
			return errors.New("timeout")
		}
		m.Enabled = false
	case stmt == ReconfigureSQL:
		m.Enabled, m.ReconfigurePending = true, false
	case strings.Contains(stmt, "DB_ID(N'"+ProbeDatabase+"')") || strings.HasPrefix(stmt, "ALTER LOGIN"):
		if strings.Contains(stmt, "CREATE DATABASE") {
			in.probeSetups++
		}
	case strings.HasPrefix(stmt, "DROP RESOURCE POOL"):
		name := strings.TrimSuffix(strings.TrimPrefix(stmt, "DROP RESOURCE POOL ["), "];")
		m.Pools = slices.DeleteFunc(m.Pools, func(p Pool) bool { return strings.EqualFold(p.Name, name) })
	case rePoolCreate.MatchString(stmt):
		mm := rePoolCreate.FindStringSubmatch(stmt)
		p := Pool{Name: mm[2], MinCPU: atoi(mm[3]), MaxCPU: atoi(mm[4]), CapCPU: atoi(mm[5]), MinMemory: atoi(mm[6]), MaxMemory: atoi(mm[7])}
		if mm[1] == "CREATE" {
			m.Pools = append(m.Pools, p)
		} else {
			for i := range m.Pools {
				if strings.EqualFold(m.Pools[i].Name, p.Name) {
					m.Pools[i] = p
				}
			}
		}
	case reGroupCreate.MatchString(stmt):
		mm := reGroupCreate.FindStringSubmatch(stmt)
		m.Groups = append(m.Groups, Group{Name: mm[1], RequestMaxMemory: atoi(mm[2]), MaxDOP: atoi(mm[3]), MaxRequests: atoi(mm[4]), Pool: mm[5]})
	case reGroupAlter.MatchString(stmt):
		mm := reGroupAlter.FindStringSubmatch(stmt)
		for i := range m.Groups {
			if strings.EqualFold(m.Groups[i].Name, mm[1]) {
				m.Groups[i].RequestMaxMemory, m.Groups[i].MaxDOP, m.Groups[i].MaxRequests = atoi(mm[2]), atoi(mm[3]), atoi(mm[4])
			}
		}
	case stmt == "ALTER RESOURCE GOVERNOR WITH (CLASSIFIER_FUNCTION = NULL);":
		m.Classifier = ""
	case strings.HasPrefix(stmt, "DROP FUNCTION"):
		m.FunctionVersion = ""
	case strings.HasPrefix(stmt, "EXEC (N'CREATE FUNCTION"):
		m.FunctionVersion = reVersion.FindStringSubmatch(stmt)[1]
	case strings.HasPrefix(stmt, "ALTER RESOURCE GOVERNOR WITH (CLASSIFIER_FUNCTION = dbo."):
		m.Classifier = m.FunctionVersion
	default:
		return errors.New("fake: unknown statement: " + stmt)
	}
	return nil
}

func (f *fakeSQL) Observe(_ context.Context, t instanceset.Target) (*Member, *Stats, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	in := f.hosts[t.Host]
	if in == nil || in.down {
		return nil, nil, errors.New("connection failed")
	}
	m := in.m
	m.Pools = append([]Pool(nil), m.Pools...)
	m.Groups = append([]Group(nil), m.Groups...)
	st := &Stats{}
	for _, p := range m.Pools {
		st.Pools = append(st.Pools, PoolStats{Name: p.Name, CPUUsageMs: 100})
	}
	for _, g := range m.Groups {
		st.Groups = append(st.Groups, GroupStats{Name: g.Name, Pool: g.Pool, CPUUsageMs: 10, Requests: 5})
	}
	return &m, st, nil
}

type fakeSession struct {
	f    *fakeSQL
	host string
	dac  bool
}

func (s *fakeSession) Exec(_ context.Context, batch string) error {
	return s.f.exec(s.host, batch, s.dac)
}

func (s *fakeSession) QueryString(_ context.Context, _ string) (string, error) {
	s.f.mu.Lock()
	defer s.f.mu.Unlock()
	in := s.f.hosts[s.host]
	login := strings.TrimSuffix(in.lastProbe, "__b")
	if in.misclassify || !in.m.Enabled || in.m.Classifier == "" {
		return "default", nil
	}
	for _, g := range in.m.Groups {
		if strings.EqualFold(g.Name, login) {
			return g.Name, nil
		}
	}
	return "default", nil
}

func (s *fakeSession) Close() error { return nil }

func (f *fakeSQL) Hold(_ context.Context, t instanceset.Target) (Session, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if in := f.hosts[t.Host]; in == nil || in.down {
		return nil, errors.New("connection failed")
	}
	return &fakeSession{f: f, host: t.Host}, nil
}

func (f *fakeSQL) DAC(_ context.Context, t instanceset.Target) (Session, error) {
	return &fakeSession{f: f, host: t.Host, dac: true}, nil
}

func (f *fakeSQL) installed(in *fakeInstance) bool { return in.m.Enabled && in.m.Classifier != "" }

func (f *fakeSQL) LoginProbe(_ context.Context, t instanceset.Target, _ int) (time.Duration, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	in := f.hosts[t.Host]
	if in == nil || in.down {
		return 0, errors.New("connection failed")
	}
	switch {
	case in.loginErr && f.installed(in):
		return 0, errors.New("timeout")
	case in.slow && f.installed(in):
		return 6 * time.Second, nil
	case in.slowProbes > 0 && f.installed(in):
		in.slowProbes--
		return 6 * time.Second, nil
	}
	return 40 * time.Millisecond, nil
}

func (f *fakeSQL) TenantProbe(_ context.Context, t instanceset.Target, user, _, _, _ string) (io.Closer, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.hosts[t.Host].lastProbe = user
	return io.NopCloser(nil), nil
}

func (f *fakeSQL) stmts(host string) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []string
	for _, l := range f.log {
		if s, ok := strings.CutPrefix(l, host+": "); ok {
			out = append(out, s)
		}
	}
	return out
}

func (f *fakeSQL) all() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.log...)
}

func (f *fakeSQL) set(host string, fn func(*fakeInstance)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	fn(f.hosts[host])
}
