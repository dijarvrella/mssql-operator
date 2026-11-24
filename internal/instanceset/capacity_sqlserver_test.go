//go:build sqlserver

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

// The capacity sampler's DMV batch on real SQL Server (SQLOP-20). In the external test package so
// it can import internal/capacity (which imports this package); it runs in the parts whose
// instance-set tests match TestSQLServer: core (Enterprise) and standard-pass (Standard).
package instanceset_test

import (
	"context"
	"testing"
	"time"

	"github.com/dijarvrella/mssql-operator/internal/capacity"
	"github.com/dijarvrella/mssql-operator/internal/instanceset"
	"github.com/dijarvrella/mssql-operator/internal/sqltest"
)

func TestSQLServerCapacitySample(t *testing.T) {
	e := sqltest.Load(t)
	in := e.Need(t, 1)[0]
	c := in.Conn()
	tg := instanceset.Target{Host: c.Host, Port: c.Port, User: c.User, Password: c.Password}
	p := &capacity.Pool{}
	ctx := context.Background()
	w := &capacity.Window{}
	var last capacity.Measure
	for i := range 3 {
		raw, err := p.Sample(ctx, tg)
		if err != nil {
			t.Fatalf("sample %d on %s: %v", i+1, e.Edition, err)
		}
		t.Logf("sample %d (%s): %+v", i+1, e.Edition, *raw)
		switch {
		case raw.Ticks <= 0 || raw.ProcessCPUms < 0 || raw.CPUCount <= 0:
			t.Fatalf("CPU counters: %+v", raw)
		case raw.MaxWorkers <= 0 || raw.Workers <= 0 || raw.Workers > raw.MaxWorkers:
			t.Fatalf("workers: %d of %d", raw.Workers, raw.MaxWorkers)
		case raw.PLE < 0 || raw.GrantsPending < 0:
			t.Fatalf("performance counters not found: PLE %d, grants pending %d", raw.PLE, raw.GrantsPending)
		case raw.DataVolumePercent <= 0 || raw.DataVolumePercent > 100:
			t.Fatalf("data volume %.1f%%", raw.DataVolumePercent)
		case raw.Copies < 0 || raw.HADRRequests < 0:
			t.Fatalf("copies %d, HADR requests %d", raw.Copies, raw.HADRRequests)
		}
		last = w.Measure("a", tg.Host, *raw, 2)
		time.Sleep(2 * time.Second)
	}
	if !last.HasCPU || last.CPUCores < 0 || last.CPUCores > 64 {
		t.Fatalf("CPU between two samples: %+v", last)
	}
	if n := p.Logins(tg); n != 1 {
		t.Fatalf("3 samples made %d logins; the sampler's connection must stay logged in", n)
	}
	t.Logf("capacity sample on %s: %.3f cores used, PLE %d s, grants pending %d, %d copies, data volume %.1f%%, %d of %d workers, 1 login for 3 samples",
		e.Edition, last.CPUCores, last.PLE, last.GrantsPending, last.Copies, last.DataVolumePercent, last.Workers, last.MaxWorkers)
}
