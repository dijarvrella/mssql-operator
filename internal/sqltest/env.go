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

// Package sqltest is the harness of the opt-in tests that run the operator's SQL against real SQL
// Server containers (build tag sqlserver, workflow .github/workflows/sql-integration.yml, SQLOP-8).
//
// The workflow starts one container per member on a Docker network ("peer network") on which the
// members reach each other's HADR endpoints by name, and attaches every container to a second
// network without name resolution ("control network", the default bridge) through which the
// tests reach SQL on port 1433. Cutting a member from the peer network therefore isolates it from
// its peers while the tests can still read it, which is the split of design 3.8, row 1.
//
// The harness controls the containers through the Docker CLI on the runner (stop, kill, start,
// pause, network disconnect/connect), records the availability group DMVs of every member at each
// step as structured log lines, a JSON lines file and a markdown summary, and never prints the
// sa password. It imports nothing of the operator, so tests of every package can use it.
package sqltest

import (
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
)

// Environment variables set by the workflow.
const (
	// EnvInstances lists member=container pairs, e.g. "a=sqlop-itest-a-0,b=sqlop-itest-b-0".
	EnvInstances = "SQLOP_ITEST_INSTANCES"
	// EnvPeerNetwork is the Docker network the HADR endpoints use.
	EnvPeerNetwork = "SQLOP_ITEST_PEER_NETWORK"
	// EnvControlNetwork is the Docker network through which the tests reach port 1433 ("bridge").
	EnvControlNetwork = "SQLOP_ITEST_CONTROL_NETWORK"
	// EnvPasswordFile holds the sa password (generated in the job, never printed).
	EnvPasswordFile = "SQLOP_ITEST_PASSWORD_FILE"
	// EnvNamespace and EnvSet are the namespace and SQLInstanceSet name the container names and
	// endpoint aliases were derived from (pod sqlop-<set>-<member>-0).
	EnvNamespace = "SQLOP_ITEST_NAMESPACE"
	EnvSet       = "SQLOP_ITEST_SET"
	// EnvEdition is MSSQL_PID of the containers (EnterpriseDeveloper or StandardDeveloper).
	EnvEdition = "SQLOP_ITEST_EDITION"
	// EnvReportDir receives evidence.jsonl, results.jsonl and summary.md.
	EnvReportDir = "SQLOP_ITEST_REPORT_DIR"
)

// Conn is how a test reaches one instance over TDS.
type Conn struct {
	Host     string
	Port     int
	User     string
	Password string
}

// Env is the set of running instances.
type Env struct {
	Instances      []*Instance
	PeerNetwork    string
	ControlNetwork string
	Namespace      string
	SetName        string
	Edition        string
	Report         *Report
	password       string
}

var (
	loadOnce sync.Once
	loaded   *Env
	loadErr  string
	guardErr string
)

// Load returns the environment, or skips the test when the workflow variables are not set.
func Load(t testing.TB) *Env {
	t.Helper()
	loadOnce.Do(func() {
		spec := os.Getenv(EnvInstances)
		pwFile := os.Getenv(EnvPasswordFile)
		if spec == "" || pwFile == "" {
			loadErr = EnvInstances + " and " + EnvPasswordFile + " not set (see .github/workflows/sql-integration.yml)"
			return
		}
		raw, err := os.ReadFile(pwFile)
		if err != nil {
			loadErr = "cannot read the password file"
			return
		}
		e := &Env{
			PeerNetwork:    envOr(EnvPeerNetwork, "sqlop-peer"),
			ControlNetwork: envOr(EnvControlNetwork, "bridge"),
			Namespace:      envOr(EnvNamespace, "sqlop"),
			SetName:        envOr(EnvSet, "itest"),
			Edition:        envOr(EnvEdition, "EnterpriseDeveloper"),
			password:       strings.TrimSpace(string(raw)),
		}
		for part := range strings.SplitSeq(spec, ",") {
			member, container, ok := strings.Cut(strings.TrimSpace(part), "=")
			if !ok || member == "" || container == "" {
				continue
			}
			e.Instances = append(e.Instances, &Instance{Member: member, Container: container, env: e})
		}
		e.Report = newReport(os.Getenv(EnvReportDir))
		// The safety guard (guard.go): local Docker engine, test container names, and every
		// instance proving it is a test container before any statement is sent to it.
		if err := CheckDockerEndpoint(dockerEndpoint(), os.Getenv("GITHUB_ACTIONS") == "true", os.Getenv("RUNNER_ENVIRONMENT") != ""); err != nil {
			guardErr = err.Error()
			return
		}
		for _, in := range e.Instances {
			if err := CheckContainerName(in.Container); err != nil {
				guardErr = err.Error()
				return
			}
			if err := GuardServer(in.Conn()); err != nil {
				guardErr = fmt.Sprintf("member %s: %v", in.Member, err)
				return
			}
		}
		loaded = e
	})
	if guardErr != "" {
		t.Fatal(guardErr)
	}
	if loaded == nil {
		t.Skip(loadErr)
	}
	return loaded
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

// Need skips the test unless at least n instances run (the workflow falls back to two when three
// do not fit the runner's memory).
func (e *Env) Need(t testing.TB, n int) []*Instance {
	t.Helper()
	if len(e.Instances) < n {
		e.Report.Result(t, t.Name(), Incomplete, "needs "+itoa(n)+" SQL Server instances, the runner started "+itoa(len(e.Instances)), nil)
		t.Skipf("needs %d instances, have %d", n, len(e.Instances))
	}
	return e.Instances[:n]
}

// Enterprise reports whether the containers run an Enterprise edition.
func (e *Env) Enterprise() bool { return !strings.HasPrefix(e.Edition, "Standard") }

// ByServer maps a SQL Server name (container name) to its member name.
func (e *Env) ByServer(server string) string {
	for _, in := range e.Instances {
		if strings.EqualFold(in.Container, server) {
			return in.Member
		}
	}
	return server
}

// Member returns the instance of a member.
func (e *Env) Member(name string) *Instance {
	for _, in := range e.Instances {
		if in.Member == name {
			return in
		}
	}
	return nil
}
