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

package sqltest

// Safety guard: the sqlserver-tagged tests create and drop databases and availability groups,
// stop endpoints and force failovers. A developer machine can have a port-forward to a live SQL
// instance on the same local port, so every test refuses to touch an instance that does not prove
// it is a test container, and the Docker-driven harness refuses anything but local test containers.

import (
	"context"
	"fmt"
	"os"
	"strings"
	"time"
)

// TestServerPrefix starts the name of every test container, and so its @@SERVERNAME.
const TestServerPrefix = "sqlop-itest-"

// CheckServerName accepts only a SQL Server whose @@SERVERNAME marks it as a test container.
func CheckServerName(name string) error {
	if !strings.HasPrefix(strings.ToLower(name), TestServerPrefix) {
		return fmt.Errorf("refusing to run: @@SERVERNAME is %q, which does not start with %q; the sqlserver-tagged tests "+
			"drop databases and force failovers and run only against the test containers the workflow starts "+
			"(a port-forward to a live instance must never be used)", name, TestServerPrefix)
	}
	return nil
}

// CheckContainerName accepts only a container whose name marks it as a test container.
func CheckContainerName(name string) error {
	if !strings.HasPrefix(name, TestServerPrefix) {
		return fmt.Errorf("refusing to run: container %q does not start with %q; the harness stops, pauses and "+
			"disconnects containers and touches only its own test containers", name, TestServerPrefix)
	}
	return nil
}

// CheckDockerEndpoint accepts the local Docker engine only (a unix socket), unless the tests run
// under GitHub Actions on a disposable runner.
func CheckDockerEndpoint(host string, inActions bool) error {
	if inActions || host == "" || strings.HasPrefix(host, "unix://") {
		return nil
	}
	return fmt.Errorf("refusing to run: the Docker endpoint is %q; the harness kills, pauses and disconnects "+
		"containers and runs only against the local Docker engine (a unix socket) or on a GitHub Actions runner", host)
}

// dockerEndpoint is DOCKER_HOST, or the endpoint of the current Docker context.
func dockerEndpoint() string {
	if h := os.Getenv("DOCKER_HOST"); h != "" {
		return h
	}
	out, err := docker("context", "inspect", "--format", "{{.Endpoints.docker.Host}}")
	if err != nil {
		return "unknown (" + err.Error() + ")"
	}
	return out
}

// GuardServer proves, in the first batch on a connection and before any other statement, that the
// instance is a test container.
func GuardServer(c Conn) error {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	db, err := OpenCap(c, "master", 15*time.Second)
	if err != nil {
		return err
	}
	defer func() { _ = db.Close() }()
	var name string
	if err := db.QueryRowContext(ctx, "SELECT @@SERVERNAME").Scan(&name); err != nil {
		return fmt.Errorf("refusing to run: cannot read @@SERVERNAME to prove this is a test container: %s", Describe(err))
	}
	return CheckServerName(name)
}
