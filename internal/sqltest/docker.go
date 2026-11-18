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

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os/exec"
	"strconv"
	"strings"
	"testing"
	"time"
)

// Instance is one SQL Server container (one member of the instance set).
type Instance struct {
	Member    string // a, b, c
	Container string // container name = host name = @@SERVERNAME = the pod name the operator expects
	env       *Env
	aliases   []string // peer-network aliases saved at the last Disconnect
}

func itoa(n int) string { return strconv.Itoa(n) }

func docker(args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	var out, errb bytes.Buffer
	cmd := exec.CommandContext(ctx, "docker", args...)
	cmd.Stdout, cmd.Stderr = &out, &errb
	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("docker %s: %v: %s", args[0], err, strings.TrimSpace(errb.String()))
	}
	return strings.TrimSpace(out.String()), nil
}

// Conn returns the instance's control-network address (re-read every time: a restarted container
// can get a new address).
func (in *Instance) Conn() Conn {
	ip, _ := docker("inspect", "-f", "{{(index .NetworkSettings.Networks \""+in.env.ControlNetwork+"\").IPAddress}}", in.Container)
	return Conn{Host: ip, Port: 1433, User: "sa", Password: in.env.password}
}

// Kill sends SIGKILL to the container (pod deleted with grace period 0, process crash).
func (in *Instance) Kill() error { _, err := docker("kill", in.Container); return err }

// Stop shuts SQL Server down with SIGTERM and a grace period.
func (in *Instance) Stop() error { _, err := docker("stop", "-t", "20", in.Container); return err }

// Start starts a stopped container.
func (in *Instance) Start() error { _, err := docker("start", in.Container); return err }

// Pause freezes every process of the container (frozen VM, SIGSTOP).
func (in *Instance) Pause() error { _, err := docker("pause", in.Container); return err }

// Unpause thaws a paused container.
func (in *Instance) Unpause() error { _, err := docker("unpause", in.Container); return err }

// Disconnect cuts the instance from the peer network: its peers can no longer reach its endpoint
// (and it cannot reach theirs); the tests still reach it through the control network.
func (in *Instance) Disconnect() error {
	raw, err := docker("inspect", "-f", "{{json (index .NetworkSettings.Networks \""+in.env.PeerNetwork+"\").Aliases}}", in.Container)
	if err == nil {
		var a []string
		if json.Unmarshal([]byte(raw), &a) == nil {
			in.aliases = nil
			for _, s := range a {
				if s != in.Container && !isShortID(s) {
					in.aliases = append(in.aliases, s)
				}
			}
		}
	}
	_, err = docker("network", "disconnect", in.env.PeerNetwork, in.Container)
	return err
}

func isShortID(s string) bool {
	if len(s) != 12 {
		return false
	}
	for _, r := range s {
		if (r < '0' || r > '9') && (r < 'a' || r > 'f') {
			return false
		}
	}
	return true
}

// Connect re-attaches the instance to the peer network with the aliases it had.
func (in *Instance) Connect() error {
	args := make([]string, 0, 4+2*len(in.aliases))
	args = append(args, "network", "connect")
	for _, a := range in.aliases {
		args = append(args, "--alias", a)
	}
	args = append(args, in.env.PeerNetwork, in.Container)
	_, err := docker(args...)
	return err
}

// state returns the container's running/paused flags and whether it is on the peer network.
func (in *Instance) state() (running, paused, onPeer bool) {
	out, err := docker("inspect", "-f", "{{.State.Running}} {{.State.Paused}} {{json .NetworkSettings.Networks}}", in.Container)
	if err != nil {
		return false, false, false
	}
	running = strings.HasPrefix(out, "true ")
	paused = strings.Contains(out, " true ")
	onPeer = strings.Contains(out, "\""+in.env.PeerNetwork+"\"")
	return
}

// Heal brings the container back to running, unpaused and on the peer network, then waits until
// SQL answers. Tests call it in t.Cleanup after every fault they inject.
func (in *Instance) Heal(t testing.TB) {
	t.Helper()
	running, paused, onPeer := in.state()
	if paused {
		if err := in.Unpause(); err != nil {
			t.Logf("heal %s: %v", in.Member, err)
		}
	}
	if !running {
		if err := in.Start(); err != nil {
			t.Logf("heal %s: %v", in.Member, err)
		}
	}
	if !onPeer {
		if err := in.Connect(); err != nil {
			t.Logf("heal %s: %v", in.Member, err)
		}
	}
	if err := in.WaitReady(3 * time.Minute); err != nil {
		t.Logf("heal %s: %v", in.Member, err)
	}
}

// WaitReady polls until SQL Server accepts a connection and reports HADR enabled.
func (in *Instance) WaitReady(timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	var last error
	for time.Now().Before(deadline) {
		var hadr int
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		last = QueryRow(ctx, in.Conn(), "master", "SELECT CAST(SERVERPROPERTY('IsHadrEnabled') AS int)", &hadr)
		cancel()
		if last == nil && hadr == 1 {
			return nil
		}
		time.Sleep(time.Second)
	}
	return fmt.Errorf("%s not ready after %s: %s", in.Member, timeout, Describe(last))
}

// PeerIP returns the instance's address on the peer network ("" when not attached).
func (in *Instance) PeerIP() string {
	ip, _ := docker("inspect", "-f", "{{with index .NetworkSettings.Networks \""+in.env.PeerNetwork+"\"}}{{.IPAddress}}{{end}}", in.Container)
	return ip
}

func iptables(op string, from, to string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var errb bytes.Buffer
	cmd := exec.CommandContext(ctx, "sudo", "-n", "iptables", op, "DOCKER-USER", "-s", from, "-d", to, "-j", "DROP")
	cmd.Stderr = &errb
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("iptables %s %s->%s: %v: %s", op, from, to, err, strings.TrimSpace(errb.String()))
	}
	return nil
}

// Block cuts the peer-network path between two instances in both directions (host iptables rules
// in the DOCKER-USER chain); every other path stays up. It returns the function that restores it.
func Block(x, y *Instance) (func(), error) {
	ix, iy := x.PeerIP(), y.PeerIP()
	if ix == "" || iy == "" {
		return func() {}, fmt.Errorf("no peer address for %s or %s", x.Member, y.Member)
	}
	if err := iptables("-I", ix, iy); err != nil {
		return func() {}, err
	}
	if err := iptables("-I", iy, ix); err != nil {
		_ = iptables("-D", ix, iy)
		return func() {}, err
	}
	return func() { _ = iptables("-D", ix, iy); _ = iptables("-D", iy, ix) }, nil
}
