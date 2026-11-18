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

package move

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
	"sigs.k8s.io/yaml"
)

// SourceEndpoint is one entry of the operator's source allowlist (--move-sources-file). Only the
// people who control the operator's own Deployment and its mounted file (cluster admins) decide
// which old-tier addresses the operator may log in to and with which credential. A move names an
// entry; it can never point the operator's credential at another address.
type SourceEndpoint struct {
	// Name is what spec.source.endpoint refers to.
	Name string `json:"name"`
	Host string `json:"host"`
	// Port defaults to 1433.
	Port int `json:"port,omitempty"`
	// HistoryHosts are the other instances of the source group (host or host:port), read only.
	HistoryHosts []string `json:"historyHosts,omitempty"`
	// CredentialsSecret is the Secret with the source login (read by name through the namespaced
	// Role of config/sql-namespace-rbac/move-source-role.yaml).
	CredentialsSecret SecretRef `json:"credentialsSecret"`
	// CertificateSHA256 pins the server certificate of Host (and of every HistoryHost unless
	// HistoryCertificateSHA256 names theirs): hex SHA-256 of the DER certificate. The TLS handshake
	// fails before any credential is sent when the server presents another certificate. Empty means
	// no pin (the old tier's certificate is self-signed and unverified; the residual risk is in
	// docs/design/08-migration.md).
	CertificateSHA256 string `json:"certificateSHA256,omitempty"`
	// HistoryCertificateSHA256 maps a history host (as written in HistoryHosts) to its own pin
	// (required for a production entry; the listener's pin is never inherited).
	HistoryCertificateSHA256 map[string]string `json:"historyCertificateSHA256,omitempty"`
	// Production must be stated. A production entry needs certificateSHA256 (and a pin for every
	// history host); an entry without pins is accepted only with production: false (CI, tests).
	Production *bool `json:"production"`
}

// SecretRef names a Secret and its keys.
type SecretRef struct {
	Namespace   string `json:"namespace"`
	Name        string `json:"name"`
	UsernameKey string `json:"usernameKey,omitempty"`
	PasswordKey string `json:"passwordKey,omitempty"`
}

// SourcesFile is the allowlist file.
type SourcesFile struct {
	Sources []SourceEndpoint `json:"sources"`
}

var (
	nameRE = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]{0,61}[a-z0-9])?$`)
	hexRE  = regexp.MustCompile(`^[0-9a-fA-F]{64}$`)
)

// LoadSources reads the allowlist. An empty path gives an empty allowlist, which disables every
// source access of the move controller.
func LoadSources(path string) (map[string]SourceEndpoint, error) {
	out := map[string]SourceEndpoint{}
	if path == "" {
		return out, nil
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("move sources file: %w", err)
	}
	return ParseSources(raw)
}

// ParseSources validates an allowlist document.
func ParseSources(raw []byte) (map[string]SourceEndpoint, error) {
	f := &SourcesFile{}
	if err := yaml.UnmarshalStrict(raw, f); err != nil {
		return nil, fmt.Errorf("move sources file: %w", err)
	}
	out := map[string]SourceEndpoint{}
	for _, s := range f.Sources {
		switch {
		case !nameRE.MatchString(s.Name):
			return nil, fmt.Errorf("move source %q: name must be a DNS label", s.Name)
		case s.Host == "":
			return nil, fmt.Errorf("move source %s: host is required", s.Name)
		case s.CredentialsSecret.Namespace == "" || s.CredentialsSecret.Name == "":
			return nil, fmt.Errorf("move source %s: credentialsSecret namespace and name are required", s.Name)
		case s.CertificateSHA256 != "" && !hexRE.MatchString(s.CertificateSHA256):
			return nil, fmt.Errorf("move source %s: certificateSHA256 must be 64 hex characters", s.Name)
		}
		for h, pin := range s.HistoryCertificateSHA256 {
			if !hexRE.MatchString(pin) {
				return nil, fmt.Errorf("move source %s: historyCertificateSHA256[%s] must be 64 hex characters", s.Name, h)
			}
		}
		if s.Production == nil {
			return nil, fmt.Errorf("move source %s: production must be set to true or false", s.Name)
		}
		if *s.Production && s.CertificateSHA256 == "" {
			return nil, fmt.Errorf("move source %s: a production entry needs certificateSHA256 (the old tier's persistent server certificate)", s.Name)
		}
		if _, dup := out[s.Name]; dup {
			return nil, fmt.Errorf("move source %s is listed twice", s.Name)
		}
		if s.Port == 0 {
			s.Port = 1433
		}
		if s.CredentialsSecret.UsernameKey == "" {
			s.CredentialsSecret.UsernameKey = "username"
		}
		if s.CredentialsSecret.PasswordKey == "" {
			s.CredentialsSecret.PasswordKey = "password"
		}
		out[s.Name] = s
	}
	// One address, one pin: two entries naming the same address with different pins (or one with
	// and one without) are refused, so the pin of an address never depends on map order.
	byAddr := map[string]string{}
	for _, s := range out {
		for _, addr := range s.Addresses() {
			pin := s.Pins()[addr]
			if old, seen := byAddr[addr]; seen && old != pin {
				return nil, fmt.Errorf("address %s is listed with different certificate pins", addr)
			}
			byAddr[addr] = pin
		}
		if *s.Production {
			for _, addr := range s.Addresses() {
				if s.Pins()[addr] == "" {
					return nil, fmt.Errorf("move source %s: production entry without a pin for %s", s.Name, addr)
				}
			}
		}
	}
	return out, nil
}

// Addresses lists host:port of the entry and of its history hosts.
func (s SourceEndpoint) Addresses() []string {
	out := make([]string, 0, 1+len(s.HistoryHosts))
	out = append(out, s.Address())
	for _, hp := range s.HistoryHosts {
		h, p := splitHostPort(hp, 1433)
		out = append(out, net.JoinHostPort(h, strconv.Itoa(p)))
	}
	return out
}

// Address is host:port of the entry.
func (s SourceEndpoint) Address() string { return net.JoinHostPort(s.Host, strconv.Itoa(s.Port)) }

// Pins maps every address of the entry to its own certificate pin ("" entries are left out). A
// history host never inherits the listener's pin: each instance has its own certificate.
func (s SourceEndpoint) Pins() map[string]string {
	out := map[string]string{}
	if s.CertificateSHA256 != "" {
		out[s.Address()] = strings.ToLower(s.CertificateSHA256)
	}
	for _, hp := range s.HistoryHosts {
		h, p := splitHostPort(hp, 1433)
		if pin := s.HistoryCertificateSHA256[hp]; pin != "" {
			out[net.JoinHostPort(h, strconv.Itoa(p))] = strings.ToLower(pin)
		}
	}
	return out
}

// Target resolves the entry's listener (or a history host) into a connection target carrying its
// own pin and the entry's production flag.
func (s SourceEndpoint) Target(host string, port int, user, password string) Target {
	addr := net.JoinHostPort(host, strconv.Itoa(port))
	return Target{Host: host, Port: port, User: user, Password: password, Pin: s.Pins()[addr], Production: s.Production != nil && *s.Production}
}

// allowlistLoader re-reads the allowlist file every allowlistEvery and swaps it in only when it
// parses and validates; a file that is missing or invalid leaves the move controller with NO source
// access (fail closed), reported on every move, in the log and in the metric
// sqlop_move_source_allowlist_valid. It never stops the manager.
type allowlistLoader struct{ r *Reconciler }

const allowlistEvery = 30 * time.Second

var allowlistValid = prometheus.NewGauge(prometheus.GaugeOpts{
	Name: "sqlop_move_source_allowlist_valid",
	Help: "1 when the move controller's source allowlist (--move-sources-file) was read and is valid, 0 otherwise (source access disabled).",
})

func init() { metrics.Registry.MustRegister(allowlistValid) }

// Start implements manager.Runnable.
func (l *allowlistLoader) Start(ctx context.Context) error {
	l.r.reloadSources(ctx)
	t := time.NewTicker(allowlistEvery)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
			l.r.reloadSources(ctx)
		}
	}
}

// reloadSources reads the file; a changed, valid file is swapped in, anything else fails closed.
func (r *Reconciler) reloadSources(ctx context.Context) {
	log := logf.FromContext(ctx).WithName("move-sources")
	if r.SourcesFile == "" {
		r.setSources(map[string]SourceEndpoint{}, "", "")
		return
	}
	raw, err := os.ReadFile(r.SourcesFile)
	if err != nil {
		if r.setSources(nil, "the source allowlist file cannot be read ("+err.Error()+")", "") {
			log.Error(err, "move source allowlist unreadable; source access disabled")
		}
		return
	}
	sum := sha256.Sum256(raw)
	h := hex.EncodeToString(sum[:])
	r.srcMu.RLock()
	same := h == r.sourcesSum
	r.srcMu.RUnlock()
	if same {
		return
	}
	m, err := ParseSources(raw)
	if err != nil {
		if r.setSources(nil, "the source allowlist is invalid ("+err.Error()+")", h) {
			log.Error(err, "move source allowlist invalid; source access disabled")
		}
		return
	}
	r.setSources(m, "", h)
	log.Info("move source allowlist loaded", "entries", len(m))
}

// setSources swaps the allowlist snapshot (never mutated after loading); it reports whether
// anything changed.
func (r *Reconciler) setSources(m map[string]SourceEndpoint, errMsg, sum string) bool {
	r.srcMu.Lock()
	changed := errMsg != r.sourcesErr || sum != r.sourcesSum || len(m) != len(r.current)
	r.current, r.sourcesErr, r.sourcesSum, r.loaded = m, errMsg, sum, true
	r.srcMu.Unlock()
	if errMsg == "" {
		allowlistValid.Set(1)
	} else {
		allowlistValid.Set(0)
	}
	return changed
}

// allowlistLoaded reports whether the loader has read the file at least once.
func (r *Reconciler) allowlistLoaded() bool {
	r.srcMu.RLock()
	defer r.srcMu.RUnlock()
	return r.loaded || r.Sources != nil || r.SourcesFile == ""
}

// sources returns the allowlist in force and the reason it is disabled ("" = valid).
func (r *Reconciler) sources() (map[string]SourceEndpoint, string) {
	r.srcMu.RLock()
	defer r.srcMu.RUnlock()
	if r.current == nil && r.sourcesErr == "" && r.Sources != nil {
		return r.Sources, ""
	}
	return r.current, r.sourcesErr
}
