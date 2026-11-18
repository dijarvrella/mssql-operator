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
	"fmt"
	"net"
	"os"
	"regexp"
	"strconv"
	"strings"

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
	// HistoryCertificateSHA256 maps a history host (as written in HistoryHosts) to its pin.
	HistoryCertificateSHA256 map[string]string `json:"historyCertificateSHA256,omitempty"`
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
	return out, nil
}

// Address is host:port of the entry.
func (s SourceEndpoint) Address() string { return net.JoinHostPort(s.Host, strconv.Itoa(s.Port)) }

// Pins maps every address of the entry to its certificate pin ("" entries are left out).
func (s SourceEndpoint) Pins() map[string]string {
	out := map[string]string{}
	if s.CertificateSHA256 != "" {
		out[s.Address()] = strings.ToLower(s.CertificateSHA256)
	}
	for _, hp := range s.HistoryHosts {
		h, p := splitHostPort(hp, 1433)
		addr := net.JoinHostPort(h, strconv.Itoa(p))
		if pin := s.HistoryCertificateSHA256[hp]; pin != "" {
			out[addr] = strings.ToLower(pin)
		} else if s.CertificateSHA256 != "" {
			out[addr] = strings.ToLower(s.CertificateSHA256)
		}
	}
	return out
}
