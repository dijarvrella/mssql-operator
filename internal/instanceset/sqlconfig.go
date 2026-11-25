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

package instanceset

import (
	"context"
	"encoding/hex"
	"fmt"
	"sort"
	"strings"
	"time"

	logf "sigs.k8s.io/controller-runtime/pkg/log"
)

// Target is one SQL Server instance the operator connects to over TDS.
type Target struct {
	Host     string
	Port     int
	User     string
	Password string
}

// InstanceInfo is what a probe returns.
type InstanceInfo struct {
	Edition        string
	ProductVersion string
	// Primaries is the number of availability groups whose local replica is PRIMARY.
	Primaries int32
	// Replicas is the number of availability groups with a local replica (any role).
	Replicas int32
	// Standalone is the number of user databases that belong to no availability group (a copy a
	// move restores, a database between recovery and its group, a stale or test copy): a member
	// that holds one is never Drained (design 18, 7.1).
	Standalone int32
}

// RGProbeDatabase is the small local database Resource Governor creates on every member for its
// login probes (internal/rg); it belongs to the operator, never to a tenant.
const RGProbeDatabase = "sqlop_rgprobe"

// OperatorDatabases are the operator's own databases on a member: not counted as user databases
// outside a group (a member holding only these is drained).
var OperatorDatabases = []string{RGProbeDatabase}

// standaloneDatabasesSQL counts the user databases outside any availability group, leaving out
// the system databases (database_id 1-4) and the operator's own (OperatorDatabases).
var standaloneDatabasesSQL = func() string {
	names := make([]string, 0, len(OperatorDatabases))
	for _, n := range OperatorDatabases {
		names = append(names, quoteString(n))
	}
	return "(SELECT COUNT(*) FROM sys.databases WHERE database_id > 4 AND group_database_id IS NULL AND name NOT IN (" +
		strings.Join(names, ", ") + "))"
}()

// CertificateInfo describes a certificate in master.
type CertificateInfo struct {
	DER        []byte
	Thumbprint string
	NotAfter   time.Time
}

// SQLClient is the operator's access to one instance. The production implementation talks TDS
// directly to the pod IP (see tds.go); tests use a fake.
type SQLClient interface {
	Probe(ctx context.Context, t Target) (InstanceInfo, error)
	Exec(ctx context.Context, t Target, batch string) error
	Certificate(ctx context.Context, t Target, name string) (*CertificateInfo, error)
	// MirroringEndpoints lists the database mirroring endpoints (at most one can exist).
	MirroringEndpoints(ctx context.Context, t Target) ([]EndpointInfo, error)
	// Configurations returns sys.configurations.value_in_use for the given option names.
	Configurations(ctx context.Context, t Target, names []string) (map[string]int64, error)
	// CredentialExists reports whether a server credential with this name exists.
	CredentialExists(ctx context.Context, t Target, name string) (bool, error)
}

// EndpointStateStarted is sys.database_mirroring_endpoints.state_desc of a running endpoint.
const EndpointStateStarted = "STARTED"

// EndpointInfo describes a database mirroring endpoint.
type EndpointInfo struct {
	Name     string
	Port     int32
	State    string
	CertName string
}

// ForeignEndpointError means the instance already has a database mirroring endpoint that the
// operator did not create. Only one can exist per instance; the operator does not take it over.
type ForeignEndpointError struct{ Name string }

func (e *ForeignEndpointError) Error() string {
	return fmt.Sprintf("a database mirroring endpoint named %q already exists; the operator manages only %q and will not change or replace it", e.Name, EndpointName)
}

// quoteName brackets a T-SQL identifier.
func quoteName(s string) string { return "[" + strings.ReplaceAll(s, "]", "]]") + "]" }

// quoteString makes an N'...' literal.
func quoteString(s string) string { return "N'" + strings.ReplaceAll(s, "'", "''") + "'" }

// MasterKeySQL creates the database master key that protects the endpoint certificate's private key.
func MasterKeySQL(password string) string {
	return "IF NOT EXISTS (SELECT 1 FROM sys.symmetric_keys WHERE name = N'##MS_DatabaseMasterKey##')\n" +
		"    CREATE MASTER KEY ENCRYPTION BY PASSWORD = " + quoteString(password) + ";"
}

// EndpointCertificateSQL creates the member's own endpoint certificate inside SQL Server, so the
// private key never leaves the instance.
func EndpointCertificateSQL(certName, subject string, notAfter time.Time) string {
	return fmt.Sprintf("IF CERT_ID(%s) IS NULL\n    CREATE CERTIFICATE %s WITH SUBJECT = %s, EXPIRY_DATE = '%s';",
		quoteString(certName), quoteName(certName), quoteString(subject), notAfter.UTC().Format("20060102"))
}

func primariesText(n int32) string {
	if n < 0 {
		return "an unknown number of primaries"
	}
	return fmt.Sprintf("%d primary replica(s)", n)
}

// CreateEndpointSQL creates the database mirroring endpoint shared by every availability group on
// the instance, authenticated by the member's certificate and AES-encrypted.
func CreateEndpointSQL(certName string, port int32) string {
	return fmt.Sprintf("CREATE ENDPOINT %s STATE = STARTED AS TCP (LISTENER_PORT = %d)\n"+
		"    FOR DATABASE_MIRRORING (ROLE = ALL, AUTHENTICATION = CERTIFICATE %s, ENCRYPTION = REQUIRED ALGORITHM AES);",
		quoteName(EndpointName), port, quoteName(certName))
}

// EndpointRepairSQL returns the statements that bring an existing operator endpoint to the desired
// port, certificate and state, or "" when nothing differs.
func EndpointRepairSQL(cur EndpointInfo, certName string, port int32) string {
	var stmts []string
	if cur.Port != port {
		stmts = append(stmts, fmt.Sprintf("ALTER ENDPOINT %s AS TCP (LISTENER_PORT = %d);", quoteName(EndpointName), port))
	}
	if cur.CertName != certName {
		stmts = append(stmts, fmt.Sprintf("ALTER ENDPOINT %s FOR DATABASE_MIRRORING (AUTHENTICATION = CERTIFICATE %s);",
			quoteName(EndpointName), quoteName(certName)))
	}
	if cur.State != EndpointStateStarted {
		stmts = append(stmts, fmt.Sprintf("ALTER ENDPOINT %s STATE = STARTED;", quoteName(EndpointName)))
	}
	return strings.Join(stmts, "\n")
}

// PeerSQL installs a peer member's public certificate, a login mapped to it and CONNECT on the
// endpoint. If the stored certificate differs (the peer was rebuilt), it is replaced.
func PeerSQL(peer string, der []byte) string {
	cert, login := PeerCertName(peer), PeerLoginName(peer)
	bin := "0x" + strings.ToUpper(hex.EncodeToString(der))
	return fmt.Sprintf("IF CERT_ID(%[1]s) IS NOT NULL AND CERTENCODED(CERT_ID(%[1]s)) <> %[3]s\n"+
		"BEGIN\n"+
		"    IF SUSER_ID(%[4]s) IS NOT NULL DROP LOGIN %[5]s;\n"+
		"    DROP CERTIFICATE %[2]s;\n"+
		"END\n"+
		"IF CERT_ID(%[1]s) IS NULL\n"+
		"    CREATE CERTIFICATE %[2]s FROM BINARY = %[3]s;\n"+
		"IF SUSER_ID(%[4]s) IS NULL\n"+
		"    CREATE LOGIN %[5]s FROM CERTIFICATE %[2]s;\n"+
		"GRANT CONNECT ON ENDPOINT::%[6]s TO %[5]s;",
		quoteString(cert), quoteName(cert), bin, quoteString(login), quoteName(login), quoteName(EndpointName))
}

// SPConfigureDiff returns the options whose value_in_use differs from the desired value.
func SPConfigureDiff(desired, inUse map[string]int64) map[string]int64 {
	out := map[string]int64{}
	for n, v := range desired {
		if cur, ok := inUse[n]; !ok || cur != v {
			out[n] = v
		}
	}
	return out
}

// SPConfigureSQL applies sp_configure values (name -> value) and RECONFIGURE.
func SPConfigureSQL(values map[string]int64) string {
	names := make([]string, 0, len(values))
	for n := range values {
		names = append(names, n)
	}
	sort.Strings(names)
	var b strings.Builder
	b.WriteString("EXEC sp_configure 'show advanced options', 1;\nRECONFIGURE;\n")
	for _, n := range names {
		fmt.Fprintf(&b, "EXEC sp_configure %s, %d;\n", quoteString(n), values[n])
	}
	b.WriteString("RECONFIGURE;")
	return b.String()
}

// CredentialSQL creates or updates the S3 credential used by BACKUP/RESTORE ... TO URL.
func CredentialSQL(url, accessKey, secretKey string) string {
	secret := quoteString(accessKey + ":" + secretKey)
	return fmt.Sprintf("IF EXISTS (SELECT 1 FROM sys.credentials WHERE name = %[1]s)\n"+
		"    ALTER CREDENTIAL %[2]s WITH IDENTITY = N'S3 Access Key', SECRET = %[3]s;\n"+
		"ELSE\n"+
		"    CREATE CREDENTIAL %[2]s WITH IDENTITY = N'S3 Access Key', SECRET = %[3]s;",
		quoteString(url), quoteName(url), secret)
}

// MemberConfig is the desired instance-level configuration of one member.
type MemberConfig struct {
	Member            string
	SetName           string
	MasterKeyPassword string
	EndpointPort      int32
	CertValidity      time.Duration
	SPConfigure       map[string]int64
	// PeerCerts holds the public endpoint certificates of the other members that are known.
	PeerCerts map[string][]byte
	// Credential, when set, is created, or updated when its hash differs from AppliedCredentialHash.
	Credential *Credential
	// AppliedCredentialHash is the hash of the credential last applied to this member.
	AppliedCredentialHash string
	// Primaries is the member's primary count from the probe (-1 unknown) and Replicas its count of
	// local replicas; EndpointFenced marks an endpoint stopped on purpose (fencing, SQLOP-6). The
	// endpoint is never altered when the member holds a primary, the count is unknown, or it is
	// fenced; it is created only on a member without any replica.
	Primaries      int32
	Replicas       int32
	EndpointFenced bool
	// EndpointRepairAllowed is false when another member's endpoint was repaired in this reconcile
	// or another member is not healthy (R3: one member per reconcile, others healthy).
	EndpointRepairAllowed bool
}

// Hash identifies a credential's content without revealing it.
func (c *Credential) Hash() string {
	if c == nil {
		return ""
	}
	return hashOf([]string{c.URL, c.AccessKey, c.SecretKey})
}

// PeerCertsHash identifies the set of peer certificates installed on a member.
func PeerCertsHash(peers map[string][]byte) string {
	names := make([]string, 0, len(peers))
	for n := range peers {
		names = append(names, n)
	}
	sort.Strings(names)
	parts := make([]string, 0, 2*len(names))
	for _, n := range names {
		parts = append(parts, n, hex.EncodeToString(peers[n]))
	}
	return hashOf(parts)
}

// Credential is the BACKUP TO URL credential.
type Credential struct {
	URL, AccessKey, SecretKey string
}

// MemberConfigResult reports what ConfigureMember found.
type MemberConfigResult struct {
	Certificate *CertificateInfo
	// PeersConfigured counts the peers whose certificate login is in place.
	PeersConfigured int
	// CredentialHash is the hash of the credential now in place ("" when none).
	CredentialHash string
	// Statements counts the batches that changed something (0 in steady state).
	Statements int
	// EndpointDrift describes an endpoint difference that was deliberately NOT repaired.
	EndpointDrift string
	// EndpointRepaired is true when an ALTER ENDPOINT was issued.
	EndpointRepaired bool
}

// ConfigureMember applies the configuration in a fixed order: master key, own certificate, endpoint,
// read own certificate, peers, sp_configure, credential. Creation statements are guarded by
// IF NOT EXISTS; sp_configure and the credential run only when they differ from what is in place.
func ConfigureMember(ctx context.Context, c SQLClient, t Target, cfg MemberConfig, now time.Time) (MemberConfigResult, error) {
	res := MemberConfigResult{CredentialHash: cfg.AppliedCredentialHash}
	certName := EndpointCertName(cfg.Member)
	exec := func(what, batch string) error {
		if err := c.Exec(ctx, t, batch); err != nil {
			return fmt.Errorf("%s: %w", what, err)
		}
		res.Statements++
		return nil
	}
	if err := exec("master key", MasterKeySQL(cfg.MasterKeyPassword)); err != nil {
		return res, err
	}
	if err := exec("endpoint certificate", EndpointCertificateSQL(certName,
		fmt.Sprintf("sqlop %s member %s endpoint", cfg.SetName, cfg.Member), now.Add(cfg.CertValidity))); err != nil {
		return res, err
	}
	// The two guarded statements above are no-ops in steady state; do not count them.
	res.Statements = 0

	eps, err := c.MirroringEndpoints(ctx, t)
	if err != nil {
		return res, fmt.Errorf("read endpoints: %w", err)
	}
	switch {
	case len(eps) == 0:
		if cfg.Replicas != 0 || cfg.EndpointFenced {
			res.EndpointDrift = "no database mirroring endpoint, but the member has availability group replicas or is fenced; not creating one"
			break
		}
		if err := exec("endpoint", CreateEndpointSQL(certName, cfg.EndpointPort)); err != nil {
			return res, err
		}
	case eps[0].Name != EndpointName:
		return res, &ForeignEndpointError{Name: eps[0].Name}
	default:
		fix := EndpointRepairSQL(eps[0], certName, cfg.EndpointPort)
		switch {
		case fix == "":
		case cfg.EndpointFenced:
			res.EndpointDrift = fmt.Sprintf("endpoint differs (port %d, state %s, certificate %s) but the member is fenced; left as it is",
				eps[0].Port, eps[0].State, eps[0].CertName)
		case cfg.Primaries != 0:
			res.EndpointDrift = fmt.Sprintf("endpoint differs (port %d, state %s, certificate %s) but the member holds %s; not altering it",
				eps[0].Port, eps[0].State, eps[0].CertName, primariesText(cfg.Primaries))
		case !cfg.EndpointRepairAllowed:
			res.EndpointDrift = fmt.Sprintf("endpoint differs (port %d, state %s, certificate %s); repair deferred: one member per reconcile and only while the other members are healthy",
				eps[0].Port, eps[0].State, eps[0].CertName)
		default:
			if err := exec("endpoint repair", fix); err != nil {
				return res, err
			}
			res.EndpointRepaired = true
		}
	}

	cert, err := c.Certificate(ctx, t, certName)
	if err != nil {
		return res, fmt.Errorf("read endpoint certificate: %w", err)
	}
	res.Certificate = cert

	peers := make([]string, 0, len(cfg.PeerCerts))
	for p := range cfg.PeerCerts {
		peers = append(peers, p)
	}
	sort.Strings(peers)
	for _, p := range peers {
		if p == cfg.Member || len(cfg.PeerCerts[p]) == 0 {
			continue
		}
		err := c.Exec(ctx, t, PeerSQL(p, cfg.PeerCerts[p]))
		// Every login statement the operator sends is logged with its reason (#58).
		kv := []any{"member", cfg.Member, "login", PeerLoginName(p), "statement",
			"CREATE LOGIN FROM CERTIFICATE if missing (DROP LOGIN and recreate if the peer's certificate changed)",
			"reason", "endpoint authentication of peer " + p}
		if err != nil {
			kv = append(kv, "error", err.Error())
		}
		logf.FromContext(ctx).Info("Login statement sent", kv...)
		if err != nil {
			return res, fmt.Errorf("peer %s: %w", p, err)
		}
		res.PeersConfigured++
	}

	if len(cfg.SPConfigure) > 0 {
		names := make([]string, 0, len(cfg.SPConfigure))
		for n := range cfg.SPConfigure {
			names = append(names, n)
		}
		inUse, err := c.Configurations(ctx, t, names)
		if err != nil {
			return res, fmt.Errorf("read sp_configure: %w", err)
		}
		if diff := SPConfigureDiff(cfg.SPConfigure, inUse); len(diff) > 0 {
			if err := exec("sp_configure", SPConfigureSQL(diff)); err != nil {
				return res, err
			}
		}
	}

	if cfg.Credential != nil {
		exists, err := c.CredentialExists(ctx, t, cfg.Credential.URL)
		if err != nil {
			return res, fmt.Errorf("read credential: %w", err)
		}
		if !exists || cfg.Credential.Hash() != cfg.AppliedCredentialHash {
			// The error text is not wrapped with the batch: it would contain the secret.
			if err := c.Exec(ctx, t, CredentialSQL(cfg.Credential.URL, cfg.Credential.AccessKey, cfg.Credential.SecretKey)); err != nil {
				return res, fmt.Errorf("backup credential could not be created or updated")
			}
			res.Statements++
		}
		res.CredentialHash = cfg.Credential.Hash()
	}
	return res, nil
}
