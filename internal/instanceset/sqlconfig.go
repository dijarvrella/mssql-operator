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
}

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

// EndpointSQL creates the database mirroring endpoint shared by every availability group on the
// instance, authenticated by the member's certificate and AES-encrypted.
func EndpointSQL(certName string, port int32) string {
	return fmt.Sprintf("IF NOT EXISTS (SELECT 1 FROM sys.database_mirroring_endpoints)\n"+
		"    CREATE ENDPOINT %s STATE = STARTED AS TCP (LISTENER_PORT = %d)\n"+
		"    FOR DATABASE_MIRRORING (ROLE = ALL, AUTHENTICATION = CERTIFICATE %s, ENCRYPTION = REQUIRED ALGORITHM AES);\n"+
		"IF EXISTS (SELECT 1 FROM sys.database_mirroring_endpoints WHERE name = %s AND state_desc <> 'STARTED')\n"+
		"    ALTER ENDPOINT %s STATE = STARTED;",
		quoteName(EndpointName), port, quoteName(certName), quoteString(EndpointName), quoteName(EndpointName))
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
	// Credential, when set, is created or updated.
	Credential *Credential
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
}

// ConfigureMember applies the instance-level configuration in a fixed order: master key, own
// certificate, endpoint, read own certificate, peers, sp_configure, credential. Every statement
// is idempotent, so a failure part-way is repaired by the next reconcile.
func ConfigureMember(ctx context.Context, c SQLClient, t Target, cfg MemberConfig, now time.Time) (MemberConfigResult, error) {
	var res MemberConfigResult
	certName := EndpointCertName(cfg.Member)
	steps := []struct {
		what  string
		batch string
	}{
		{"master key", MasterKeySQL(cfg.MasterKeyPassword)},
		{"endpoint certificate", EndpointCertificateSQL(certName,
			fmt.Sprintf("sqlop %s member %s endpoint", cfg.SetName, cfg.Member), now.Add(cfg.CertValidity))},
		{"endpoint", EndpointSQL(certName, cfg.EndpointPort)},
	}
	for _, s := range steps {
		if err := c.Exec(ctx, t, s.batch); err != nil {
			return res, fmt.Errorf("%s: %w", s.what, err)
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
		if err := c.Exec(ctx, t, PeerSQL(p, cfg.PeerCerts[p])); err != nil {
			return res, fmt.Errorf("peer %s: %w", p, err)
		}
		res.PeersConfigured++
	}
	if len(cfg.SPConfigure) > 0 {
		if err := c.Exec(ctx, t, SPConfigureSQL(cfg.SPConfigure)); err != nil {
			return res, fmt.Errorf("sp_configure: %w", err)
		}
	}
	if cfg.Credential != nil {
		// The error text is not wrapped with the batch: it would contain the secret.
		if err := c.Exec(ctx, t, CredentialSQL(cfg.Credential.URL, cfg.Credential.AccessKey, cfg.Credential.SecretKey)); err != nil {
			return res, fmt.Errorf("backup credential could not be created or updated")
		}
	}
	return res, nil
}
