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
	"database/sql"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strconv"
	"strings"
	"time"

	mssql "github.com/microsoft/go-mssqldb"
)

// tdsTimeout bounds one statement batch.
const tdsTimeout = 30 * time.Second

// TDSClient implements SQLClient with a direct TDS connection to the member's pod IP. It does not
// depend on the API server or the kubelet, unlike v0.46's pod-exec executor.
//
// Server certificate verification is off (SQL Server in the container presents a self-signed
// certificate); the connection is still encrypted. Pinning the member's certificate is SQLOP-6.
type TDSClient struct{}

// Every call is bounded twice: by its context, and by a per-read cap on the connection
// ("connection timeout", which go-mssqldb applies to EVERY read, not only to the login). The cap is
// what ends a call to an instance that accepts the connection and then never answers (frozen,
// SIGSTOP): the context alone does not end the login phase (SQLOP-8 regression test). With a cap
// of 5 s every statement silent for longer than 5 s failed with an i/o timeout on real SQL Server
// (SQLOP-8 run 44219312407), so the cap is now the call's own context bound plus a margin.
const (
	probeTimeout  = 8 * time.Second
	readCapMargin = 5 * time.Second
)

// tdsDSN is the instance set's connection string with the given per-read cap.
func tdsDSN(t Target, readCap time.Duration) string {
	u := &url.URL{
		Scheme: "sqlserver",
		User:   url.UserPassword(t.User, t.Password),
		Host:   net.JoinHostPort(t.Host, strconv.Itoa(t.Port)),
	}
	q := url.Values{}
	q.Set("database", "master")
	q.Set("encrypt", "true")
	q.Set("TrustServerCertificate", "true")
	q.Set("connection timeout", strconv.Itoa(int(readCap/time.Second)))
	q.Set("dial timeout", "3")
	q.Set("app name", "mssql-operator")
	u.RawQuery = q.Encode()
	return u.String()
}

func (TDSClient) open(t Target, bound time.Duration) (*sql.DB, error) {
	db, err := sql.Open("sqlserver", tdsDSN(t, bound+readCapMargin))
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	return db, nil
}

// sanitize drops anything that could carry a secret from a driver error.
func sanitize(err error) error {
	var me mssql.Error
	if errors.As(err, &me) {
		return fmt.Errorf("sql error %d: %s", me.Number, me.Message)
	}
	msg := err.Error()
	if i := strings.Index(msg, "sqlserver://"); i >= 0 {
		msg = msg[:i] + "<connection string removed>"
	}
	return errors.New(msg)
}

// Probe returns edition, version and the number of local primary replicas.
func (c TDSClient) Probe(ctx context.Context, t Target) (InstanceInfo, error) {
	db, err := c.open(t, probeTimeout)
	if err != nil {
		return InstanceInfo{}, sanitize(err)
	}
	defer func() { _ = db.Close() }()
	ctx, cancel := context.WithTimeout(ctx, probeTimeout)
	defer cancel()
	var info InstanceInfo
	row := db.QueryRowContext(ctx, `SET NOCOUNT ON;
SELECT CAST(SERVERPROPERTY('Edition') AS nvarchar(128)),
       CAST(SERVERPROPERTY('ProductVersion') AS nvarchar(128)),
       (SELECT COUNT(*) FROM sys.dm_hadr_availability_replica_states WHERE is_local = 1 AND role = 1),
       (SELECT COUNT(*) FROM sys.dm_hadr_availability_replica_states WHERE is_local = 1),
       (SELECT COUNT(*) FROM sys.databases WHERE database_id > 4 AND group_database_id IS NULL);`)
	if err := row.Scan(&info.Edition, &info.ProductVersion, &info.Primaries, &info.Replicas, &info.Standalone); err != nil {
		return InstanceInfo{}, sanitize(err)
	}
	return info, nil
}

// Exec runs one batch.
func (c TDSClient) Exec(ctx context.Context, t Target, batch string) error {
	db, err := c.open(t, tdsTimeout)
	if err != nil {
		return sanitize(err)
	}
	defer func() { _ = db.Close() }()
	ctx, cancel := context.WithTimeout(ctx, tdsTimeout)
	defer cancel()
	if _, err := db.ExecContext(ctx, batch); err != nil {
		return sanitize(err)
	}
	return nil
}

// Certificate reads a certificate from master.
func (c TDSClient) Certificate(ctx context.Context, t Target, name string) (*CertificateInfo, error) {
	db, err := c.open(t, tdsTimeout)
	if err != nil {
		return nil, sanitize(err)
	}
	defer func() { _ = db.Close() }()
	ctx, cancel := context.WithTimeout(ctx, tdsTimeout)
	defer cancel()
	var ci CertificateInfo
	var thumb []byte
	row := db.QueryRowContext(ctx,
		`SELECT CERTENCODED(certificate_id), thumbprint, expiry_date FROM sys.certificates WHERE name = @p1`, name)
	if err := row.Scan(&ci.DER, &thumb, &ci.NotAfter); err != nil {
		return nil, sanitize(err)
	}
	ci.Thumbprint = fmt.Sprintf("%X", thumb)
	return &ci, nil
}

// MirroringEndpoints lists the database mirroring endpoints with port, state and certificate.
func (c TDSClient) MirroringEndpoints(ctx context.Context, t Target) ([]EndpointInfo, error) {
	db, err := c.open(t, tdsTimeout)
	if err != nil {
		return nil, sanitize(err)
	}
	defer func() { _ = db.Close() }()
	ctx, cancel := context.WithTimeout(ctx, tdsTimeout)
	defer cancel()
	rows, err := db.QueryContext(ctx, `SELECT e.name, t.port, e.state_desc, ISNULL(c.name, N'')
FROM sys.database_mirroring_endpoints e
JOIN sys.tcp_endpoints t ON t.endpoint_id = e.endpoint_id
LEFT JOIN sys.certificates c ON c.certificate_id = e.certificate_id`)
	if err != nil {
		return nil, sanitize(err)
	}
	defer func() { _ = rows.Close() }()
	var out []EndpointInfo
	for rows.Next() {
		var e EndpointInfo
		if err := rows.Scan(&e.Name, &e.Port, &e.State, &e.CertName); err != nil {
			return nil, sanitize(err)
		}
		out = append(out, e)
	}
	if err := rows.Err(); err != nil {
		return nil, sanitize(err)
	}
	return out, nil
}

// Configurations returns value_in_use for the named sp_configure options.
func (c TDSClient) Configurations(ctx context.Context, t Target, names []string) (map[string]int64, error) {
	db, err := c.open(t, tdsTimeout)
	if err != nil {
		return nil, sanitize(err)
	}
	defer func() { _ = db.Close() }()
	ctx, cancel := context.WithTimeout(ctx, tdsTimeout)
	defer cancel()
	rows, err := db.QueryContext(ctx, `SELECT name, CAST(value_in_use AS bigint) FROM sys.configurations`)
	if err != nil {
		return nil, sanitize(err)
	}
	defer func() { _ = rows.Close() }()
	want := map[string]bool{}
	for _, n := range names {
		want[strings.ToLower(n)] = true
	}
	out := map[string]int64{}
	for rows.Next() {
		var name string
		var v int64
		if err := rows.Scan(&name, &v); err != nil {
			return nil, sanitize(err)
		}
		for _, n := range names {
			if strings.EqualFold(n, name) && want[strings.ToLower(n)] {
				out[n] = v
			}
		}
	}
	return out, sanitizeNil(rows.Err())
}

// CredentialExists reports whether the named server credential exists.
func (c TDSClient) CredentialExists(ctx context.Context, t Target, name string) (bool, error) {
	db, err := c.open(t, tdsTimeout)
	if err != nil {
		return false, sanitize(err)
	}
	defer func() { _ = db.Close() }()
	ctx, cancel := context.WithTimeout(ctx, tdsTimeout)
	defer cancel()
	var n int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM sys.credentials WHERE name = @p1`, name).Scan(&n); err != nil {
		return false, sanitize(err)
	}
	return n > 0, nil
}

func sanitizeNil(err error) error {
	if err == nil {
		return nil
	}
	return sanitize(err)
}
