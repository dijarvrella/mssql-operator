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

func (TDSClient) open(t Target) (*sql.DB, error) {
	u := &url.URL{
		Scheme: "sqlserver",
		User:   url.UserPassword(t.User, t.Password),
		Host:   net.JoinHostPort(t.Host, strconv.Itoa(t.Port)),
	}
	q := url.Values{}
	q.Set("database", "master")
	q.Set("encrypt", "true")
	q.Set("TrustServerCertificate", "true")
	q.Set("connection timeout", "5")
	q.Set("dial timeout", "3")
	q.Set("app name", "mssql-operator")
	u.RawQuery = q.Encode()
	db, err := sql.Open("sqlserver", u.String())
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
	db, err := c.open(t)
	if err != nil {
		return InstanceInfo{}, sanitize(err)
	}
	defer func() { _ = db.Close() }()
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	var info InstanceInfo
	row := db.QueryRowContext(ctx, `SET NOCOUNT ON;
SELECT CAST(SERVERPROPERTY('Edition') AS nvarchar(128)),
       CAST(SERVERPROPERTY('ProductVersion') AS nvarchar(128)),
       (SELECT COUNT(*) FROM sys.dm_hadr_availability_replica_states WHERE is_local = 1 AND role = 1);`)
	if err := row.Scan(&info.Edition, &info.ProductVersion, &info.Primaries); err != nil {
		return InstanceInfo{}, sanitize(err)
	}
	return info, nil
}

// Exec runs one batch.
func (c TDSClient) Exec(ctx context.Context, t Target, batch string) error {
	db, err := c.open(t)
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
	db, err := c.open(t)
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
