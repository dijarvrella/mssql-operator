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

// Open returns a connection pool to one database of an instance with a per-read cap of 100 s,
// above the longest statement the tests send (REMOVE REPLICA took 60 s). go-mssqldb applies
// "connection timeout" to every read; it is also the only thing that ends the login to an
// instance that accepts the connection and never answers (docker pause), because the context does
// not end the login phase.
func Open(c Conn, database string) (*sql.DB, error) { return OpenCap(c, database, 100*time.Second) }

// OpenCap is Open with its own per-read cap (short for observations of possibly frozen members).
func OpenCap(c Conn, database string, readCap time.Duration) (*sql.DB, error) {
	u := &url.URL{Scheme: "sqlserver", User: url.UserPassword(c.User, c.Password), Host: net.JoinHostPort(c.Host, strconv.Itoa(c.Port))}
	q := url.Values{}
	q.Set("database", database)
	q.Set("encrypt", "true")
	q.Set("TrustServerCertificate", "true")
	q.Set("connection timeout", strconv.Itoa(int(readCap/time.Second)))
	q.Set("dial timeout", "2")
	q.Set("app name", "sqlop-itest")
	u.RawQuery = q.Encode()
	return sql.Open("sqlserver", u.String())
}

// Exec runs one batch on a fresh connection.
func Exec(ctx context.Context, c Conn, database, batch string) error {
	db, err := Open(c, database)
	if err != nil {
		return err
	}
	defer func() { _ = db.Close() }()
	_, err = db.ExecContext(ctx, batch)
	return err
}

func execCap(ctx context.Context, c Conn, database, batch string, readCap time.Duration) error {
	db, err := OpenCap(c, database, readCap)
	if err != nil {
		return err
	}
	defer func() { _ = db.Close() }()
	_, err = db.ExecContext(ctx, batch)
	return err
}

// QueryRow runs a single-row query on a fresh connection.
func QueryRow(ctx context.Context, c Conn, database, q string, dest ...any) error {
	db, err := OpenCap(c, database, 30*time.Second)
	if err != nil {
		return err
	}
	defer func() { _ = db.Close() }()
	return db.QueryRowContext(ctx, q).Scan(dest...)
}

// ErrNumber returns the SQL Server error number of err (the last one of the batch when several
// were raised), 0 for nil and -1 for an error that is not a SQL Server error (timeout, network).
func ErrNumber(err error) int32 {
	if err == nil {
		return 0
	}
	var me mssql.Error
	if errors.As(err, &me) {
		return me.Number
	}
	// The operator's executors render SQL errors as "sql error <n>: <message>".
	if rest, ok := strings.CutPrefix(err.Error(), "sql error "); ok {
		if n, _, ok := strings.Cut(rest, ":"); ok {
			if v, err := strconv.ParseInt(n, 10, 32); err == nil {
				return int32(v)
			}
		}
	}
	return -1
}

// Describe renders an error without connection details: "msg 41104: text", "timeout" or
// "connection failed". It is safe to log (no password; host names only as SQL Server prints them).
func Describe(err error) string {
	if err == nil {
		return "ok"
	}
	var me mssql.Error
	if errors.As(err, &me) {
		msgs := []string{}
		for _, e := range me.All {
			if e.Number != me.Number || e.Message != me.Message {
				msgs = append(msgs, fmt.Sprintf("msg %d: %s", e.Number, oneLine(e.Message)))
			}
		}
		msgs = append(msgs, fmt.Sprintf("msg %d: %s", me.Number, oneLine(me.Message)))
		return strings.Join(msgs, " | ")
	}
	if strings.HasPrefix(err.Error(), "sql error ") {
		return oneLine(err.Error())
	}
	if errors.Is(err, context.DeadlineExceeded) || strings.Contains(err.Error(), "timeout") || strings.Contains(err.Error(), "deadline") {
		return "timeout"
	}
	if strings.Contains(err.Error(), "docker ") {
		return err.Error()
	}
	return "connection failed"
}

func oneLine(s string) string {
	s = strings.ReplaceAll(s, "\n", " ")
	if len(s) > 400 {
		s = s[:400] + "..."
	}
	return s
}

// Timed runs fn and returns its duration and error.
func Timed(fn func() error) (time.Duration, error) {
	start := time.Now()
	err := fn()
	return time.Since(start), err
}

// ExecTimed runs a batch with a timeout and returns duration and error.
func ExecTimed(c Conn, database, batch string, timeout time.Duration) (time.Duration, error) {
	return Timed(func() error {
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		return Exec(ctx, c, database, batch)
	})
}
