package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	_ "github.com/microsoft/go-mssqldb" // driver "sqlserver"
)

// Target is one database the kit writes to or checks, reached through one address.
type Target struct {
	Name     string // group name (kit-alpha); used for file names
	Database string
	Host     string
	Port     int
	User     string
	Password string
}

// parseTarget reads "name=..,db=..,host=..,port=..,user=..,passwordFile=.." or
// "name=..,secretDir=DIR" where DIR holds the tenant Secret keys written by the operator
// (MSSQL_HOST, MSSQL_PORT, MSSQL_USER, MSSQL_PASSWORD, OMS_DB_NAME) as files.
func parseTarget(spec string) (Target, error) {
	t := Target{Port: 1433}
	kv := map[string]string{}
	for part := range strings.SplitSeq(spec, ",") {
		k, v, ok := strings.Cut(part, "=")
		if !ok {
			return t, fmt.Errorf("target %q: %q is not key=value", spec, part)
		}
		kv[strings.TrimSpace(k)] = strings.TrimSpace(v)
	}
	t.Name = kv["name"]
	if dir := kv["secretDir"]; dir != "" {
		read := func(key string) (string, error) {
			b, err := os.ReadFile(filepath.Join(dir, key))
			if err != nil {
				return "", fmt.Errorf("target %s: tenant secret key %s: %w", t.Name, key, err)
			}
			return strings.TrimSpace(string(b)), nil
		}
		var err error
		if t.Host, err = read("MSSQL_HOST"); err != nil {
			return t, err
		}
		if p, err := read("MSSQL_PORT"); err == nil && p != "" {
			if t.Port, err = strconv.Atoi(p); err != nil {
				return t, fmt.Errorf("target %s: MSSQL_PORT %q", t.Name, p)
			}
		}
		if t.User, err = read("MSSQL_USER"); err != nil {
			return t, err
		}
		if t.Password, err = read("MSSQL_PASSWORD"); err != nil {
			return t, err
		}
		if t.Database, err = read("OMS_DB_NAME"); err != nil {
			return t, err
		}
	}
	if v := kv["db"]; v != "" {
		t.Database = v
	}
	if v := kv["host"]; v != "" {
		t.Host = v
	}
	if v := kv["port"]; v != "" {
		p, err := strconv.Atoi(v)
		if err != nil {
			return t, fmt.Errorf("target %s: port %q", t.Name, v)
		}
		t.Port = p
	}
	if v := kv["user"]; v != "" {
		t.User = v
	}
	if f := kv["passwordFile"]; f != "" {
		b, err := os.ReadFile(f)
		if err != nil {
			return t, fmt.Errorf("target %s: password file: %w", t.Name, err)
		}
		t.Password = strings.TrimSpace(string(b))
	}
	if t.Name == "" || t.Database == "" || t.Host == "" || t.User == "" || t.Password == "" {
		return t, fmt.Errorf("target %q: name, db, host, user and a password are required", t.Name)
	}
	return t, nil
}

type multiFlag []string

func (m *multiFlag) String() string     { return strings.Join(*m, " ") }
func (m *multiFlag) Set(s string) error { *m = append(*m, s); return nil }

// openDB returns a pool for one address. The connection timeout is left to contexts (go-mssqldb
// applies "connection timeout" to every read, which fails long statements); dial is bounded.
func openDB(host string, port int, user, password, database, app string) (*sql.DB, error) {
	u := &url.URL{Scheme: "sqlserver", User: url.UserPassword(user, password),
		Host: net.JoinHostPort(host, strconv.Itoa(port))}
	q := url.Values{}
	q.Set("database", database)
	q.Set("encrypt", "true")
	q.Set("TrustServerCertificate", "true")
	q.Set("dial timeout", "3")
	q.Set("app name", app)
	u.RawQuery = q.Encode()
	db, err := sql.Open("sqlserver", u.String())
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	db.SetMaxIdleConns(1)
	return db, nil
}

func (t Target) open(app string) (*sql.DB, error) {
	return openDB(t.Host, t.Port, t.User, t.Password, t.Database, app)
}

// quoteName brackets a SQL identifier.
func quoteName(s string) string { return "[" + strings.ReplaceAll(s, "]", "]]") + "]" }

// quoteString makes an N'..' literal.
func quoteString(s string) string { return "N'" + strings.ReplaceAll(s, "'", "''") + "'" }

// jsonLines is a goroutine-safe JSON-lines writer that syncs each line (the ledger must survive
// a container kill: an acknowledged write that is not on disk is not evidence).
type jsonLines struct {
	mu   sync.Mutex
	f    *os.File
	sync bool
}

func openJSONLines(path string, syncEach bool) (*jsonLines, error) {
	if path == "-" {
		return &jsonLines{f: os.Stdout}, nil
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return nil, err
	}
	return &jsonLines{f: f, sync: syncEach}, nil
}

func (j *jsonLines) write(v any) {
	b, err := json.Marshal(v)
	if err != nil {
		return
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	_, _ = j.f.Write(append(b, '\n'))
	if j.sync {
		_ = j.f.Sync()
	}
}

func writeJSON(path string, v any) error {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	if path == "" || path == "-" {
		_, err = os.Stdout.Write(append(b, '\n'))
		return err
	}
	return os.WriteFile(path, append(b, '\n'), 0o644)
}

func nowUTC() time.Time { return time.Now().UTC() }

// shortErr keeps the first line of an error and drops anything that looks like a credential.
func shortErr(err error) string {
	if err == nil {
		return ""
	}
	s := err.Error()
	if i := strings.IndexByte(s, '\n'); i >= 0 {
		s = s[:i]
	}
	if strings.Contains(strings.ToLower(s), "password=") {
		return "error (message withheld: it may contain a credential)"
	}
	if len(s) > 300 {
		s = s[:300]
	}
	return s
}

func isTimeout(err error) bool {
	var ne net.Error
	return errors.Is(err, context.DeadlineExceeded) || (errors.As(err, &ne) && ne.Timeout())
}

func parseTimeFlag(s string) (time.Time, error) {
	if s == "" {
		return time.Time{}, nil
	}
	return time.Parse(time.RFC3339Nano, s)
}
