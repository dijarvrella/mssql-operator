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

package rg

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

// The held session runs Exec (60 s) and QueryString (15 s): its per-read cap must exceed the
// longest of them, or a CREATE DATABASE / RECONFIGURE silent for longer than the cap kills the
// connection and with it the rollback's DISABLE through the same session.
func TestHeldSessionCapExceedsEveryCallOnIt(t *testing.T) {
	tg := instanceset.Target{Host: "10.0.0.1", Port: 1433, User: "sa", Password: "p"}
	for _, c := range []struct {
		name  string
		cap   int
		calls []time.Duration
	}{
		{"held session", capSeconds(sessionBound), []time.Duration{sessionBound, queryBound}},
		{"observe", capSeconds(observeBound), []time.Duration{observeBound}},
	} {
		u, err := url.Parse(dsn(tg, "10.0.0.1:1433", "master", "a", c.cap))
		if err != nil {
			t.Fatal(err)
		}
		capS, err := strconv.Atoi(u.Query().Get("connection timeout"))
		if err != nil {
			t.Fatal(err)
		}
		for _, b := range c.calls {
			if time.Duration(capS)*time.Second <= b {
				t.Fatalf("%s: per-read cap %d s is not above the call bound %s", c.name, capS, b)
			}
		}
		if u.Query().Get("dial timeout") == "" {
			t.Fatalf("%s: the TCP connect must stay bounded by \"dial timeout\"", c.name)
		}
	}
	if capSeconds(sessionBound) != 65 {
		t.Fatalf("held session cap = %d s, want 65", capSeconds(sessionBound))
	}
}

// The per-read cap is what ends a call to an instance that accepts the connection and never
// answers (frozen or SIGSTOPped): the context alone does not end go-mssqldb's login phase.
func TestSilentServerEndsAtTheReadCap(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	go func() {
		var held []net.Conn
		defer func() {
			for _, c := range held {
				_ = c.Close()
			}
		}()
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			held = append(held, c) // accept and stay silent
		}
	}()
	tg := instanceset.Target{Host: "127.0.0.1", Port: ln.Addr().(*net.TCPAddr).Port, User: "sa", Password: "p"}
	db, err := open(tg, ln.Addr().String(), "master", "mssql-operator-rg", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	start := time.Now()
	done := make(chan error, 1)
	go func() { _, err := db.ExecContext(context.Background(), "SELECT 1"); done <- err }()
	select {
	case err = <-done:
	case <-time.After(15 * time.Second):
		t.Fatal("a call to a silent server did not end within 15 s with a 1 s read cap")
	}
	if err == nil {
		t.Fatal("a call to a silent server must fail")
	}
	if took := time.Since(start); took > 8*time.Second {
		t.Fatalf("the call ended after %s; the 1 s read cap should end it", took)
	}
}

// sanitize keeps the class of every failure (run 44233465469: "connection failed" hid which call of
// the Resource Governor test failed and why) and never the connection string.
func TestSanitizeKeepsTheClassNotTheSecret(t *testing.T) {
	urlErr := &url.Error{Op: "parse", URL: "sqlserver://sa:s3cret-pw@h:1", Err: errors.New("invalid port")}
	cases := []struct {
		err  error
		want string
	}{
		{context.DeadlineExceeded, "timeout"},
		{fmt.Errorf("wrapped: %w", io.EOF), "closed by the server"},
		{&net.OpError{Op: "dial", Err: errors.New("connection refused")}, "network: dial"},
		{errors.New("tls: first record does not look like a TLS handshake"), "TLS handshake"},
		{errors.New(`sql: Scan error on column index 4, name "": converting NULL to int32 is unsupported`), "Scan error on column index 4"},
		{observeError{"the pools result set is missing"}, "the pools result set is missing"},
		{urlErr, "invalid connection settings"},
		{errors.New("something else"), "connection failed (*errors.errorString)"},
	}
	for _, c := range cases {
		got := sanitize(c.err)
		if got == nil || !strings.Contains(got.Error(), c.want) {
			t.Errorf("sanitize(%v) = %v, want it to contain %q", c.err, got, c.want)
		}
		if got != nil && strings.Contains(got.Error(), "s3cret-pw") {
			t.Errorf("the password leaked: %v", got)
		}
	}
}
