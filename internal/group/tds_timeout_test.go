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

package group

import (
	"context"
	"database/sql"
	"net"
	"net/url"
	"strconv"
	"testing"
	"time"

	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

// go-mssqldb applies "connection timeout" to every read on the connection. At 5 s it failed every
// statement silent for longer (JOIN takes 8-13 s on real SQL Server; SQLOP-8 run 44219312407).
// The cap must be longer than the context bound of every call that uses it.
func TestReadCapIsLongerThanEveryCallBound(t *testing.T) {
	for _, bound := range []time.Duration{execTimeout, snapshotTimeout, queryTimeout} {
		u, err := url.Parse(poolDSN(instanceset.Target{Host: "10.0.0.1", Port: 1433, User: "sa", Password: "p"}, bound+readCapMargin))
		if err != nil {
			t.Fatal(err)
		}
		q := u.Query()
		capS, err := strconv.Atoi(q.Get("connection timeout"))
		if err != nil || time.Duration(capS)*time.Second <= bound {
			t.Fatalf("per-read cap %q for a call bounded at %s: a statement still running at the cap fails with an i/o timeout", q.Get("connection timeout"), bound)
		}
		if q.Get("dial timeout") == "" {
			t.Fatalf("the TCP connect must stay bounded by \"dial timeout\"")
		}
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
	db, err := sql.Open("sqlserver", poolDSN(tg, time.Second))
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
