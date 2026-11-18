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
	"net"
	"net/url"
	"testing"
	"time"

	"github.com/dijarvrella/mssql-operator/internal/instanceset"
)

// go-mssqldb applies "connection timeout" to every read on the connection: with it set to 5 s,
// every statement longer than 5 s failed with an i/o timeout on real SQL Server (JOIN takes 8-13 s;
// SQLOP-8 run 44219312407). The connection string must not set it; calls are bounded by contexts.
func TestDSNHasNoPerReadTimeout(t *testing.T) {
	u, err := url.Parse(poolDSN(instanceset.Target{Host: "10.0.0.1", Port: 1433, User: "sa", Password: "p"}))
	if err != nil {
		t.Fatal(err)
	}
	q := u.Query()
	if q.Has("connection timeout") {
		t.Fatalf("the connection string sets \"connection timeout\" (%q): it caps every read, so statements longer than it fail", q.Get("connection timeout"))
	}
	if q.Get("dial timeout") == "" {
		t.Fatalf("the TCP connect must stay bounded by \"dial timeout\"")
	}
}

// Without the per-read timeout, a call to a server that accepts the connection and then never
// answers (a hung instance, or a statement that does not return) ends when its context ends, not
// before and not never.
func TestCallIsBoundedByItsContextOnly(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	var held []net.Conn
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			held = append(held, c) // accept and stay silent
		}
	}()
	addr := ln.Addr().(*net.TCPAddr)
	tg := instanceset.Target{Host: "127.0.0.1", Port: addr.Port, User: "sa", Password: "p"}
	ctx, cancel := context.WithTimeout(context.Background(), 700*time.Millisecond)
	defer cancel()
	start := time.Now()
	done := make(chan error, 1)
	go func() { done <- (&Pool{}).Exec(ctx, tg, "WAITFOR DELAY '00:00:30';") }()
	var took time.Duration
	select {
	case err = <-done:
		took = time.Since(start)
	case <-time.After(10 * time.Second):
		t.Fatal("the call did not end 10 s after its 700 ms context: the login phase is not bounded by the context")
	}
	if err == nil {
		t.Fatal("a call to a silent server must fail")
	}
	if took < 600*time.Millisecond || took > 5*time.Second {
		t.Fatalf("the call ended after %s; it must end with its 700 ms context", took)
	}
}
