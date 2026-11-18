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
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net"
	"testing"
	"time"
)

// G4: an instance that accepts the connection and never answers (frozen, SIGSTOP) ends every call
// at its per-read cap (the call's bound plus readCapMargin), not never.
func TestG4SilentSourceEndsAtTheReadCap(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	go func() {
		var held []net.Conn
		for {
			c, err := ln.Accept()
			if err != nil {
				for _, h := range held {
					_ = h.Close()
				}
				return
			}
			held = append(held, c)
		}
	}()
	tg := Target{Host: "127.0.0.1", Port: ln.Addr().(*net.TCPAddr).Port, User: "sa", Password: "p"}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	done := make(chan error, 1)
	start := time.Now()
	go func() { _, err := (TDS{}).SourceDatabase(ctx, tg, "OMS_X"); done <- err }()
	limit := readTimeout + readCapMargin + 10*time.Second
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("a silent server answered")
		}
		t.Logf("ended after %s: %v", time.Since(start).Round(time.Millisecond), err)
	case <-time.After(limit):
		t.Fatalf("a call to a silent server did not end within %s", limit)
	}
}

func TestG7CertificatePin(t *testing.T) {
	der := []byte("certificate bytes")
	sum := sha256.Sum256(der)
	pin := hex.EncodeToString(sum[:])
	if err := pinVerifier("h:1433", pin)([][]byte{der}, nil); err != nil {
		t.Fatalf("the pinned certificate was refused: %v", err)
	}
	if err := pinVerifier("h:1433", pin)([][]byte{[]byte("another")}, nil); err == nil {
		t.Fatal("another certificate was accepted")
	}
	if err := pinVerifier("h:1433", pin)(nil, nil); err == nil {
		t.Fatal("no certificate was accepted")
	}
	// The pin travels in the target; a production target without one is refused before dialling.
	if _, err := (TDS{}).open(Target{Host: "10.0.0.1", Port: 1433, User: "u", Password: "p", Pin: pin, Production: true}, "", time.Second); err != nil {
		t.Fatal(err)
	}
	if _, err := (TDS{}).open(Target{Host: "10.0.0.1", Port: 1433, User: "u", Password: "p", Production: true}, "", time.Second); err == nil {
		t.Fatal("a production target without a pin was accepted")
	}
}

// Round 2, finding 1: a long statement against an instance that accepts the connection and never
// answers ends at the login bound, not at the statement's bound (an hour for the tail).
func TestR2LongStatementLoginEndsAtTheLoginBound(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ln.Close() }()
	go func() {
		var held []net.Conn
		for {
			c, err := ln.Accept()
			if err != nil {
				for _, h := range held {
					_ = h.Close()
				}
				return
			}
			held = append(held, c)
		}
	}()
	tg := Target{Host: "127.0.0.1", Port: ln.Addr().(*net.TCPAddr).Port, User: "sa", Password: "p"}
	start := time.Now()
	done := make(chan error, 1)
	go func() {
		done <- (TDS{}).Exec(context.Background(), tg, "", "BACKUP LOG [x] TO DISK = N'/dev/null';", tailBound)
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("a silent server answered")
		}
		t.Logf("ended after %s: %v", time.Since(start).Round(time.Millisecond), err)
		if time.Since(start) > loginTimeout+10*time.Second {
			t.Fatalf("took %s, more than the login bound %s", time.Since(start), loginTimeout)
		}
	case <-time.After(loginTimeout + 15*time.Second):
		t.Fatalf("a long statement to a silent server hung past the login bound %s", loginTimeout)
	}
}
