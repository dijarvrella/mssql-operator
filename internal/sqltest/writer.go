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
	"fmt"
	"sort"
	"sync"
	"time"
)

// LedgerSQL creates the ledger table of design 10.1 in the current database.
const LedgerSQL = `IF OBJECT_ID(N'dbo.ledger') IS NULL
CREATE TABLE dbo.ledger (id bigint NOT NULL PRIMARY KEY, written_at datetime2 NOT NULL DEFAULT SYSUTCDATETIME(),
                         server sysname NOT NULL DEFAULT @@SERVERNAME);`

// Ack is one write the database acknowledged to the writer.
type Ack struct {
	ID   int64
	At   time.Time
	Host string
}

// Failure is one write that was not acknowledged.
type Failure struct {
	ID  int64
	At  time.Time
	Err string
}

// Writer is the ledger writer of design 10.1: one INSERT per transaction with an increasing id,
// every acknowledged id recorded outside SQL. Resolve says where the client would connect now
// (the address the operator publishes, or a fixed member); false means no address.
type Writer struct {
	Resolve  func() (Conn, bool)
	Database string
	// Timeout bounds each attempt (connect + INSERT + commit).
	Timeout time.Duration

	mu       sync.Mutex
	acks     []Ack
	failures []Failure
	next     int64
	stop     chan struct{}
	done     chan struct{}
	db       *sql.DB
	dbHost   string
}

// NewWriter returns a writer whose ids continue after start.
func NewWriter(database string, start int64, resolve func() (Conn, bool)) *Writer {
	return &Writer{Resolve: resolve, Database: database, Timeout: 3 * time.Second, next: start}
}

// Start runs the writer in the background.
func (w *Writer) Start() {
	w.stop, w.done = make(chan struct{}), make(chan struct{})
	go func() {
		defer close(w.done)
		for {
			select {
			case <-w.stop:
				return
			default:
			}
			ok := w.once()
			pause := 50 * time.Millisecond
			if !ok {
				pause = 200 * time.Millisecond
			}
			select {
			case <-w.stop:
				return
			case <-time.After(pause):
			}
		}
	}()
}

func (w *Writer) once() bool {
	w.mu.Lock()
	w.next++
	id := w.next
	w.mu.Unlock()
	c, ok := w.Resolve()
	if !ok {
		w.fail(id, "no address published")
		return false
	}
	if w.db == nil || w.dbHost != c.Host {
		if w.db != nil {
			_ = w.db.Close()
		}
		db, err := Open(c, w.Database)
		if err != nil {
			w.fail(id, Describe(err))
			return false
		}
		db.SetMaxOpenConns(1)
		w.db, w.dbHost = db, c.Host
	}
	ctx, cancel := context.WithTimeout(context.Background(), w.Timeout)
	defer cancel()
	_, err := w.db.ExecContext(ctx, "INSERT dbo.ledger (id) VALUES (@p1);", id)
	if err != nil {
		// A broken pooled connection must not poison the next attempt.
		_ = w.db.Close()
		w.db = nil
		w.fail(id, Describe(err))
		return false
	}
	w.mu.Lock()
	w.acks = append(w.acks, Ack{ID: id, At: time.Now(), Host: c.Host})
	w.mu.Unlock()
	return true
}

func (w *Writer) fail(id int64, e string) {
	w.mu.Lock()
	w.failures = append(w.failures, Failure{ID: id, At: time.Now(), Err: e})
	w.mu.Unlock()
}

// Stop stops the writer and waits for the attempt in flight.
func (w *Writer) Stop() {
	if w.stop == nil {
		return
	}
	close(w.stop)
	<-w.done
	w.stop = nil
	if w.db != nil {
		_ = w.db.Close()
		w.db = nil
	}
}

// Acks returns a copy of the acknowledged writes.
func (w *Writer) Acks() []Ack {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]Ack(nil), w.acks...)
}

// Failures returns a copy of the failed writes.
func (w *Writer) Failures() []Failure {
	w.mu.Lock()
	defer w.mu.Unlock()
	return append([]Failure(nil), w.failures...)
}

// LastID is the last id handed out.
func (w *Writer) LastID() int64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.next
}

// Outage is the write outage the writer saw in [from, to]: the longest interval between two
// consecutive acknowledged writes that overlaps the window, and the failures inside it.
type Outage struct {
	MaxGap      time.Duration
	GapFrom     time.Time
	GapTo       time.Time
	Failed      int
	ErrorCounts map[string]int
}

// OutageIn computes the outage in a window.
func (w *Writer) OutageIn(from, to time.Time) Outage {
	acks, fails := w.Acks(), w.Failures()
	o := Outage{ErrorCounts: map[string]int{}}
	for i := 1; i < len(acks); i++ {
		a, b := acks[i-1].At, acks[i].At
		if b.Before(from) || a.After(to) {
			continue
		}
		if gap := b.Sub(a); gap > o.MaxGap {
			o.MaxGap, o.GapFrom, o.GapTo = gap, a, b
		}
	}
	for _, f := range fails {
		if !f.At.Before(from) && !f.At.After(to) {
			o.Failed++
			o.ErrorCounts[f.Err]++
		}
	}
	return o
}

// Missing returns the acknowledged ids that are not in the ledger on c, and the number of rows
// present that were never acknowledged (attempts that committed but timed out at the client).
func Missing(c Conn, database string, acks []Ack) (missing []int64, unacked int, err error) {
	db, err := Open(c, database)
	if err != nil {
		return nil, 0, err
	}
	defer func() { _ = db.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	rows, err := db.QueryContext(ctx, "SELECT id FROM dbo.ledger")
	if err != nil {
		return nil, 0, err
	}
	defer func() { _ = rows.Close() }()
	have := map[int64]bool{}
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, 0, err
		}
		have[id] = true
	}
	acked := map[int64]bool{}
	for _, a := range acks {
		acked[a.ID] = true
		if !have[a.ID] {
			missing = append(missing, a.ID)
		}
	}
	for id := range have {
		if !acked[id] {
			unacked++
		}
	}
	sort.Slice(missing, func(i, j int) bool { return missing[i] < missing[j] })
	return missing, unacked, rows.Err()
}

// ProbeResult is the outcome of probing writes on one member.
type ProbeResult struct {
	OK       bool
	After    time.Duration // from the probe start to the first acknowledged write
	Attempts int
	Errors   map[string]int
}

// String renders the result for the evidence.
func (p ProbeResult) String() string {
	if p.OK {
		return fmt.Sprintf("first write after %s (%d attempts, errors %v)", p.After.Round(10*time.Millisecond), p.Attempts, p.Errors)
	}
	return fmt.Sprintf("no write accepted in %s (%d attempts, errors %v)", p.After.Round(10*time.Millisecond), p.Attempts, p.Errors)
}

// ProbeWrite tries an INSERT into the ledger on c until one is acknowledged or the time is up;
// each attempt has its own connection, its own id (base + attempt) and a 2 s bound (design 10.1
// write probe). Probe ids must not overlap the writer's.
func ProbeWrite(c Conn, database string, base int64, within time.Duration) ProbeResult {
	start := time.Now()
	res := ProbeResult{Errors: map[string]int{}}
	for {
		res.Attempts++
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		err := Exec(ctx, c, database, fmt.Sprintf("INSERT dbo.ledger (id) VALUES (%d);", base+int64(res.Attempts)))
		cancel()
		if err == nil {
			res.OK, res.After = true, time.Since(start)
			return res
		}
		res.Errors[Describe(err)]++
		if time.Since(start) > within {
			res.After = time.Since(start)
			return res
		}
		time.Sleep(250 * time.Millisecond)
	}
}
