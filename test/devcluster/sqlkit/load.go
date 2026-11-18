package main

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"sync"
	"syscall"
	"time"
)

// ledgerEvent is one line of a ledger file: every write attempt ends as "ack" or "fail".
// A failed write may still have committed (the acknowledgement was lost): its id is never reused,
// and the checker reports such rows as "committed without acknowledgement", which is allowed.
type ledgerEvent struct {
	T       string    `json:"t"` // ack | fail | start
	DB      string    `json:"db"`
	ID      int64     `json:"id,omitempty"`
	Sent    time.Time `json:"sent"`
	At      time.Time `json:"at"`
	Err     string    `json:"err,omitempty"`
	Timeout bool      `json:"timeout,omitempty"`
	Writer  string    `json:"writer,omitempty"`
}

func ledgerPath(dir, name string) string { return filepath.Join(dir, name+".jsonl") }

// readLedger returns every event of one ledger file.
func readLedger(path string) ([]ledgerEvent, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var out []ledgerEvent
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for sc.Scan() {
		var e ledgerEvent
		if json.Unmarshal(sc.Bytes(), &e) == nil {
			out = append(out, e)
		}
	}
	return out, sc.Err()
}

func runLoad(args []string) error {
	fs := flag.NewFlagSet("load", flag.ExitOnError)
	dir := fs.String("ledger-dir", "/ledger", "where the ledger files are written")
	interval := fs.Duration("interval", 200*time.Millisecond, "pause between writes per database")
	stmtTimeout := fs.Duration("statement-timeout", 5*time.Second, "")
	maxBackoff := fs.Duration("max-backoff", 2*time.Second, "")
	duration := fs.Duration("duration", 0, "stop after this long (0 = until SIGTERM)")
	var specs multiFlag
	fs.Var(&specs, "target", "name=..,db=..,host=..,user=..,passwordFile=.. or name=..,secretDir=.. (repeat)")
	_ = fs.Parse(args)
	if len(specs) == 0 {
		return fmt.Errorf("load needs at least one --target")
	}
	var targets []Target
	for _, s := range specs {
		t, err := parseTarget(s)
		if err != nil {
			return err
		}
		targets = append(targets, t)
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	if *duration > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, *duration)
		defer cancel()
	}
	host, _ := os.Hostname()
	writer := fmt.Sprintf("%s-%d", host, time.Now().Unix())
	var wg sync.WaitGroup
	for _, t := range targets {
		wg.Add(1)
		go func(t Target) {
			defer wg.Done()
			if err := loadOne(ctx, t, *dir, writer, *interval, *stmtTimeout, *maxBackoff); err != nil {
				fmt.Fprintf(os.Stderr, "load %s: %v\n", t.Name, err)
			}
		}(t)
	}
	wg.Wait()
	return nil
}

func loadOne(ctx context.Context, t Target, dir, writer string, interval, stmtTimeout, maxBackoff time.Duration) error {
	path := ledgerPath(dir, t.Name)
	next := int64(1)
	if prev, err := readLedger(path); err == nil {
		for _, e := range prev {
			if e.ID >= next {
				next = e.ID + 1
			}
		}
		if len(prev) > 0 {
			next += 1000 // never reuse an id a crashed run may have sent
		}
	}
	out, err := openJSONLines(path, true)
	if err != nil {
		return err
	}
	out.write(ledgerEvent{T: "start", DB: t.Name, ID: next, At: nowUTC(), Writer: writer})
	var db *sql.DB
	backoff := 100 * time.Millisecond
	fails := 0
	for ctx.Err() == nil {
		if db == nil {
			if db, err = t.open("sqlkit-load"); err != nil {
				return err
			}
		}
		id := next
		next++
		sent := nowUTC()
		c, cancel := context.WithTimeout(ctx, stmtTimeout)
		_, err := db.ExecContext(c, `INSERT dbo.kit_ledger (id, writer, client_sent) VALUES (@p1, @p2, @p3);`, id, writer, sent)
		cancel()
		if ctx.Err() != nil && err != nil {
			break // stopping: this attempt is neither acknowledged nor a failure of the tier
		}
		if err == nil {
			out.write(ledgerEvent{T: "ack", DB: t.Name, ID: id, Sent: sent, At: nowUTC()})
			backoff, fails = 100*time.Millisecond, 0
			sleepCtx(ctx, interval)
			continue
		}
		out.write(ledgerEvent{T: "fail", DB: t.Name, ID: id, Sent: sent, At: nowUTC(), Err: shortErr(err), Timeout: isTimeout(err)})
		fails++
		// Drop the pool: the next attempt resolves the Service again and opens a new connection.
		_ = db.Close()
		db = nil
		sleepCtx(ctx, backoff)
		if backoff *= 2; backoff > maxBackoff {
			backoff = maxBackoff
		}
	}
	if db != nil {
		_ = db.Close()
	}
	return nil
}

func sleepCtx(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}
