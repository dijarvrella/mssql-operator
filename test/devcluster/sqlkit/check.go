package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"slices"
	"strings"
	"time"
)

const (
	verdictPass    = "PASS"
	verdictFail    = "FAIL"
	verdictUnknown = "UNKNOWN"
)

// Outage is one period in which the client's writes to a database failed or stalled.
type Outage struct {
	From    time.Time `json:"from"`
	To      time.Time `json:"to"`
	Seconds float64   `json:"seconds"`
	Fails   int       `json:"fails"`
	Open    bool      `json:"open,omitempty"` // no acknowledged write after it (still down at the end)
}

// CheckResult is the verdict for one database.
type CheckResult struct {
	Name             string   `json:"name"`
	Database         string   `json:"database"`
	Server           string   `json:"server,omitempty"` // @@SERVERNAME the rows were read from
	Updateability    string   `json:"updateability,omitempty"`
	Acknowledged     int      `json:"acknowledged"`
	Failed           int      `json:"failed"`
	LoginFailures    int      `json:"loginFailures"`     // failed writes whose error is a login failure (18456)
	Missing          []int64  `json:"missing,omitempty"` // acknowledged but not on the primary: data loss
	MissingCount     int      `json:"missingCount"`
	Duplicates       []int64  `json:"duplicates,omitempty"`
	ExtraCommitted   int      `json:"extraCommitted"` // committed without acknowledgement (allowed)
	Outages          []Outage `json:"outages"`
	MaxOutageSeconds float64  `json:"maxOutageSeconds"`
	MaxAckGapSeconds float64  `json:"maxAckGapSeconds"`
	Verdict          string   `json:"verdict"` // PASS | FAIL | UNKNOWN
	Reason           string   `json:"reason,omitempty"`
}

func runCheck(args []string) error {
	fs := flag.NewFlagSet("check", flag.ExitOnError)
	dir := fs.String("ledger-dir", "/ledger", "")
	fromS := fs.String("from", "", "RFC3339: only outages after this time are reported (all writes are checked)")
	toS := fs.String("to", "", "RFC3339: only outages before this time are reported")
	wait := fs.Duration("wait", 2*time.Minute, "how long to retry reaching the primary")
	out := fs.String("out", "-", "")
	var specs multiFlag
	fs.Var(&specs, "target", "as for load (repeat)")
	_ = fs.Parse(args)
	from, err := parseTimeFlag(*fromS)
	if err != nil {
		return err
	}
	to, err := parseTimeFlag(*toS)
	if err != nil {
		return err
	}
	var results []CheckResult
	failed := false
	for _, s := range specs {
		t, err := parseTarget(s)
		if err != nil {
			return err
		}
		r := checkOne(t, *dir, from, to, *wait)
		if r.Verdict != verdictPass {
			failed = true
		}
		results = append(results, r)
	}
	if err := writeJSON(*out, map[string]any{"checkedAt": nowUTC(), "results": results}); err != nil {
		return err
	}
	if failed {
		fmt.Fprintln(os.Stderr, "check: at least one database did not pass")
		os.Exit(3)
	}
	return nil
}

func checkOne(t Target, dir string, from, to time.Time, wait time.Duration) CheckResult {
	r := CheckResult{Name: t.Name, Database: t.Database, Outages: []Outage{}}
	events, err := readLedger(ledgerPath(dir, t.Name))
	if err != nil {
		r.Verdict, r.Reason = verdictUnknown, "ledger: "+err.Error()
		return r
	}
	acked := map[int64]bool{}
	for _, e := range events {
		switch e.T {
		case "ack":
			acked[e.ID] = true
			r.Acknowledged++
		case "fail":
			r.Failed++
			if strings.Contains(e.Err, "Login failed") || strings.Contains(e.Err, "18456") {
				r.LoginFailures++
			}
		}
	}
	r.Outages, r.MaxOutageSeconds, r.MaxAckGapSeconds = outages(events, from, to)

	// Read every id from the current primary through the client address.
	counts := map[int64]int{}
	deadline := time.Now().Add(wait)
	var lastErr error
	for {
		lastErr = func() error {
			db, err := t.open("sqlkit-check")
			if err != nil {
				return err
			}
			defer func() { _ = db.Close() }()
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()
			if err := db.QueryRowContext(ctx,
				`SELECT @@SERVERNAME, CAST(DATABASEPROPERTYEX(DB_NAME(), 'Updateability') AS nvarchar(20))`).
				Scan(&r.Server, &r.Updateability); err != nil {
				return err
			}
			rows, err := db.QueryContext(ctx, `SELECT id, COUNT_BIG(*) FROM dbo.kit_ledger GROUP BY id`)
			if err != nil {
				return err
			}
			defer func() { _ = rows.Close() }()
			for rows.Next() {
				var id, n int64
				if err := rows.Scan(&id, &n); err != nil {
					return err
				}
				counts[id] = int(n)
			}
			return rows.Err()
		}()
		if lastErr == nil || time.Now().After(deadline) {
			break
		}
		clear(counts)
		time.Sleep(5 * time.Second)
	}
	if lastErr != nil {
		r.Verdict, r.Reason = verdictUnknown, "primary not readable through the client address: "+shortErr(lastErr)
		return r
	}
	for id := range acked {
		switch n := counts[id]; {
		case n == 0:
			r.Missing = append(r.Missing, id)
		case n > 1:
			r.Duplicates = append(r.Duplicates, id)
		}
	}
	for id, n := range counts {
		if !acked[id] && n > 0 {
			r.ExtraCommitted++
		}
	}
	slices.Sort(r.Missing)
	slices.Sort(r.Duplicates)
	r.MissingCount = len(r.Missing)
	if len(r.Missing) > 50 {
		r.Missing = r.Missing[:50]
	}
	switch {
	case r.Updateability != "READ_WRITE":
		r.Verdict, r.Reason = verdictUnknown, "the client address does not lead to a writable primary ("+r.Updateability+")"
	case r.MissingCount > 0:
		r.Verdict, r.Reason = verdictFail, fmt.Sprintf("%d acknowledged writes are not on the primary", r.MissingCount)
	case len(r.Duplicates) > 0:
		r.Verdict, r.Reason = verdictFail, fmt.Sprintf("%d ids are present more than once", len(r.Duplicates))
	case r.Acknowledged == 0:
		r.Verdict, r.Reason = verdictUnknown, "no acknowledged write in the ledger"
	default:
		r.Verdict = verdictPass
	}
	return r
}

// outages turns the ledger into periods of failed writes (first failure after an
// acknowledgement until the next acknowledgement) and reports the longest gap between two
// acknowledgements, both limited to [from, to] when given.
func outages(events []ledgerEvent, from, to time.Time) ([]Outage, float64, float64) {
	in := func(t time.Time) bool { return (from.IsZero() || !t.Before(from)) && (to.IsZero() || !t.After(to)) }
	var out []Outage
	var cur *Outage
	var lastAck time.Time
	maxGap := 0.0
	for _, e := range events {
		switch e.T {
		case "fail":
			if cur == nil {
				cur = &Outage{From: e.Sent}
			}
			cur.Fails++
			cur.To = e.At
		case "ack":
			if !lastAck.IsZero() && in(e.At) {
				if g := e.At.Sub(lastAck).Seconds(); g > maxGap {
					maxGap = g
				}
			}
			lastAck = e.At
			if cur != nil {
				cur.To = e.At
				cur.Seconds = cur.To.Sub(cur.From).Seconds()
				if in(cur.From) || in(cur.To) {
					out = append(out, *cur)
				}
				cur = nil
			}
		}
	}
	if cur != nil {
		cur.Open = true
		cur.Seconds = cur.To.Sub(cur.From).Seconds()
		if in(cur.From) || in(cur.To) {
			out = append(out, *cur)
		}
	}
	maxOut := 0.0
	for _, o := range out {
		if o.Seconds > maxOut {
			maxOut = o.Seconds
		}
	}
	if out == nil {
		out = []Outage{}
	}
	return out, maxOut, maxGap
}
