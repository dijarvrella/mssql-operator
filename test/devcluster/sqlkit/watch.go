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
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"
)

// tick is one sample of one member: its local role in every availability group and the result
// of a write probe in every database (design 10.1 "write probe" and "role watcher").
type tick struct {
	T       string            `json:"t"` // tick
	Member  string            `json:"m"`
	At      time.Time         `json:"at"`
	Reach   bool              `json:"reach"`
	Err     string            `json:"err,omitempty"`
	Roles   map[string]string `json:"roles,omitempty"`
	Seq     map[string]string `json:"seq,omitempty"`
	Probes  map[string]bool   `json:"probes,omitempty"`
	ProbeAt map[string]string `json:"probeAt,omitempty"` // completion time of each successful probe
}

func runWatch(args []string) error {
	fs := flag.NewFlagSet("watch", flag.ExitOnError)
	user := fs.String("user", "sa", "")
	pwFile := fs.String("password-file", "", "")
	interval := fs.Duration("interval", 500*time.Millisecond, "")
	probeTimeout := fs.Duration("probe-timeout", 2*time.Second, "")
	out := fs.String("out", "/watch/watch.jsonl", "")
	duration := fs.Duration("duration", 0, "0 = until SIGTERM")
	var members, dbs multiFlag
	fs.Var(&members, "member", "name=host[:port] (repeat)")
	fs.Var(&dbs, "db", "database to probe (repeat)")
	_ = fs.Parse(args)
	if len(members) == 0 || *pwFile == "" {
		return fmt.Errorf("watch needs --member and --password-file")
	}
	pw, err := os.ReadFile(*pwFile)
	if err != nil {
		return err
	}
	password := strings.TrimSpace(string(pw))
	w, err := openJSONLines(*out, false)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	if *duration > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, *duration)
		defer cancel()
	}
	var wg sync.WaitGroup
	for _, m := range members {
		name, addr, ok := strings.Cut(m, "=")
		if !ok {
			return fmt.Errorf("member %q is not name=host", m)
		}
		host, port := addr, 1433
		if h, p, ok := strings.Cut(addr, ":"); ok {
			host = h
			_, _ = fmt.Sscanf(p, "%d", &port)
		}
		wg.Go(func() {
			watchMember(ctx, w, name, host, port, *user, password, dbs, *interval, *probeTimeout)
		})
	}
	wg.Wait()
	return nil
}

func watchMember(ctx context.Context, w *jsonLines, name, host string, port int, user, password string, dbs []string,
	interval, probeTimeout time.Duration) {
	var db *sql.DB
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			if db != nil {
				_ = db.Close()
			}
			return
		case <-t.C:
		}
		if db == nil {
			var err error
			if db, err = openDB(host, port, user, password, "master", "sqlkit-watch"); err != nil {
				w.write(tick{T: "tick", Member: name, At: nowUTC(), Err: shortErr(err)})
				continue
			}
		}
		s := tick{T: "tick", Member: name, At: nowUTC(), Roles: map[string]string{}, Seq: map[string]string{},
			Probes: map[string]bool{}, ProbeAt: map[string]string{}}
		c, cancel := context.WithTimeout(ctx, probeTimeout)
		rows, err := db.QueryContext(c, `SELECT ag.name, ISNULL(ars.role_desc, N''), CAST(ag.sequence_number AS nvarchar(30))
			FROM sys.availability_groups ag
			LEFT JOIN sys.dm_hadr_availability_replica_states ars ON ars.group_id = ag.group_id AND ars.is_local = 1`)
		if err == nil {
			for rows.Next() {
				var ag, role, seq string
				if rows.Scan(&ag, &role, &seq) == nil {
					s.Roles[ag], s.Seq[ag] = role, seq
				}
			}
			err = rows.Err()
			_ = rows.Close()
		}
		cancel()
		if err != nil {
			s.Err = shortErr(err)
			_ = db.Close()
			db = nil
			w.write(s)
			continue
		}
		s.Reach = true
		for _, d := range dbs {
			c, cancel := context.WithTimeout(ctx, probeTimeout)
			_, perr := db.ExecContext(c, "UPDATE "+quoteName(d)+".dbo.kit_probe SET v = v + 1 WHERE id = 1;")
			cancel()
			s.Probes[d] = perr == nil
			if perr == nil {
				s.ProbeAt[d] = nowUTC().Format(time.RFC3339Nano)
			} else if isTimeout(perr) {
				// A probe stuck behind a blocked commit: drop the connection so the next tick starts clean.
				_ = db.Close()
				db = nil
				break
			}
		}
		w.write(s)
	}
}

// Violation is two members accepting a write for the same database within one second.
type Violation struct {
	Database string    `json:"database"`
	MemberA  string    `json:"memberA"`
	AtA      time.Time `json:"atA"`
	MemberB  string    `json:"memberB"`
	AtB      time.Time `json:"atB"`
}

// PrimaryChange is a change of the member whose write probe succeeds.
type PrimaryChange struct {
	Database string    `json:"database"`
	From     string    `json:"from"`
	To       string    `json:"to"`
	At       time.Time `json:"at"`
	// GapSeconds: time with no member accepting the probe before the new one did.
	GapSeconds float64 `json:"gapSeconds"`
}

func runAnalyze(args []string) error {
	fs := flag.NewFlagSet("analyze", flag.ExitOnError)
	in := fs.String("in", "/watch/watch.jsonl", "")
	fromS := fs.String("from", "", "")
	toS := fs.String("to", "", "")
	window := fs.Duration("window", time.Second,
		"two successful probes on different members closer than this are a violation")
	out := fs.String("out", "-", "")
	_ = fs.Parse(args)
	from, err := parseTimeFlag(*fromS)
	if err != nil {
		return err
	}
	to, err := parseTimeFlag(*toS)
	if err != nil {
		return err
	}
	f, err := os.Open(*in)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	type succ struct {
		m  string
		at time.Time
	}
	perDB := map[string][]succ{}
	samples := map[string]int{}
	unreachable := map[string]int{}
	dmvTwo := map[string]int{} // ag -> samples where two members reported PRIMARY within the window
	lastPrimary := map[string]map[string]time.Time{}
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 4<<20), 4<<20)
	for sc.Scan() {
		var s tick
		if json.Unmarshal(sc.Bytes(), &s) != nil || s.T != "tick" {
			continue
		}
		if (!from.IsZero() && s.At.Before(from)) || (!to.IsZero() && s.At.After(to)) {
			continue
		}
		samples[s.Member]++
		if !s.Reach {
			unreachable[s.Member]++
		}
		for d, ok := range s.Probes {
			if ok {
				at := s.At
				if v, err := time.Parse(time.RFC3339Nano, s.ProbeAt[d]); err == nil {
					at = v
				}
				perDB[d] = append(perDB[d], succ{s.Member, at})
			}
		}
		for ag, role := range s.Roles {
			if role != "PRIMARY" {
				continue
			}
			if lastPrimary[ag] == nil {
				lastPrimary[ag] = map[string]time.Time{}
			}
			lastPrimary[ag][s.Member] = s.At
			for m, at := range lastPrimary[ag] {
				if m != s.Member && s.At.Sub(at) < *window {
					dmvTwo[ag]++
				}
			}
		}
	}
	var violations []Violation
	var changes []PrimaryChange
	for d, list := range perDB {
		sort.Slice(list, func(i, j int) bool { return list[i].at.Before(list[j].at) })
		for i := range list {
			for j := i + 1; j < len(list) && list[j].at.Sub(list[i].at) < *window; j++ {
				if list[j].m != list[i].m {
					violations = append(violations, Violation{d, list[i].m, list[i].at, list[j].m, list[j].at})
				}
			}
			if i > 0 && list[i].m != list[i-1].m {
				changes = append(changes, PrimaryChange{
					Database: d, From: list[i-1].m, To: list[i].m, At: list[i].at,
					GapSeconds: list[i].at.Sub(list[i-1].at).Seconds(),
				})
			}
		}
	}
	if len(violations) > 200 {
		violations = violations[:200]
	}
	verdict := "PASS"
	if len(violations) > 0 {
		verdict = "FAIL"
	}
	if len(samples) == 0 {
		verdict = "UNKNOWN"
	}
	return writeJSON(*out, map[string]any{
		"verdict": verdict, "window": window.String(), "samplesPerMember": samples, "unreachableSamples": unreachable,
		"twoPrimariesByProbe": violations, "twoPrimariesByDMV": dmvTwo, "primaryChanges": changes,
	})
}
