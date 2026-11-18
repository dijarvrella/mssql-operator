package main

import (
	"context"
	"flag"
	"fmt"
	"sync"
	"time"
)

// runBurn keeps N sessions busy with a CPU-only loop as the target's login (Resource Governor test):
// each session runs a counting loop until the duration ends (the statement is cancelled then).
func runBurn(args []string) error {
	fs := flag.NewFlagSet("burn", flag.ExitOnError)
	target := fs.String("target", "", "as for load")
	sessions := fs.Int("sessions", 4, "")
	duration := fs.Duration("duration", 60*time.Second, "")
	out := fs.String("out", "-", "")
	_ = fs.Parse(args)
	t, err := parseTarget(*target)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), *duration)
	defer cancel()
	var wg sync.WaitGroup
	errs := make([]string, *sessions)
	for i := 0; i < *sessions; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			db, err := t.open(fmt.Sprintf("sqlkit-burn-%d", i))
			if err != nil {
				errs[i] = shortErr(err)
				return
			}
			defer db.Close()
			db.SetMaxOpenConns(1)
			for ctx.Err() == nil {
				_, err := db.ExecContext(ctx, `DECLARE @i bigint = 0; WHILE @i < 5000000000 SET @i += 1;`)
				if err != nil && ctx.Err() == nil {
					errs[i] = shortErr(err)
					time.Sleep(time.Second)
				}
			}
		}(i)
	}
	wg.Wait()
	return writeJSON(*out, map[string]any{"target": t.Name, "sessions": *sessions, "duration": duration.String(), "errors": errs})
}
