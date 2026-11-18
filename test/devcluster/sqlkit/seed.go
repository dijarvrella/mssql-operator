package main

import (
	"context"
	"database/sql"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"
)

// runSeed creates each database on the member that will be its preferred primary, so that the
// SQLDatabaseGroup (bootstrap Adopt) finds it ONLINE, in FULL recovery, with a log chain.
// A database that already exists is completed (tables, filler, backup) unless it is already part
// of an availability group, in which case it is left alone.
func runSeed(args []string) error {
	fs := flag.NewFlagSet("seed", flag.ExitOnError)
	host := fs.String("host", "", "member address (pod DNS name)")
	port := fs.Int("port", 1433, "")
	user := fs.String("user", "sa", "")
	pwFile := fs.String("password-file", "", "file holding the password")
	sizeMB := fs.Int("size-mb", 300, "filler data per database (MB)")
	mbPerSec := fs.Float64("mb-per-sec", 0, "throttle the filler (slow seeding); 0 = as fast as possible")
	failAfterMB := fs.Int("fail-after-mb", 0, "stop with an error after this many MB of filler (failing seeding test)")
	timeout := fs.Duration("timeout", 60*time.Minute, "")
	out := fs.String("out", "-", "result JSON")
	var dbs multiFlag
	fs.Var(&dbs, "db", "database name (repeat)")
	_ = fs.Parse(args)
	if *host == "" || *pwFile == "" || len(dbs) == 0 {
		return fmt.Errorf("seed needs --host, --password-file and at least one --db")
	}
	pw, err := os.ReadFile(*pwFile)
	if err != nil {
		return err
	}
	password := strings.TrimSpace(string(pw))
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()

	master, err := openDB(*host, *port, *user, password, "master", "sqlkit-seed")
	if err != nil {
		return err
	}
	defer func() { _ = master.Close() }()
	if err := waitPing(ctx, master); err != nil {
		return fmt.Errorf("member %s does not answer: %w", *host, err)
	}

	type result struct {
		Database string  `json:"database"`
		Action   string  `json:"action"`
		SizeMB   float64 `json:"sizeMB"`
		Seconds  float64 `json:"seconds"`
		Error    string  `json:"error,omitempty"`
	}
	var results []result
	var failed bool
	for _, name := range dbs {
		start := time.Now()
		action, size, err := seedOne(ctx, master, *host, *port, *user, password, name, *sizeMB, *mbPerSec, *failAfterMB)
		r := result{Database: name, Action: action, SizeMB: size, Seconds: time.Since(start).Seconds()}
		if err != nil {
			r.Error = shortErr(err)
			failed = true
		}
		results = append(results, r)
		fmt.Fprintf(os.Stderr, "seed %s: %s (%.0f MB, %.0f s) %s\n", name, action, size, r.Seconds, r.Error)
	}
	if err := writeJSON(*out, map[string]any{"host": *host, "results": results}); err != nil {
		return err
	}
	if failed {
		return fmt.Errorf("seeding failed for at least one database")
	}
	return nil
}

// stepFiller names the filler step in results.
const stepFiller = "filler"

func waitPing(ctx context.Context, db *sql.DB) error {
	var last error
	for range 60 {
		c, cancel := context.WithTimeout(ctx, 5*time.Second)
		last = db.PingContext(c)
		cancel()
		if last == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(5 * time.Second):
		}
	}
	return last
}

func seedOne(ctx context.Context, master *sql.DB, host string, port int, user, password, name string,
	sizeMB int, mbPerSec float64, failAfterMB int) (string, float64, error) {
	var state, recovery string
	var inGroup bool
	err := master.QueryRowContext(ctx, `SELECT state_desc, recovery_model_desc,
		CAST(CASE WHEN replica_id IS NULL THEN 0 ELSE 1 END AS bit) FROM sys.databases WHERE name = @p1`, name).
		Scan(&state, &recovery, &inGroup)
	switch {
	case err == sql.ErrNoRows:
		if _, err := master.ExecContext(ctx, "CREATE DATABASE "+quoteName(name)+";"); err != nil {
			return "create", 0, err
		}
		if _, err := master.ExecContext(ctx, "ALTER DATABASE "+quoteName(name)+" SET RECOVERY SIMPLE;"); err != nil {
			return "create", 0, err
		}
	case err != nil:
		return "inspect", 0, err
	case inGroup:
		return "skipped (already in an availability group)", 0, nil
	case state != "ONLINE":
		return "inspect", 0, fmt.Errorf("database exists in state %s", state)
	}

	db, err := openDB(host, port, user, password, name, "sqlkit-seed")
	if err != nil {
		return "open", 0, err
	}
	defer func() { _ = db.Close() }()
	schema := []string{
		`IF OBJECT_ID(N'dbo.kit_ledger') IS NULL CREATE TABLE dbo.kit_ledger (
			id bigint NOT NULL, writer nvarchar(64) NOT NULL, client_sent datetime2(3) NOT NULL,
			written_at datetime2(3) NOT NULL CONSTRAINT df_kit_ledger_written DEFAULT SYSUTCDATETIME());`,
		// Not unique on purpose: a duplicate must be detectable, not prevented.
		`IF NOT EXISTS (SELECT 1 FROM sys.indexes
			WHERE name = N'cx_kit_ledger_id' AND object_id = OBJECT_ID(N'dbo.kit_ledger'))
			CREATE CLUSTERED INDEX cx_kit_ledger_id ON dbo.kit_ledger (id);`,
		`IF OBJECT_ID(N'dbo.kit_probe') IS NULL CREATE TABLE dbo.kit_probe (id int NOT NULL PRIMARY KEY, v bigint NOT NULL);`,
		`IF NOT EXISTS (SELECT 1 FROM dbo.kit_probe WHERE id = 1) INSERT dbo.kit_probe (id, v) VALUES (1, 0);`,
		`IF OBJECT_ID(N'dbo.kit_filler') IS NULL
			CREATE TABLE dbo.kit_filler (id bigint IDENTITY(1,1) PRIMARY KEY, pad char(4000) NOT NULL);`,
	}
	for _, s := range schema {
		if _, err := db.ExecContext(ctx, s); err != nil {
			return "schema", 0, err
		}
	}
	size := func() float64 {
		var mb sql.NullFloat64
		_ = db.QueryRowContext(ctx, `SELECT SUM(reserved_page_count) * 8 / 1024.0 FROM sys.dm_db_partition_stats
			WHERE object_id = OBJECT_ID(N'dbo.kit_filler')`).Scan(&mb)
		return mb.Float64
	}
	start := time.Now()
	base := size()
	cur := base
	for cur < float64(sizeMB) {
		if failAfterMB > 0 && cur-base >= float64(failAfterMB) {
			return stepFiller, cur, fmt.Errorf("stopped on purpose after %d MB (--fail-after-mb)", failAfterMB)
		}
		// 1000 rows of one page each, about 8 MB per batch.
		const batch = `INSERT dbo.kit_filler (pad) SELECT TOP (1000) REPLICATE('x', 4000) FROM sys.all_columns;`
		if _, err := db.ExecContext(ctx, batch); err != nil {
			return stepFiller, cur, err
		}
		cur = size()
		if mbPerSec > 0 {
			want := time.Duration((cur - base) / mbPerSec * float64(time.Second))
			if d := want - time.Since(start); d > 0 {
				select {
				case <-ctx.Done():
					return stepFiller, cur, ctx.Err()
				case <-time.After(d):
				}
			}
		}
	}
	if _, err := master.ExecContext(ctx, "ALTER DATABASE "+quoteName(name)+" SET RECOVERY FULL;"); err != nil {
		return "recovery", cur, err
	}
	var chain sql.NullString
	if err := master.QueryRowContext(ctx, `SELECT CAST(last_log_backup_lsn AS nvarchar(40))
		FROM sys.database_recovery_status
		WHERE database_id = DB_ID(@p1)`, name).Scan(&chain); err != nil {
		return "backup", cur, err
	}
	if !chain.Valid {
		// A full backup starts the log chain (required before the group can be created). The dev tier
		// has no backup store: the backup goes to the null device. It is NOT a usable backup.
		var berr error
		for _, dev := range []string{"NUL", "/dev/null"} {
			stmt := "BACKUP DATABASE " + quoteName(name) + " TO DISK = " + quoteString(dev) + ";"
			if _, berr = master.ExecContext(ctx, stmt); berr == nil {
				break
			}
		}
		if berr != nil {
			return "backup", cur, berr
		}
	}
	return "ready", cur, nil
}
