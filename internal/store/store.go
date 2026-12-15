// Package store opens the PostgreSQL pool and applies migrations.
package store

import (
	"context"
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Creds is the JSON document Vault Agent renders from database/creds/<role>.
type Creds struct {
	Username string `json:"username"`
	Password string `json:"password"`
}

// ReadCreds reads a Vault-rendered credentials file.
func ReadCreds(path string) (Creds, error) {
	b, err := os.ReadFile(filepath.Clean(path))
	if err != nil {
		return Creds{}, err
	}
	var c Creds
	if err := json.Unmarshal(b, &c); err != nil {
		return Creds{}, fmt.Errorf("parse %s: %w", path, err)
	}
	if c.Username == "" || c.Password == "" {
		return Creds{}, fmt.Errorf("%s: empty username or password", path)
	}
	return c, nil
}

// Options tune the pool.
type Options struct {
	MaxConns int32
}

// Open returns a connection pool. When credsFile is set, every new connection reads the
// username and password from it, so credentials rotated by Vault Agent are picked up without
// a restart. Connections are recycled well inside the lease TTL so none outlives its role.
func Open(ctx context.Context, url, credsFile string, opt Options) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, fmt.Errorf("parse DATABASE_URL: %w", err)
	}
	if opt.MaxConns > 0 {
		cfg.MaxConns = opt.MaxConns
	}
	cfg.MaxConnLifetime = 10 * time.Minute
	cfg.MaxConnLifetimeJitter = time.Minute
	cfg.MaxConnIdleTime = 2 * time.Minute
	cfg.HealthCheckPeriod = 15 * time.Second
	if credsFile != "" {
		// Vault Agent's init container writes this file before the app starts, so a missing file
		// means the pod was created without injection (for example the injector webhook's TLS
		// certificate was rejected and its failurePolicy let the pod through). Retrying cannot fix
		// that, so fail at once with the reason instead of waiting for a database that never answers.
		if _, err := ReadCreds(credsFile); err != nil {
			return nil, fmt.Errorf("database credentials not rendered by Vault Agent (is the injector webhook healthy?): %w", err)
		}
		cfg.BeforeConnect = func(_ context.Context, cc *pgx.ConnConfig) error {
			c, err := ReadCreds(credsFile)
			if err != nil {
				return err
			}
			cc.User, cc.Password = c.Username, c.Password
			return nil
		}
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return pool, nil
}

// WaitReady pings the database until it answers or ctx ends.
func WaitReady(ctx context.Context, pool *pgxpool.Pool) error {
	for {
		pctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		err := pool.Ping(pctx)
		cancel()
		if err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("database not ready: %w", err)
		case <-time.After(time.Second):
		}
	}
}

// Migrate applies every *.sql file in fsys that is not yet recorded in schema_migrations,
// each in its own transaction, under an advisory lock so concurrent runs are safe.
func Migrate(ctx context.Context, pool *pgxpool.Pool, fsys fs.FS) ([]string, error) {
	conn, err := pool.Acquire(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Release()

	const lockID = 816_2026
	if _, err := conn.Exec(ctx, `SELECT pg_advisory_lock($1)`, lockID); err != nil {
		return nil, err
	}
	defer func() { _, _ = conn.Exec(context.Background(), `SELECT pg_advisory_unlock($1)`, lockID) }()

	if _, err := conn.Exec(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (
		version TEXT PRIMARY KEY, applied_at TIMESTAMPTZ NOT NULL DEFAULT now())`); err != nil {
		return nil, err
	}
	names, err := fs.Glob(fsys, "*.sql")
	if err != nil {
		return nil, err
	}
	sort.Strings(names)

	var applied []string
	for _, name := range names {
		version := strings.TrimSuffix(name, ".sql")
		var exists bool
		if err := conn.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE version = $1)`, version).Scan(&exists); err != nil {
			return applied, err
		}
		if exists {
			continue
		}
		body, err := fs.ReadFile(fsys, name)
		if err != nil {
			return applied, err
		}
		if strings.HasPrefix(string(body), noTxMarker) {
			// Online DDL (CREATE INDEX CONCURRENTLY, VALIDATE CONSTRAINT) cannot run in a
			// transaction block, so each statement runs alone. Such files must be idempotent: a
			// crash half way re-runs them from the top.
			for _, stmt := range splitStatements(string(body)) {
				if _, err := conn.Exec(ctx, stmt); err != nil {
					return applied, fmt.Errorf("%s: %w", name, err)
				}
			}
			if _, err := conn.Exec(ctx, `INSERT INTO schema_migrations (version) VALUES ($1)`, version); err != nil {
				return applied, err
			}
			applied = append(applied, version)
			continue
		}
		tx, err := conn.Begin(ctx)
		if err != nil {
			return applied, err
		}
		if _, err := tx.Exec(ctx, string(body)); err != nil {
			_ = tx.Rollback(ctx)
			return applied, fmt.Errorf("%s: %w", name, err)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO schema_migrations (version) VALUES ($1)`, version); err != nil {
			_ = tx.Rollback(ctx)
			return applied, err
		}
		if err := tx.Commit(ctx); err != nil {
			return applied, fmt.Errorf("%s: %w", name, err)
		}
		applied = append(applied, version)
	}
	return applied, nil
}

// noTxMarker, as a migration's first line, runs it statement by statement outside a transaction.
const noTxMarker = "-- tally:no-transaction"

// splitStatements splits a no-transaction migration on semicolons that end a line. Those files
// hold plain DDL only (no functions or quoted semicolons).
func splitStatements(body string) []string {
	var out []string
	for _, part := range strings.Split(body, ";\n") {
		var lines []string
		for _, l := range strings.Split(part, "\n") {
			if t := strings.TrimSpace(l); t != "" && !strings.HasPrefix(t, "--") {
				lines = append(lines, l)
			}
		}
		if stmt := strings.TrimSpace(strings.Join(lines, "\n")); stmt != "" {
			out = append(out, strings.TrimSuffix(stmt, ";"))
		}
	}
	return out
}
