// Package testdb gives integration tests a fresh, migrated PostgreSQL database.
//
// Tests that use it are skipped unless TALLY_TEST_DATABASE_URL points at a server where the
// user may CREATE DATABASE, e.g.
//
//	docker run -d --name tally-test-pg -e POSTGRES_PASSWORD=test -p 55432:5432 postgres:16-alpine
//	export TALLY_TEST_DATABASE_URL=postgres://postgres:test@localhost:55432/postgres?sslmode=disable
package testdb

import (
	"context"
	"fmt"
	"math/rand/v2"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Dd1235/spe_final_project/internal/store"
	"github.com/Dd1235/spe_final_project/migrations"
)

// New creates a database, applies migrations and drops it when the test ends.
func New(t testing.TB) *pgxpool.Pool {
	t.Helper()
	admin := os.Getenv("TALLY_TEST_DATABASE_URL")
	if admin == "" {
		t.Skip("TALLY_TEST_DATABASE_URL not set; skipping integration test")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	name := fmt.Sprintf("tally_test_%d_%d", time.Now().UnixNano()%1e9, rand.IntN(1e6)) // #nosec G404 -- unique test DB name
	conn, err := pgx.Connect(ctx, admin)
	if err != nil {
		t.Fatalf("connect admin: %v", err)
	}
	if _, err := conn.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		t.Fatalf("create database: %v", err)
	}
	_ = conn.Close(ctx)

	u, err := url.Parse(admin)
	if err != nil {
		t.Fatal(err)
	}
	u.Path = "/" + name
	pool, err := store.Open(ctx, u.String(), "", store.Options{MaxConns: 30})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Migrate(ctx, pool, migrations.FS); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	t.Cleanup(func() {
		pool.Close()
		cctx, ccancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer ccancel()
		c, err := pgx.Connect(cctx, admin)
		if err != nil {
			return
		}
		defer c.Close(cctx)
		_, _ = c.Exec(cctx, "DROP DATABASE IF EXISTS "+name+" WITH (FORCE)")
	})
	return pool
}
