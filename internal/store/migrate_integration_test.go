package store_test

import (
	"context"
	"testing"

	"github.com/Dd1235/spe_final_project/internal/store"
	"github.com/Dd1235/spe_final_project/internal/testdb"
	"github.com/Dd1235/spe_final_project/migrations"
)

// testdb.New has already migrated the database: a second run must apply nothing and the online
// DDL must have left a valid constraint and a valid index.
func TestMigrationsAreIdempotentAndOnlineDDLIsValid(t *testing.T) {
	pool := testdb.New(t)
	ctx := context.Background()
	applied, err := store.Migrate(ctx, pool, migrations.FS)
	if err != nil || len(applied) != 0 {
		t.Fatalf("second run applied %v, err %v", applied, err)
	}
	var validated, indexValid bool
	if err := pool.QueryRow(ctx, `SELECT convalidated FROM pg_constraint WHERE conname = 'journal_entries_kind_check'`).Scan(&validated); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `SELECT indisvalid FROM pg_index WHERE indexrelid = 'payments_app_version'::regclass`).Scan(&indexValid); err != nil {
		t.Fatal(err)
	}
	if !validated || !indexValid {
		t.Fatalf("constraint validated=%v, index valid=%v", validated, indexValid)
	}
}
