package store

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestOpenFailsFastWhenVaultDidNotRenderCredentials(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "db.json")
	_, err := Open(context.Background(), "postgres://db:5432/tally", missing, Options{})
	if err == nil || !strings.Contains(err.Error(), "injector") {
		t.Fatalf("want an error naming the Vault injector, got %v", err)
	}
}

func TestOpenAcceptsRenderedCredentials(t *testing.T) {
	f := filepath.Join(t.TempDir(), "db.json")
	if err := os.WriteFile(f, []byte(`{"username":"v-tally","password":"p"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	pool, err := Open(context.Background(), "postgres://db:5432/tally", f, Options{})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	pool.Close() // pgxpool connects lazily, so no database is needed here.
}
