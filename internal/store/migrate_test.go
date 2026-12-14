package store

import (
	"reflect"
	"testing"
)

func TestSplitStatements(t *testing.T) {
	body := noTxMarker + `
-- a comment; with a semicolon
ALTER TABLE t VALIDATE CONSTRAINT c;

CREATE INDEX CONCURRENTLY IF NOT EXISTS i
  ON t (a);
`
	got := splitStatements(body)
	want := []string{"ALTER TABLE t VALIDATE CONSTRAINT c", "CREATE INDEX CONCURRENTLY IF NOT EXISTS i\n  ON t (a)"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %q", got)
	}
}
