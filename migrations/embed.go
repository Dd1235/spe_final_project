// Package migrations embeds the SQL schema so the migrate binary needs no files at runtime.
package migrations

import "embed"

// FS holds the numbered .sql files, applied in lexical order.
//
//go:embed *.sql
var FS embed.FS
