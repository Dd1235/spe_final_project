// Package web embeds the status page template.
package web

import "embed"

// Templates holds web/templates/*.html.
//
//go:embed templates/*.html
var Templates embed.FS
