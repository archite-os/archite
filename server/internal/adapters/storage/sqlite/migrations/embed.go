// Package migrations embeds and applies versioned core.db SQLite migrations and boot seeds.
package migrations

import "embed"

// FS contains all embedded SQL migration files in this package.
//
//go:embed *.sql
var FS embed.FS
