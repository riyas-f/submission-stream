// Package migrations holds the SQL files and embeds them into the binary,
// so the API can create its tables on startup without extra files on disk.
package migrations

import "embed"

//go:embed *.sql
var FS embed.FS
