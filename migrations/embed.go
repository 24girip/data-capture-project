package migrations

import "embed"

// FS embeds SQL migration scripts into the compiled binary.
//
//go:embed *.sql
var FS embed.FS
