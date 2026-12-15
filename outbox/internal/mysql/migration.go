package mysql

import _ "embed"

// SchemaSQL contains the initial MySQL migration. Apply through your migration tool.
//
//go:embed migrations/001_outbox.sql
var SchemaSQL string
