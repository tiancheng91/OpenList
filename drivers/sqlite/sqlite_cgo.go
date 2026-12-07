//go:build sqlite_cgo_compat || (linux && (mips || mips64 || mips64le || mipsle || loong64)) || (windows && 386)

package sqlite

import _ "github.com/mattn/go-sqlite3"

const (
	sqliteDriver  = "sqlite3"
	sqliteOptions = "_journal_mode=WAL&_busy_timeout=5000&_synchronous=FULL&_foreign_keys=ON&_cache_size=-32768&_txlock=immediate"
)
