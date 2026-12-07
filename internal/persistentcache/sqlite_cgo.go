//go:build sqlite_cgo_compat || (linux && (mips || mips64 || mips64le || mipsle || loong64)) || (windows && 386)

package persistentcache

import _ "github.com/mattn/go-sqlite3"

const (
	sqliteDriver  = "sqlite3"
	sqliteOptions = "_journal_mode=WAL&_busy_timeout=3000&_txlock=immediate"
)
