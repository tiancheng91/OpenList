//go:build !sqlite_cgo_compat && !(linux && (mips || mips64 || mips64le || mipsle || loong64)) && !(windows && 386)

package sqlite

import _ "github.com/glebarez/go-sqlite"

const (
	sqliteDriver  = "sqlite"
	sqliteOptions = "_pragma=journal_mode(WAL)&_pragma=busy_timeout(5000)&_pragma=synchronous(FULL)&_pragma=foreign_keys(ON)&_pragma=cache_size(-32768)&_txlock=immediate"
)
