//go:build !sqlite_cgo_compat && !(linux && (mips || mips64 || mips64le || mipsle || loong64)) && !(windows && 386)

package persistentcache

import _ "github.com/glebarez/go-sqlite"

const (
	sqliteDriver  = "sqlite"
	sqliteOptions = "_pragma=journal_mode(WAL)&_pragma=busy_timeout(3000)&_txlock=immediate"
)
