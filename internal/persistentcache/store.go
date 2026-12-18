package persistentcache

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"
)

type Store struct {
	db *sql.DB
}

type Row struct {
	Path, Scope string
	Version     int
	Data        []byte
}

func Open(ctx context.Context, dir string) (*Store, error) {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	if err := os.Chmod(dir, 0700); err != nil {
		return nil, err
	}
	filename := filepath.Join(dir, "metadata.db")
	file, err := os.OpenFile(filename, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err := file.Chmod(0600); err != nil {
		file.Close()
		return nil, err
	}
	if err := file.Close(); err != nil {
		return nil, err
	}
	dsn := url.URL{Scheme: "file", Path: filename, RawQuery: sqliteOptions}
	// An absolute path avoids interpreting a relative data directory as a URL host.
	dsn.Path, err = filepath.Abs(filename)
	if err != nil {
		return nil, err
	}
	db, err := sql.Open(sqliteDriver, dsn.String())
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	s := &Store{db: db}
	if err := s.migrate(ctx); err != nil {
		db.Close()
		return nil, err
	}
	return s, nil
}

func (s *Store) Close() error { return s.db.Close() }

func (s *Store) migrate(ctx context.Context) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var version int
	if err := tx.QueryRowContext(ctx, "PRAGMA user_version").Scan(&version); err != nil {
		return err
	}
	switch version {
	case 0:
		for _, stmt := range []string{
			`CREATE TABLE objects(namespace TEXT, path TEXT, scope TEXT NOT NULL, version INTEGER NOT NULL, data BLOB NOT NULL, PRIMARY KEY(namespace,path)) WITHOUT ROWID`,
			`CREATE INDEX objects_scope ON objects(namespace,scope)`,
			`CREATE TABLE staging(path TEXT PRIMARY KEY, scope TEXT NOT NULL, version INTEGER NOT NULL, data BLOB NOT NULL) WITHOUT ROWID`,
			`CREATE TABLE scans(namespace TEXT, scope TEXT, completed_at INTEGER NOT NULL, dirty INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(namespace,scope)) WITHOUT ROWID`,
		} {
			if _, err := tx.ExecContext(ctx, stmt); err != nil {
				return err
			}
		}
	case 1, 2, 3, 4, 5, 6:
	default:
		return fmt.Errorf("unsupported metadata cache schema version %d", version)
	}
	if version < 2 {
		for _, stmt := range []string{
			`CREATE TABLE content_objects(digest TEXT PRIMARY KEY, namespace TEXT NOT NULL, path TEXT NOT NULL, scope TEXT NOT NULL, size INTEGER NOT NULL, accessed INTEGER NOT NULL, valid INTEGER NOT NULL) WITHOUT ROWID`,
			`CREATE INDEX content_by_path ON content_objects(namespace,path)`,
			`CREATE INDEX content_lru ON content_objects(valid,accessed)`,
			`PRAGMA user_version = 2`,
		} {
			if _, err := tx.ExecContext(ctx, stmt); err != nil {
				return err
			}
		}
	}
	if version < 3 {
		if _, err := tx.ExecContext(ctx, `CREATE TABLE rebuild_jobs(namespace TEXT, scope TEXT, last_attempt INTEGER NOT NULL, state TEXT NOT NULL, error TEXT NOT NULL, PRIMARY KEY(namespace,scope)) WITHOUT ROWID`); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, "PRAGMA user_version = 3"); err != nil {
			return err
		}
	}
	if version < 4 {
		if err := migrateBackups(ctx, tx); err != nil {
			return err
		}
	}
	if version < 5 {
		if _, err := tx.ExecContext(ctx, `CREATE TABLE s3_members(namespace TEXT,scope TEXT NOT NULL,dir TEXT,name TEXT,kind INTEGER NOT NULL,size INTEGER NOT NULL,mtime INTEGER NOT NULL,mask INTEGER NOT NULL,PRIMARY KEY(namespace,dir,name)) WITHOUT ROWID`); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, "PRAGMA user_version=5"); err != nil {
			return err
		}
	}
	if version < 6 {
		for _, stmt := range []string{
			"ALTER TABLE s3_members ADD COLUMN position INTEGER NOT NULL DEFAULT 0",
			"CREATE INDEX listing_order ON s3_members(namespace,dir,position,name)",
			"PRAGMA user_version=6",
		} {
			if _, err := tx.ExecContext(ctx, stmt); err != nil {
				return err
			}
		}
	}
	// Optional scheduler state is independent of the versioned index. Older
	// binaries can still open this database and ignore this table.
	if _, err := tx.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS repair_progress(
 namespace TEXT, scope TEXT, day TEXT NOT NULL, resume TEXT NOT NULL DEFAULT '',
 PRIMARY KEY(namespace,scope)) WITHOUT ROWID`); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, "UPDATE rebuild_jobs SET state='interrupted', error='process restarted during scan' WHERE state='running'"); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) Get(ctx context.Context, ns, path string) (Row, error) {
	row := Row{Path: path}
	err := s.db.QueryRowContext(ctx, "SELECT scope,version,data FROM objects WHERE namespace=? AND path=?", ns, path).Scan(&row.Scope, &row.Version, &row.Data)
	return row, err
}

func (s *Store) Put(ctx context.Context, ns string, row Row) error {
	_, err := s.db.ExecContext(ctx, "INSERT OR REPLACE INTO objects VALUES(?,?,?,?,?)", ns, row.Path, row.Scope, row.Version, row.Data)
	return err
}

func (s *Store) Invalidate(ctx context.Context, ns string, paths ...string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, path := range paths {
		if err := invalidateListing(ctx, tx, ns, path); err != nil {
			return err
		}
		if err := journalInvalidation(ctx, tx, ns, path, ""); err != nil {
			return err
		}
		prefix := path + "/"
		upper := path + "0"
		if path == "/" {
			prefix, upper = "/", "0"
		}
		if _, err := tx.ExecContext(ctx, "UPDATE content_objects SET valid=0 WHERE namespace=? AND (path=? OR (path>=? AND path<?))", ns, path, prefix, upper); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, "DELETE FROM objects WHERE namespace=? AND (path=? OR (path>=? AND path<?))", ns, path, prefix, upper); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, "UPDATE scans SET dirty=1 WHERE namespace=? AND (scope=? OR scope='/' OR ?='/' OR instr(scope,? || '/')=1 OR instr(?,scope || '/')=1)", ns, path, path, path, path); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *Store) MarkDirty(ctx context.Context, ns, p string) error {
	_, err := s.db.ExecContext(ctx, "UPDATE scans SET dirty=1 WHERE namespace=? AND (scope=? OR scope='/' OR ?='/' OR instr(scope,? || '/')=1 OR instr(?,scope || '/')=1)", ns, p, p, p, p)
	return err
}

// The caller holds the single rebuild slot while operating on staging.
func (s *Store) ClearStage(ctx context.Context) error {
	if _, err := s.db.ExecContext(ctx, "DELETE FROM s3_members WHERE namespace=?", stagingLists); err != nil {
		return err
	}
	_, err := s.db.ExecContext(ctx, "DELETE FROM staging")
	return err
}

func (s *Store) Stage(ctx context.Context, rows []Row) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	stmt, err := tx.PrepareContext(ctx, "INSERT INTO staging VALUES(?,?,?,?)")
	if err != nil {
		return err
	}
	defer stmt.Close()
	for _, row := range rows {
		if _, err := stmt.ExecContext(ctx, row.Path, row.Scope, row.Version, row.Data); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (s *Store) Publish(ctx context.Context, ns, scope string) error {
	return s.PublishStage(ctx, ns, scope, true)
}
func (s *Store) PublishStage(ctx context.Context, ns, scope string, complete bool) error {
	return s.publishStage(ctx, ns, scope, complete, complete, nil)
}

// PublishRecovery retains listing markers only for directories fully enumerated
// by the recovery scanner. Other directories contain positive rows and hints.
func (s *Store) PublishRecovery(ctx context.Context, ns, scope string, complete bool, digest func(Row) string) error {
	return s.publishStage(ctx, ns, scope, complete, true, digest)
}

const BackupPathHintVersion = -1

// BackupReadVersion stores historical Quark v1 metadata for S3 reads.
// Mutations still resolve the current physical target.
const BackupReadVersion = -2

func (s *Store) publishStage(ctx context.Context, ns, scope string, complete, publishListings bool, digest func(Row) string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := journalInvalidation(ctx, tx, ns, scope, scope); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, "DELETE FROM s3_members WHERE namespace=? AND scope=?", ns, scope); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, "DELETE FROM objects WHERE namespace=? AND scope=?", ns, scope); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, "INSERT OR REPLACE INTO objects SELECT ?,path,scope,version,data FROM staging", ns); err != nil {
		return err
	}
	if publishListings {
		if _, err := tx.ExecContext(ctx, "UPDATE s3_members SET namespace=? WHERE namespace=? AND scope=?", ns, stagingLists, scope); err != nil {
			return err
		}
	}
	if err := reconcileStagedContent(ctx, tx, ns, scope, digest); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, "INSERT OR REPLACE INTO scans VALUES(?,?,?,?)", ns, scope, time.Now().Unix(), !complete); err != nil {
		return err
	}
	return tx.Commit()
}

// Check only currently valid cached files in this policy. The metadata and
// byte-cache validity changes become visible in the same publication transaction.
func reconcileStagedContent(ctx context.Context, tx *sql.Tx, ns, scope string, digest func(Row) string) error {
	if digest == nil {
		_, err := tx.ExecContext(ctx, "UPDATE content_objects SET valid=0 WHERE valid=1 AND namespace=? AND scope=?", ns, scope)
		return err
	}
	rows, err := tx.QueryContext(ctx, `SELECT c.digest,c.path,coalesce(s.version,0),s.data
 FROM content_objects c LEFT JOIN staging s ON s.path=c.path AND s.scope=c.scope
 WHERE c.namespace=? AND c.scope=? AND c.valid=1`, ns, scope)
	if err != nil {
		return err
	}
	defer rows.Close()
	var stale []string
	for rows.Next() {
		row := Row{Scope: scope}
		var key string
		if err := rows.Scan(&key, &row.Path, &row.Version, &row.Data); err != nil {
			return err
		}
		if row.Version <= 0 || digest(row) != key {
			stale = append(stale, key)
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if err := rows.Close(); err != nil {
		return err
	}
	if len(stale) == 0 {
		return nil
	}
	stmt, err := tx.PrepareContext(ctx, "UPDATE content_objects SET valid=0 WHERE digest=?")
	if err != nil {
		return err
	}
	defer stmt.Close()
	for _, key := range stale {
		if _, err := stmt.ExecContext(ctx, key); err != nil {
			return err
		}
	}
	return nil
}

type Status struct {
	Objects     int64  `json:"objects"`
	LastSuccess int64  `json:"last_success_unix"`
	Dirty       bool   `json:"dirty"`
	Complete    bool   `json:"complete"`
	LastAttempt int64  `json:"last_attempt_unix"`
	LastState   string `json:"last_state,omitempty"`
	LastError   string `json:"last_error,omitempty"`
}

func (s *Store) Status(ctx context.Context, ns, scope string) (Status, error) {
	var status Status
	err := s.db.QueryRowContext(ctx, "SELECT count(*) FROM objects WHERE namespace=? AND scope=?", ns, scope).Scan(&status.Objects)
	if err != nil {
		return status, err
	}
	err = s.db.QueryRowContext(ctx, "SELECT completed_at,dirty FROM scans WHERE namespace=? AND scope=?", ns, scope).Scan(&status.LastSuccess, &status.Dirty)
	if err == sql.ErrNoRows {
		err = nil
	}
	if err != nil {
		return status, err
	}
	status.Complete = status.LastSuccess != 0 && !status.Dirty
	err = s.db.QueryRowContext(ctx, "SELECT last_attempt,state,error FROM rebuild_jobs WHERE namespace=? AND scope=?", ns, scope).
		Scan(&status.LastAttempt, &status.LastState, &status.LastError)
	if err == sql.ErrNoRows {
		err = nil
	}
	return status, err
}

func (s *Store) ClearScope(ctx context.Context, ns, scope string) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, "DELETE FROM s3_members WHERE namespace=? AND scope=?", ns, scope); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, "DELETE FROM objects WHERE namespace=? AND scope=?", ns, scope); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, "DELETE FROM scans WHERE namespace=? AND scope=?", ns, scope); err != nil {
		return err
	}
	return tx.Commit()
}

// RecordList batches verified positives. An explicit successful refresh replaces
// the subtree's old evidence, since descendant IDs may refer to replaced folders.
func (s *Store) RecordList(ctx context.Context, ns, refreshPath string, rows []Row) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if refreshPath != "" {
		if err := invalidateListing(ctx, tx, ns, refreshPath); err != nil {
			return err
		}
		if err := journalInvalidation(ctx, tx, ns, refreshPath, ""); err != nil {
			return err
		}
		prefix, upper := refreshPath+"/", refreshPath+"0"
		if refreshPath == "/" {
			prefix, upper = "/", "0"
		}
		if _, err := tx.ExecContext(ctx, "UPDATE content_objects SET valid=0 WHERE namespace=? AND (path=? OR (path>=? AND path<?))", ns, refreshPath, prefix, upper); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, "DELETE FROM objects WHERE namespace=? AND (path=? OR (path>=? AND path<?))", ns, refreshPath, prefix, upper); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, "UPDATE scans SET dirty=1 WHERE namespace=? AND (scope=? OR scope='/' OR ?='/' OR instr(scope,? || '/')=1 OR instr(?,scope || '/')=1)", ns, refreshPath, refreshPath, refreshPath, refreshPath); err != nil {
			return err
		}
	}
	if err := putRows(ctx, tx, ns, rows); err != nil {
		return err
	}
	return tx.Commit()
}
func putRows(ctx context.Context, tx *sql.Tx, ns string, rows []Row) error {
	stmt, err := tx.PrepareContext(ctx, "INSERT OR REPLACE INTO objects VALUES(?,?,?,?,?)")
	if err != nil {
		return err
	}
	defer stmt.Close()
	for _, row := range rows {
		if _, err := stmt.ExecContext(ctx, ns, row.Path, row.Scope, row.Version, row.Data); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) RebuildJob(ctx context.Context, ns, scope string, started int64, state, message string) error {
	_, err := s.db.ExecContext(ctx, "INSERT OR REPLACE INTO rebuild_jobs VALUES(?,?,?,?,?)", ns, scope, started, state, message)
	return err
}

// ChildPage fingerprints the same SQLite snapshot that supplies the names.
func (s *Store) ChildPage(ctx context.Context, ns, dir, after string, limit int) ([]string, string, error) {
	prefix := strings.TrimSuffix(dir, "/") + "/"
	rows, err := s.db.QueryContext(ctx, `SELECT substr(path,length(?)+1),version,data FROM objects WHERE namespace=? AND path>? AND path<? AND instr(substr(path,length(?)+1),'/')=0 ORDER BY path LIMIT ?`, prefix, ns, prefix+after, strings.TrimSuffix(prefix, "/")+"0", prefix, limit)
	if err != nil {
		return nil, "", err
	}
	defer rows.Close()
	digest := sha256.New()
	field := func(data []byte) { digest.Write(binary.AppendUvarint(nil, uint64(len(data)))); digest.Write(data) }
	field([]byte(ns))
	field([]byte(dir))
	field([]byte(after))
	field(binary.AppendVarint(nil, int64(limit)))
	var names []string
	for rows.Next() {
		var name string
		var version int64
		var data []byte
		if err := rows.Scan(&name, &version, &data); err != nil {
			return nil, "", err
		}
		names = append(names, name)
		field([]byte(name))
		field(binary.AppendVarint(nil, version))
		field(data)
	}
	return names, hex.EncodeToString(digest.Sum(nil)), rows.Err()
}

// KnownLocations checks the two physical index keys in the same SQLite snapshot.
func (s *Store) KnownLocations(ctx context.Context, ns, flat, flatScope, shard, shardScope string, readOnly bool) (bool, bool, error) {
	var first, second bool
	err := s.db.QueryRowContext(ctx, `SELECT
		EXISTS(SELECT 1 FROM objects WHERE namespace=? AND path=? AND scope=? AND (version>=0 OR (? AND version=?))),
		EXISTS(SELECT 1 FROM objects WHERE namespace=? AND path=? AND scope=? AND (version>=0 OR (? AND version=?)))`, ns, flat, flatScope, readOnly, BackupReadVersion, ns, shard, shardScope, readOnly, BackupReadVersion).Scan(&first, &second)
	return first, second, err
}
