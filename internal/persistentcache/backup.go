package persistentcache

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"path"
	"time"
)

var ErrSnapshotRowLimit = errors.New("snapshot exceeds 64 MiB row budget")

type Snapshot struct {
	Format    int    `json:"format"`
	Namespace string `json:"namespace"`
	Scope     string `json:"scope"`
	Date      string `json:"date"`
	Sequence  int64  `json:"sequence"`
	Complete  bool   `json:"complete"`
	Entries   []Row  `json:"entries"`
}
type BackupInfo struct {
	Enabled   bool     `json:"enabled"`
	LastError string   `json:"last_error,omitempty"`
	Versions  []string `json:"versions"`
}

func migrateBackups(ctx context.Context, tx *sql.Tx) error {
	for _, q := range []string{
		`CREATE TABLE backup_settings(ns TEXT,scope TEXT,enabled INTEGER NOT NULL,last_error TEXT NOT NULL DEFAULT '',pending_day TEXT NOT NULL DEFAULT '',pending_digest TEXT NOT NULL DEFAULT '',PRIMARY KEY(ns,scope)) WITHOUT ROWID`,
		`CREATE TABLE backup_versions(ns TEXT,scope TEXT,day TEXT,digest TEXT NOT NULL, PRIMARY KEY(ns,scope,day)) WITHOUT ROWID`,
		`CREATE TABLE backup_changes(seq INTEGER PRIMARY KEY AUTOINCREMENT, ns TEXT NOT NULL, scope TEXT NOT NULL, path TEXT NOT NULL, deleted INTEGER NOT NULL, version INTEGER, data BLOB, UNIQUE(ns,scope,path,deleted))`,
		`CREATE TRIGGER backup_positive AFTER INSERT ON objects WHEN EXISTS(SELECT 1 FROM backup_settings WHERE ns=NEW.namespace AND scope=NEW.scope) BEGIN
 INSERT OR REPLACE INTO backup_changes(ns,scope,path,deleted,version,data) VALUES(NEW.namespace,NEW.scope,NEW.path,0,NEW.version,NEW.data); END`,
		`PRAGMA user_version=4`,
	} {
		if _, err := tx.ExecContext(ctx, q); err != nil {
			return err
		}
	}
	return nil
}

// Track invalidations even when the local object was already missing.
func journalInvalidation(ctx context.Context, tx *sql.Tx, ns, p, onlyScope string) error {
	_, err := tx.ExecContext(ctx, `INSERT OR REPLACE INTO backup_changes(ns,scope,path,deleted)
 SELECT ns,scope,?,1 FROM backup_settings WHERE ns=? AND (?='' OR scope=?) AND (scope=? OR scope='/' OR ?='/' OR instr(scope,?||'/')=1 OR instr(?,scope||'/')=1)`, p, ns, onlyScope, onlyScope, p, p, p, p)
	return err
}

func (s *Store) ConfigureBackup(ctx context.Context, ns, scope string, enabled bool) error {
	_, err := s.db.ExecContext(ctx, "INSERT INTO backup_settings(ns,scope,enabled) VALUES(?,?,?) ON CONFLICT(ns,scope) DO UPDATE SET enabled=excluded.enabled", ns, scope, enabled)
	return err
}

// BackupSchedule reads only the fields used by background jobs.
func (s *Store) BackupSchedule(ctx context.Context, ns, scope string) (enabled bool, latest string, err error) {
	err = s.db.QueryRowContext(ctx, `SELECT enabled,coalesce((SELECT max(day) FROM backup_versions WHERE ns=? AND scope=?),'')
 FROM backup_settings WHERE ns=? AND scope=?`, ns, scope, ns, scope).Scan(&enabled, &latest)
	if errors.Is(err, sql.ErrNoRows) {
		err = nil
	}
	return
}
func (s *Store) BackupInfo(ctx context.Context, ns, scope string) (BackupInfo, error) {
	var info BackupInfo
	err := s.db.QueryRowContext(ctx, "SELECT enabled,last_error FROM backup_settings WHERE ns=? AND scope=?", ns, scope).Scan(&info.Enabled, &info.LastError)
	if errors.Is(err, sql.ErrNoRows) {
		return info, nil
	}
	if err != nil {
		return info, err
	}
	rows, err := s.db.QueryContext(ctx, "SELECT day FROM backup_versions WHERE ns=? AND scope=? ORDER BY day DESC", ns, scope)
	if err != nil {
		return info, err
	}
	defer rows.Close()
	for rows.Next() {
		var v string
		if err := rows.Scan(&v); err != nil {
			return info, err
		}
		info.Versions = append(info.Versions, v)
	}
	return info, rows.Err()
}
func (s *Store) SetBackupError(ctx context.Context, ns, scope, message string) error {
	_, err := s.db.ExecContext(ctx, "UPDATE backup_settings SET last_error=? WHERE ns=? AND scope=?", message, ns, scope)
	return err
}
func (s *Store) RegisterBackup(ctx context.Context, ns, scope, day string) error {
	// Keep the existing schema compatible with older databases.
	_, err := s.db.ExecContext(ctx, "INSERT OR IGNORE INTO backup_versions(ns,scope,day,digest) VALUES(?,?,?,'')", ns, scope, day)
	return err
}
func (s *Store) HasBackup(ctx context.Context, ns, scope, day string) (bool, error) {
	var found bool
	err := s.db.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM backup_versions WHERE ns=? AND scope=? AND day=?)", ns, scope, day).Scan(&found)
	return found, err
}

// Snapshot uses one SQLite read transaction. Remote I/O happens after it ends.
func (s *Store) Snapshot(ctx context.Context, ns, scope, day string) (Snapshot, error) {
	snap := Snapshot{Format: 1, Namespace: ns, Scope: scope, Date: day}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return snap, err
	}
	defer tx.Rollback()
	if err := tx.QueryRowContext(ctx, "SELECT coalesce(max(seq),0) FROM backup_changes WHERE ns=? AND scope=?", ns, scope).Scan(&snap.Sequence); err != nil {
		return snap, err
	}
	if err := tx.QueryRowContext(ctx, "SELECT EXISTS(SELECT 1 FROM scans WHERE namespace=? AND scope=? AND dirty=0)", ns, scope).Scan(&snap.Complete); err != nil {
		return snap, err
	}
	rows, err := tx.QueryContext(ctx, "SELECT path,scope,version,data FROM objects WHERE namespace=? AND scope=? ORDER BY path", ns, scope)
	if err != nil {
		return snap, err
	}
	defer rows.Close()
	total := 0
	for rows.Next() {
		var r Row
		if err := rows.Scan(&r.Path, &r.Scope, &r.Version, &r.Data); err != nil {
			return snap, err
		}
		if Within(path.Join(scope, "backup"), r.Path) {
			continue
		}
		total += len(r.Path) + len(r.Scope) + len(r.Data) + 64
		if total > 64<<20 {
			return snap, ErrSnapshotRowLimit
		}
		snap.Entries = append(snap.Entries, r)
	}
	return snap, rows.Err()
}

// Replay local changes for a date registered by this database.
func (s *Store) Restore(ctx context.Context, ns, scope, day string, input io.Reader, digest func(Row) string) error {
	var snap Snapshot
	if err := json.NewDecoder(input).Decode(&snap); err != nil {
		return err
	}
	if snap.Format != 1 || snap.Namespace != ns || snap.Scope != scope || snap.Date != day {
		return errors.New("snapshot identity mismatch")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, "DELETE FROM staging"); err != nil {
		return err
	}
	insert, err := tx.PrepareContext(ctx, "INSERT INTO staging VALUES(?,?,?,?)")
	if err != nil {
		return err
	}
	defer insert.Close()
	for _, r := range snap.Entries {
		if !Within(scope, r.Path) || path.Clean(r.Path) != r.Path || r.Scope != scope || Within(path.Join(scope, "backup"), r.Path) {
			return errors.New("invalid snapshot path")
		}
		if _, err = insert.ExecContext(ctx, r.Path, scope, r.Version, r.Data); err != nil {
			return err
		}
	}
	rows, err := tx.QueryContext(ctx, "SELECT path,deleted,coalesce(version,0),data FROM backup_changes WHERE ns=? AND scope=? AND seq>? ORDER BY seq", ns, scope, snap.Sequence)
	if err != nil {
		return err
	}
	defer rows.Close()
	dirty := !snap.Complete
	for rows.Next() {
		var p string
		var deleted bool
		var ver int
		var data []byte
		if err := rows.Scan(&p, &deleted, &ver, &data); err != nil {
			return err
		}
		if Within(path.Join(scope, "backup"), p) {
			continue
		}
		if deleted {
			dirty = true
			prefix := p + "/"
			if p == "/" {
				prefix = "/"
			}
			_, err = tx.ExecContext(ctx, "DELETE FROM staging WHERE path=? OR (path>=? AND path<?)", p, prefix, prefix[:len(prefix)-1]+"0")
		} else {
			_, err = tx.ExecContext(ctx, "INSERT OR REPLACE INTO staging VALUES(?,?,?,?)", p, scope, ver, data)
		}
		if err != nil {
			return err
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	rows.Close()
	if err := publishRestoredObjects(ctx, tx, ns, scope); err != nil {
		return err
	}
	if err := reconcileStagedContent(ctx, tx, ns, scope, digest); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, "INSERT OR REPLACE INTO scans VALUES(?,?,?,?)", ns, scope, time.Now().Unix(), dirty); err != nil {
		return err
	}
	return tx.Commit()
}

// Compare the replayed snapshot with the live index before publishing. A
// changed path can affect its parent's membership and any listing below it.
func publishRestoredObjects(ctx context.Context, tx *sql.Tx, ns, scope string) error {
	const removed = `SELECT o.path FROM objects o WHERE o.namespace=?1 AND o.scope=?2
		AND NOT EXISTS(SELECT 1 FROM staging s WHERE s.path=o.path)`
	const upserts = `SELECT s.path,s.scope,s.version,s.data FROM staging s
		WHERE NOT EXISTS(SELECT 1 FROM objects o WHERE o.namespace=?1 AND o.path=s.path
		AND o.scope=s.scope AND o.version=s.version AND o.data=s.data)`
	rows, err := tx.QueryContext(ctx, removed+" UNION ALL SELECT path FROM ("+upserts+")", ns, scope)
	if err != nil {
		return err
	}
	defer rows.Close()
	changed := make(map[string]struct{})
	parents := make(map[string]struct{})
	for rows.Next() {
		var p string
		if err := rows.Scan(&p); err != nil {
			return err
		}
		changed[p] = struct{}{}
		parents[path.Dir(p)] = struct{}{}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	rows.Close()
	if len(changed) == 0 {
		return nil
	}
	// Walk ancestors of indexed directories once instead of range-deleting
	// the same large membership table for every changed object.
	dirs, err := tx.QueryContext(ctx, "SELECT dir FROM s3_members WHERE namespace=? AND scope=? AND name=''", ns, scope)
	if err != nil {
		return err
	}
	defer dirs.Close()
	var invalid []string
	for dirs.Next() {
		var dir string
		if err := dirs.Scan(&dir); err != nil {
			return err
		}
		_, affected := parents[dir]
		for p := dir; !affected; p = path.Dir(p) {
			_, affected = changed[p]
			if p == scope || p == "/" || p == "." {
				break
			}
		}
		if affected {
			invalid = append(invalid, dir)
		}
	}
	if err := dirs.Err(); err != nil {
		return err
	}
	dirs.Close()
	for _, dir := range invalid {
		if _, err := tx.ExecContext(ctx, "DELETE FROM s3_members WHERE namespace=? AND scope=? AND dir=?", ns, scope, dir); err != nil {
			return err
		}
	}
	if _, err := tx.ExecContext(ctx, "DELETE FROM objects WHERE namespace=?1 AND path IN ("+removed+")", ns, scope); err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, "INSERT OR REPLACE INTO objects SELECT ?1,path,scope,version,data FROM ("+upserts+")", ns)
	return err
}
