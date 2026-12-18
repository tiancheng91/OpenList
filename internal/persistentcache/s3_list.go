package persistentcache

import (
	"context"
	"database/sql"
	"errors"
	"path"
	"strings"

	"github.com/OpenListTeam/OpenList/v4/internal/model"
)

// An empty name marks an enumerated directory (including an empty one). kind=-1
// marks a mutation whose outcome is not yet known. Neither is an S3 object.
const stagingLists = "@s3-staging"
const listingInsert = "INSERT OR REPLACE INTO s3_members(namespace,scope,dir,name,kind,size,mtime,mask,position) VALUES(?,?,?,?,?,?,?,?,?)"

func (s *Store) StageListing(ctx context.Context, scope, dir string, objects []model.Obj) error {
	return s.writeListing(ctx, stagingLists, scope, dir, objects, nil, false)
}

// Retain old point lookups under children the scan could not see. Newly
// observed child directories are scanned separately and supersede their subtree.
func (s *Store) StagePartialDirectory(ctx context.Context, ns, scope, dir string) error {
	prefix := strings.TrimSuffix(dir, "/") + "/"
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, `DELETE FROM s3_members WHERE namespace=? AND scope=? AND dir=?`, stagingLists, scope, dir); err != nil {
		return err
	}
	// Materialize the observed children before inserting any retained rows.
	_, err = tx.ExecContext(ctx, `WITH observed(path) AS MATERIALIZED (
 SELECT path FROM staging WHERE scope=?2 AND substr(path,1,length(?3))=?3 AND instr(substr(path,length(?3)+1),'/')=0)
 INSERT OR IGNORE INTO staging(path,scope,version,data)
 SELECT path,scope,version,data FROM objects WHERE namespace=?1 AND scope=?2
 AND path>=?3 AND path<?4 AND substr(path,1,length(?3)+instr(substr(path,length(?3)+1)||'/','/')-1) NOT IN (SELECT path FROM observed)`, ns, scope, prefix, strings.TrimSuffix(prefix, "/")+"0")
	if err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) ReplaceListing(ctx context.Context, ns, scope, dir string, objects []model.Obj, rows []Row) error {
	return s.writeListing(ctx, ns, scope, dir, objects, rows, true)
}
func (s *Store) writeListing(ctx context.Context, ns, scope, dir string, objects []model.Obj, rows []Row, replace bool) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if replace {
		if err := putRows(ctx, tx, ns, rows); err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, "DELETE FROM s3_members WHERE namespace=? AND dir=?", ns, dir); err != nil {
			return err
		}
	}
	stmt, err := tx.PrepareContext(ctx, listingInsert)
	if err != nil {
		return err
	}
	defer stmt.Close()
	if _, err = stmt.ExecContext(ctx, ns, scope, dir, "", 0, 0, 0, 0, 0); err != nil {
		return err
	}
	var position int
	if !replace {
		if err := tx.QueryRowContext(ctx, "SELECT max(position) FROM s3_members WHERE namespace=? AND dir=?", ns, dir).Scan(&position); err != nil {
			return err
		}
	}
	for _, o := range objects {
		position++
		if _, err = stmt.ExecContext(ctx, ns, scope, dir, o.GetName(), o.IsDir(), o.GetSize(), o.ModTime().UnixMilli(), model.GetObjMask(o), position); err != nil {
			return err
		}
	}
	return tx.Commit()
}

var errInconsistentListing = errors.New("inconsistent directory index; rebuild it in persistent cache settings")

// ReadListing returns locally usable objects and whether the directory has a
// published baseline. Listing a pending member never confirms the mutation.
func (s *Store) ReadListing(ctx context.Context, ns, scope, dir string, decode func(int, []byte) (model.Obj, error)) ([]model.Obj, bool, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT m.name,m.kind,m.size,m.mask,o.version,o.data
        FROM s3_members m LEFT JOIN objects o ON o.namespace=m.namespace AND o.scope=m.scope AND o.path=rtrim(m.dir,'/')||'/'||m.name
        WHERE m.namespace=? AND m.scope=? AND m.dir=? AND (m.kind<>-1 OR o.version>=0) ORDER BY m.position,m.name`, ns, scope, dir)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	var result []model.Obj
	published := false
	for rows.Next() {
		var o model.Object
		var kind int
		var version sql.NullInt64
		var data []byte
		if err := rows.Scan(&o.Name, &kind, &o.Size, &o.Mask, &version, &data); err != nil {
			return nil, false, err
		}
		if o.Name == "" {
			published = true
			continue
		}
		if kind == -1 {
			// Pending membership has no reliable type, size or mask. Use the
			// matching object row just as a point read would, never a placeholder.
			obj, err := decode(int(version.Int64), data)
			if err == nil && obj != nil && obj.GetName() == o.Name && !model.ObjHasMask(obj, model.Temp) {
				result = append(result, obj)
			}
			continue
		}
		if !version.Valid || (kind != 0 && kind != 1) {
			return nil, false, errInconsistentListing
		}
		obj, err := decode(int(version.Int64), data)
		if err != nil || obj == nil || obj.GetName() != o.Name || obj.IsDir() != (kind == 1) || obj.GetSize() != o.Size || model.GetObjMask(obj) != o.Mask {
			return nil, false, errInconsistentListing
		}
		result = append(result, obj)
	}
	return result, published, rows.Err()
}

// MissingUploadTarget checks a published directory and one exact name in a
// single snapshot. Every member, including a pending mutation, blocks a skip.
func (s *Store) MissingUploadTarget(ctx context.Context, ns, scope, p string) (bool, error) {
	var absent bool
	err := s.db.QueryRowContext(ctx, `SELECT
		EXISTS(SELECT 1 FROM s3_members WHERE namespace=?1 AND scope=?2 AND dir=?3 AND name='' AND kind=0)
		AND NOT EXISTS(SELECT 1 FROM s3_members WHERE namespace=?1 AND dir=?3 AND name=?4)
		AND NOT EXISTS(SELECT 1 FROM objects WHERE namespace=?1 AND path=?5)`,
		ns, scope, path.Dir(p), path.Base(p), p).Scan(&absent)
	return absent, err
}

func invalidateListing(ctx context.Context, tx *sql.Tx, ns, p string) error {
	parent, name := path.Dir(p), path.Base(p)
	if p != "/" {
		if _, err := tx.ExecContext(ctx, `INSERT INTO s3_members SELECT namespace,scope,dir,?,-1,0,0,0,(SELECT max(position)+1 FROM s3_members WHERE namespace=? AND dir=?) FROM s3_members WHERE namespace=? AND dir=? AND name='' ON CONFLICT(namespace,dir,name) DO UPDATE SET kind=-1`, name, ns, parent, ns, parent); err != nil {
			return err
		}
	}
	prefix := strings.TrimSuffix(p, "/") + "/"
	_, err := tx.ExecContext(ctx, "DELETE FROM s3_members WHERE namespace=? AND (dir=? OR (dir>=? AND dir<?))", ns, p, prefix, strings.TrimSuffix(prefix, "/")+"0")
	return err
}

// PutVerified publishes the object and resolves its pending directory entry
// together, whether confirmation came from the mutation or a later remote read.
func (s *Store) PutVerified(ctx context.Context, ns string, row Row, o model.Obj) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := putRows(ctx, tx, ns, []Row{row}); err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `UPDATE s3_members SET kind=?,size=?,mtime=?,mask=?
		WHERE namespace=? AND scope=? AND dir=? AND name=? AND kind=-1`, o.IsDir(), o.GetSize(), o.ModTime().UnixMilli(), model.GetObjMask(o), ns, row.Scope, path.Dir(row.Path), path.Base(row.Path))
	if err != nil {
		return err
	}
	return tx.Commit()
}
func (s *Store) ConfirmRemoved(ctx context.Context, ns, p string) error {
	_, err := s.db.ExecContext(ctx, "DELETE FROM s3_members WHERE namespace=? AND dir=? AND name=? AND kind=-1", ns, path.Dir(p), path.Base(p))
	return err
}
func (s *Store) ForgetListing(ctx context.Context, ns, dir string) error {
	_, err := s.db.ExecContext(ctx, "DELETE FROM s3_members WHERE namespace=? AND dir=?", ns, dir)
	return err
}

// PendingListings returns only unresolved names, grouped by their direct parent.
func (s *Store) PendingListings(ctx context.Context, ns, scope string) (map[string][]string, error) {
	rows, err := s.db.QueryContext(ctx, "SELECT dir,name FROM s3_members WHERE namespace=? AND scope=? AND kind=-1 ORDER BY dir,name", ns, scope)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := map[string][]string{}
	for rows.Next() {
		var dir, name string
		if err := rows.Scan(&dir, &name); err != nil {
			return nil, err
		}
		result[dir] = append(result[dir], name)
	}
	return result, rows.Err()
}

// ResolvePending never replaces a foreground lookup that already resolved the
// same member. A nil object means absence was confirmed by the driver.
func (s *Store) ResolvePending(ctx context.Context, ns string, row Row, obj model.Obj) (bool, error) {
	dir, name := path.Dir(row.Path), path.Base(row.Path)
	if !Within(row.Scope, row.Path) || row.Path == row.Scope || path.Clean(row.Path) != row.Path || row.Path == "/" {
		return false, nil
	}
	if obj == nil {
		// Absence may clear only the exact pending marker. Preserve conflicting
		// local evidence, including an empty directory or a deeper subtree. Use
		// component ranges, not LIKE (a filename may contain % or _).
		result, err := s.db.ExecContext(ctx, `DELETE FROM s3_members
 WHERE namespace=?1 AND scope=?2 AND dir=?3 AND name=?4 AND kind=-1
 AND NOT EXISTS (SELECT 1 FROM objects WHERE namespace=?1 AND path=?5)
 AND NOT EXISTS (SELECT 1 FROM objects WHERE namespace=?1 AND path>=?6 AND path<?7)
 AND NOT EXISTS (SELECT 1 FROM s3_members WHERE namespace=?1 AND dir=?5)
 AND NOT EXISTS (SELECT 1 FROM s3_members WHERE namespace=?1 AND dir>=?6 AND dir<?7)`,
			ns, row.Scope, dir, name, row.Path, row.Path+"/", row.Path+"0")
		if err != nil {
			return false, err
		}
		n, err := result.RowsAffected()
		return n == 1, err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	result, err := tx.ExecContext(ctx, `UPDATE s3_members SET kind=?,size=?,mtime=?,mask=?
 WHERE namespace=? AND scope=? AND dir=? AND name=? AND kind=-1`, obj.IsDir(), obj.GetSize(), obj.ModTime().UnixMilli(), model.GetObjMask(obj), ns, row.Scope, dir, name)
	if err != nil {
		return false, err
	}
	if n, err := result.RowsAffected(); err != nil || n == 0 {
		return false, err
	}
	if _, err = tx.ExecContext(ctx, "UPDATE content_objects SET valid=0 WHERE namespace=? AND path=?", ns, row.Path); err != nil {
		return false, err
	}
	if err = putRows(ctx, tx, ns, []Row{row}); err != nil {
		return false, err
	}
	return true, tx.Commit()
}

// BeginRepair claims at most one pass per policy and local calendar date,
// including when the service restarts during the maintenance window.
func (s *Store) BeginRepair(ctx context.Context, ns, scope, day string) (string, bool, error) {
	var resume string
	err := s.db.QueryRowContext(ctx, `INSERT INTO repair_progress(namespace,scope,day) VALUES(?,?,?)
 ON CONFLICT(namespace,scope) DO UPDATE SET day=excluded.day WHERE repair_progress.day<>excluded.day
 RETURNING resume`, ns, scope, day).Scan(&resume)
	if err == sql.ErrNoRows {
		return "", false, nil
	}
	return resume, err == nil, err
}

func (s *Store) EndRepair(ctx context.Context, ns, scope, day, resume string) error {
	_, err := s.db.ExecContext(ctx, "UPDATE repair_progress SET resume=? WHERE namespace=? AND scope=? AND day=?", resume, ns, scope, day)
	return err
}
