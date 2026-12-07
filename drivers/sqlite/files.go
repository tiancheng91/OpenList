package sqlite

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"path"
	"strings"
	"time"

	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"github.com/OpenListTeam/OpenList/v4/internal/errs"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/internal/stream"
	"github.com/OpenListTeam/OpenList/v4/pkg/http_range"
	"github.com/OpenListTeam/OpenList/v4/pkg/utils"
)

const columns = "id,name,directory,size,created,modified,md5"

func object(row interface{ Scan(...any) error }) (model.Obj, error) {
	var o model.Object
	var created, modified int64
	var digest string
	err := row.Scan(&o.ID, &o.Name, &o.IsFolder, &o.Size, &created, &modified, &digest)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, errs.ObjectNotFound
	}
	if err != nil {
		return nil, err
	}
	o.Ctime = time.Unix(0, created)
	o.Modified = time.Unix(0, modified)
	if digest != "" {
		o.HashInfo = utils.NewHashInfo(utils.MD5, digest)
	}
	return &o, nil
}

func (d *SQLite) GetRoot(ctx context.Context) (model.Obj, error) {
	return object(d.active.Load().QueryRowContext(ctx, "SELECT "+columns+" FROM entries WHERE id=1"))
}

func (d *SQLite) Get(ctx context.Context, p string) (model.Obj, error) {
	p = strings.Trim(path.Clean("/"+p), "/")
	if p != "" {
		p += "/"
	}
	// Follow the unique (parent,name) index in a single read snapshot.
	return object(d.active.Load().QueryRowContext(ctx, `WITH RECURSIVE walk(node,tail) AS (
 SELECT 1,? UNION ALL
 SELECT e.id,substr(tail,instr(tail,'/')+1) FROM walk JOIN entries e
 ON e.parent=node AND e.name=substr(tail,1,instr(tail,'/')-1) WHERE tail!=''
 ) SELECT `+columns+` FROM entries JOIN walk ON id=node WHERE tail=''`, p))
}

func (d *SQLite) List(ctx context.Context, dir model.Obj, _ model.ListArgs) ([]model.Obj, error) {
	rows, err := d.active.Load().QueryContext(ctx, "SELECT "+columns+" FROM entries WHERE parent=? ORDER BY name", dir.GetID())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := []model.Obj{}
	for rows.Next() {
		item, err := object(rows)
		if err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	return items, rows.Err()
}

func (d *SQLite) Link(_ context.Context, file model.Obj, _ model.LinkArgs) (*model.Link, error) {
	if file.IsDir() {
		return nil, errs.NotFile
	}
	size, id, digest := file.GetSize(), file.GetID(), file.GetHash().GetHash(utils.MD5)
	db := d.active.Load()
	reader := func(ctx context.Context, r http_range.Range) (io.ReadCloser, error) {
		if r.Start < 0 || r.Start > size || r.Length < -1 {
			return nil, errors.New("invalid byte range")
		}
		n := r.Length
		if n == -1 || n > size-r.Start {
			n = size - r.Start
		}
		var b []byte
		err := db.QueryRowContext(ctx, "SELECT substr(data,?,?) FROM entries WHERE id=? AND directory=0 AND md5=?", r.Start+1, n, id, digest).Scan(&b)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, errs.ObjectNotFound
		}
		if err != nil {
			return nil, err
		}
		return io.NopCloser(bytes.NewReader(b)), nil
	}
	return &model.Link{RangeReader: stream.RangeReaderFunc(reader)}, nil
}

func checkName(name string) error {
	if name == "" || name == "." || name == ".." || strings.ContainsAny(name, "/\\\x00") {
		return errors.New("invalid entry name")
	}
	return nil
}

func (d *SQLite) MakeDir(ctx context.Context, parent model.Obj, name string) (model.Obj, error) {
	if err := checkName(name); err != nil {
		return nil, err
	}
	now := time.Now().UnixNano()
	return object(d.active.Load().QueryRowContext(ctx, "INSERT INTO entries(parent,name,directory,size,created,modified) VALUES(?,?,1,0,?,?) RETURNING "+columns, parent.GetID(), name, now, now))
}

func (d *SQLite) Put(ctx context.Context, parent model.Obj, file model.FileStreamer, up driver.UpdateProgress) (model.Obj, error) {
	if err := checkName(file.GetName()); err != nil {
		return nil, err
	}
	db := d.active.Load()
	limit := db.maxBytes
	size := file.GetSize()
	if size > limit {
		return nil, fmt.Errorf("file exceeds %d MiB upload limit", limit>>20)
	}
	var reader io.Reader = file
	if up != nil && size > 0 {
		reader = &driver.ReaderUpdatingProgress{Reader: file, UpdateProgress: up}
	}
	data, err := io.ReadAll(io.LimitReader(driver.NewLimitedUploadStream(ctx, reader), limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > limit {
		return nil, fmt.Errorf("file exceeds %d MiB upload limit", limit>>20)
	}
	if size >= 0 && size != int64(len(data)) {
		return nil, errors.New("file length differs from declared size")
	}
	now := time.Now().UnixNano()
	obj, err := object(db.QueryRowContext(ctx, `INSERT INTO entries(parent,name,directory,size,created,modified,md5,data)
 VALUES(?,?,0,?,?,?,?,?) ON CONFLICT(parent,name) DO UPDATE SET
 size=excluded.size,modified=excluded.modified,md5=excluded.md5,data=excluded.data
 WHERE directory=0 RETURNING `+columns, parent.GetID(), file.GetName(), len(data), now, now, utils.HashData(utils.MD5, data), data))
	if errors.Is(err, errs.ObjectNotFound) {
		return nil, errs.ObjectAlreadyExists
	}
	return obj, err
}

func (d *SQLite) Rename(ctx context.Context, src model.Obj, name string) (model.Obj, error) {
	if err := checkName(name); err != nil {
		return nil, err
	}
	return object(d.active.Load().QueryRowContext(ctx, "UPDATE entries SET name=? WHERE id=? AND id<>1 RETURNING "+columns, name, src.GetID()))
}

func (d *SQLite) Move(ctx context.Context, src, dst model.Obj) (model.Obj, error) {
	return object(d.active.Load().QueryRowContext(ctx, `WITH RECURSIVE ancestors(node) AS (
 SELECT id FROM entries WHERE id=? AND directory=1 UNION ALL
 SELECT parent FROM entries JOIN ancestors ON id=node WHERE parent IS NOT NULL
 ) UPDATE entries SET parent=? WHERE id=? AND id<>1 AND EXISTS(SELECT 1 FROM ancestors)
 AND id NOT IN(SELECT node FROM ancestors) RETURNING `+columns, dst.GetID(), dst.GetID(), src.GetID()))
}

func (d *SQLite) Remove(ctx context.Context, src model.Obj) error {
	_, err := object(d.active.Load().QueryRowContext(ctx, "DELETE FROM entries WHERE id=? AND id<>1 RETURNING "+columns, src.GetID()))
	return err
}

// OpenList's transfer task handles recursive directory copies.
func (d *SQLite) Copy(ctx context.Context, src, dst model.Obj) (model.Obj, error) {
	if src.IsDir() {
		return nil, errs.NotImplement
	}
	return object(d.active.Load().QueryRowContext(ctx, `INSERT INTO entries(parent,name,directory,size,created,modified,md5,data)
 SELECT ?,name,0,size,?,modified,md5,data FROM entries WHERE id=? AND directory=0 RETURNING `+columns, dst.GetID(), time.Now().UnixNano(), src.GetID()))
}
