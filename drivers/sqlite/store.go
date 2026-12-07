package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync/atomic"
	"time"

	"github.com/OpenListTeam/OpenList/v4/internal/conf"
	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/internal/op"
)

type Addition struct {
	DatabaseName string `json:"database_name" required:"true" help:"File name under data/sqlite-storage, without extension. Use a unique name per storage."`
	MaxObjectMiB int64  `json:"max_object_mib" type:"number" default:"16" help:"Maximum upload size per file in MiB (1 to 64)."`
}

type SQLite struct {
	model.Storage
	Addition
	active atomic.Pointer[database]
}

type database struct {
	*sql.DB
	maxBytes int64
}

func init() { op.RegisterDriver(func() driver.Driver { return &SQLite{} }) }
func (d *SQLite) Config() driver.Config {
	return driver.Config{Name: "SQLite", LocalSort: true, OnlyProxy: true, NoCache: true, CheckStatus: true, AtomicPut: true, NoLinkURL: true}
}
func (d *SQLite) GetAddition() driver.Additional { return &d.Addition }

var validDatabaseName = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,64}$`)

func (d *SQLite) Init(ctx context.Context) error {
	if !validDatabaseName.MatchString(d.DatabaseName) {
		return errors.New("database_name must contain 1–64 ASCII letters, digits, underscores or hyphens")
	}
	if d.MaxObjectMiB == 0 {
		d.MaxObjectMiB = 16
	}
	if d.MaxObjectMiB < 1 || d.MaxObjectMiB > 64 {
		return errors.New("max_object_mib must be between 1 and 64")
	}
	dir, err := filepath.Abs(filepath.Join(conf.DataDir, "sqlite-storage"))
	if err != nil {
		return err
	}
	if err = os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	filename := filepath.Join(dir, d.DatabaseName+".db")
	f, err := os.OpenFile(filename, os.O_RDWR|os.O_CREATE, 0600)
	if err != nil {
		return err
	}
	if err = f.Close(); err != nil {
		return err
	}
	uri := url.URL{Scheme: "file", Path: "/" + strings.TrimPrefix(filepath.ToSlash(filename), "/"), RawQuery: sqliteOptions}
	db, err := sql.Open(sqliteDriver, uri.String())
	if err != nil {
		return err
	}
	db.SetMaxOpenConns(4)
	if err = initialize(ctx, db); err != nil {
		db.Close()
		return err
	}
	d.active.Store(&database{DB: db, maxBytes: d.MaxObjectMiB << 20})
	return nil
}

func initialize(ctx context.Context, db *sql.DB) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var version int
	if err = tx.QueryRowContext(ctx, "PRAGMA user_version").Scan(&version); err != nil {
		return err
	}
	switch version {
	case 0:
		_, err = tx.ExecContext(ctx, `CREATE TABLE entries (
 id INTEGER PRIMARY KEY AUTOINCREMENT,
 parent INTEGER REFERENCES entries(id) ON DELETE CASCADE,
 name TEXT NOT NULL, directory INTEGER NOT NULL, size INTEGER NOT NULL,
 created INTEGER NOT NULL, modified INTEGER NOT NULL, md5 TEXT NOT NULL DEFAULT '',
 data BLOB,
 UNIQUE(parent,name),
 CHECK ((directory=1 AND data IS NULL AND size=0) OR (directory=0 AND typeof(data)='blob' AND size=length(data)))
 );
 CREATE TRIGGER check_parent BEFORE INSERT ON entries
 WHEN NEW.parent IS NOT NULL AND NOT EXISTS(SELECT 1 FROM entries WHERE id=NEW.parent AND directory=1)
 BEGIN SELECT RAISE(ABORT,'parent is not a directory'); END;
 PRAGMA user_version=1;`)
		if err != nil {
			return err
		}
		now := time.Now().UnixNano()
		_, err = tx.ExecContext(ctx, "INSERT INTO entries(id,parent,name,directory,size,created,modified) VALUES(1,NULL,'',1,0,?,?)", now, now)
		if err != nil {
			return err
		}
	case 1:
		var root int
		if err = tx.QueryRowContext(ctx, "SELECT id FROM entries WHERE id=1 AND directory=1 AND parent IS NULL").Scan(&root); err != nil {
			return fmt.Errorf("invalid SQLite storage root: %w", err)
		}
	default:
		return fmt.Errorf("unsupported SQLite storage schema version %d", version)
	}
	return tx.Commit()
}

func (d *SQLite) Drop(context.Context) error {
	db := d.active.Load()
	if db == nil {
		return nil
	}
	return db.Close()
}
