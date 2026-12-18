package op

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"github.com/OpenListTeam/OpenList/v4/internal/errs"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	pc "github.com/OpenListTeam/OpenList/v4/internal/persistentcache"
	"github.com/OpenListTeam/OpenList/v4/internal/stream"
	"github.com/OpenListTeam/OpenList/v4/pkg/http_range"
)

const maxSnapshotBytes = 128 << 20

func ConfigureMetadataBackup(ctx context.Context, storage driver.Driver, scope string, enabled bool) error {
	m, _, err := exactMetadataPolicy(storage, scope)
	if err != nil {
		return err
	}
	db, err := metadataStore()
	if err != nil {
		return err
	}
	return db.ConfigureBackup(ctx, m.namespace, scope, enabled)
}

func (m *metadataMount) backupObject(ctx context.Context, p string) (model.Obj, error) {
	if p == "/" {
		return GetUnwrap(ctx, m.storage, p)
	}
	if g, ok := m.storage.(uploadPathGetter); ok && g.SupportsExactUploadLookup() {
		return g.GetUploadObject(ctx, p)
	}
	obj, err := Get(context.WithValue(ctx, freshMetadataKey{}, m.state), m.storage, p, true)
	if err != nil {
		return nil, err
	}
	return model.UnwrapObjName(obj), nil
}
func (m *metadataMount) readBackup(ctx context.Context, obj model.Obj, target string) ([]byte, error) {
	size := obj.GetSize()
	if obj.IsDir() || size <= 0 || size > maxSnapshotBytes {
		return nil, fmt.Errorf("invalid backup object (directory=%t, size=%d, allowed=1..%d bytes)", obj.IsDir(), size, maxSnapshotBytes)
	}
	link, err := m.storage.Link(ctx, obj, model.LinkArgs{})
	if err != nil {
		return nil, rebuildError("obtain download link", target, 0, err)
	}
	defer link.Close()
	src, err := stream.GetRangeReaderFromLink(size, link)
	if err != nil {
		return nil, rebuildError("open backup range reader", target, 0, err)
	}
	r, err := src.RangeRead(ctx, http_range.Range{Length: -1})
	if err != nil {
		return nil, rebuildError("request backup bytes", target, 0, err)
	}
	defer r.Close()
	data, err := io.ReadAll(io.LimitReader(r, size+1))
	if err != nil {
		return nil, rebuildError("read backup bytes", target, 0, err)
	}
	if int64(len(data)) != size {
		return nil, fmt.Errorf("backup length mismatch: expected %d bytes, read %d", size, len(data))
	}
	return data, nil
}

func CreateMetadataBackup(ctx context.Context, storage driver.Driver, scope string) error {
	m, _, err := exactMetadataPolicy(storage, scope)
	if err != nil {
		return err
	}
	db, err := metadataStore()
	if err != nil {
		return err
	}
	enabled, latest, err := db.BackupSchedule(ctx, m.namespace, scope)
	if err != nil || !enabled {
		return err
	}
	return m.dailyBackup(ctx, db, scope, backupDate(time.Now()), latest)
}

var backupZone = time.FixedZone("UTC+8", 8*3600)

func backupDate(now time.Time) string {
	return now.In(backupZone).Format(time.DateOnly)
}

func (m *metadataMount) dailyBackup(ctx context.Context, db *pc.Store, scope, day, latest string) (failure error) {
	name := day + ".json"
	target := path.Join(scope, "backup", name)
	// Only expose vetted summaries from external operations to status and logs.
	defer func() {
		if failure != nil {
			failure = fmt.Errorf("daily backup %q: %w", target, failure)
		}
	}()
	// The reserved backup directory has a single writer. Foreground S3 writes
	// can continue during the transfer; SQLite captures their journal sequence.
	if !m.state.gate.TryRLock() {
		return errCacheMaintenance
	}
	defer m.state.gate.RUnlock()
	if !m.state.backup.TryLock() {
		return errCacheMaintenance
	}
	defer m.state.backup.Unlock()
	dir := path.Join(scope, "backup")
	parent, err := m.backupObject(ctx, dir)
	if err != nil && !errs.IsObjectNotFound(err) {
		return rebuildError("look up backup directory", dir, 0, err)
	}
	missingDir := errs.IsObjectNotFound(err)
	var dates []string
	catalogKey := [2]string{m.namespace, scope}
	if missingDir {
		m.state.backupDates.Delete(catalogKey)
	}
	if !missingDir {
		if !parent.IsDir() {
			return errs.NotFolder
		}
		files, e := m.storage.List(ctx, parent, model.ListArgs{SkipHook: true})
		if e != nil {
			return rebuildError("list dated backups", dir, 0, e)
		}
		for _, obj := range files {
			date, ok := parseBackupName(obj.GetName())
			if !ok || obj.IsDir() {
				continue
			}
			dates = append(dates, date)
		}
		// Discovery is for display only. RegisterBackup would authorize local
		// journal replay against a snapshot possibly created by another instance.
		m.state.backupDates.Store(catalogKey, dates)
		if slices.Contains(dates, day) {
			return nil
		}
	}
	if latest == "" {
		status, err := db.Status(ctx, m.namespace, scope)
		if err != nil {
			return rebuildError("read SQLite index status", scope, 0, err)
		}
		if status.LastSuccess == 0 {
			if len(dates) > 0 {
				return errors.New("restore the existing backup before creating a new baseline")
			}
			if status.Objects == 0 {
				return errors.New("index has no entries to back up yet")
			}
		}
	}
	snap, err := db.Snapshot(ctx, m.namespace, scope, day)
	if err != nil {
		return rebuildError("export SQLite snapshot", scope, 0, err)
	}
	data, err := json.Marshal(snap)
	if err != nil {
		return rebuildError("encode snapshot JSON", scope, 0, err)
	}
	if len(data) > maxSnapshotBytes {
		return errors.New("snapshot exceeds 128 MiB")
	}
	if missingDir {
		// Resolve the directory receiving mkdir against the remote parent.
		// This lookup never needs to enumerate the policy root's children.
		root, e := GetUnwrap(context.WithValue(ctx, freshMetadataKey{}, m.state), m.storage, scope)
		if e != nil {
			return rebuildError("resolve policy root for directory creation", scope, 0, e)
		}
		if !root.IsDir() {
			return errors.New("policy root for backup creation is not a directory")
		}
		m.state.mu.Lock()
		m.forgetDeleted(dir, true)
		m.state.epoch++
		e = db.Invalidate(ctx, m.namespace, dir)
		m.state.mu.Unlock()
		if e != nil {
			return rebuildError("invalidate backup directory listing", dir, 0, e)
		}
		switch d := m.storage.(type) {
		case driver.MkdirResult:
			parent, err = d.MakeDir(ctx, root, "backup")
		case driver.Mkdir:
			err = d.MakeDir(ctx, root, "backup")
		default:
			return errors.New("driver does not support directory creation")
		}
		if err != nil && !errs.IsObjectAlreadyExists(err) {
			return rebuildError("create backup directory", scope, 0, err)
		}
		if parent == nil {
			parent, err = m.backupObject(ctx, dir)
		}
	}
	if err != nil {
		return rebuildError("resolve created backup directory", dir, 0, err)
	}
	if parent == nil {
		return errors.New("driver returned no backup directory")
	}
	if !parent.IsDir() {
		return errors.New("backup path already exists as a file")
	}
	cacheWriteResult(ctx, m.storage, dir, parent)
	var obj model.Obj
	now := time.Now()
	f := &stream.FileStream{Ctx: ctx, Obj: &model.Object{Name: name, Size: int64(len(data)), Modified: now, Ctime: now}, Reader: bytes.NewReader(data), Mimetype: "application/json"}
	defer f.Close()
	switch d := m.storage.(type) {
	case driver.PutResult:
		obj, err = d.Put(ctx, parent, f, func(float64) {})
	case driver.Put:
		err = d.Put(ctx, parent, f, func(float64) {})
	default:
		return errors.New("driver does not support snapshot upload")
	}
	if err != nil {
		return rebuildError("upload dated snapshot", target, 0, err)
	}
	if obj == nil {
		obj, err = m.findBackup(ctx, parent, day)
	}
	if err != nil {
		return rebuildError("locate dated file after upload", target, 0, err)
	}
	if obj == nil {
		return errors.New("driver returned no dated file after upload")
	}
	if obj.IsDir() || obj.GetName() != name || obj.GetSize() != int64(len(data)) {
		return errors.New("uploaded backup metadata mismatch")
	}
	if err := db.RegisterBackup(ctx, m.namespace, scope, day); err != nil {
		return rebuildError("register dated backup in SQLite", scope, 0, err)
	}
	m.state.backupDates.Store(catalogKey, append(dates, day))
	return nil
}

func (m *metadataMount) restoreBackup(ctx context.Context, db *pc.Store, scope, day string, obj model.Obj) error {
	dir := path.Join(scope, "backup")
	data, err := m.readBackup(ctx, obj, path.Join(dir, obj.GetName()))
	if err != nil {
		return err
	}
	registered, err := db.HasBackup(ctx, m.namespace, scope, day)
	if err != nil {
		return err
	}
	if !registered {
		if pager, ok := m.storage.(recentBackupDriver); ok && pager.SupportsRecentBackup() {
			return m.recoverRecentBackup(ctx, db, scope, day, data, pager)
		}
		return m.recoverBackupPaths(ctx, db, scope, day, data)
	}
	m.state.mu.Lock()
	defer m.state.mu.Unlock()
	if err := db.Restore(ctx, m.namespace, scope, day, bytes.NewReader(data), m.stagedContentDigest); err != nil {
		return err
	}
	m.forgetDeleted(scope, true)
	m.state.epoch++
	return nil
}

// When the local catalog/journal was lost, remote files supply path hints
// only. Resolve each path through the current account before publishing.
func (m *metadataMount) recoverBackupPaths(ctx context.Context, db *pc.Store, scope, day string, data []byte) error {
	g, ok := m.storage.(uploadPathGetter)
	if !ok || !g.SupportsExactUploadLookup() {
		return errors.New("uncatalogued backup needs an exact path lookup driver")
	}
	var hints struct {
		Format                 int
		Namespace, Scope, Date string
		Entries                []struct{ Path string }
	}
	if json.Unmarshal(data, &hints) != nil || hints.Format != 1 || hints.Namespace != m.namespace || hints.Scope != scope || hints.Date != day {
		return errors.New("backup identity mismatch")
	}
	known, err := db.Snapshot(ctx, m.namespace, scope, day)
	if err != nil {
		return err
	}
	paths := make(map[string]bool, len(known.Entries)+len(hints.Entries))
	for _, r := range known.Entries {
		paths[r.Path] = true
	}
	for _, r := range hints.Entries {
		rule, ok := pc.Resolve(m.policies, r.Path)
		if !ok || rule.Path != scope || !pc.Within(scope, r.Path) || path.Clean(r.Path) != r.Path || pc.Within(path.Join(scope, "backup"), r.Path) || strings.ContainsAny(r.Path, "\\\x00") {
			return errors.New("invalid backup path")
		}
		paths[r.Path] = true
	}
	if err := db.ClearStage(ctx); err != nil {
		return err
	}
	rows := make([]pc.Row, 0, 200)
	for p := range paths {
		if p == "/" {
			continue
		}
		if err := waitScanPage(ctx); err != nil {
			return err
		}
		obj, err := g.GetUploadObject(ctx, p)
		if errs.IsObjectNotFound(err) {
			continue
		}
		if err != nil {
			return rebuildError("verify backup path failed", p, 0, err)
		}
		row, err := m.encode(p, scope, wrapObjName(m.storage, obj))
		if err != nil {
			return err
		}
		rows = append(rows, row)
		if len(rows) == cap(rows) {
			if err := db.Stage(ctx, rows); err != nil {
				return err
			}
			rows = rows[:0]
		}
		metadataRebuild.Lock()
		metadataRebuild.job.Objects++
		metadataRebuild.Unlock()
	}
	if err := db.Stage(ctx, rows); err != nil {
		return err
	}
	m.state.mu.Lock()
	defer m.state.mu.Unlock()
	if err := db.PublishStage(ctx, m.namespace, scope, false); err != nil {
		return err
	}
	m.forgetDeleted(scope, true)
	m.state.epoch++
	return nil
}

// Only the dedicated backup directory is listed to discover dates after
// local catalog loss. Album directories are never enumerated by this step.
func (m *metadataMount) remoteBackup(ctx context.Context, scope, day string) (model.Obj, error) {
	folder, err := m.backupObject(ctx, path.Join(scope, "backup"))
	if errs.IsObjectNotFound(err) && day == "" {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return m.findBackup(ctx, folder, day)
}

func parseBackupName(name string) (string, bool) {
	day, ok := strings.CutSuffix(name, ".json")
	if !ok {
		return "", false
	}
	_, err := time.Parse(time.DateOnly, day)
	return day, err == nil
}

// Select by logical date, including after an interrupted upload. Never guess
// between two files for the selected day.
func (m *metadataMount) findBackup(ctx context.Context, folder model.Obj, day string) (model.Obj, error) {
	if !folder.IsDir() {
		return nil, errs.NotFolder
	}
	files, err := m.storage.List(ctx, folder, model.ListArgs{SkipHook: true})
	if err != nil {
		return nil, err
	}
	var selected model.Obj
	latest := ""
	ambiguous := false
	for _, f := range files {
		date, ok := parseBackupName(f.GetName())
		if !ok || f.IsDir() || (day != "" && date != day) || date < latest {
			continue
		}
		if date == latest {
			ambiguous = true
			continue
		}
		latest, selected, ambiguous = date, f, false
	}
	if ambiguous {
		return nil, fmt.Errorf("multiple backup files for %s", latest)
	}
	return selected, nil
}
