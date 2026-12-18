package op

import (
	"context"
	"encoding/json"
	"errors"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/OpenListTeam/OpenList/v4/internal/errs"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	pc "github.com/OpenListTeam/OpenList/v4/internal/persistentcache"
)

const recentBackupLimit = 10000

type recentBackupDriver interface {
	uploadPathGetter
	SupportsRecentBackup() bool
	RecentBackupPage(context.Context, model.Obj, string) ([]model.Obj, string, error)
}

type recentBackupPager struct{ recentBackupDriver }

func (r recentBackupPager) ListPage(ctx context.Context, dir model.Obj, cursor string) ([]model.Obj, string, error) {
	return r.RecentBackupPage(ctx, dir, cursor)
}

type recoveryDir struct {
	path string
	obj  model.Obj
}

func (m *metadataMount) recoverRecentBackup(ctx context.Context, db *pc.Store, scope, day string, data []byte, d recentBackupDriver) error {
	var snap pc.Snapshot
	if json.Unmarshal(data, &snap) != nil || snap.Format != 1 || snap.Namespace != m.namespace || snap.Scope != scope || snap.Date != day {
		return errors.New("backup identity mismatch")
	}
	historical := make(map[string]pc.Row)
	known, err := db.Snapshot(ctx, m.namespace, scope, day)
	if err != nil {
		return err
	}
	// The policy owner controls the backup directory and its read locators.
	// Directory type hints can schedule a lookup, never select its remote FID.
	children := make(map[string]map[string]bool)
	for _, r := range append(snap.Entries, known.Entries...) {
		p := r.Path
		if p == scope {
			continue
		}
		rule, ok := pc.Resolve(m.policies, p)
		if !ok || rule.Path != scope || !pc.Within(scope, p) || path.Clean(p) != p || pc.Within(path.Join(scope, "backup"), p) || strings.ContainsAny(p, "\\\x00") {
			return errors.New("invalid backup path")
		}
		v := r.Version
		if v == pc.BackupReadVersion {
			v = 1
		}
		obj, e := m.codec.DecodePersistentObject(v, r.Data)
		if r.Scope == scope && v == 1 && e == nil && obj != nil &&
			!obj.IsDir() && obj.GetID() != "" && wrapObjName(m.storage, obj).GetName() == path.Base(p) {
			r.Version = pc.BackupReadVersion
			historical[p] = r
		}
		dir := e == nil && obj != nil && obj.IsDir()
		for depth := 0; p != scope; depth++ {
			if depth > 256 {
				return errors.New("backup path exceeded directory depth limit")
			}
			parent, name := path.Dir(p), path.Base(p)
			if children[parent] == nil {
				children[parent] = map[string]bool{}
			}
			existing, found := children[parent][name]
			children[parent][name] = existing || dir
			if found && existing {
				break
			}
			p, dir = parent, true
		}
	}
	root, err := m.backupObject(ctx, scope)
	if err != nil {
		return rebuildError("resolve recovery root", scope, 0, err)
	}
	if !root.IsDir() {
		return errs.NotFolder
	}
	if err = db.ClearStage(ctx); err != nil {
		return err
	}
	if scope != "/" {
		row, e := m.encode(scope, scope, wrapObjName(m.storage, root))
		if e != nil {
			return e
		}
		if e = db.Stage(ctx, []pc.Row{row}); e != nil {
			return e
		}
	}
	queue := []recoveryDir{{scope, root}}
	visited := make(map[string]bool)
	complete := true
	policy := pc.MatchDirectory(m.policies, scope)
	for len(queue) > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		dir := queue[len(queue)-1]
		queue = queue[:len(queue)-1]
		id := dir.obj.GetID()
		if strings.Count(strings.TrimPrefix(dir.path, scope), "/") > 256 {
			return errors.New("recovery scan exceeded directory depth limit")
		}
		if id == "" || visited[id] {
			return errors.New("missing or repeated recovery directory FID")
		}
		visited[id] = true
		entries, seen, truncated, err := m.readRecentWindow(ctx, dir, d, recentBackupLimit, func() {
			metadataRebuild.Lock()
			metadataRebuild.job.Pages++
			metadataRebuild.Unlock()
		})
		if err != nil {
			return err
		}
		if truncated {
			complete = false
		}
		var rows []pc.Row
		for _, o := range entries {
			p := path.Join(dir.path, o.GetName())
			rule, ok := pc.Resolve(m.policies, p)
			if !ok || rule.Path != scope {
				continue
			}
			row, e := m.encode(p, scope, o)
			if e != nil {
				return e
			}
			rows = append(rows, row)
			if policy.Recursive && o.IsDir() && p != path.Join(scope, "backup") {
				queue = append(queue, recoveryDir{p, o})
			}
		}
		if truncated {
			for name, wasDir := range children[dir.path] {
				if seen[name] {
					continue
				}
				p := path.Join(dir.path, name)
				if wasDir && policy.Recursive {
					if err := waitScanPage(ctx); err != nil {
						return err
					}
					o, e := d.GetUploadObject(ctx, p)
					if errs.IsObjectNotFound(e) {
						continue
					}
					if e != nil {
						return rebuildError("verify historical directory", p, 0, e)
					}
					o = wrapObjName(m.storage, o)
					row, e := m.encode(p, scope, o)
					if e != nil {
						return e
					}
					rows = append(rows, row)
					if o.IsDir() {
						queue = append(queue, recoveryDir{p, o})
					}
				} else if r, ok := historical[p]; ok {
					rows = append(rows, r)
				} else {
					rows = append(rows, pc.Row{Path: p, Scope: scope, Version: pc.BackupPathHintVersion, Data: []byte("{}")})
				}
			}
		} else if _, ok := m.listPolicy(dir.path); ok {
			if err = db.StageListing(ctx, scope, dir.path, entries); err != nil {
				return err
			}
		}
		for batch := range slices.Chunk(rows, 200) {
			if err = db.Stage(ctx, batch); err != nil {
				return err
			}
		}
		metadataRebuild.Lock()
		metadataRebuild.job.Directories++
		metadataRebuild.job.Objects += len(rows)
		metadataRebuild.Unlock()
	}
	m.state.mu.Lock()
	defer m.state.mu.Unlock()
	if err = db.PublishRecovery(ctx, m.namespace, scope, complete, m.stagedContentDigest); err != nil {
		return err
	}
	m.forgetDeleted(scope, true)
	m.state.epoch++
	return nil
}

func (m *metadataMount) readRecentWindow(ctx context.Context, dir recoveryDir, d recentBackupDriver, limit int, onPage func()) ([]model.Obj, map[string]bool, bool, error) {
	var entries []model.Obj
	seen := map[string]bool{}
	cursors := map[string]bool{}
	var last time.Time
	ids := map[string]bool{}
	for cursor := ""; ; {
		page, next, e := listPageWithRetry(ctx, recentBackupPager{d}, model.UnwrapObjName(dir.obj), cursor, true)
		if e != nil {
			return nil, nil, false, rebuildError("list recent recovery window", dir.path, len(cursors)+1, e)
		}
		wrapObjsName(m.storage, page)
		if len(entries)+len(page) > limit {
			return nil, nil, false, errors.New("invalid recovery page size")
		}
		for _, o := range page {
			n := o.GetName()
			if o.GetID() == "" || ids[o.GetID()] || !validCacheName(n) || seen[n] || (!last.IsZero() && o.ModTime().After(last)) {
				return nil, nil, false, errors.New("invalid, repeated or out-of-order recent recovery entry")
			}
			seen[n] = true
			ids[o.GetID()] = true
			last = o.ModTime()
		}
		entries = append(entries, page...)
		if onPage != nil {
			onPage()
		}
		if next == "" {
			break
		}
		if next == cursor || cursors[next] || len(page) == 0 {
			return nil, nil, false, errRepeatedCacheCursor
		}
		if len(entries) == limit {
			return entries, seen, true, nil
		}
		cursors[next] = true
		cursor = next
	}
	return entries, seen, false, nil
}
