package op

import (
	"context"
	"errors"
	"fmt"
	"path"
	"slices"

	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"github.com/OpenListTeam/OpenList/v4/internal/errs"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	pc "github.com/OpenListTeam/OpenList/v4/internal/persistentcache"
	"github.com/OpenListTeam/OpenList/v4/pkg/singleflight"
	"github.com/OpenListTeam/OpenList/v4/pkg/utils"
	log "github.com/sirupsen/logrus"
)

func (m *metadataMount) listPolicy(dir string) (pc.Policy, bool) {
	p := pc.MatchDirectory(m.policies, dir)
	if !p.Metadata || m.codec == nil || pc.Within(path.Join(p.Path, "backup"), dir) {
		return p, false
	}
	// A child override may deliberately disable indexing. Its parent must
	// still enumerate every child through the ordinary listing path.
	for _, other := range m.policies {
		if other.Path != p.Path && path.Dir(other.Path) == dir {
			return p, false
		}
	}
	return p, true
}

// UsesDirectoryIndex indicates whether a failed storage listing may have
// omitted indexed members even when the filesystem has virtual children.
func UsesDirectoryIndex(storage driver.Driver, dir string) bool {
	m := metadataFor(storage)
	if m == nil {
		return false
	}
	_, ok := m.listPolicy(dir)
	return ok
}

func indexedDirectoryList(ctx context.Context, storage driver.Driver, dir string, args model.ListArgs) ([]model.Obj, bool, error) {
	m := metadataFor(storage)
	if m == nil {
		return nil, false, nil
	}
	p, eligible := m.listPolicy(dir)
	if !eligible {
		return nil, false, nil
	}
	db, err := metadataStore()
	if err != nil {
		return nil, true, err
	}
	epoch, stable := m.readEpoch(dir, true)
	// A single SQLite statement reads the last committed membership snapshot.
	// Concurrent writes only prevent publishing a cold remote scan.
	objs, published, err := db.ReadListing(ctx, m.namespace, p.Path, dir, func(version int, data []byte) (model.Obj, error) {
		o, err := m.codec.DecodePersistentObject(version, data)
		if err != nil || o == nil {
			return nil, err
		}
		return wrapObjName(storage, o), nil
	})
	if err != nil || published {
		return objs, true, err
	}
	if args.Refresh {
		return nil, true, errors.New("directory index is unavailable for refresh; rebuild it in persistent cache settings")
	}
	key := fmt.Sprintf("%s:%d:%t:%t:%s", m.namespace, epoch, stable, args.SkipHook, dir)
	files, err, _ := indexedListFlights.Do(key, func() ([]model.Obj, error) {
		return m.fillListing(ctx, db, dir, p, args, epoch, stable)
	})
	// Each caller applies its own presentation order.
	return slices.Clone(files), true, err
}

var indexedListFlights singleflight.Group[[]model.Obj]

func (m *metadataMount) fillListing(ctx context.Context, db *pc.Store, dir string, p pc.Policy, args model.ListArgs, epoch uint64, publish bool) ([]model.Obj, error) {
	storage := m.storage
	parent, err := GetUnwrap(ctx, storage, dir)
	if err != nil {
		return nil, err
	}
	if !parent.IsDir() {
		return nil, errs.NotFolder
	}
	// Use the rebuild pager when available: Quark's ordinary List can hit
	// its forward page window even on an otherwise healthy directory.
	var files []model.Obj
	err = m.readPages(context.WithValue(ctx, rebuildTreeKey{}, true), parent, func(page []model.Obj) (bool, error) {
		files = append(files, page...)
		return false, nil
	})
	if err != nil {
		return nil, err
	}
	names := make(map[string]struct{}, len(files))
	for _, file := range files {
		name := file.GetName()
		if _, exists := names[name]; exists || !validCacheName(name) || model.ObjHasMask(file, model.Temp) {
			return nil, errors.New("unverified directory entry during indexed listing")
		}
		names[name] = struct{}{}
	}
	if !args.SkipHook {
		go HandleObjsUpdateHook(context.WithoutCancel(ctx), utils.GetFullPath(storage.GetStorage().MountPath, dir), slices.Clone(files))
	}
	if publish {
		rows := make([]pc.Row, 0, len(files))
		for _, obj := range files {
			row, err := m.encode(path.Join(dir, obj.GetName()), p.Path, obj)
			if err != nil {
				return files, nil
			}
			rows = append(rows, row)
		}
		if dir == p.Path {
			if !m.state.backup.TryLock() {
				return files, nil
			}
			defer m.state.backup.Unlock()
		}
		m.state.mu.Lock()
		defer m.state.mu.Unlock()
		if m.state.unchanged(epoch, dir, true) {
			if err = db.ReplaceListing(ctx, m.namespace, p.Path, dir, files, rows); err != nil {
				log.WithError(err).Warn("store complete indexed directory listing")
			}
		}
	}
	return files, nil
}

func confirmListRemoval(ctx context.Context, storage driver.Driver, p string) {
	if m := metadataFor(storage); m != nil && m.intersects(p) {
		if db, err := metadataStore(); err == nil {
			if err := db.ConfirmRemoved(ctx, m.namespace, p); err != nil {
				log.WithError(err).Warn("confirm S3 listing removal")
			}
		}
	}
}
