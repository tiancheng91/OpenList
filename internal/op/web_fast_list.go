package op

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"github.com/OpenListTeam/OpenList/v4/internal/errs"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	pc "github.com/OpenListTeam/OpenList/v4/internal/persistentcache"
	"github.com/OpenListTeam/OpenList/v4/pkg/singleflight"
	lru "github.com/hashicorp/golang-lru/v2/expirable"
)

const (
	webLivePages          = 5
	webSeamSize           = 3
	webMaxSnapshotObjects = 50000
)

type webListKey struct {
	storageID                      uint
	configRevision, dirPath, dirID string
	writeRevision                  uint64
}

var webListSnapshots = lru.NewLRU[webListKey, []model.Obj](16, nil, 10*time.Minute)
var webListFlight singleflight.Group[[]model.Obj]

func webFastListEnabled(storage driver.Driver, p string) bool {
	config := storage.GetStorage()
	if config.ID == 0 || config.PersistentCacheRevision == "" || config.PersistentCachePolicies == "" {
		return false
	}
	if name := storage.Config().Name; name != "Quark" && name != "UC" {
		return false
	}
	if _, ok := storage.(driver.PaginatedLister); !ok {
		return false
	}
	policies, err := pc.ParsePolicies(config.PersistentCachePolicies)
	return err == nil && pc.MatchDirectory(policies, p).WebFastList
}

func invalidateWebLists(storage driver.Driver) func() {
	if state, ok := cacheMounts.Load(storage.GetStorage().ID); ok {
		revision := &state.(*cacheMount).webListRevision
		revision.Add(1)
		return func() { revision.Add(1) }
	}
	return func() {
		if state, ok := cacheMounts.Load(storage.GetStorage().ID); ok {
			state.(*cacheMount).webListRevision.Add(1)
		}
	}
}

func webFastList(ctx context.Context, storage driver.Driver, p string) ([]model.Obj, error) {
	dir, err := GetUnwrap(ctx, storage, p)
	if err != nil {
		return nil, err
	}
	if !dir.IsDir() {
		return nil, errs.NotFolder
	}
	if dir.GetID() == "" {
		// A stable directory identity is required to reuse a snapshot.
		return list(ctx, storage, p, model.ListArgs{}, nil)
	}
	config := storage.GetStorage()
	stateValue, _ := cacheMounts.LoadOrStore(config.ID, &cacheMount{})
	state := stateValue.(*cacheMount)
	key := webListKey{config.ID, config.PersistentCacheRevision, p, dir.GetID(), state.webListRevision.Load()}
	files, err, _ := webListFlight.Do(fmt.Sprintf("%#v", key), func() ([]model.Obj, error) {
		old, _ := webListSnapshots.Get(key)
		files, pages, merged, err := readWebPages(ctx, storage.(driver.PaginatedLister), dir, old)
		if err != nil {
			return nil, err
		}
		if !merged && state.webListRevision.Load() == key.writeRevision {
			if pages > webLivePages && len(files) <= webMaxSnapshotObjects {
				webListSnapshots.Add(key, slices.Clone(files))
			} else {
				webListSnapshots.Remove(key)
			}
		}
		return files, nil
	})
	if err != nil {
		return nil, err
	}
	// Sort and wrap a private slice. The snapshot retains remote page order.
	files = slices.Clone(files)
	wrapObjsName(storage, files)
	if storage.Config().LocalSort {
		model.SortFiles(files, config.OrderBy, config.OrderDirection)
	}
	model.ExtractFolder(files, config.ExtractFolder)
	return files, nil
}

func readWebPages(ctx context.Context, lister driver.PaginatedLister, dir model.Obj, old []model.Obj) ([]model.Obj, int, bool, error) {
	var files []model.Obj
	seen := map[string]bool{"": true}
	for cursor, page := "", 1; ; page++ {
		if err := ctx.Err(); err != nil {
			return nil, page, false, err
		}
		objects, next, err := listPageWithRetry(ctx, lister, dir, cursor, true)
		if err != nil {
			return nil, page, false, err
		}
		files = append(files, objects...)
		if next == "" {
			return files, page, false, nil
		}
		if seen[next] {
			return nil, page, false, errors.New("web listing received repeated page cursor")
		}
		if page == webLivePages && len(objects) >= webSeamSize {
			if merged, ok := joinWebPages(files, old); ok {
				return merged, page, true, nil
			}
		}
		seen[next] = true
		cursor = next
	}
}

// Reuse a tail only when the final live objects occur contiguously in the
// previous complete order. A merged result never renews the snapshot TTL.
func joinWebPages(live, old []model.Obj) ([]model.Obj, bool) {
	if len(old) < webSeamSize || len(live) < webSeamSize {
		return nil, false
	}
	seen := make(map[string]bool, len(live))
	for _, obj := range live {
		id := obj.GetID()
		if id == "" || seen[id] {
			return nil, false
		}
		seen[id] = true
	}
	anchor := live[len(live)-webSeamSize:]
	index := -1
	oldIDs := make(map[string]bool, len(old))
	for i, obj := range old {
		id := obj.GetID()
		if id == "" || oldIDs[id] {
			return nil, false
		}
		oldIDs[id] = true
		if id == anchor[0].GetID() {
			index = i
		}
	}
	if index < 0 || index+webSeamSize >= len(old) {
		return nil, false
	}
	for i, obj := range anchor {
		prior := old[index+i]
		if prior.GetID() != obj.GetID() || prior.GetName() != obj.GetName() || prior.IsDir() != obj.IsDir() {
			return nil, false
		}
	}
	out := slices.Clone(live)
	for _, obj := range old[index+webSeamSize:] {
		if !seen[obj.GetID()] {
			out = append(out, obj)
		}
	}
	return out, true
}
