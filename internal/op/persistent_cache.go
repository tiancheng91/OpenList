package op

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/OpenListTeam/OpenList/v4/internal/conf"
	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"github.com/OpenListTeam/OpenList/v4/internal/errs"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	pc "github.com/OpenListTeam/OpenList/v4/internal/persistentcache"
	"github.com/OpenListTeam/OpenList/v4/pkg/pathlock"
	"github.com/OpenListTeam/OpenList/v4/pkg/singleflight"
	"github.com/OpenListTeam/OpenList/v4/pkg/utils"
	"github.com/google/uuid"
	log "github.com/sirupsen/logrus"
)

var errCacheMaintenance = errors.New("persistent cache maintenance in progress; retry the write later")

type cacheMount struct {
	gate            sync.RWMutex
	writes          pathlock.Set
	backup          sync.Mutex
	backupDates     sync.Map // [namespace, scope] -> last remote backup dates
	mu              sync.Mutex
	epoch           uint64
	webListRevision atomic.Uint64
	active          map[string]int
	history         [128]cacheChange
	hits, misses    atomic.Uint64
}

var cacheMounts sync.Map

func lockCacheStorageChange(id uint) (func(), error) {
	state, _ := cacheMounts.LoadOrStore(id, &cacheMount{})
	m := state.(*cacheMount)
	if !m.gate.TryLock() {
		return nil, errCacheMaintenance
	}
	return m.gate.Unlock, nil
}

var metadataStore = sync.OnceValues(func() (*pc.Store, error) {
	db, err := pc.Open(context.Background(), filepath.Join(conf.DataDir, "persistent-cache"))
	if err != nil {
		log.WithError(err).Error("open persistent metadata cache")
	}
	return db, err
})

type metadataMount struct {
	storage   driver.Driver
	codec     driver.PersistentObjectCodec
	content   driver.RawContentCache
	state     *cacheMount
	policies  []pc.Policy
	namespace string
}

func metadataFor(storage driver.Driver) *metadataMount {
	config := storage.GetStorage()
	codec, _ := storage.(driver.PersistentObjectCodec)
	content, _ := storage.(driver.RawContentCache)
	if (codec == nil && content == nil) || config.ID == 0 || config.PersistentCachePolicies == "" {
		return nil
	}
	policies, err := pc.ParsePolicies(config.PersistentCachePolicies)
	if err != nil {
		return nil
	}
	enabled := false
	for _, policy := range policies {
		enabled = enabled || (policy.Metadata && codec != nil) || (policy.Content && content != nil)
	}
	if !enabled {
		return nil
	}
	// The identity changes through administrative create/update. Token refresh
	// preserves it.
	// Hash config values to avoid exposing credentials in the cache database.
	namespace := fmt.Sprintf("%d:%x", config.ID, sha256.Sum256(fmt.Appendf(nil,
		"%q/%q/%q/%q", config.Driver, config.MountPath, config.PersistentCacheRevision, config.PersistentCachePolicies)))
	state, _ := cacheMounts.LoadOrStore(config.ID, &cacheMount{})
	return &metadataMount{storage: storage, codec: codec, content: content, state: state.(*cacheMount), policies: policies, namespace: namespace}
}

func validCacheName(name string) bool {
	return name != "" && name != "." && name != ".." && !strings.ContainsAny(name, "/\\\x00")
}

func (m *metadataMount) encode(p, scope string, obj model.Obj) (pc.Row, error) {
	if obj == nil || model.ObjHasMask(obj, model.Temp) || obj.GetName() != path.Base(p) {
		return pc.Row{}, errors.New("unverified persistent object")
	}
	version, data, err := m.codec.EncodePersistentObject(model.UnwrapObjName(obj))
	return pc.Row{Path: p, Scope: scope, Version: version, Data: data}, err
}

// readPages preserves driver errors. Empty filtered pages can have a next cursor.
func (m *metadataMount) readPages(ctx context.Context, dir model.Obj, visit func([]model.Obj) (bool, error)) error {
	if exactUploadLookup(ctx, m.storage) {
		return errors.New("directory pagination disabled during exact upload lookup")
	}
	if lister, ok := m.storage.(driver.PaginatedLister); ok {
		if factory, ok := m.storage.(driver.RebuildLister); ok && ctx.Value(rebuildTreeKey{}) == true {
			lister = factory.NewRebuildLister()
		}
		seen := map[string]bool{"": true}
		names := make(map[string]bool)
		for cursor := ""; ; {
			if err := ctx.Err(); err != nil {
				return err
			}
			objects, next, err := listPageWithRetry(ctx, lister, dir, cursor, IsMetadataRebuild(ctx))
			partial := errors.Is(err, driver.ErrPartialListing) && ctx.Value(rebuildTreeKey{}) == true
			if err != nil && !partial {
				return err
			}
			if next != "" && seen[next] {
				return errRepeatedCacheCursor
			}
			wrapObjsName(m.storage, objects)
			for _, obj := range objects {
				name := obj.GetName()
				if names[name] {
					return errDuplicateCacheName
				}
				names[name] = true
			}
			stop, err := visit(objects)
			if err == nil && partial {
				return driver.ErrPartialListing
			}
			if err != nil || stop || next == "" {
				return err
			}
			seen[next] = true
			cursor = next
		}
	}
	if err := waitScanPage(ctx); err != nil {
		return err
	}
	objects, err := m.storage.List(ctx, dir, model.ListArgs{Refresh: true, SkipHook: true})
	if err != nil {
		return err
	}
	wrapObjsName(m.storage, objects)
	_, err = visit(objects)
	return err
}

var errDuplicateCacheName = errors.New("persistent cache lookup received a duplicate object name")

var errRepeatedCacheCursor = errors.New("persistent cache scan received a repeated cursor")

var metadataLookup singleflight.Group[model.Obj]

func (m *metadataMount) get(ctx context.Context, p string, policy pc.Policy, bypass bool) (model.Obj, error) {
	if !bypass && ctx.Value(cacheWriteKey{}) != m.state && !IsMetadataRebuild(ctx) && m.recentlyDeleted(p) {
		m.state.hits.Add(1)
		return nil, errs.ObjectNotFound
	}
	db, openErr := metadataStore()
	epoch, stable := m.readEpoch(p, false)
	hint := false
	// Invalidate removes affected rows before the remote mutation. Verified
	// rows for unrelated objects remain readable while the mount is writing.
	if openErr == nil && !bypass {
		row, err := db.Get(ctx, m.namespace, p)
		if err == nil && row.Scope == policy.Path {
			version := row.Version
			if version == pc.BackupReadVersion && ctx.Value(s3ReadLookupKey{}) == true {
				version = 1
			}
			hint = version == pc.BackupPathHintVersion || version == pc.BackupReadVersion
			obj, err := m.codec.DecodePersistentObject(version, row.Data)
			if err == nil && obj != nil {
				obj = wrapObjName(m.storage, obj)
				if obj.GetName() == path.Base(p) && !model.ObjHasMask(obj, model.Temp) {
					m.state.hits.Add(1)
					return obj, nil
				}
			}
		} else if err != nil && !errors.Is(err, sql.ErrNoRows) && ctx.Err() == nil {
			log.WithError(err).Debug("read persistent metadata cache")
		}
	}
	m.state.misses.Add(1)
	if stable && !bypass && exactUploadLookup(ctx, m.storage) && ctx.Value(s3ReadLookupKey{}) == true && m.indexConfirmsAbsent(ctx, p) {
		return nil, errs.ObjectNotFound
	}

	obj, err, _ := metadataLookup.Do(fmt.Sprintf("%s/%d/%t/%t/%t/%t/%s", m.namespace, epoch, hint, bypass, exactUploadLookup(ctx, m.storage), ctx.Value(s3ReadLookupKey{}) == true, p), func() (model.Obj, error) {
		var obj model.Obj
		var err error
		if hint {
			obj, err = getUploadObject(WithS3ReadLookup(ctx), m.storage, p)
		} else {
			obj, err = m.remoteGet(ctx, p)
		}
		if err != nil || openErr != nil || !stable {
			return obj, err
		}
		if row, err := m.encode(p, policy.Path, obj); err == nil {
			m.state.mu.Lock()
			defer m.state.mu.Unlock()
			if m.state.unchanged(epoch, p, false) {
				if err := db.PutVerified(ctx, m.namespace, row, obj); err != nil {
					log.WithError(err).Debug("fill persistent metadata cache")
				}
			}
		}
		return obj, nil
	})
	return obj, err
}

// A cache-enabled S3 upload may resolve parents outside its policy. Keep all
// lookups for this mount on exact paths, including overwrite cleanup.
type uploadLookupKey struct{}
type s3ReadLookupKey struct{}

// WithS3ReadLookup permits read-only recovery when a driver's exact upload
// lookup cannot find a file. Writes keep their existing lookup semantics.
func WithS3ReadLookup(ctx context.Context) context.Context {
	return context.WithValue(ctx, s3ReadLookupKey{}, true)
}

// PendingUploadMetadata identifies an already completed write whose details
// are not visible yet. Only a lookup of that same ID may publish its metadata.
type PendingUploadMetadata struct{ ID string }

func (*PendingUploadMetadata) Error() string { return "upload completed; metadata unavailable" }

type uploadPathGetter interface {
	SupportsExactUploadLookup() bool
	GetUploadObject(context.Context, string) (model.Obj, error)
}

func getPutDestination(ctx context.Context, storage driver.Driver, p string) (model.Obj, error) {
	if exactUploadLookup(ctx, storage) {
		if m := metadataFor(storage); m != nil {
			// An accepted async delete can still occupy the remote name.
			if storage.Config().AsyncDelete && m.recentlyDeleted(p) {
				return getUploadObject(ctx, storage, p)
			}
			if m.uploadedUUIDAbsent(ctx, p) {
				return nil, nil
			}
		}
	}
	return GetUnwrap(ctx, storage, p)
}

// Only UUID uploads may skip destination resolution.
func (m *metadataMount) uploadedUUIDAbsent(ctx context.Context, p string) bool {
	name := path.Base(p)
	if (len(name) != 32 && len(name) != 36) || uuid.Validate(name) != nil {
		return false
	}
	return m.indexConfirmsAbsent(ctx, p)
}

func (m *metadataMount) indexConfirmsAbsent(ctx context.Context, p string) bool {
	d, ok := m.storage.(interface{ CanUseListingForUpload(string) bool })
	if !ok || !d.CanUseListingForUpload(p) {
		return false
	}
	policy, ok := m.listPolicy(path.Dir(p))
	if !ok {
		return false
	}
	db, err := metadataStore()
	if err != nil {
		return false
	}
	absent, err := db.MissingUploadTarget(ctx, m.namespace, policy.Path, p)
	return err == nil && absent
}

func CacheRequiresObservedWrite(storage driver.Driver, p string) bool {
	m := metadataFor(storage)
	if m == nil {
		return false
	}
	rule := pc.Match(m.policies, p)
	return rule.Metadata || rule.Content
}

func S3ObjectContext(ctx context.Context, dir, name string) context.Context {
	dir = utils.FixAndCleanPath(dir)
	mounts := getStoragesByPath(dir)
	if len(mounts) != 1 {
		return ctx
	}
	storage := mounts[0]
	actual := utils.FixAndCleanPath(strings.TrimPrefix(dir, utils.GetActualMountPath(storage.GetStorage().MountPath)))
	getter, ok := storage.(uploadPathGetter)
	if !ok || !getter.SupportsExactUploadLookup() {
		return ctx
	}
	m := metadataFor(storage)
	if m == nil || !pc.Match(m.policies, path.Join(actual, name)).Metadata {
		return ctx
	}
	ctx = context.WithValue(ctx, conf.SkipHookKey, struct{}{})
	return context.WithValue(ctx, uploadLookupKey{}, storage.GetStorage().ID)
}

// IsIndexedS3Lookup reports whether this request needs an exact upload result.
func IsIndexedS3Lookup(ctx context.Context, storage driver.Driver) bool {
	return exactUploadLookup(ctx, storage)
}

func exactUploadLookup(ctx context.Context, storage driver.Driver) bool {
	id, ok := ctx.Value(uploadLookupKey{}).(uint)
	return ok && id == storage.GetStorage().ID
}

func getUploadObject(ctx context.Context, storage driver.Driver, p string) (model.Obj, error) {
	getter, ok := storage.(uploadPathGetter)
	if !ok {
		return nil, errors.New("storage changed during upload lookup")
	}
	obj, err := getter.GetUploadObject(ctx, p)
	if ctx.Value(s3ReadLookupKey{}) == true && errs.IsObjectNotFound(err) {
		if finder, ok := storage.(interface {
			FindMissingReadObject(context.Context, string) (model.Obj, error)
		}); ok {
			obj, err = finder.FindMissingReadObject(ctx, p)
		}
	}
	if err != nil {
		return nil, err
	}
	return wrapObjName(storage, obj), nil
}

func (m *metadataMount) remoteGet(ctx context.Context, p string) (model.Obj, error) {
	if exactUploadLookup(ctx, m.storage) {
		return getUploadObject(ctx, m.storage, p)
	}
	if getter, ok := m.storage.(driver.Getter); ok {
		obj, err := getter.Get(ctx, p)
		if err == nil || (!errs.IsNotSupportError(err) && !errs.IsNotImplementError(err)) {
			return obj, err
		}
	}
	parent, err := GetUnwrap(ctx, m.storage, path.Dir(p))
	if err != nil {
		return nil, err
	}
	if !parent.IsDir() {
		return nil, errs.ObjectNotFound
	}
	var found model.Obj
	err = m.readPages(ctx, parent, func(objects []model.Obj) (bool, error) {
		for _, obj := range objects {
			if obj.GetName() == path.Base(p) && !model.ObjHasMask(obj, model.Temp) {
				found = obj
				return true, nil
			}
		}
		return false, nil
	})
	if err != nil {
		return nil, err
	}
	if found == nil {
		return nil, errs.ObjectNotFound
	}
	return found, nil
}

type cacheWriteKey struct{}

// Reserve overlapping source and destination paths under the maintenance barrier.
// Recursive operations in the same call (e.g. Put -> MakeDir) reuse the permit.
func cacheWrite(ctx context.Context, storage driver.Driver, paths ...string) (context.Context, func(), error) {
	m := metadataFor(storage)
	if m == nil || ctx.Value(cacheWriteKey{}) == m.state {
		return ctx, func() {}, nil
	}
	if !m.state.gate.TryRLock() {
		return ctx, func() {}, errCacheMaintenance
	}
	for i := range paths {
		paths[i] = utils.FixAndCleanPath(paths[i])
	}
	release, err := m.state.writes.Lock(ctx, paths...)
	if err != nil {
		m.state.gate.RUnlock()
		return ctx, func() {}, err
	}
	return context.WithValue(ctx, cacheWriteKey{}, m.state), func() {
		release()
		m.state.gate.RUnlock()
	}, nil
}

// Durably remove potentially stale rows before an ambiguous remote mutation.
// A crash between the remote call and recording its result leaves only misses.
func invalidateForWrite(ctx context.Context, storage driver.Driver, subtree bool, paths ...string) (func(), error) {
	finishWeb := invalidateWebLists(storage)
	m := metadataFor(storage)
	if m == nil {
		return finishWeb, nil
	}
	affected := false
	for _, p := range paths {
		affected = affected || m.intersects(p)
	}
	if !affected {
		return finishWeb, nil
	}
	m.state.mu.Lock()
	defer m.state.mu.Unlock()
	db, err := metadataStore()
	if err == nil {
		err = db.Invalidate(ctx, m.namespace, paths...)
	}
	if err != nil {
		finishWeb()
		return nil, fmt.Errorf("invalidate persistent cache before remote mutation: %w", err)
	}
	for _, p := range paths {
		m.forgetDeleted(p, subtree)
	}
	m.state.note(paths)
	if m.state.active == nil {
		m.state.active = make(map[string]int)
	}
	for _, p := range paths {
		m.state.active[p]++
	}
	return func() {
		finishWeb()
		m.state.mu.Lock()
		m.state.note(paths)
		for _, p := range paths {
			m.state.active[p]--
			if m.state.active[p] == 0 {
				delete(m.state.active, p)
			}
		}
		m.state.mu.Unlock()
	}, nil
}

func cacheWriteResult(ctx context.Context, storage driver.Driver, p string, obj model.Obj) {
	m := metadataFor(storage)
	if m == nil || m.codec == nil || obj == nil {
		return
	}
	policy, ok := pc.Resolve(m.policies, p)
	if !ok {
		return
	}
	row, err := m.encode(p, policy.Path, wrapObjName(storage, obj))
	if err != nil {
		return
	}
	if db, err := metadataStore(); err == nil {
		if err := db.PutVerified(ctx, m.namespace, row, obj); err != nil {
			log.WithError(err).Warn("store persistent metadata mutation result")
		}
	}
}

func (m *metadataMount) link(ctx context.Context, p string, policy pc.Policy, args model.LinkArgs) (*model.Link, model.Obj, error) {
	bypass := false
	for attempt := 0; attempt < 2; attempt++ {
		epoch, stable := m.readEpoch(p, false)
		obj, err := m.get(ctx, p, policy, bypass)
		if err != nil {
			return nil, nil, err
		}
		if obj.IsDir() {
			return nil, nil, errs.NotFile
		}
		obj = model.UnwrapObjName(obj)
		link, err := m.storage.Link(ctx, obj, args)
		if err == nil {
			ol, err := admitLink(link, obj)
			if err != nil {
				return nil, nil, err
			}
			if !ol.acquire() {
				_ = link.Close()
				return nil, nil, errors.New("download link expired before use")
			}
			return link, obj, nil
		}
		if attempt != 0 || !errs.IsObjectNotFound(err) {
			return nil, nil, err
		}
		m.state.mu.Lock()
		if !stable || !m.state.unchanged(epoch, p, false) {
			m.state.mu.Unlock()
			continue
		}
		bypass = true
		m.state.note([]string{p})
		if db, openErr := metadataStore(); openErr == nil {
			if err := db.Invalidate(ctx, m.namespace, p); err != nil {
				log.WithError(err).Warn("invalidate stale persistent object")
			}
		}
		m.state.mu.Unlock()
	}
	return nil, nil, errs.ObjectNotFound
}

func (m *metadataMount) intersects(p string) bool {
	policy := pc.Match(m.policies, p)
	if (policy.Metadata && m.codec != nil) || (policy.Content && m.content != nil) {
		return true
	}
	for _, policy := range m.policies {
		if ((policy.Metadata && m.codec != nil) || (policy.Content && m.content != nil)) && pc.Within(p, policy.Path) {
			return true
		}
	}
	return false
}

type cacheChange struct {
	epoch uint64
	paths []string
}

// Under mu, retain a bounded history for checking remote results before publication.
// A global maintenance change or expired history conservatively rejects the fill.
func (s *cacheMount) note(paths []string) {
	s.epoch++
	s.history[s.epoch%uint64(len(s.history))] = cacheChange{s.epoch, paths}
}

func overlapsRead(change, p string, directory bool) bool {
	return pc.Within(change, p) || (directory && pc.Within(p, change))
}

func (s *cacheMount) stable(p string, directory bool) bool {
	for active := range s.active {
		if overlapsRead(active, p, directory) {
			return false
		}
	}
	return true
}

func (s *cacheMount) unchanged(epoch uint64, p string, directory bool) bool {
	if !s.stable(p, directory) || s.epoch-epoch > uint64(len(s.history)) {
		return false
	}
	for i := epoch + 1; i <= s.epoch; i++ {
		change := s.history[i%uint64(len(s.history))]
		if change.epoch != i {
			return false
		}
		for _, changed := range change.paths {
			if overlapsRead(changed, p, directory) {
				return false
			}
		}
	}
	return true
}

func (m *metadataMount) readEpoch(p string, directory bool) (uint64, bool) {
	m.state.mu.Lock()
	defer m.state.mu.Unlock()
	return m.state.epoch, m.state.stable(p, directory)
}

func (m *metadataMount) recordList(ctx context.Context, p string, dir model.Obj, objects []model.Obj, refresh bool, epoch uint64) {
	db, err := metadataStore()
	if err != nil {
		return
	}
	var rows []pc.Row
	appendRow := func(p string, obj model.Obj) {
		if policy, ok := pc.Resolve(m.policies, p); ok && m.codec != nil {
			if row, err := m.encode(p, policy.Path, obj); err == nil {
				rows = append(rows, row)
			}
		}
	}
	if refresh && p != "/" {
		appendRow(p, wrapObjName(m.storage, dir))
	}
	seen := make(map[string]bool)
	for _, obj := range objects {
		name := obj.GetName()
		if !validCacheName(name) || seen[name] {
			return
		}
		seen[name] = true
		appendRow(path.Join(p, name), obj)
	}
	refreshPath := ""
	if refresh {
		refreshPath = p
	} else if len(rows) == 0 {
		return
	}
	m.state.mu.Lock()
	defer m.state.mu.Unlock()
	if !m.state.unchanged(epoch, p, true) {
		return
	}
	if err := db.RecordList(ctx, m.namespace, refreshPath, rows); err != nil {
		log.WithError(err).Warn("record verified persistent directory listing")
	} else if refresh {
		m.forgetDeleted(p, true)
		m.state.note([]string{p})
	}
}

func (m *metadataMount) markRefreshFailed(ctx context.Context, p string, epoch uint64) {
	if ctx.Err() != nil {
		return
	}
	db, err := metadataStore()
	if err != nil {
		return
	}
	m.state.mu.Lock()
	defer m.state.mu.Unlock()
	if m.state.unchanged(epoch, p, true) {
		if err := db.ForgetListing(ctx, m.namespace, p); err != nil {
			log.WithError(err).Warn("invalidate S3 directory listing")
		}
		if err := db.MarkDirty(ctx, m.namespace, p); err != nil {
			log.WithError(err).Debug("record failed persistent directory refresh")
		}
	}
}
