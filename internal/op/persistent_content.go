package op

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path"
	"path/filepath"
	"strconv"
	"sync"

	"github.com/OpenListTeam/OpenList/v4/internal/conf"
	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"github.com/OpenListTeam/OpenList/v4/internal/errs"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	pc "github.com/OpenListTeam/OpenList/v4/internal/persistentcache"
	"github.com/OpenListTeam/OpenList/v4/internal/stream"
	"github.com/OpenListTeam/OpenList/v4/pkg/http_range"
	"github.com/OpenListTeam/OpenList/v4/pkg/utils"
	log "github.com/sirupsen/logrus"
)

const contentCapacitySetting = "persistent_content_cache_max_bytes"

var contentSettingsMu sync.Mutex

var contentPool = sync.OnceValues(func() (*pc.Pool, error) {
	maxBytes := conf.Conf.ContentCacheMaxBytes
	if item, err := GetSettingItemByKey(contentCapacitySetting); err == nil {
		value, parseErr := strconv.ParseInt(item.Value, 10, 64)
		if parseErr == nil && value >= 0 && value <= 1<<40 {
			maxBytes = value
		}
	}
	db, err := metadataStore()
	if err != nil {
		return nil, err
	}
	pool, err := pc.OpenPool(context.Background(), db, filepath.Join(conf.DataDir, "persistent-cache", "content"), maxBytes)
	if err != nil {
		log.WithError(err).Error("open persistent content cache")
	}
	return pool, err
})

func (m *metadataMount) contentKey(p string, policy pc.Policy, obj model.Obj) pc.ContentKey {
	tuple, _ := json.Marshal([]any{m.namespace, p, obj.GetID(), obj.GetSize(), obj.ModTime().UnixNano(), obj.GetHash().Export()})
	return pc.ContentKey{Digest: fmt.Sprintf("%x", sha256.Sum256(tuple)), Namespace: m.namespace, Path: p, Scope: policy.Path, Size: obj.GetSize()}
}

// A stable locator and usable version evidence are required to retain bytes.
func (m *metadataMount) stagedContentDigest(row pc.Row) string {
	policy := pc.Match(m.policies, row.Path)
	if !policy.Content || m.content == nil || row.Version <= 0 {
		return ""
	}
	obj, err := m.codec.DecodePersistentObject(row.Version, row.Data)
	if err != nil || obj == nil || obj.IsDir() || obj.GetID() == "" || wrapObjName(m.storage, obj).GetName() != path.Base(row.Path) {
		return ""
	}
	if obj.ModTime().UnixMilli() <= 0 && len(obj.GetHash().Export()) == 0 {
		return ""
	}
	if !cacheableContentSize(policy, obj.GetSize()) || !m.content.CacheRawContent(obj, model.LinkArgs{NativeRange: true}) {
		return ""
	}
	return m.contentKey(row.Path, policy, obj).Digest
}

func cacheableContentSize(policy pc.Policy, size int64) bool {
	limit := policy.MaxObjectBytes
	if limit == 0 {
		limit = 512 << 10
	}
	return size > 0 && size <= limit
}

// ProxyLink is called only after the protocol authorizes a native proxy read.
// Link remains the entry point for redirects, transformed content and API links.
func ProxyLink(ctx context.Context, storage driver.Driver, p string, args model.LinkArgs) (*model.Link, model.Obj, error) {
	p = utils.FixAndCleanPath(p)
	m := metadataFor(storage)
	if m == nil || m.content == nil || args.Redirect || args.Type != "" {
		return Link(ctx, storage, p, args)
	}
	policy := pc.Match(m.policies, p)
	if !policy.Content {
		return Link(ctx, storage, p, args)
	}
	pool, err := contentPool()
	if err != nil {
		return Link(ctx, storage, p, args)
	}
	epoch, stable := m.readEpoch(p, false)
	if !stable {
		return Link(ctx, storage, p, args)
	}
	obj, err := GetUnwrap(ctx, storage, p)
	if err != nil {
		return nil, nil, err
	}
	if obj.IsDir() {
		return nil, nil, errs.NotFile
	}
	if !cacheableContentSize(policy, obj.GetSize()) || !m.content.CacheRawContent(obj, args) {
		return Link(ctx, storage, p, args)
	}
	key := m.contentKey(p, policy, obj)
	m.state.mu.Lock()
	var cached *pc.OpenContent
	if m.state.unchanged(epoch, p, false) {
		cached = pool.Open(ctx, key)
	}
	m.state.mu.Unlock()
	if cached != nil {
		link := &model.Link{ContentLength: key.Size, RangeReader: stream.RangeReaderFunc(func(ctx context.Context, r http_range.Range) (io.ReadCloser, error) {
			if r.Start < 0 || r.Start > key.Size {
				return nil, errors.New("invalid cached byte range")
			}
			length := key.Size - r.Start
			if r.Length >= 0 {
				length = min(length, r.Length)
			}
			var reader io.Reader = io.NewSectionReader(cached, r.Start, length)
			if stream.ServerDownloadLimit != nil {
				reader = &stream.RateLimitReader{Reader: reader, Limiter: stream.ServerDownloadLimit, Ctx: ctx}
			}
			return io.NopCloser(reader), nil
		})}
		link.SyncClosers.Add(cached)
		return link, obj, nil
	}
	link, linkedObj, err := Link(ctx, storage, p, args)
	if err != nil {
		return nil, nil, err
	}
	if (!args.NativeRange && link.RangeReader == nil && link.Concurrency <= 0 && link.PartSize <= 0) ||
		(link.ContentLength > 0 && link.ContentLength != key.Size) ||
		link.Header.Get("Content-Type") != "" ||
		args.Header.Get("Range") != "" ||
		m.contentKey(p, policy, linkedObj).Digest != key.Digest {
		return link, linkedObj, nil
	}
	source, err := stream.GetRangeReaderFromLink(key.Size, link)
	if err != nil {
		return link, linkedObj, nil
	}
	wrapped := &model.Link{
		Header: link.Header, ContentLength: key.Size, RequireReference: link.RequireReference,
		SyncClosers: utils.NewSyncClosers(link),
		RangeReader: stream.RangeReaderFunc(func(ctx context.Context, r http_range.Range) (io.ReadCloser, error) {
			if link.RangeReader == nil {
				headers := args.Header.Clone()
				if headers == nil {
					headers = make(http.Header)
				}
				if r.Start == 0 && r.Length < 0 {
					headers.Set("Accept-Encoding", "identity")
				}
				ctx = context.WithValue(ctx, conf.RequestHeaderKey, headers)
			}
			reader, err := source.RangeRead(ctx, r)
			if err != nil || r.Start != 0 || r.Length >= 0 {
				return reader, err
			}
			// A concurrent mutation is checked again when publishing the fill.
			fill := pool.Reserve(ctx, key)
			if fill == nil {
				return reader, nil
			}
			return &contentFillReader{
				buffered: bufio.NewReader(reader), origin: reader, fill: fill, size: key.Size,
				complete: func(publish bool) {
					fill.FinishGuarded(ctx, publish, func() (bool, func()) {
						m.state.mu.Lock()
						return m.state.unchanged(epoch, p, false), m.state.mu.Unlock
					})
				},
			}, nil
		}),
	}
	return wrapped, linkedObj, nil
}

type contentFillReader struct {
	buffered   *bufio.Reader
	origin     io.ReadCloser
	fill       *pc.Fill
	size, seen int64
	complete   func(bool)
	once       sync.Once
}

func (r *contentFillReader) Read(buf []byte) (int, error) {
	n, err := r.buffered.Read(buf)
	if n > 0 {
		r.seen += int64(n)
		if _, writeErr := r.fill.Write(buf[:n]); writeErr != nil {
			r.once.Do(func() { r.complete(false) })
		}
	}
	switch {
	case err == io.EOF:
		r.once.Do(func() { r.complete(r.seen == r.size) })
	case err != nil || r.seen > r.size:
		r.once.Do(func() { r.complete(false) })
	case r.seen == r.size && n > 0:
		// ServeHTTP may stop after exactly Content-Length bytes, so verify the
		// end of the source without consuming any excess response byte.
		_, tailErr := r.buffered.Peek(1)
		r.once.Do(func() { r.complete(tailErr == io.EOF) })
	}
	return n, err
}

func (r *contentFillReader) Close() error {
	r.once.Do(func() { r.complete(false) })
	return r.origin.Close()
}

func cacheUploadResult(ctx context.Context, storage driver.Driver, p string, obj model.Obj, upload model.FileStreamer) {
	if obj == nil || obj.IsDir() || model.ObjHasMask(obj, model.Temp) {
		return
	}
	m := metadataFor(storage)
	if m == nil || m.content == nil {
		return
	}
	policy := pc.Match(m.policies, p)
	if !policy.Content || !policy.CacheOnUpload || !cacheableContentSize(policy, obj.GetSize()) ||
		!m.content.CacheRawContent(model.UnwrapObjName(obj), model.LinkArgs{NativeRange: true}) {
		return
	}
	file := upload.GetFile()
	if file == nil {
		return
	}
	pool, err := contentPool()
	if err != nil {
		return
	}
	key := m.contentKey(p, policy, obj)
	fill := pool.Reserve(ctx, key)
	if fill == nil {
		return
	}
	n, err := io.Copy(fill, io.NewSectionReader(file, 0, key.Size+1))
	fill.Finish(ctx, err == nil && n == key.Size)
}

func PersistentContentStatus() (pc.ContentStats, error) {
	pool, err := contentPool()
	if err != nil {
		return pc.ContentStats{}, err
	}
	return pool.Stats(), nil
}

func SetPersistentContentCapacity(ctx context.Context, maxBytes int64) (pc.ContentStats, error) {
	if maxBytes < 0 || maxBytes > 1<<40 {
		return pc.ContentStats{}, errors.New("content cache capacity must be between 0 and 1 TiB")
	}
	contentSettingsMu.Lock()
	defer contentSettingsMu.Unlock()
	pool, err := contentPool()
	if err != nil {
		return pc.ContentStats{}, err
	}
	if err := SaveSettingItem(&model.SettingItem{Key: contentCapacitySetting, Value: strconv.FormatInt(maxBytes, 10), Type: conf.TypeNumber, Flag: model.PRIVATE}); err != nil {
		return pc.ContentStats{}, err
	}
	err = pool.Resize(ctx, maxBytes)
	return pool.Stats(), err
}

func ClearPersistentContent(ctx context.Context, storage driver.Driver, scope string) error {
	pool, err := contentPool()
	if err != nil {
		return err
	}
	if storage == nil && scope == "" {
		return pool.Clear(ctx, "", "")
	}
	m := metadataFor(storage)
	if m == nil || m.content == nil {
		return errors.New("storage has no supported content cache policy")
	}
	if scope == "" || utils.FixAndCleanPath(scope) != scope {
		return errors.New("canonical scope is required")
	}
	if !m.state.gate.TryLock() {
		return errCacheMaintenance
	}
	defer m.state.gate.Unlock()
	m.state.mu.Lock()
	defer m.state.mu.Unlock()
	m.state.epoch++
	return pool.Clear(ctx, m.namespace, scope)
}
