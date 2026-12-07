package persistentcache

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"
)

type ContentKey struct {
	Digest, Namespace, Path, Scope string
	Size                           int64
}

type ContentStats struct {
	Bytes     int64  `json:"bytes"`
	Reserved  int64  `json:"reserved"`
	MaxBytes  int64  `json:"max_bytes"`
	Hits      uint64 `json:"hits"`
	Misses    uint64 `json:"misses"`
	Evictions uint64 `json:"evictions"`
}

type Pool struct {
	store                   *Store
	root                    string
	maxBytes                int64
	mu                      sync.Mutex
	used, reserved          int64
	sweeping                bool
	revision                uint64
	pinned                  map[string]int
	filling                 map[string]bool
	hits, misses, evictions atomic.Uint64
}

func OpenPool(ctx context.Context, store *Store, root string, maxBytes int64) (*Pool, error) {
	if maxBytes < 0 || maxBytes > 1<<40 {
		return nil, errors.New("content cache capacity must be between 0 and 1 TiB")
	}
	for _, dir := range []string{root, filepath.Join(root, "tmp")} {
		if err := os.MkdirAll(dir, 0700); err != nil {
			return nil, err
		}
		if err := os.Chmod(dir, 0700); err != nil {
			return nil, err
		}
	}
	p := &Pool{store: store, root: root, maxBytes: maxBytes, pinned: make(map[string]int), filling: make(map[string]bool)}
	if err := p.reconcile(ctx); err != nil {
		return nil, err
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.evict(ctx, 0); err != nil {
		return nil, err
	}
	return p, nil
}

func (p *Pool) Resize(ctx context.Context, maxBytes int64) error {
	if maxBytes < 0 || maxBytes > 1<<40 {
		return errors.New("content cache capacity must be between 0 and 1 TiB")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.maxBytes = maxBytes
	p.revision++
	return p.evict(ctx, 0)
}

func (p *Pool) Stats() ContentStats {
	p.mu.Lock()
	defer p.mu.Unlock()
	return ContentStats{p.used, p.reserved, p.maxBytes, p.hits.Load(), p.misses.Load(), p.evictions.Load()}
}

func (p *Pool) filename(digest string) string {
	return filepath.Join(p.root, digest[:2], digest)
}

func validDigest(digest string) bool {
	if len(digest) != 64 {
		return false
	}
	for _, c := range digest {
		if !(c >= '0' && c <= '9') && !(c >= 'a' && c <= 'f') {
			return false
		}
	}
	return true
}

func (p *Pool) reconcile(ctx context.Context) error {
	rows, err := p.store.db.QueryContext(ctx, "SELECT digest,size FROM content_objects WHERE valid=1")
	if err != nil {
		return err
	}
	expected := make(map[string]int64)
	for rows.Next() {
		var digest string
		var size int64
		if err := rows.Scan(&digest, &size); err != nil {
			rows.Close()
			return err
		}
		expected[digest] = size
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	err = filepath.WalkDir(p.root, func(name string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		digest := entry.Name()
		size, ok := expected[digest]
		if ok && validDigest(digest) && name == p.filename(digest) && entry.Type().IsRegular() {
			info, err := entry.Info()
			if err != nil {
				return err
			}
			if info.Size() == size && size > 0 {
				p.used += size
				delete(expected, digest)
				return nil
			}
		}
		return os.Remove(name)
	})
	if err != nil {
		return err
	}
	// No readers survive a restart. Files from invalid rows have been removed.
	if _, err := p.store.db.ExecContext(ctx, "DELETE FROM content_objects WHERE valid=0"); err != nil {
		return err
	}
	for digest := range expected {
		if _, err := p.store.db.ExecContext(ctx, "DELETE FROM content_objects WHERE digest=?", digest); err != nil {
			return err
		}
	}
	return nil
}

type OpenContent struct {
	*os.File
	pool   *Pool
	digest string
	once   sync.Once
}

func (f *OpenContent) Close() (err error) {
	f.once.Do(func() {
		err = f.File.Close()
		f.pool.mu.Lock()
		defer f.pool.mu.Unlock()
		if f.pool.pinned[f.digest] == 1 {
			delete(f.pool.pinned, f.digest)
			var size int64
			if f.pool.store.db.QueryRow("SELECT size FROM content_objects WHERE digest=? AND valid=0", f.digest).Scan(&size) == nil {
				_ = f.pool.remove(context.Background(), f.digest, size)
			} else if f.pool.used+f.pool.reserved > f.pool.maxBytes {
				_ = f.pool.evict(context.Background(), 0)
			}
		} else {
			f.pool.pinned[f.digest]--
		}
	})
	return err
}

func (p *Pool) Open(ctx context.Context, key ContentKey) *OpenContent {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.maxBytes == 0 || !validDigest(key.Digest) {
		return nil
	}
	var accessed int64
	err := p.store.db.QueryRowContext(ctx, "SELECT accessed FROM content_objects WHERE digest=? AND namespace=? AND path=? AND size=? AND valid=1", key.Digest, key.Namespace, key.Path, key.Size).Scan(&accessed)
	if err != nil {
		p.misses.Add(1)
		return nil
	}
	file, err := os.Open(p.filename(key.Digest))
	if err != nil {
		p.misses.Add(1)
		return nil
	}
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() != key.Size {
		file.Close()
		p.misses.Add(1)
		return nil
	}
	if now := time.Now().UnixNano(); now-accessed > int64(time.Second) {
		_, _ = p.store.db.ExecContext(ctx, "UPDATE content_objects SET accessed=? WHERE digest=?", now, key.Digest)
	}
	p.pinned[key.Digest]++
	p.hits.Add(1)
	return &OpenContent{File: file, pool: p, digest: key.Digest}
}

// The caller holds mu. Limit foreground unlink work; one worker per pool
// finishes trimming between batches so hits and reservations can interleave.
const evictionBatch = 16

func (p *Pool) evict(ctx context.Context, incoming int64) error {
	if p.used+p.reserved+incoming <= p.maxBytes*95/100 {
		return nil
	}
	target := max(int64(0), p.maxBytes*85/100-incoming)
	removed, err := p.evictBatch(ctx, target)
	if err == nil && removed == evictionBatch && p.used+p.reserved > target && !p.sweeping {
		p.sweeping = true
		headroom := int64(0)
		if p.used+p.reserved+incoming > p.maxBytes {
			headroom = incoming
		}
		go p.trim(headroom)
	}
	return err
}

func (p *Pool) trim(headroom int64) {
	for {
		p.mu.Lock()
		target := max(int64(0), p.maxBytes*85/100-headroom)
		count, err := p.evictBatch(context.Background(), target)
		done := err != nil || count < evictionBatch || p.used+p.reserved <= target
		if done {
			p.sweeping = false
		}
		p.mu.Unlock()
		if done {
			return
		}
	}
}

func (p *Pool) evictBatch(ctx context.Context, target int64) (int, error) {
	if p.used+p.reserved <= target {
		return 0, nil
	}
	rows, err := p.store.db.QueryContext(ctx, "SELECT digest,size FROM content_objects ORDER BY valid ASC,accessed ASC")
	if err != nil {
		return 0, err
	}
	type candidate struct {
		digest string
		size   int64
	}
	var candidates []candidate
	var planned int64
	for rows.Next() {
		var item candidate
		if err := rows.Scan(&item.digest, &item.size); err != nil {
			rows.Close()
			return 0, err
		}
		if validDigest(item.digest) && p.pinned[item.digest] == 0 && !p.filling[item.digest] {
			candidates = append(candidates, item)
			planned += item.size
			if len(candidates) == evictionBatch || p.used+p.reserved-planned <= target {
				break
			}
		}
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return 0, err
	}
	if len(candidates) == 0 {
		return 0, nil
	}
	// Charge removed files until the batch commits. On rollback the next pass
	// can reconcile already unlinked files just like a missing cache file.
	tx, err := p.store.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	stmt, err := tx.PrepareContext(ctx, "DELETE FROM content_objects WHERE digest=?")
	if err != nil {
		return 0, err
	}
	defer stmt.Close()
	for _, item := range candidates {
		if err := os.Remove(p.filename(item.digest)); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return 0, err
		}
		if _, err := stmt.ExecContext(ctx, item.digest); err != nil {
			return 0, err
		}
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	p.used -= planned
	p.evictions.Add(uint64(len(candidates)))
	return len(candidates), nil
}

func (p *Pool) remove(ctx context.Context, digest string, size int64) error {
	if err := os.Remove(p.filename(digest)); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	if _, err := p.store.db.ExecContext(ctx, "DELETE FROM content_objects WHERE digest=?", digest); err != nil {
		return err
	}
	p.used -= size
	return nil
}

type Fill struct {
	mu       sync.Mutex
	revision uint64
	pool     *Pool
	file     *os.File
	key      ContentKey
	written  int64
	failed   bool
	done     bool
}

func (p *Pool) Reserve(ctx context.Context, key ContentKey) *Fill {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !validDigest(key.Digest) || key.Size <= 0 || key.Size > p.maxBytes || p.filling[key.Digest] || p.pinned[key.Digest] != 0 {
		return nil
	}
	var previousSize int64
	var valid bool
	err := p.store.db.QueryRowContext(ctx, "SELECT size,valid FROM content_objects WHERE digest=?", key.Digest).Scan(&previousSize, &valid)
	if err == nil {
		info, statErr := os.Stat(p.filename(key.Digest))
		if (valid && statErr == nil && info.Size() == previousSize) || p.remove(ctx, key.Digest, previousSize) != nil {
			return nil
		}
	} else if !errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err := p.evict(ctx, key.Size); err != nil || p.used+p.reserved+key.Size > p.maxBytes {
		return nil
	}
	file, err := os.CreateTemp(filepath.Join(p.root, "tmp"), "fill-*")
	if err != nil {
		return nil
	}
	p.reserved += key.Size
	p.filling[key.Digest] = true
	return &Fill{pool: p, file: file, key: key, revision: p.revision}
}

func (f *Fill) Write(data []byte) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.done || f.failed || int64(len(data)) > f.key.Size-f.written {
		f.failed = true
		return 0, io.ErrShortWrite
	}
	n, err := f.file.Write(data)
	f.written += int64(n)
	f.failed = err != nil || n != len(data)
	return n, err
}

func (f *Fill) Finish(ctx context.Context, publish bool) {
	f.FinishGuarded(ctx, publish, nil)
}

// lockValid acquires the mount publication lock after syncing the file. The
// returned unlock keeps version validation atomic with publishing the row.
func (f *Fill) FinishGuarded(ctx context.Context, publish bool, lockValid func() (bool, func())) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.done {
		return
	}
	f.done = true
	p := f.pool
	name := f.file.Name()
	ok := publish && !f.failed && f.written == f.key.Size && ctx.Err() == nil
	if ok {
		ok = f.file.Sync() == nil
	}
	ok = f.file.Close() == nil && ok
	if ok && lockValid != nil {
		valid, unlock := lockValid()
		defer unlock()
		ok = valid
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	defer delete(p.filling, f.key.Digest)
	final := p.filename(f.key.Digest)
	if ok && f.revision == p.revision && os.MkdirAll(filepath.Dir(final), 0700) == nil && os.Rename(name, final) == nil {
		name = final
		_, err := p.store.db.ExecContext(ctx, "INSERT INTO content_objects VALUES(?,?,?,?,?,?,1)",
			f.key.Digest, f.key.Namespace, f.key.Path, f.key.Scope, f.key.Size, time.Now().UnixNano())
		if err == nil {
			p.used += f.key.Size
			p.reserved -= f.key.Size
			return
		}
	}
	if err := os.Remove(name); err == nil || errors.Is(err, fs.ErrNotExist) {
		p.reserved -= f.key.Size
	}
}

func (p *Pool) Clear(ctx context.Context, namespace, root string) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.revision++
	switch {
	case namespace == "":
		if _, err := p.store.db.ExecContext(ctx, "UPDATE content_objects SET valid=0"); err != nil {
			return err
		}
	case root == "/":
		if _, err := p.store.db.ExecContext(ctx, "UPDATE content_objects SET valid=0 WHERE namespace=?", namespace); err != nil {
			return err
		}
	default:
		if _, err := p.store.db.ExecContext(ctx, "UPDATE content_objects SET valid=0 WHERE namespace=? AND (path=? OR (path>=? AND path<?))", namespace, root, root+"/", root+"0"); err != nil {
			return err
		}
	}
	rows, err := p.store.db.QueryContext(ctx, "SELECT digest,size FROM content_objects WHERE valid=0")
	if err != nil {
		return err
	}
	unpinned := make(map[string]int64)
	for rows.Next() {
		var digest string
		var size int64
		if err := rows.Scan(&digest, &size); err != nil {
			rows.Close()
			return err
		}
		if validDigest(digest) && p.pinned[digest] == 0 && !p.filling[digest] {
			unpinned[digest] = size
		}
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	for digest, size := range unpinned {
		if err := p.remove(ctx, digest, size); err != nil {
			return fmt.Errorf("remove invalid cached content: %w", err)
		}
	}
	return nil
}
