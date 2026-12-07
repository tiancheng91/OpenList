package persistentcache

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestContentPoolRestartEvictionAndClear(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	root := filepath.Join(dir, "content")
	db, err := Open(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	pool, err := OpenPool(ctx, db, root, 100)
	if err != nil {
		t.Fatal(err)
	}
	key := func(p string, size int64) ContentKey {
		return ContentKey{Digest: fmt.Sprintf("%x", sha256.Sum256([]byte(p))), Namespace: "mount", Path: p, Scope: "/", Size: size}
	}
	finish := func(k ContentKey) {
		t.Helper()
		fill := pool.Reserve(ctx, k)
		if fill == nil {
			t.Fatal("failed to reserve ", k.Path)
		}
		if _, err := fill.Write(make([]byte, k.Size)); err != nil {
			t.Fatal(err)
		}
		fill.Finish(ctx, true)
	}
	cold, hot, next := key("/cold", 35), key("/hot", 35), key("/next", 35)
	finish(cold)
	finish(hot)
	pinned := pool.Open(ctx, hot)
	if pinned == nil {
		t.Fatal("cannot pin hot item")
	}
	finish(next)
	if pool.Stats().Bytes != 70 || pool.Stats().Evictions != 1 || pool.Open(ctx, cold) != nil {
		t.Fatalf("incorrect LRU state: %+v", pool.Stats())
	}
	if _, err := io.ReadAll(pinned); err != nil {
		t.Fatal(err)
	}
	pinned.Close()
	fill := pool.Reserve(ctx, key("/canceled", 20))
	if fill == nil {
		t.Fatal("failed to reserve canceled fill")
	}
	if _, err := fill.Write([]byte("short")); err != nil {
		t.Fatal(err)
	}
	fill.Finish(ctx, true)
	if pool.Stats().Reserved != 0 || pool.Stats().Bytes != 70 {
		t.Fatalf("accepted an incomplete fill: %+v", pool.Stats())
	}
	if err := os.WriteFile(filepath.Join(root, "tmp", "abandoned"), []byte("orphan"), 0600); err != nil {
		t.Fatal(err)
	}
	db.Close()
	db, err = Open(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	pool, err = OpenPool(ctx, db, root, 100)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(root, "tmp", "abandoned")); !os.IsNotExist(err) {
		t.Fatalf("did not recover temp file on restart: %v", err)
	}
	reopened := pool.Open(ctx, next)
	if reopened == nil {
		t.Fatal("lost cache after restart")
	}
	reopened.Close()
	fill = pool.Reserve(ctx, key("/race", 10))
	if fill == nil {
		t.Fatal("failed to reserve racing fill")
	}
	if _, err := fill.Write(make([]byte, 10)); err != nil {
		t.Fatal(err)
	}
	if err := pool.Clear(ctx, "", ""); err != nil {
		t.Fatal(err)
	}
	fill.Finish(ctx, true)
	if stats := pool.Stats(); stats.Bytes != 0 || stats.Reserved != 0 {
		t.Fatalf("global clear allowed a previous fill to publish: %+v", stats)
	}
}

func TestContentPoolLRUTouchesAndBound(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	db, err := Open(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	pool, err := OpenPool(ctx, db, filepath.Join(dir, "content"), 100)
	if err != nil {
		t.Fatal(err)
	}
	keys := make([]ContentKey, 3)
	for i := range keys {
		p := fmt.Sprintf("/%d", i)
		keys[i] = ContentKey{Digest: fmt.Sprintf("%x", sha256.Sum256([]byte(p))), Namespace: "mount", Path: p, Scope: "/", Size: 40}
	}
	publish := func(key ContentKey) {
		t.Helper()
		f := pool.Reserve(ctx, key)
		if f == nil {
			t.Fatal("no reservation")
		}
		_, _ = f.Write(make([]byte, 40))
		f.Finish(ctx, true)
	}
	publish(keys[0])
	publish(keys[1])
	if _, err := db.db.ExecContext(ctx, "UPDATE content_objects SET accessed=?", time.Now().Add(-time.Minute).UnixNano()); err != nil {
		t.Fatal(err)
	}
	hot := pool.Open(ctx, keys[0])
	if hot == nil {
		t.Fatal("no hot cache hit")
	}
	hot.Close()
	publish(keys[2])
	if pool.Open(ctx, keys[1]) != nil {
		t.Fatal("cold file was not evicted")
	}
	for _, key := range []ContentKey{keys[0], keys[2]} {
		file := pool.Open(ctx, key)
		if file == nil {
			t.Fatal("evicted a recently accessed file")
		}
		defer file.Close()
	}
	newKey := keys[1]
	if fill := pool.Reserve(ctx, newKey); fill != nil {
		t.Fatal("accepted reservation with pinned files exceeding hard capacity")
	}
}

func TestContentPoolWatermarkAndRestartInvalidation(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	db, err := Open(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	root := filepath.Join(dir, "content")
	pool, err := OpenPool(ctx, db, root, 100)
	if err != nil {
		t.Fatal(err)
	}
	var last ContentKey
	for i, size := range []int64{5, 5, 80, 10} {
		path := fmt.Sprintf("/%d", i)
		last = ContentKey{Digest: fmt.Sprintf("%x", sha256.Sum256([]byte(path))), Namespace: "mount", Path: path, Scope: "/", Size: size}
		fill := pool.Reserve(ctx, last)
		if fill == nil {
			t.Fatal("failed to reserve", path)
		}
		if _, err := fill.Write(make([]byte, size)); err != nil {
			t.Fatal(err)
		}
		fill.Finish(ctx, true)
	}
	if used := pool.Stats().Bytes; used > 85 {
		t.Fatalf("post-fill usage %d exceeds low watermark", used)
	}
	if err := db.Invalidate(ctx, last.Namespace, last.Path); err != nil {
		t.Fatal(err)
	}
	pool, err = OpenPool(ctx, db, root, 100)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(pool.filename(last.Digest)); !os.IsNotExist(err) {
		t.Fatalf("invalid file survived restart: %v", err)
	}
}

func TestContentEvictionBatchesAfterResize(t *testing.T) {
	ctx := t.Context()
	db, err := Open(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	p, err := OpenPool(ctx, db, t.TempDir(), 1000)
	if err != nil {
		t.Fatal(err)
	}
	var last ContentKey
	for i := 0; i < evictionBatch*3; i++ {
		last = ContentKey{Digest: fmt.Sprintf("%x", sha256.Sum256([]byte(fmt.Sprint(i)))), Size: 1}
		f := p.Reserve(ctx, last)
		if f == nil {
			t.Fatal("reserve")
		}
		if _, err = f.Write([]byte{1}); err != nil {
			t.Fatal(err)
		}
		f.Finish(ctx, true)
	}
	pin := p.Open(ctx, last)
	if pin == nil {
		t.Fatal("pin")
	}
	if err := p.Resize(ctx, 0); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for p.Stats().Bytes != 1 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if s := p.Stats(); s.Bytes != 1 || s.MaxBytes != 0 {
		t.Fatal(s)
	}
	if err := pin.Close(); err != nil {
		t.Fatal(err)
	}
	if p.Stats().Bytes != 0 {
		t.Fatal(p.Stats())
	}
}

func TestStagedContentAcrossPublishAndRestore(t *testing.T) {
	for _, restore := range []bool{false, true} {
		t.Run(fmt.Sprint("restore=", restore), func(t *testing.T) {
			ctx := t.Context()
			db, err := Open(ctx, t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			p, err := OpenPool(ctx, db, t.TempDir(), 100)
			if err != nil {
				t.Fatal(err)
			}
			const ns = "mount"
			var entries []Row
			keys := map[string]ContentKey{}
			for _, path := range []string{"/keep", "/changed", "/deleted", "/hint"} {
				key := ContentKey{Digest: fmt.Sprintf("%x", sha256.Sum256([]byte(path))), Namespace: ns, Scope: "/", Path: path, Size: 1}
				keys[path] = key
				f := p.Reserve(ctx, key)
				if f == nil {
					t.Fatal(path)
				}
				if _, err := f.Write([]byte{42}); err != nil {
					t.Fatal(err)
				}
				f.Finish(ctx, true)
				row := Row{Path: path, Scope: "/", Version: 1, Data: []byte(key.Digest)}
				switch path {
				case "/changed":
					row.Data = []byte("new version")
				case "/deleted":
					continue
				case "/hint":
					row.Version = BackupPathHintVersion
				}
				entries = append(entries, row)
			}
			digest := func(row Row) string { return string(row.Data) }
			if restore {
				snap := Snapshot{Format: 1, Namespace: ns, Scope: "/", Date: "2026-12-07", Entries: entries}
				data, err := json.Marshal(snap)
				if err != nil {
					t.Fatal(err)
				}
				err = db.Restore(ctx, ns, "/", snap.Date, bytes.NewReader(data), digest)
				if err != nil {
					t.Fatal(err)
				}
			} else {
				if err := db.Stage(ctx, entries); err != nil {
					t.Fatal(err)
				}
				if err := db.PublishRecovery(ctx, ns, "/", true, digest); err != nil {
					t.Fatal(err)
				}
			}
			for path, key := range keys {
				opened := p.Open(ctx, key)
				if (opened != nil) != (path == "/keep") {
					t.Fatal(path)
				}
				if opened != nil {
					opened.Close()
				}
			}
		})
	}
}

func TestContentPublicationRechecksAfterSync(t *testing.T) {
	ctx := t.Context()
	db, err := Open(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	pool, err := OpenPool(ctx, db, t.TempDir(), 100)
	if err != nil {
		t.Fatal(err)
	}
	k := ContentKey{Digest: fmt.Sprintf("%x", sha256.Sum256([]byte("old"))), Size: 1}
	fill := pool.Reserve(ctx, k)
	if fill == nil {
		t.Fatal("reserve")
	}
	if _, err := fill.Write([]byte{1}); err != nil {
		t.Fatal(err)
	}
	unlocked := false
	fill.FinishGuarded(ctx, true, func() (bool, func()) {
		if _, err := fill.file.Stat(); !errors.Is(err, os.ErrClosed) {
			t.Fatalf("mount lock taken before close: %v", err)
		}
		return false, func() { unlocked = true }
	})
	if !unlocked || pool.Stats().Reserved != 0 || pool.Open(ctx, k) != nil {
		t.Fatal("published a superseded fill", pool.Stats())
	}
}
