package s3

import (
	"context"
	"encoding/json"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/OpenListTeam/OpenList/v4/internal/conf"
	"github.com/OpenListTeam/OpenList/v4/internal/db"
	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/internal/op"
	"github.com/OpenListTeam/gofakes3"
)

type shardLocal struct{ fixtureIndexedLocal }

func (d *shardLocal) Config() driver.Config {
	c := d.Local.Config()
	c.Name = "UUIDLayoutFixture"
	return c
}

func TestUUIDLayoutNames(t *testing.T) {
	for _, name := range []string{"ab112233445566778899aabbccddeeff.enc", "ab112233445566778899aabbccddeefg", "random"} {
		if uuidFile.MatchString(name) {
			t.Fatalf("unexpected UUID match %q", name)
		}
	}
	for _, key := range []string{"../outside", "album/chunks/ab/x", "./x", "album/../x", "album//x", "album\\chunks/x"} {
		if validLayoutKey(key) {
			t.Fatalf("unexpected logical key %q", key)
		}
	}
}

func TestVanishedShardDoesNotEmptyParentPage(t *testing.T) {
	for _, missing := range []string{"/album/chunks", "/album/chunks/ab"} {
		list := logicalList(func(_ context.Context, p string) ([]model.Obj, error) {
			switch p {
			case missing:
				return nil, gofakes3.ErrNoSuchKey
			case "/album":
				return []model.Obj{&model.Object{Name: "legacy"}, &model.Object{Name: "chunks", IsFolder: true}}, nil
			case "/album/chunks":
				return []model.Obj{&model.Object{Name: "ab", IsFolder: true}}, nil
			}
			t.Fatalf("unexpected path %s", p)
			return nil, nil
		})
		_, err := list(context.Background(), "/album")
		// ListBucket treats exactly ErrNoSuchKey as a successful empty prefix.
		if err != gofakes3.ErrSlowDown {
			t.Fatalf("%s disappearance would produce a successful listing: %v", missing, err)
		}
	}
}

func TestUUIDPhysicalLayout(t *testing.T) {
	ctx := context.Background()
	oldDir := conf.DataDir
	conf.DataDir = t.TempDir()
	defer func() { conf.DataDir = oldDir }()
	op.RegisterDriver(func() driver.Driver {
		return &shardLocal{fixtureIndexedLocal{unavailable: new(atomic.Bool), linkCalls: new(atomic.Int64), listCalls: new(atomic.Int64), exactCalls: new(atomic.Int64)}}
	})
	root := t.TempDir()
	add, _ := json.Marshal(map[string]any{"root_folder_path": root})
	mount := "/uuid-layout-fixture"
	id, err := op.CreateStorage(ctx, model.Storage{Driver: "UUIDLayoutFixture", MountPath: mount, Addition: string(add), PersistentCachePolicies: `[{"path":"/","recursive":true,"metadata":true}]`})
	if err != nil {
		t.Fatal(err)
	}
	defer op.DeleteStorageById(ctx, id)
	b := Bucket{Name: "test", Path: mount}
	prev, prevErr := op.GetSettingItemByKey(conf.S3Buckets)
	defer func() {
		if prevErr == nil {
			op.SaveSettingItem(prev)
		} else {
			db.DeleteSettingItemByKey(conf.S3Buckets)
			op.SettingCacheUpdate()
		}
	}()
	save := func() {
		raw, _ := json.Marshal([]Bucket{b})
		if e := op.SaveSettingItem(&model.SettingItem{Key: conf.S3Buckets, Value: string(raw)}); e != nil {
			t.Fatal(e)
		}
	}
	be := &s3Backend{meta: new(sync.Map), listDir: getDirEntries}
	put := func(k, data string) {
		t.Helper()
		_, e := be.PutObject(ctx, b.Name, k, nil, strings.NewReader(data), int64(len(data)))
		if e != nil {
			t.Fatal(e)
		}
	}
	get := func(k, data string) {
		t.Helper()
		v, e := be.GetObject(ctx, b.Name, k, nil)
		if e != nil {
			t.Fatal(e)
		}
		defer v.Contents.Close()
		raw, e := io.ReadAll(v.Contents)
		if e != nil || string(raw) != data {
			t.Fatalf("GET %s = %q (%v)", k, raw, e)
		}
	}
	exists := func(p string) {
		t.Helper()
		if _, e := os.Stat(filepath.Join(root, p)); e != nil {
			t.Fatal(e)
		}
	}
	const legacy = "00112233-4455-6677-8899-aabbccddeeff"
	const next = "ab112233445566778899aabbccddeeff"
	save()
	put("album/"+legacy, "legacy")
	exists("album/" + legacy)
	b.Layout = &UUIDLayout{Write: true}
	save()
	put("album/"+next, "new")
	exists("album/chunks/ab/" + next)
	get("album/"+legacy, "legacy")
	get("album/"+next, "new")
	if _, e := be.HeadObject(ctx, b.Name, "album/chunks/ab/"+next); e == nil {
		t.Fatal("physical path exposed")
	}
	res, e := be.ListBucket(ctx, b.Name, &gofakes3.Prefix{Prefix: "album/", HasPrefix: true, Delimiter: "/", HasDelimiter: true}, gofakes3.ListBucketPage{MaxKeys: 1})
	if e != nil || len(res.Contents) != 1 || !res.IsTruncated || res.Contents[0].Key != "album/"+legacy {
		t.Fatalf("first list page %+v %v", res, e)
	}
	res, e = be.ListBucket(ctx, b.Name, &gofakes3.Prefix{Prefix: "album/", HasPrefix: true, Delimiter: "/", HasDelimiter: true}, gofakes3.ListBucketPage{Marker: res.NextMarker, HasMarker: true, MaxKeys: 1})
	if e != nil || len(res.Contents) != 1 || res.Contents[0].Key != "album/"+next {
		t.Fatalf("second list page %+v %v", res, e)
	}
	// Simulate losing both the bucket layout setting and the local metadata.
	b.Layout = nil
	save()
	storage, err := op.GetStorageByMountPath(mount)
	if err != nil {
		t.Fatal(err)
	}
	if err := op.ClearPersistentMetadata(ctx, storage, "/"); err != nil {
		t.Fatal(err)
	}
	if _, err := op.StartPersistentMetadataRebuild(storage, "/", "full"); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(30 * time.Second); ; {
		status, err := op.PersistentMetadataStatus(ctx, storage, "/")
		if err != nil {
			t.Fatal(err)
		}
		raw, err := json.Marshal(status)
		if err != nil {
			t.Fatal(err)
		}
		var state struct {
			Complete  bool
			LastState string `json:"last_state"`
		}
		if err := json.Unmarshal(raw, &state); err != nil {
			t.Fatal(err)
		}
		if state.Complete {
			break
		}
		if state.LastState == "failed" || time.Now().After(deadline) {
			t.Fatalf("rebuild: %s", raw)
		}
		time.Sleep(25 * time.Millisecond)
	}
	index, err := op.OpenShardIndex(mount)
	if err != nil {
		t.Fatal(err)
	}
	flat := path.Join(mount, "album", next)
	old, sharded, err := index.KnownLocations(ctx, flat, shardPath(flat))
	if err != nil || old || !sharded {
		t.Fatalf("rebuilt locations: flat=%v sharded=%v err=%v", old, sharded, err)
	}
	b.Layout = &UUIDLayout{}
	save()
	get("album/"+next, "new")
	get("album/"+legacy, "legacy")
	put("album/"+next, "replace")
	get("album/"+next, "replace")
	put(next, "flat")
	exists(next)
	b.Layout.Write = true
	b.Layout.RootOnly = true
	save()
	put("deeper/nested/"+legacy, "root-only")
	exists("deeper/nested/" + legacy)
	get("album/"+next, "replace")
	b.Layout.RootOnly = false
	save()
	req := migrationBatch{Directory: "album", Apply: true}
	if _, e := b.migrateBatch(ctx, req); e == nil {
		t.Fatal("migration was enabled by default")
	}
	b.Layout.AllowMigration = true
	req.Apply = false
	preview, err := b.migrateBatch(ctx, req)
	if err != nil || len(preview.Candidates) != 1 || preview.Moved != 0 || preview.PreviewToken == "" {
		t.Fatalf("preview %+v %v", preview, err)
	}
	const late = "ff112233445566778899aabbccddeeff"
	b.Layout.Write = false
	save()
	put("album/"+late, "later")
	req.Apply = true
	req.PreviewToken = preview.PreviewToken
	if progress, err := b.migrateBatch(ctx, req); err == nil || progress.Moved != 0 {
		t.Fatalf("stale preview applied: %+v %v", progress, err)
	}
	exists("album/" + legacy)
	exists("album/" + late)
	req.Apply = false
	preview, err = b.migrateBatch(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	req.PreviewToken = preview.PreviewToken
	req.Apply = true
	if r, e := b.migrateBatch(ctx, req); e != nil || r.Moved != 2 {
		t.Fatalf("move %+v %v", r, e)
	}
	exists("album/chunks/00/" + legacy)
	get("album/"+legacy, "legacy")
	req.PreviewToken = "" // legacy API clients may still apply an explicit batch directly
	if r, e := b.migrateBatch(ctx, req); e != nil || r.Moved != 0 {
		t.Fatalf("repeat %+v %v", r, e)
	}
	if _, e := be.DeleteObject(ctx, b.Name, "album/"+next); e != nil {
		t.Fatal(e)
	}
	if _, e := os.Stat(filepath.Join(root, "album/chunks/ab", next)); !os.IsNotExist(e) {
		t.Fatal("physical delete failed")
	}
}
