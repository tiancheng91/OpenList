package op

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"github.com/OpenListTeam/OpenList/v4/internal/errs"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	pc "github.com/OpenListTeam/OpenList/v4/internal/persistentcache"
	"github.com/OpenListTeam/OpenList/v4/internal/stream"
	"github.com/OpenListTeam/OpenList/v4/pkg/http_range"
)

type indexedTestObject struct {
	model.Object
	PrivateLocator string
}

type indexedTestDriver struct {
	model.Storage
	driver.RootID
	objects   []*indexedTestObject
	fullCalls atomic.Int64
	pages     atomic.Int64
	fail      atomic.Bool
	failAt    atomic.Int64
	result    bool
	pagePause chan struct{}
}

func (d *indexedTestDriver) Config() driver.Config {
	return driver.Config{Name: "indexed-test", NoCache: true}
}
func (d *indexedTestDriver) GetAddition() driver.Additional { return &d.RootID }
func (d *indexedTestDriver) Init(context.Context) error     { return nil }
func (d *indexedTestDriver) Drop(context.Context) error     { return nil }
func (d *indexedTestDriver) Link(_ context.Context, obj model.Obj, _ model.LinkArgs) (*model.Link, error) {
	private, ok := obj.(*indexedTestObject)
	if !ok || private.PrivateLocator == "" {
		return nil, errors.New("wrong private object type or missing locator")
	}
	for _, entry := range d.objects {
		if entry.ID == private.ID {
			return &model.Link{URL: "https://fixture.invalid/" + private.PrivateLocator}, nil
		}
	}
	return nil, errs.ObjectNotFound
}

var fixtureListFailure = errors.New("fixture remote list unavailable")

func (d *indexedTestDriver) List(_ context.Context, _ model.Obj, _ model.ListArgs) ([]model.Obj, error) {
	d.fullCalls.Add(1)
	if d.fail.Load() {
		return nil, fixtureListFailure
	}
	files := make([]model.Obj, len(d.objects))
	for i, entry := range d.objects {
		files[i] = entry
	}
	return files, nil
}

func (d *indexedTestDriver) ListPage(ctx context.Context, _ model.Obj, cursor string) ([]model.Obj, string, error) {
	d.pages.Add(1)
	if d.fail.Load() {
		return nil, "", fixtureListFailure
	}
	if d.pagePause != nil {
		select {
		case <-ctx.Done():
			return nil, "", ctx.Err()
		case <-d.pagePause:
		}
	}
	offset := 0
	if cursor != "" {
		offset, _ = strconv.Atoi(cursor)
	}
	if after := d.failAt.Load(); after > 0 && int64(offset) >= after {
		return nil, "", fixtureListFailure
	}
	end := min(offset+100, len(d.objects))
	files := make([]model.Obj, 0, end-offset)
	for _, entry := range d.objects[offset:end] {
		files = append(files, entry)
	}
	if end == len(d.objects) {
		return files, "", nil
	}
	return files, strconv.Itoa(end), nil
}

func (*indexedTestDriver) EncodePersistentObject(obj model.Obj) (int, []byte, error) {
	private, ok := obj.(*indexedTestObject)
	if !ok {
		return 0, nil, errors.New("incompatible object")
	}
	data, err := json.Marshal(private)
	return 1, data, err
}

func (*indexedTestDriver) DecodePersistentObject(version int, data []byte) (model.Obj, error) {
	var obj indexedTestObject
	if version != 1 {
		return nil, errors.New("invalid codec version")
	}
	return &obj, json.Unmarshal(data, &obj)
}

func (d *indexedTestDriver) Put(_ context.Context, _ model.Obj, file model.FileStreamer, _ driver.UpdateProgress) (model.Obj, error) {
	obj := &indexedTestObject{Object: model.Object{Name: file.GetName(), ID: "new-fid", Size: file.GetSize()}, PrivateLocator: "new-locator"}
	d.objects = append(d.objects, obj)
	if d.result {
		return obj, nil
	}
	return nil, nil
}

func (d *indexedTestDriver) Remove(_ context.Context, obj model.Obj) error {
	for i, entry := range d.objects {
		if entry.ID == obj.GetID() {
			d.objects = append(d.objects[:i], d.objects[i+1:]...)
			return nil
		}
	}
	return errs.ObjectNotFound
}

type withoutIndexCodec struct{ driver.Driver }

var fixtureCacheLock sync.Mutex

func isolateMetadataStore(tb testing.TB) string {
	tb.Helper()
	fixtureCacheLock.Lock()
	original := metadataStore
	dir := tb.TempDir()
	db, err := pc.Open(context.Background(), dir)
	if err != nil {
		fixtureCacheLock.Unlock()
		tb.Fatal(err)
	}
	metadataStore = func() (*pc.Store, error) { return db, nil }
	tb.Cleanup(func() {
		metadataRebuild.Lock()
		job, running := metadataRebuild.job, metadataRebuild.cancel != nil
		metadataRebuild.Unlock()
		if running {
			CancelPersistentMetadataRebuild(job.Mount, job.Scope)
			waitMetadataJob(tb)
		}
		current, _ := metadataStore()
		_ = current.Close()
		metadataStore = original
		fixtureCacheLock.Unlock()
	})
	return dir
}

func indexedFixture(n int) *indexedTestDriver {
	d := &indexedTestDriver{Storage: model.Storage{ID: 41001, Driver: "indexed-test", MountPath: "/test-index", PersistentCacheRevision: "fixture-one", PersistentCachePolicies: `[{"path":"/","recursive":true,"metadata":true}]`}, RootID: driver.RootID{RootFolderID: "root"}}
	for i := 0; i < n; i++ {
		d.objects = append(d.objects, &indexedTestObject{Object: model.Object{ID: fmt.Sprintf("fid-%d", i), Name: fmt.Sprintf("object-%05d", i), Size: 42}, PrivateLocator: fmt.Sprintf("private-%d", i)})
	}
	return d
}

func waitMetadataJob(t testing.TB) MetadataJob {
	t.Helper()
	deadline := time.Now().Add(90 * time.Second)
	for time.Now().Before(deadline) {
		metadataRebuild.Lock()
		job := metadataRebuild.job
		metadataRebuild.Unlock()
		if job.State != "running" {
			return job
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("metadata rebuild did not finish")
	return MetadataJob{}
}

func TestPersistentMetadataRebuildAndRestart(t *testing.T) {
	dir := isolateMetadataStore(t)
	ctx := context.Background()
	d := indexedFixture(10000)
	if _, err := startMetadataRebuild(d, "/", 0); err != nil {
		t.Fatal(err)
	}
	job := waitMetadataJob(t)
	if job.State != "succeeded" || job.Pages != 100 || job.Objects != 10000 || d.fullCalls.Load() != 0 {
		t.Fatalf("job=%+v, full lists=%d", job, d.fullCalls.Load())
	}
	db, _ := metadataStore()
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	db, err := pc.Open(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	metadataStore = func() (*pc.Store, error) { return db, nil }
	d.fail.Store(true)
	members, err := List(ctx, d, "/", model.ListArgs{WebDirectory: true, Refresh: true, WithStorageDetails: true})
	if err != nil || len(members) != 10000 || d.pages.Load() != 100 || d.fullCalls.Load() != 0 {
		t.Fatalf("reopened S3 directory: %d entries, %d pages, err=%v", len(members), d.pages.Load(), err)
	}
	for i, obj := range members {
		if restored, ok := model.UnwrapObjName(obj).(*indexedTestObject); !ok || restored.PrivateLocator != fmt.Sprintf("private-%d", i) {
			t.Fatalf("missing driver locator on indexed list entry %d", i)
		}
		if obj.GetName() != fmt.Sprintf("object-%05d", i) || obj.GetSize() != 42 {
			t.Fatalf("bad indexed entry %d", i)
		}
	}
	link, obj, err := Link(ctx, d, "/object-09999", model.LinkArgs{})
	if err != nil || obj.GetID() != "fid-9999" || !strings.HasSuffix(link.URL, "private-9999") {
		t.Fatalf("reopened cache did not restore private object: %v, %v", obj, err)
	}
	_ = link.Close()
	if d.pages.Load() != 100 {
		t.Fatalf("indexed link made a remote list request: %d pages", d.pages.Load())
	}
	if _, err := Get(ctx, d, "/unknown"); !errors.Is(err, fixtureListFailure) {
		t.Fatalf("miss reported %v instead of preserving remote error", err)
	}
	d.fail.Store(false)
	d.failAt.Store(200)
	if _, err := startMetadataRebuild(d, "/", 0); err != nil {
		t.Fatal(err)
	}
	if job := waitMetadataJob(t); job.State != "failed" || job.Pages != 2 || job.Error != `remote directory listing failed in "/" (directory page 3)` {
		t.Fatalf("expected failed rebuild, got %+v", job)
	}
	if _, err := Get(ctx, d, "/object-09999"); err != nil {
		t.Fatalf("failed rebuild replaced active index: %v", err)
	}
	d.failAt.Store(0)
	d.pagePause = make(chan struct{})
	if _, err := startMetadataRebuild(d, "/", 0); err != nil {
		t.Fatal(err)
	}
	if err := Remove(ctx, d, "/object-09999"); !errors.Is(err, errCacheMaintenance) {
		t.Fatalf("write was not blocked during scan: %v", err)
	}
	if !CancelPersistentMetadataRebuild(d.MountPath, "/") {
		t.Fatal("failed to cancel scan")
	}
	if job := waitMetadataJob(t); job.State != "canceled" {
		t.Fatalf("expected canceled rebuild, got %+v", job)
	}
	d.fail.Store(true)
	if _, err := Get(ctx, d, "/object-09999"); err != nil {
		t.Fatalf("canceled rebuild replaced active index: %v", err)
	}
	d.PersistentCacheRevision = "fixture-two"
	if _, err := Get(ctx, d, "/object-09999"); !errors.Is(err, fixtureListFailure) {
		t.Fatalf("new account revision reused an index: %v", err)
	}
}

func TestIndexedDirectoryPreservesDriverPageOrder(t *testing.T) {
	isolateMetadataStore(t)
	d := indexedFixture(102)
	// Move the first entry to the end of the second page.
	d.objects = append(d.objects[1:], d.objects[0])
	if _, err := startMetadataRebuild(d, "/", 0); err != nil {
		t.Fatal(err)
	}
	if job := waitMetadataJob(t); job.State != "succeeded" {
		t.Fatal(job)
	}
	d.fail.Store(true)
	for _, args := range []model.ListArgs{{}, {WebDirectory: true}, {Refresh: true}} {
		files, err := List(context.Background(), d, "/", args)
		if err != nil || len(files) != len(d.objects) {
			t.Fatalf("indexed directory: %d %v", len(files), err)
		}
		for i, obj := range files {
			if obj.GetID() != d.objects[i].ID {
				t.Fatalf("wrong driver order at %d: %q", i, obj.GetID())
			}
		}
	}
	if d.pages.Load() != 2 || d.fullCalls.Load() != 0 {
		t.Fatalf("unexpected remote reads: pages=%d lists=%d", d.pages.Load(), d.fullCalls.Load())
	}
}

func TestPersistentMetadataWritesAndDriverFallback(t *testing.T) {
	isolateMetadataStore(t)
	ctx := context.Background()
	d := indexedFixture(2)
	d.result = true
	if _, err := List(ctx, d, "/", model.ListArgs{Refresh: true}); err == nil || d.pages.Load() != 0 || d.fullCalls.Load() != 0 {
		t.Fatalf("refresh of incomplete index contacted driver: %v", err)
	}
	if _, err := List(ctx, d, "/", model.ListArgs{}); err != nil {
		t.Fatal(err)
	}
	initialPages := d.pages.Load()
	gotValidated := false
	_, err := list(ctx, d, "/", model.ListArgs{}, func(files []model.Obj) error { gotValidated = len(files) == 2; return nil })
	if err != nil || !gotValidated || d.pages.Load() != initialPages {
		t.Fatalf("indexed list validator: validated=%v err=%v", gotValidated, err)
	}
	file := &stream.FileStream{Obj: &model.Object{Name: "uploaded", Size: 10}}
	if err := Put(ctx, d, "/", file, nil); err != nil {
		t.Fatal(err)
	}
	members, err := List(ctx, d, "/", model.ListArgs{})
	if err != nil || len(members) != 3 {
		t.Fatalf("list after put: %d %v", len(members), err)
	}
	pages := d.pages.Load()
	if obj, err := Get(ctx, d, "/uploaded"); err != nil || obj.GetID() != "new-fid" || d.pages.Load() != pages {
		t.Fatalf("upload result was not indexed: %v %v", obj, err)
	}
	if err := Remove(ctx, d, "/uploaded"); err != nil {
		t.Fatal(err)
	}
	afterRemove := d.pages.Load()
	members, err = List(ctx, d, "/", model.ListArgs{})
	if err != nil || len(members) != 2 || d.pages.Load() != afterRemove || afterRemove != initialPages+1 {
		t.Fatalf("list after delete: %d entries, pages %d -> %d, %v", len(members), initialPages, d.pages.Load(), err)
	}
	if _, err := Get(ctx, d, "/uploaded"); !errs.IsObjectNotFound(err) {
		t.Fatalf("remove retained old object: %v", err)
	}
	d.result = false
	if err := Put(ctx, d, "/", &stream.FileStream{Obj: &model.Object{Name: "unverified", Size: 10}}, nil); err != nil {
		t.Fatal(err)
	}
	db, _ := metadataStore()
	if _, err := db.Get(ctx, metadataFor(d).namespace, "/unverified"); err == nil {
		t.Fatal("upload without result wrote a record")
	}
	d.fail.Store(true)
	before := d.pages.Load()
	if visible, err := List(ctx, d, "/", model.ListArgs{}); err != nil || len(visible) != 2 || d.pages.Load() != before {
		t.Fatalf("pending list returned %d items, pages=%d err=%v", len(visible), d.pages.Load()-before, err)
	}
	d.fail.Store(false)
	if obj, err := Get(ctx, d, "/unverified"); err != nil || obj.GetID() != "new-fid" {
		t.Fatalf("unverified upload did not fall back: %v %v", obj, err)
	}
	// Retain root capability while concealing the codec and pager.
	without := struct {
		withoutIndexCodec
		driver.RootID
	}{withoutIndexCodec{d}, d.RootID}
	if obj, err := Get(ctx, without, "/object-00000"); err != nil || obj.GetID() != "fid-0" || d.fullCalls.Load() != 1 {
		t.Fatalf("unsupported driver did not use legacy path: %v %v", obj, err)
	}
}

func TestPersistentMetadataSQLiteFailure(t *testing.T) {
	isolateMetadataStore(t)
	d := indexedFixture(2)
	ctx := context.Background()
	if _, err := Get(ctx, d, "/object-00000"); err != nil {
		t.Fatal(err)
	}
	db, _ := metadataStore()
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	pages := d.pages.Load()
	if got, err := Get(ctx, d, "/object-00000"); err != nil || got.GetID() != "fid-0" || d.pages.Load() != pages+1 {
		t.Fatalf("SQLite failure did not fall back to origin: %v %v", got, err)
	}
	if err := Remove(ctx, d, "/object-00000"); err == nil || len(d.objects) != 2 {
		t.Fatalf("remote remove ran without durable invalidation: %v", err)
	}
}

type uploadCacheFixture struct{ *indexedTestDriver }

func (d uploadCacheFixture) CacheRawContent(_ model.Obj, args model.LinkArgs) bool {
	return args.Type == "" && !args.Redirect
}

func TestVerifiedUploadWarmsContent(t *testing.T) {
	dir := isolateMetadataStore(t)
	ctx := context.Background()
	db, _ := metadataStore()
	pool, err := pc.OpenPool(ctx, db, filepath.Join(dir, "content"), 4096)
	if err != nil {
		t.Fatal(err)
	}
	oldPool := contentPool
	contentPool = func() (*pc.Pool, error) { return pool, nil }
	t.Cleanup(func() { contentPool = oldPool })
	d := uploadCacheFixture{indexedFixture(0)}
	d.PersistentCachePolicies = `[{"path":"/","recursive":true,"metadata":true,"content":true,"cache_on_upload":true}]`
	d.result = true
	data := []byte("encrypted test content")
	file := &stream.FileStream{Obj: &model.Object{Name: "uploaded", Size: int64(len(data))}, Reader: bytes.NewReader(data)}
	if err := Put(ctx, d, "/", file, nil); err != nil {
		t.Fatal(err)
	}
	if pool.Stats().Bytes != int64(len(data)) {
		t.Fatal("verified upload did not fill content")
	}
	link, _, err := ProxyLink(ctx, d, "/uploaded", model.LinkArgs{})
	if err != nil {
		t.Fatal(err)
	}
	defer link.Close()
	if link.RangeReader == nil {
		t.Fatal("proxy bypassed uploaded bytes")
	}
	source, err := link.RangeReader.RangeRead(ctx, http_range.Range{Length: -1})
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	got, err := io.ReadAll(source)
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("content = %q error = %v", got, err)
	}
}

func BenchmarkPersistentMetadata10k(b *testing.B) {
	dir := isolateMetadataStore(b)
	ctx := context.Background()
	d := indexedFixture(10000)
	if _, err := startMetadataRebuild(d, "/", 0); err != nil {
		b.Fatal(err)
	}
	if job := waitMetadataJob(b); job.State != "succeeded" {
		b.Fatalf("setup: %+v", job)
	}
	for _, enabled := range []bool{false, true} {
		b.Run(fmt.Sprintf("indexed=%t", enabled), func(b *testing.B) {
			var storage driver.Driver = d
			if !enabled {
				storage = struct {
					withoutIndexCodec
					driver.RootID
				}{withoutIndexCodec{d}, d.RootID}
			}
			samples := make([]time.Duration, 0, min(b.N, 100000))
			lists, pages := d.fullCalls.Load(), d.pages.Load()
			rng := rand.New(rand.NewPCG(1, 2))
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				name := fmt.Sprintf("/object-%05d", rng.IntN(10000))
				start := time.Now()
				if _, err := Get(ctx, storage, name); err != nil {
					b.Fatal(err)
				}
				if len(samples) < cap(samples) {
					samples = append(samples, time.Since(start))
				}
			}
			b.StopTimer()
			sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })
			b.ReportMetric(float64(samples[len(samples)/2].Nanoseconds()), "p50-ns")
			b.ReportMetric(float64(samples[(len(samples)-1)*95/100].Nanoseconds()), "p95-ns")
			b.ReportMetric(float64(d.fullCalls.Load()-lists)/float64(b.N), "full-lists/op")
			b.ReportMetric(float64(d.pages.Load()-pages)/float64(b.N), "pages/op")
			if info, err := os.Stat(filepath.Join(dir, "metadata.db")); err == nil {
				b.ReportMetric(float64(info.Size()), "db-B")
			}
			if info, err := os.Stat(filepath.Join(dir, "metadata.db-wal")); err == nil {
				b.ReportMetric(float64(info.Size()), "wal-B")
			}
		})
	}
}

func TestRebuildPacesAndCancelsRemotePages(t *testing.T) {
	isolateMetadataStore(t)
	d := indexedFixture(301)
	if _, err := StartPersistentMetadataRebuild(d, "/"); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for d.pages.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if d.pages.Load() != 1 {
		t.Fatal("expected first page immediately")
	}
	time.Sleep(100 * time.Millisecond)
	if d.pages.Load() != 1 {
		t.Fatal("rebuild sent burst of requests")
	}
	if !CancelPersistentMetadataRebuild(d.MountPath, "/") {
		t.Fatal("cancel failed")
	}
	if job := waitMetadataJob(t); job.State != "canceled" || d.pages.Load() != 1 {
		t.Fatalf("unexpected result: %+v", job)
	}
}

type failingAlbumDriver struct{ *indexedTestDriver }

func (d failingAlbumDriver) ListPage(ctx context.Context, dir model.Obj, cursor string) ([]model.Obj, string, error) {
	if dir.GetID() == "root" {
		var entries []model.Obj
		for i, name := range []string{"album", "one", "two"} {
			entries = append(entries, &indexedTestObject{Object: model.Object{Name: name, ID: name, IsFolder: i == 0}, PrivateLocator: name})
		}
		return entries, "", nil
	}
	return d.indexedTestDriver.ListPage(ctx, dir, cursor)
}

func TestRebuildErrorDistinguishesTotalPagesFromDirectoryPage(t *testing.T) {
	isolateMetadataStore(t)
	d := failingAlbumDriver{indexedFixture(10201)}
	d.failAt.Store(10200)
	if _, err := startMetadataRebuild(d, "/", 0); err != nil {
		t.Fatal(err)
	}
	job := waitMetadataJob(t)
	if job.State != "failed" || job.Pages != 103 || job.Directories != 1 || job.Objects != 10203 || job.Error != `remote directory listing failed in "/album" (directory page 103)` {
		t.Fatalf("unexpected job: %+v", job)
	}
}

type rebuildPagerFixture struct {
	*indexedTestDriver
	pagers atomic.Int64
}

func (d *rebuildPagerFixture) NewRebuildLister() driver.PaginatedLister {
	d.pagers.Add(1)
	return d.indexedTestDriver
}

func TestRebuildPagerUsedForColdAndPopulatedScopes(t *testing.T) {
	isolateMetadataStore(t)
	d := &rebuildPagerFixture{indexedTestDriver: indexedFixture(5)}
	for i := 0; i < 2; i++ {
		if _, err := startMetadataRebuild(d, "/", 0); err != nil {
			t.Fatal(err)
		}
		if job := waitMetadataJob(t); job.State != "succeeded" {
			t.Fatalf("%+v", job)
		}
		if n := d.pagers.Load(); n != int64(i+1) {
			t.Fatalf("after rebuild %d, created %d pagers", i+1, n)
		}
	}
}

type backupRecoveryFixture struct{ *indexedTestDriver }

func (d *backupRecoveryFixture) SupportsExactUploadLookup() bool { return true }
func (d *backupRecoveryFixture) GetUploadObject(ctx context.Context, p string) (model.Obj, error) {
	for _, obj := range d.objects {
		if p == "/"+obj.Name {
			return obj, nil
		}
	}
	return nil, errs.ObjectNotFound
}
func TestRecoverUncataloguedBackupVerifiesNames(t *testing.T) {
	isolateMetadataStore(t)
	d := &backupRecoveryFixture{indexedFixture(1)}
	m := metadataFor(d)
	db, _ := metadataStore()
	ctx := context.Background()
	data, err := json.Marshal(pc.Snapshot{Format: 1, Namespace: m.namespace, Scope: "/", Date: "2026-12-01", Complete: true, Entries: []pc.Row{{Path: "/object-00000", Data: []byte("forged FID")}, {Path: "/gone"}}})
	if err != nil {
		t.Fatal(err)
	}
	if err := m.recoverBackupPaths(ctx, db, "/", "2026-12-01", data); err != nil {
		t.Fatal(err)
	}
	row, err := db.Get(ctx, m.namespace, "/object-00000")
	if err != nil {
		t.Fatal(err)
	}
	obj, err := d.DecodePersistentObject(row.Version, row.Data)
	if err != nil || obj.GetID() != "fid-0" {
		t.Fatalf("unexpected recovered identity: %v/%v", obj, err)
	}
	status, err := db.Status(ctx, m.namespace, "/")
	if err != nil || status.Complete || status.Objects != 1 || d.fullCalls.Load() != 0 || d.pages.Load() != 0 {
		t.Fatalf("cold recovery status: %+v %v", status, err)
	}
}

type backupLookupFailureFixture struct{ *backupRecoveryFixture }

func (d *backupLookupFailureFixture) GetUploadObject(context.Context, string) (model.Obj, error) {
	return nil, fmt.Errorf("GET https://fixture.invalid/?token=private: %w", os.ErrPermission)
}

func TestScheduledBackupFailureInAdminStatus(t *testing.T) {
	isolateMetadataStore(t)
	d := &backupLookupFailureFixture{&backupRecoveryFixture{indexedFixture(0)}}
	d.Storage.Status = WORK
	d.Storage.MountPath = "/backup-error-test"
	storagesMap.Store(d.Storage.MountPath, d)
	t.Cleanup(func() { storagesMap.Delete(d.Storage.MountPath) })
	ctx := context.Background()
	if err := ConfigureMetadataBackup(ctx, d, "/", true); err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 6, 0, 0, 0, 0, time.UTC)
	check := func(want string) {
		t.Helper()
		schedulePersistentMetadata(ctx, now, true, false)
		status, err := PersistentMetadataStatus(ctx, d, "/")
		if err != nil {
			t.Fatal(err)
		}
		data, err := json.Marshal(status)
		if err != nil {
			t.Fatal(err)
		}
		var decoded struct{ Backup pc.BackupInfo }
		if err := json.Unmarshal(data, &decoded); err != nil {
			t.Fatal(err)
		}
		msg := decoded.Backup.LastError
		if !strings.Contains(msg, "2026-12-06") || !strings.Contains(msg, want) || strings.Contains(msg, "private") {
			t.Fatalf("admin status: %q", msg)
		}
	}
	schedulePersistentMetadata(ctx, now, false, false)
	dbBefore, _ := metadataStore()
	before, err := dbBefore.BackupInfo(ctx, metadataFor(d).namespace, "/")
	if err != nil || before.LastError != "" {
		t.Fatalf("unexpected backup attempt between hourly checks: %+v %v", before, err)
	}
	check("look up backup directory")
	db, err := metadataStore()
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Publish(ctx, metadataFor(d).namespace, "/"); err != nil {
		t.Fatal(err)
	}
	check("look up backup directory in \"/backup\": permission denied")
}

func TestConcurrentCachePublication(t *testing.T) {
	s := cacheMount{active: map[string]int{"/album/b": 1}}
	s.note([]string{"/album/b"})
	start := s.epoch
	if !s.stable("/album/a", false) || s.stable("/album/b", false) || s.stable("/album", true) {
		t.Fatal("active upload affected wrong paths")
	}
	delete(s.active, "/album/b")
	s.note([]string{"/album/b"})
	if !s.unchanged(start, "/album/a", false) || s.unchanged(start, "/album", true) || s.unchanged(start, "/album/b", false) {
		t.Fatal("a finished write must invalidate only overlapping snapshots")
	}
	s.note([]string{"/album"})
	if s.unchanged(start, "/album/a", false) {
		t.Fatal("ancestor mutation allowed stale publication")
	}
	start = s.epoch
	s.epoch++
	if s.unchanged(start, "/any", false) {
		t.Fatal("maintenance allowed stale publication")
	}
	for range len(s.history) + 1 {
		s.note([]string{"/other"})
	}
	if s.unchanged(start, "/any", false) {
		t.Fatal("expired history allowed stale publication")
	}
}

type recentRecoveryFixture struct {
	*backupRecoveryFixture
	probes int
}

func (d *recentRecoveryFixture) SupportsRecentBackup() bool { return true }
func (d *recentRecoveryFixture) RecentBackupPage(ctx context.Context, dir model.Obj, cursor string) ([]model.Obj, string, error) {
	return d.ListPage(ctx, dir, cursor)
}
func (d *recentRecoveryFixture) GetUploadObject(ctx context.Context, p string) (model.Obj, error) {
	d.probes++
	return d.backupRecoveryFixture.GetUploadObject(ctx, p)
}

func TestRecentBackupRecoveryWindow(t *testing.T) {
	isolateMetadataStore(t)
	ctx := t.Context()
	d := &recentRecoveryFixture{backupRecoveryFixture: &backupRecoveryFixture{indexedFixture(20001)}}
	m := metadataFor(d)
	db, _ := metadataStore()
	const day = "2026-12-06"
	data, err := json.Marshal(pc.Snapshot{Format: 1, Namespace: m.namespace, Scope: "/", Date: day, Entries: []pc.Row{
		{Path: "/object-00000"}, {Path: "/object-18000", Version: 1, Data: []byte(`{"ID":"forged"}`)}, {Path: "/deleted-old"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	if err = m.recoverRecentBackup(ctx, db, "/", day, data, d); err != nil {
		t.Fatal(err)
	}
	st, err := db.Status(ctx, m.namespace, "/")
	if err != nil || st.Complete || st.Objects != 10002 || d.pages.Load() != 100 || d.fullCalls.Load() != 0 || d.probes != 0 {
		t.Fatalf("restore: status=%+v pages=%d probes=%d err=%v", st, d.pages.Load(), d.probes, err)
	}
	for _, tc := range []struct{ path, id string }{{"/object-00000", "fid-0"}, {"/object-09999", "fid-9999"}, {"/object-18000", "fid-18000"}, {"/object-18000", "fid-18000"}} {
		obj, e := Get(ctx, d, tc.path)
		if e != nil || obj.GetID() != tc.id {
			t.Fatalf("%s: %v %v", tc.path, obj, e)
		}
	}
	if d.probes != 1 {
		t.Fatalf("wanted one historical verification, got %d", d.probes)
	}
	if _, e := Get(ctx, d, "/deleted-old"); !errs.IsObjectNotFound(e) {
		t.Fatalf("deleted hint: %v", e)
	}
	d.failAt.Store(100)
	if e := m.recoverRecentBackup(ctx, db, "/", day, data, d); e == nil {
		t.Fatal("published failing recovery")
	}
	row, e := db.Get(ctx, m.namespace, "/object-18000")
	if e != nil || row.Version == pc.BackupPathHintVersion {
		t.Fatalf("lost verified row: %v %v", row, e)
	}
}

type nestedRecentFixture struct{ *recentRecoveryFixture }

func (d *nestedRecentFixture) RecentBackupPage(_ context.Context, dir model.Obj, cursor string) ([]model.Obj, string, error) {
	if cursor != "" {
		return nil, "", errors.New("unexpected second page")
	}
	switch dir.GetID() {
	case "root":
		return []model.Obj{&indexedTestObject{Object: model.Object{Name: "new-dir", ID: "folder", IsFolder: true}}, &indexedTestObject{Object: model.Object{Name: "backup", ID: "backup", IsFolder: true}}}, "", nil
	case "folder":
		return []model.Obj{&indexedTestObject{Object: model.Object{Name: "new-file", ID: "new-fid"}}}, "", nil
	default:
		return nil, "", errors.New("unexpected traversal")
	}
}
func TestRecentRecoveryDiscoversNewSubdirectories(t *testing.T) {
	isolateMetadataStore(t)
	d := &nestedRecentFixture{&recentRecoveryFixture{backupRecoveryFixture: &backupRecoveryFixture{indexedFixture(0)}}}
	m := metadataFor(d)
	db, _ := metadataStore()
	const day = "2026-12-06"
	data, e := json.Marshal(pc.Snapshot{Format: 1, Namespace: m.namespace, Scope: "/", Date: day, Entries: []pc.Row{{Path: "/deleted/old"}}})
	if e != nil {
		t.Fatal(e)
	}
	if e = m.recoverRecentBackup(t.Context(), db, "/", day, data, d); e != nil {
		t.Fatal(e)
	}
	status, e := db.Status(t.Context(), m.namespace, "/")
	if e != nil || !status.Complete || status.Objects != 3 {
		t.Fatalf("fully enumerated subtree: %+v, %v", status, e)
	}
	objs, complete, e := db.ReadListing(t.Context(), m.namespace, "/", "/new-dir", m.codec.DecodePersistentObject)
	if e != nil || !complete || len(objs) != 1 || objs[0].GetID() != "new-fid" {
		t.Fatalf("child listing: %v %v %v", objs, complete, e)
	}
}

func TestDatedBackupHistoricalRead(t *testing.T) {
	isolateMetadataStore(t)
	ctx := t.Context()
	d := &recentRecoveryFixture{backupRecoveryFixture: &backupRecoveryFixture{indexedFixture(10001)}}
	m := metadataFor(d)
	db, _ := metadataStore()
	o := d.objects[10000]
	p := "/" + o.Name
	r, e := m.encode(p, "/", o)
	if e != nil {
		t.Fatal(e)
	}
	const day = "2026-12-06"
	snap := pc.Snapshot{Format: 1, Namespace: m.namespace, Scope: "/", Date: day, Entries: []pc.Row{r}}
	restore := func() {
		t.Helper()
		b, e := json.Marshal(snap)
		if e != nil {
			t.Fatal(e)
		}
		if e = m.recoverRecentBackup(ctx, db, "/", day, b, d); e != nil {
			t.Fatal(e)
		}
	}
	restore()
	check := func(ctx context.Context, want int) {
		t.Helper()
		got, e := Get(ctx, d, p)
		if e != nil || got.GetID() != o.ID || d.probes != want {
			t.Fatalf("get: obj=%v probes=%d err=%v", got, d.probes, e)
		}
	}
	check(WithS3ReadLookup(ctx), 0)
	for _, readOnly := range []bool{false, true} {
		exists, _, err := db.KnownLocations(ctx, m.namespace, p, "/", "/other", "/", readOnly)
		if err != nil || exists != readOnly {
			t.Fatalf("historical layout location for read=%t: exists=%t err=%v", readOnly, exists, err)
		}
	}
	check(ctx, 1)
	if e = db.ClearScope(ctx, m.namespace, "/"); e != nil {
		t.Fatal(e)
	}
	snap.Entries[0].Data = bytes.ReplaceAll(r.Data, []byte(o.Name), []byte("different-name"))
	restore()
	check(WithS3ReadLookup(ctx), 2)
}

func TestBackupFilename(t *testing.T) {
	const day = "2026-12-07"
	if parsed, ok := parseBackupName(day + ".json"); !ok || parsed != day {
		t.Fatal(parsed, ok)
	}
	for _, n := range []string{"2026-02-30.json", day + "_.json", day + "_invalid.json", day + "_ba7816bf8f01cfea (1).json"} {
		if _, ok := parseBackupName(n); ok {
			t.Fatalf("accepted %q", n)
		}
	}
}

type dailyPresenceFixture struct{ *backupRecoveryFixture }

func (d *dailyPresenceFixture) GetUploadObject(ctx context.Context, p string) (model.Obj, error) {
	if p == "/backup" {
		return &model.Object{ID: "dir", Name: "backup", IsFolder: true}, nil
	}
	return nil, errors.New("unexpected object lookup")
}
func (d *dailyPresenceFixture) Link(context.Context, model.Obj, model.LinkArgs) (*model.Link, error) {
	return nil, errors.New("presence check tried to download a backup")
}
func TestBackupPresenceSkipsReadAndUpload(t *testing.T) {
	isolateMetadataStore(t)
	d := &dailyPresenceFixture{&backupRecoveryFixture{indexedFixture(1)}}
	m := metadataFor(d)
	db, _ := metadataStore()
	ctx := t.Context()
	if err := db.ConfigureBackup(ctx, m.namespace, "/", true); err != nil {
		t.Fatal(err)
	}
	const day = "2026-12-07"
	d.objects[0].Name = day + ".json"
	for range 2 {
		if err := m.dailyBackup(ctx, db, "/", day, ""); err != nil {
			t.Fatal(err)
		}
	}
	if len(d.objects) != 1 || d.fullCalls.Load() != 2 {
		t.Fatal("expected one directory lookup per presence check")
	}
}

type partialRebuildFixture struct{ *indexedTestDriver }

func (d *partialRebuildFixture) NewRebuildLister() driver.PaginatedLister { return d }
func (d *partialRebuildFixture) ListPage(ctx context.Context, dir model.Obj, cursor string) ([]model.Obj, string, error) {
	return []model.Obj{d.objects[0]}, "", driver.ErrPartialListing
}
func TestPartialRebuildPublishesLastPage(t *testing.T) {
	isolateMetadataStore(t)
	d := &partialRebuildFixture{indexedFixture(1)}
	if _, err := startMetadataRebuild(d, "/", 0); err != nil {
		t.Fatal(err)
	}
	job := waitMetadataJob(t)
	if job.State != "succeeded" || job.Objects != 1 {
		t.Fatalf("%+v", job)
	}
	m := metadataFor(d)
	db, err := metadataStore()
	if err != nil {
		t.Fatal(err)
	}
	st, err := db.Status(t.Context(), m.namespace, "/")
	if err != nil || st.Complete || st.Objects != 1 {
		t.Fatalf("%+v %v", st, err)
	}
}

func TestRebuildKeepsOnlyConfirmedContent(t *testing.T) {
	dir := isolateMetadataStore(t)
	ctx := t.Context()
	db, _ := metadataStore()
	pool, err := pc.OpenPool(ctx, db, filepath.Join(dir, "content"), 4096)
	if err != nil {
		t.Fatal(err)
	}
	d := uploadCacheFixture{indexedFixture(4)}
	d.PersistentCachePolicies = `[{"path":"/","recursive":true,"metadata":true,"content":true}]`
	m := metadataFor(d)
	keys := make([]pc.ContentKey, 0, len(d.objects))
	for i, o := range d.objects {
		if i != 2 {
			o.Modified = time.Unix(123, 0)
		}
		p := "/" + o.Name
		key := m.contentKey(p, pc.Match(m.policies, p), o)
		fill := pool.Reserve(ctx, key)
		if fill == nil {
			t.Fatal("reserve", p)
		}
		if _, err := fill.Write(make([]byte, key.Size)); err != nil {
			t.Fatal(err)
		}
		fill.Finish(ctx, true)
		keys = append(keys, key)
	}
	d.objects[1].Modified = time.Unix(124, 0)
	d.objects = d.objects[:3]
	if _, err := startMetadataRebuild(d, "/", 0, "full"); err != nil {
		t.Fatal(err)
	}
	if job := waitMetadataJob(t); job.State != "succeeded" {
		t.Fatal(job)
	}
	for i, key := range keys {
		f := pool.Open(ctx, key)
		if (f != nil) != (i == 0) {
			t.Fatalf("object %d retained=%t", i, f != nil)
		}
		if f != nil {
			f.Close()
		}
	}
}

func TestRecentDeleteTTLAndScope(t *testing.T) {
	m := metadataMount{namespace: t.Name()}
	const p = "/album/mldata"
	key := m.deletionKey(p)
	now := time.Now()
	recentDeletes.Set(key, now)
	for i := range 300 {
		m.forgetDeleted(fmt.Sprintf("/other/%d", i), false)
	}
	m.forgetDeleted("/albums", true)
	other := metadataMount{namespace: "another"}
	if !m.recentlyDeleted(p) || other.recentlyDeleted(p) {
		t.Fatal("unexpected deletion scope")
	}
	m.forgetDeleted("/album", true)
	if m.recentlyDeleted(p) {
		t.Fatal("parent change retained delete")
	}
	recentDeletes.Set(key, time.Now())
	if !m.recentlyDeleted(p) {
		t.Fatal("newer delete not recognized")
	}
	m.forgetDeleted(p, false)
	if m.recentlyDeleted(p) {
		t.Fatal("exact write retained delete")
	}
	recentDeletes.SetWithTTL(key, now, -time.Second)
	if m.recentlyDeleted(p) {
		t.Fatal("expired delete remained active")
	}
}
