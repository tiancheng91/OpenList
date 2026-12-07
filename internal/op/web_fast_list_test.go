package op

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"testing"

	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"github.com/OpenListTeam/OpenList/v4/internal/errs"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
)

type webListFixture struct {
	indexedTestDriver
	objects  []model.Obj
	requests []int
	failAt   int
}

func (*webListFixture) Config() driver.Config {
	return driver.Config{Name: "Quark", NoCache: true}
}

func (d *webListFixture) ListPage(_ context.Context, _ model.Obj, cursor string) ([]model.Obj, string, error) {
	offset, _ := strconv.Atoi(cursor)
	d.requests = append(d.requests, offset)
	if d.failAt != 0 && offset == d.failAt {
		return nil, "", fixtureListFailure
	}
	end := min(offset+4, len(d.objects))
	if end == len(d.objects) {
		return d.objects[offset:end], "", nil
	}
	return d.objects[offset:end], strconv.Itoa(end), nil
}

func newWebListFixture() *webListFixture {
	d := &webListFixture{}
	d.Storage = model.Storage{ID: 41002, MountPath: "/web-list", PersistentCacheRevision: "test", PersistentCachePolicies: `[{"path":"/","recursive":true,"web_fast_list":true}]`}
	d.RootID = driver.RootID{RootFolderID: "root"}
	for i := range 40 {
		id := strconv.Itoa(i)
		d.objects = append(d.objects, &model.Object{Name: id, ID: id})
	}
	return d
}

func TestWebFastListIsolatesMergedDirectory(t *testing.T) {
	webListSnapshots.Purge()
	ctx := context.Background()
	d := newWebListFixture()
	web := model.ListArgs{WebDirectory: true}
	if files, err := List(ctx, d, "/", web); err != nil || len(files) != 40 || len(d.requests) != 10 {
		t.Fatalf("initial scan: entries=%d calls=%d err=%v", len(files), len(d.requests), err)
	}
	d.requests = nil
	d.objects = append([]model.Obj{&model.Object{Name: "new", ID: "new"}}, d.objects...)
	files, err := List(ctx, d, "/", web)
	if err != nil || len(files) != 41 || len(d.requests) != 5 {
		t.Fatalf("warm listing: entries=%d calls=%d err=%v", len(files), len(d.requests), err)
	}
	for i, obj := range files {
		if obj.GetID() != d.objects[i].GetID() {
			t.Fatalf("shifted page lost object at %d: %s", i, obj.GetID())
		}
	}
	if _, err := List(ctx, d, "/", model.ListArgs{}); err != nil || d.fullCalls.Load() != 1 {
		t.Fatalf("authoritative List reused web data: %v", err)
	}
	if _, err := List(ctx, d, "/", model.ListArgs{WebDirectory: true, Refresh: true}); err != nil || d.fullCalls.Load() != 2 {
		t.Fatalf("explicit refresh did not use full List: %v", err)
	}
	d.requests = nil
	if _, err := List(ctx, d, "/", web); err != nil || len(d.requests) != 11 {
		t.Fatalf("explicit refresh did not invalidate quick snapshot: %d %v", len(d.requests), err)
	}
}

func TestWebFastListScansRemainingPagesAfterBrokenSeam(t *testing.T) {
	ctx := context.Background()
	d := newWebListFixture()
	old := append([]model.Obj(nil), d.objects...)
	for i := 17; i <= 19; i++ {
		id := fmt.Sprintf("replacement-%d", i)
		d.objects[i] = &model.Object{Name: id, ID: id}
	}
	files, pages, merged, err := readWebPages(ctx, d, nil, old)
	if err != nil || merged || pages != 10 || len(files) != 40 {
		t.Fatalf("did not scan remaining pages: entries=%d pages=%d merged=%t err=%v", len(files), pages, merged, err)
	}
	d.failAt = 20
	files, _, merged, err = readWebPages(ctx, d, nil, old)
	if !errors.Is(err, fixtureListFailure) || merged || files != nil {
		t.Fatalf("failed remaining page should preserve error, merged=%t err=%v", merged, err)
	}
}

func TestWebFastListRejectsAmbiguousIDs(t *testing.T) {
	d := newWebListFixture()
	old := append([]model.Obj(nil), d.objects...)
	old[24] = old[23]
	if _, ok := joinWebPages(d.objects[:20], old); ok {
		t.Fatal("accepted ambiguous snapshot IDs")
	}
}

func TestWebFastListDropsTailAfterDirectoryShrinks(t *testing.T) {
	webListSnapshots.Purge()
	ctx := context.Background()
	d := newWebListFixture()
	web := model.ListArgs{WebDirectory: true}
	for _, size := range []int{40, 20, 21} {
		d.objects = d.objects[:size]
		if size == 21 {
			d.objects[20] = &model.Object{ID: "replacement", Name: "replacement"}
		}
		files, err := List(ctx, d, "/", web)
		if err != nil || len(files) != size || files[size-1].GetID() != d.objects[size-1].GetID() {
			t.Fatalf("directory size %d: returned %d entries, err=%v", size, len(files), err)
		}
	}
}

func TestWebFastListNonRecursiveDirectory(t *testing.T) {
	d := newWebListFixture()
	d.PersistentCachePolicies = `[{"path":"/photos","web_fast_list":true}]`
	if !webFastListEnabled(d, "/photos") || webFastListEnabled(d, "/photos/album") {
		t.Fatal("non-recursive listing policy must only enable the selected directory")
	}
	d.PersistentCachePolicies = `[{"path":"/","recursive":true,"web_fast_list":true},{"path":"/photos"}]`
	if webFastListEnabled(d, "/photos") || !webFastListEnabled(d, "/photos/album") {
		t.Fatal("a non-recursive override must not hide a recursive ancestor in child directories")
	}
}

type transientWebPageFixture struct {
	*webListFixture
	retried bool
}

func (d *transientWebPageFixture) ListPage(ctx context.Context, dir model.Obj, cursor string) ([]model.Obj, string, error) {
	if cursor == "20" && !d.retried {
		d.requests = append(d.requests, 20)
		d.retried = true
		return nil, "", errs.TemporaryCapacity
	}
	return d.webListFixture.ListPage(ctx, dir, cursor)
}

func TestWebPageRetryKeepsPreviousPages(t *testing.T) {
	d := &transientWebPageFixture{webListFixture: newWebListFixture()}
	files, _, _, err := readWebPages(context.Background(), d, nil, nil)
	want := []int{0, 4, 8, 12, 16, 20, 20, 24, 28, 32, 36}
	if err != nil || len(files) != 40 || !slices.Equal(d.requests, want) {
		t.Fatalf("entries=%d offsets=%v err=%v", len(files), d.requests, err)
	}
}
