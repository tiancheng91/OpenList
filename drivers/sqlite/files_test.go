package sqlite

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/OpenListTeam/OpenList/v4/internal/conf"
	"github.com/OpenListTeam/OpenList/v4/internal/errs"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/internal/op"
	"github.com/OpenListTeam/OpenList/v4/internal/stream"
	"github.com/OpenListTeam/OpenList/v4/pkg/http_range"
)

func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}

func store(t *testing.T) *SQLite {
	t.Helper()
	dir := conf.DataDir
	conf.DataDir = t.TempDir()
	t.Cleanup(func() { conf.DataDir = dir })
	d := must(op.GetDriver("SQLite"))().(*SQLite)
	d.DatabaseName = "ml"
	d.MaxObjectMiB = 1
	if err := d.Init(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { d.Drop(context.Background()) })
	return d
}

func upload(name, data string, size int64) *stream.FileStream {
	return &stream.FileStream{Obj: &model.Object{Name: name, Size: size}, Reader: strings.NewReader(data)}
}

func TestFileLifecycle(t *testing.T) {
	d := store(t)
	ctx := t.Context()
	root := must(d.GetRoot(ctx))
	dir := must(d.MakeDir(ctx, root, "相册"))
	dst := must(d.MakeDir(ctx, root, "dest"))
	file := must(d.Put(ctx, dir, upload("模型", "abcdef", 6), nil))
	list := must(d.List(ctx, dir, model.ListArgs{}))
	if len(list) != 1 || list[0].GetID() != file.GetID() {
		t.Fatal(list)
	}
	link := must(d.Link(ctx, file, model.LinkArgs{}))
	read := func(l *model.Link, start, length int64) string {
		r := must(l.RangeReader.RangeRead(ctx, http_range.Range{Start: start, Length: length}))
		defer r.Close()
		return string(must(io.ReadAll(r)))
	}
	if got := read(link, 1, 3); got != "bcd" {
		t.Fatal(got)
	}
	file2 := must(d.Put(ctx, dir, upload("模型", "updated", 7), nil))
	if file2.GetID() != file.GetID() {
		t.Fatal("overwrite changed identity")
	}
	if _, err := link.RangeReader.RangeRead(ctx, http_range.Range{Length: -1}); err == nil {
		t.Fatal("stale link returned overwritten bytes")
	}
	copyObj := must(d.Copy(ctx, file2, dst))
	if copyObj.GetID() == file2.GetID() {
		t.Fatal("copy reused source id")
	}
	must(d.Rename(ctx, copyObj, "copy"))
	must(d.Move(ctx, dir, dst))
	if _, err := d.Move(ctx, dst, dir); err == nil {
		t.Fatal("allowed cycle")
	}
	if err := d.Drop(ctx); err != nil {
		t.Fatal(err)
	}
	if err := d.Init(ctx); err != nil {
		t.Fatal(err)
	}
	file2 = must(d.Get(ctx, "/dest/相册/模型"))
	if got := read(must(d.Link(ctx, file2, model.LinkArgs{})), 0, -1); got != "updated" {
		t.Fatal(got)
	}
	if err := d.Remove(ctx, dir); err != nil {
		t.Fatal(err)
	}
	if _, err := d.Get(ctx, "/dest/相册/模型"); !errs.IsObjectNotFound(err) {
		t.Fatal(err)
	}
	if got := read(must(d.Link(ctx, must(d.Get(ctx, "/dest/copy")), model.LinkArgs{})), 0, -1); got != "updated" {
		t.Fatal(got)
	}
}

func TestUploadBoundaries(t *testing.T) {
	d := store(t)
	ctx := t.Context()
	root := must(d.GetRoot(ctx))
	file := must(d.Put(ctx, root, upload("data", "", 0), nil))
	link := must(d.Link(ctx, file, model.LinkArgs{}))
	r := must(link.RangeReader.RangeRead(ctx, http_range.Range{Length: -1}))
	defer r.Close()
	if len(must(io.ReadAll(r))) != 0 {
		t.Fatal("expected empty file")
	}
	unknown := must(d.Put(ctx, root, upload("data", "123", -1), nil))
	if unknown.GetSize() != 3 {
		t.Fatal(unknown)
	}
	for _, f := range []*stream.FileStream{upload("data", "x", 2), upload("data", strings.Repeat("x", 1<<20+1), -1), upload("../bad", "", 0)} {
		if _, err := d.Put(ctx, root, f, nil); err == nil {
			t.Fatal("accepted bad upload")
		}
	}
	if got := must(d.Get(ctx, "/data")); got.GetSize() != 3 {
		t.Fatal("failed upload replaced existing file")
	}
	must(d.MakeDir(ctx, root, "folder"))
	if _, err := d.Put(ctx, root, upload("folder", "a", 1), nil); !errors.Is(err, errs.ObjectAlreadyExists) {
		t.Fatal(err)
	}
	if _, err := d.MakeDir(ctx, file, "child"); err == nil {
		t.Fatal("file accepted a child")
	}
	if err := d.Remove(ctx, root); err == nil {
		t.Fatal("removed root")
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := d.Put(canceled, root, upload("cancel", "x", 1), nil); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	for pragma, want := range map[string]string{"journal_mode": "wal", "synchronous": "2", "busy_timeout": "5000", "foreign_keys": "1", "cache_size": "-32768"} {
		var got string
		if err := d.active.Load().QueryRow("PRAGMA " + pragma).Scan(&got); err != nil || got != want {
			t.Errorf("%s = %s, %v", pragma, got, err)
		}
	}
}

func TestLargeDirectory(t *testing.T) {
	d := store(t)
	ctx := t.Context()
	// Seed a large flat directory in one transaction to exercise listing and exact lookup.
	_, err := d.active.Load().ExecContext(ctx, `WITH RECURSIVE seq(n) AS
 (SELECT 1 UNION ALL SELECT n+1 FROM seq WHERE n<30000)
 INSERT INTO entries(parent,name,directory,size,created,modified,md5,data)
 SELECT 1,printf('file-%05d',n),0,0,1,1,'d41d8cd98f00b204e9800998ecf8427e',x'' FROM seq`)
	if err != nil {
		t.Fatal(err)
	}
	list := must(d.List(ctx, must(d.GetRoot(ctx)), model.ListArgs{}))
	if len(list) != 30000 || list[29999].GetName() != "file-30000" {
		t.Fatal("incomplete directory")
	}
	if must(d.Get(ctx, "/file-27891")).GetID() != list[27890].GetID() {
		t.Fatal("incorrect lookup")
	}
}

func TestConcurrentOverwrite(t *testing.T) {
	d := store(t)
	ctx := t.Context()
	root := must(d.GetRoot(ctx))
	const workers = 12
	results := make(chan error, workers)
	for i := range workers {
		go func() {
			data := strings.Repeat(string(rune('a'+i)), 4096)
			_, err := d.Put(ctx, root, upload("key", data, 4096), nil)
			results <- err
		}()
	}
	for range workers {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	items := must(d.List(ctx, root, model.ListArgs{}))
	if len(items) != 1 {
		t.Fatal("duplicate key")
	}
	link := must(d.Link(ctx, items[0], model.LinkArgs{}))
	r := must(link.RangeReader.RangeRead(ctx, http_range.Range{Length: -1}))
	defer r.Close()
	data := string(must(io.ReadAll(r)))
	if len(data) != 4096 || strings.Repeat(data[:1], 4096) != data {
		t.Fatal("torn overwrite")
	}
}
