package s3

import (
	"bytes"
	"context"
	"io"
	"testing"

	_ "github.com/OpenListTeam/OpenList/v4/drivers/sqlite"
	"github.com/OpenListTeam/OpenList/v4/internal/conf"
	"github.com/OpenListTeam/OpenList/v4/internal/db"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/internal/op"
	"github.com/OpenListTeam/gofakes3"
)

// Exercise the existing bucket-to-mount adapter without starting a listener.
func TestSQLiteStorageBucket(t *testing.T) {
	ctx := context.Background()
	oldDir := conf.DataDir
	conf.DataDir = t.TempDir()
	t.Cleanup(func() { conf.DataDir = oldDir })
	id, err := op.CreateStorage(ctx, model.Storage{Driver: "SQLite", MountPath: "/sqlite-ml", Addition: `{"database_name":"ml"}`})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := op.DeleteStorageById(ctx, id); err != nil {
			t.Error(err)
		}
	})
	old, oldErr := op.GetSettingItemByKey(conf.S3Buckets)
	if err := op.SaveSettingItem(&model.SettingItem{Key: conf.S3Buckets, Value: `[{"name":"ml","path":"/sqlite-ml"}]`}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if oldErr == nil {
			_ = op.SaveSettingItem(old)
		} else {
			_ = db.DeleteSettingItemByKey(conf.S3Buckets)
			op.SettingCacheUpdate()
		}
	})
	b := newBackend().(*s3Backend)
	key := "album/item"
	for _, data := range [][]byte{[]byte("old"), {0, 1, 2, 3, 4}} {
		if _, err := b.PutObject(ctx, "ml", key, map[string]string{}, bytes.NewReader(data), int64(len(data))); err != nil {
			t.Fatal(err)
		}
		obj, err := b.HeadObject(ctx, "ml", key)
		if err != nil || obj.Size != int64(len(data)) {
			t.Fatalf("HEAD %v, %v", obj, err)
		}
	}
	result, err := b.GetObject(ctx, "ml", key, &gofakes3.ObjectRangeRequest{Start: 1, End: 3})
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(result.Contents)
	result.Contents.Close()
	if err != nil || !bytes.Equal(got, []byte{1, 2, 3}) {
		t.Fatalf("range %x, %v", got, err)
	}
	if _, err := b.PutObject(ctx, "ml", "album", map[string]string{}, bytes.NewReader(nil), 0); err == nil {
		t.Fatal("upload replaced a directory")
	}
	if _, err := b.HeadObject(ctx, "ml", key); err != nil {
		t.Fatalf("directory collision lost child: %v", err)
	}
	_, err = b.DeleteObject(ctx, "ml", key)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = b.HeadObject(ctx, "ml", key); err == nil {
		t.Fatal("HEAD succeeded after delete")
	}
}
