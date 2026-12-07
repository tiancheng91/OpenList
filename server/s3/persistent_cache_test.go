package s3

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/OpenListTeam/OpenList/v4/drivers/local"
	"github.com/OpenListTeam/OpenList/v4/internal/conf"
	"github.com/OpenListTeam/OpenList/v4/internal/db"
	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"github.com/OpenListTeam/OpenList/v4/internal/errs"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/internal/op"
	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/awserr"
	"github.com/aws/aws-sdk-go/aws/credentials"
	"github.com/aws/aws-sdk-go/aws/session"
	awss3 "github.com/aws/aws-sdk-go/service/s3"
)

type fixtureIndexedLocal struct {
	local.Local
	unavailable                        *atomic.Bool
	linkCalls                          *atomic.Int64
	exactCalls, listCalls, backupLists *atomic.Int64
	originURL                          string
}

func (d *fixtureIndexedLocal) Config() driver.Config {
	cfg := d.Local.Config()
	cfg.Name = "FixtureIndexedLocal"
	return cfg
}

func (d *fixtureIndexedLocal) Get(ctx context.Context, p string) (model.Obj, error) {
	if d.unavailable.Load() {
		return nil, errs.TemporaryCapacity
	}
	return d.Local.Get(ctx, p)
}

func (d *fixtureIndexedLocal) SupportsExactUploadLookup() bool { return true }

func (d *fixtureIndexedLocal) GetUploadObject(ctx context.Context, p string) (model.Obj, error) {
	d.exactCalls.Add(1)
	return d.Get(ctx, p)
}

func (d *fixtureIndexedLocal) List(ctx context.Context, dir model.Obj, args model.ListArgs) ([]model.Obj, error) {
	d.listCalls.Add(1)
	if dir.GetName() == "backup" {
		d.backupLists.Add(1)
	}
	if d.unavailable.Load() {
		return nil, errs.TemporaryCapacity
	}
	if dir.GetName() == "bulk-list-fixture" {
		objs := make([]model.Obj, 10001)
		for i := range objs {
			objs[i] = &model.Object{Name: fmt.Sprintf("object-%05d", i), Size: 42}
		}
		return objs, nil
	}
	return d.Local.List(ctx, dir, args)
}

func (d *fixtureIndexedLocal) Remove(ctx context.Context, obj model.Obj) error {
	if d.unavailable.Load() {
		return errs.TemporaryCapacity
	}
	return d.Local.Remove(ctx, obj)
}

func (d *fixtureIndexedLocal) Link(ctx context.Context, obj model.Obj, args model.LinkArgs) (*model.Link, error) {
	d.linkCalls.Add(1)
	if obj.GetName() == "seed.enc" {
		return &model.Link{URL: d.originURL}, nil
	}
	return d.Local.Link(ctx, obj, args)
}

func (*fixtureIndexedLocal) CacheRawContent(_ model.Obj, args model.LinkArgs) bool {
	return args.Type == "" && !args.Redirect
}

func (*fixtureIndexedLocal) EncodePersistentObject(obj model.Obj) (int, []byte, error) {
	var plain *model.Object
	switch obj := obj.(type) {
	case *model.Object:
		plain = obj
	case *model.ObjThumb:
		plain = &obj.Object
	default:
		return 0, nil, errors.New("unexpected fixture object")
	}
	data, err := json.Marshal(plain)
	return 1, data, err
}

func (*fixtureIndexedLocal) DecodePersistentObject(version int, data []byte) (model.Obj, error) {
	if version != 1 {
		return nil, errors.New("invalid fixture version")
	}
	var obj model.Object
	return &obj, json.Unmarshal(data, &obj)
}

func TestPersistentMetadataThroughSignedS3(t *testing.T) {
	ctx := context.Background()
	// This suite shares the application database with other S3 tests, which
	// run serially. Give the cache and filesystem their own test roots.
	oldDir := conf.DataDir
	conf.DataDir = t.TempDir()
	t.Cleanup(func() { conf.DataDir = oldDir })
	var unavailable atomic.Bool
	var linkCalls, exactCalls, listCalls, backupLists atomic.Int64
	seedOrigin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.ServeContent(w, r, "seed.enc", time.Time{}, bytes.NewReader([]byte("encrypted-fixture")))
	}))
	defer seedOrigin.Close()
	op.RegisterDriver(func() driver.Driver {
		return &fixtureIndexedLocal{exactCalls: &exactCalls, listCalls: &listCalls, backupLists: &backupLists, unavailable: &unavailable, linkCalls: &linkCalls, originURL: seedOrigin.URL}
	})
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "seed.enc"), []byte("encrypted-fixture"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"entry-a", "entry-b", "entry-c"} {
		if e := os.WriteFile(filepath.Join(root, name), []byte(name), 0600); e != nil {
			t.Fatal(e)
		}
	}
	const uuid = "ab112233445566778899aabbccddeeff"
	album := filepath.Join(root, "album")
	shard := filepath.Join(album, "chunks", "ab")
	if err := os.MkdirAll(shard, 0700); err != nil {
		t.Fatal(err)
	}
	for _, file := range []string{filepath.Join(album, "legacy"), filepath.Join(shard, uuid)} {
		if err := os.WriteFile(file, []byte("fixture"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	addition, _ := json.Marshal(map[string]any{"root_folder_path": root, "thumbnail": false})
	mount := "/indexed-s3-test"
	id, err := op.CreateStorage(ctx, model.Storage{Driver: "FixtureIndexedLocal", MountPath: mount,
		Addition: string(addition), Proxy: model.Proxy{WebProxy: true}, PersistentCachePolicies: `[{"path":"/","recursive":true,"metadata":true,"content":true}]`})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := op.DeleteStorageById(ctx, id); err != nil {
			t.Error(err)
		}
	})
	for key, value := range map[string]string{
		conf.S3AccessKeyId:     "fixture-public",
		conf.S3SecretAccessKey: "fixture-secret",
		conf.S3Buckets:         `[{"name":"fixture","path":"/indexed-s3-test"},{"name":"mixed","path":"/indexed-s3-test","uuid_layout":{}}]`,
	} {
		old, oldErr := op.GetSettingItemByKey(key)
		if err := op.SaveSettingItem(&model.SettingItem{Key: key, Value: value}); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if oldErr == nil {
				_ = op.SaveSettingItem(old)
			} else {
				_ = db.DeleteSettingItemByKey(key)
				op.SettingCacheUpdate()
			}
		})
	}
	storage, err := op.GetStorageByMountPath(mount)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := op.StartPersistentMetadataRebuild(storage, "/"); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		status, err := op.PersistentMetadataStatus(ctx, storage, "/")
		if err != nil {
			t.Fatal(err)
		}
		data, _ := json.Marshal(status)
		if bytes.Contains(data, []byte(`"state":"succeeded"`)) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("rebuild did not finish: %s", data)
		}
		time.Sleep(time.Millisecond)
	}
	h, err := NewServer(ctx)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(h)
	defer server.Close()
	client := awss3.New(session.Must(session.NewSession(&aws.Config{
		Endpoint: aws.String(server.URL), Region: aws.String("us-east-1"), S3ForcePathStyle: aws.Bool(true),
		MaxRetries: aws.Int(0), Credentials: credentials.NewStaticCredentials("fixture-public", "fixture-secret", ""),
	})))
	bucket, key := aws.String("fixture"), aws.String("seed.enc")
	unavailable.Store(true)
	beforeList := listCalls.Load()
	for _, v := range []int{1, 2} {
		var names []string
		if v == 2 {
			err = client.ListObjectsV2Pages(&awss3.ListObjectsV2Input{Bucket: bucket, Prefix: aws.String("entry-"), MaxKeys: aws.Int64(1)}, func(p *awss3.ListObjectsV2Output, last bool) bool {
				for _, obj := range p.Contents {
					names = append(names, *obj.Key)
				}
				return true
			})
		} else {
			err = client.ListObjectsPages(&awss3.ListObjectsInput{Bucket: bucket, Prefix: aws.String("entry-"), MaxKeys: aws.Int64(1)}, func(p *awss3.ListObjectsOutput, last bool) bool {
				for _, obj := range p.Contents {
					names = append(names, *obj.Key)
				}
				return true
			})
		}
		if err != nil || strings.Join(names, ",") != "entry-a,entry-b,entry-c" || listCalls.Load() != beforeList {
			t.Fatalf("V%d signed LIST: %v, err=%v, remote lists=%d", v, names, err, listCalls.Load()-beforeList)
		}
	}
	albumList, err := client.ListObjectsV2(&awss3.ListObjectsV2Input{Bucket: aws.String("mixed"), Prefix: aws.String("album/")})
	if err != nil || len(albumList.Contents) != 2 || aws.StringValue(albumList.Contents[0].Key) != "album/"+uuid || aws.StringValue(albumList.Contents[1].Key) != "album/legacy" || listCalls.Load() != beforeList {
		t.Fatalf("offline indexed album: %v err=%v driver lists=%d", albumList, err, listCalls.Load()-beforeList)
	}
	head, err := client.HeadObject(&awss3.HeadObjectInput{Bucket: bucket, Key: key})
	if err != nil || aws.Int64Value(head.ContentLength) != 17 {
		t.Fatalf("indexed HEAD: %v %v", head, err)
	}
	get := func(key *string, want string) {
		t.Helper()
		object, err := client.GetObject(&awss3.GetObjectInput{Bucket: bucket, Key: key})
		if err != nil {
			t.Fatal(err)
		}
		defer object.Body.Close()
		data, err := io.ReadAll(object.Body)
		if err != nil || string(data) != want {
			t.Fatalf("GET %s returned %q, %v", *key, data, err)
		}
	}
	rangeInput := &awss3.GetObjectInput{Bucket: bucket, Key: key, Range: aws.String("bytes=1-3")}
	checkRange := func() {
		t.Helper()
		object, err := client.GetObject(rangeInput)
		if err != nil {
			t.Fatal(err)
		}
		defer object.Body.Close()
		data, err := io.ReadAll(object.Body)
		if err != nil || string(data) != "ncr" {
			t.Fatalf("Range returned %q %v", data, err)
		}
	}
	checkRange()
	poolStatus, err := op.PersistentContentStatus()
	if err != nil || poolStatus.Bytes != 0 {
		t.Fatalf("range miss populated cache: %+v, %v", poolStatus, err)
	}
	get(key, "encrypted-fixture")
	callsAfterFill := linkCalls.Load()
	get(key, "encrypted-fixture")
	checkRange()
	if linkCalls.Load() != callsAfterFill {
		t.Fatalf("cache hit requested a new origin link")
	}
	poolStatus, err = op.PersistentContentStatus()
	if err != nil || poolStatus.Bytes != 17 || poolStatus.Hits != 2 {
		t.Fatalf("content cache stats: %+v, %v", poolStatus, err)
	}

	t.Logf("content after range miss, full fill and two hits: %+v", poolStatus)
	req, _ := client.GetObjectRequest(&awss3.GetObjectInput{Bucket: bucket, Key: key})
	signed, err := req.Presign(time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.Get(signed)
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil || resp.StatusCode != 200 || string(data) != "encrypted-fixture" {
		t.Fatalf("presigned GET returned %d %q %v", resp.StatusCode, data, err)
	}
	resp, err = http.Get(server.URL + "/fixture/seed.enc")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("unsigned GET returned %d", resp.StatusCode)
	}
	for _, read := range []func() error{
		func() error {
			_, err := client.HeadObject(&awss3.HeadObjectInput{Bucket: bucket, Key: aws.String("miss")})
			return err
		},
		func() error {
			_, err := client.GetObject(&awss3.GetObjectInput{Bucket: bucket, Key: aws.String("miss")})
			return err
		},
	} {
		var failure awserr.RequestFailure
		if err := read(); !errors.As(err, &failure) || failure.StatusCode() != 503 {
			t.Fatalf("remote capacity error became %v", err)
		}
	}
	before := listCalls.Load()
	denied := aws.String("unverified.enc")
	if _, err := client.PutObject(&awss3.PutObjectInput{Bucket: bucket, Key: denied, Body: bytes.NewReader([]byte("data"))}); err == nil {
		t.Fatal("upload proceeded after lookup failure")
	}
	if _, err := os.Stat(filepath.Join(root, *denied)); !os.IsNotExist(err) {
		t.Fatalf("unexpected target after failed lookup: %v", err)
	}
	unavailable.Store(false)
	if err := op.ConfigureMetadataBackup(ctx, storage, "/", true); err != nil {
		t.Fatal(err)
	}
	if err := op.CreateMetadataBackup(ctx, storage, "/"); err != nil {
		t.Fatal(err)
	}
	if err := op.CreateMetadataBackup(ctx, storage, "/"); err != nil {
		t.Fatal(err)
	}
	if delta := listCalls.Load() - before; delta != backupLists.Load() || delta == 0 {
		t.Fatalf("expected only reserved backup directory listings, got %d out of %d", backupLists.Load(), delta)
	}
	t.Run("whole bucket with daily backup and shards", func(t *testing.T) {
		versions, err := filepath.Glob(filepath.Join(root, "backup", "*.json"))
		if err != nil || len(versions) != 1 {
			t.Fatalf("backup files %v: %v", versions, err)
		}
		raw, e := os.ReadFile(versions[0])
		if e != nil {
			t.Fatal(e)
		}
		_, dateErr := time.Parse("2006-01-02.json", filepath.Base(versions[0]))
		if dateErr != nil || bytes.Contains(raw, []byte("\"signature\"")) {
			t.Fatal("unexpected daily snapshot format")
		}
		var keys []string
		err = client.ListObjectsV2Pages(&awss3.ListObjectsV2Input{Bucket: aws.String("mixed"), MaxKeys: aws.Int64(2)}, func(page *awss3.ListObjectsV2Output, last bool) bool {
			for _, obj := range page.Contents {
				keys = append(keys, aws.StringValue(obj.Key))
			}
			return true
		})
		want := []string{"album/" + uuid, "album/legacy", "backup/" + filepath.Base(versions[0]), "entry-a", "entry-b", "entry-c", "seed.enc"}
		if err != nil || !slices.Equal(keys, want) {
			t.Fatalf("whole bucket keys=%v want=%v err=%v", keys, want, err)
		}
	})
	before = listCalls.Load()
	fresh := aws.String("write.enc")
	if _, err := client.PutObject(&awss3.PutObjectInput{Bucket: bucket, Key: fresh, Body: bytes.NewReader([]byte("write"))}); err != nil {
		t.Fatal(err)
	}
	get(fresh, "write")
	if _, err := client.PutObject(&awss3.PutObjectInput{Bucket: bucket, Key: fresh, Body: bytes.NewReader([]byte("newer"))}); err != nil {
		t.Fatal(err)
	}
	get(fresh, "newer")

	multi := aws.String("multipart.enc")
	start, err := client.CreateMultipartUpload(&awss3.CreateMultipartUploadInput{Bucket: bucket, Key: multi})
	if err != nil {
		t.Fatal(err)
	}
	part, err := client.UploadPart(&awss3.UploadPartInput{Bucket: bucket, Key: multi, UploadId: start.UploadId, PartNumber: aws.Int64(1), Body: bytes.NewReader([]byte("part"))})
	if err != nil {
		t.Fatal(err)
	}
	_, err = client.CompleteMultipartUpload(&awss3.CompleteMultipartUploadInput{Bucket: bucket, Key: multi, UploadId: start.UploadId, MultipartUpload: &awss3.CompletedMultipartUpload{Parts: []*awss3.CompletedPart{{PartNumber: aws.Int64(1), ETag: part.ETag}}}})
	if err != nil {
		t.Fatal(err)
	}
	if listCalls.Load() != before || exactCalls.Load() < 3 {
		t.Fatalf("uploads made %d directory lists and %d exact calls", listCalls.Load()-before, exactCalls.Load())
	}
	get(multi, "part")

	results, err := client.ListObjectsV2(&awss3.ListObjectsV2Input{Bucket: bucket, Prefix: aws.String("write")})
	if err != nil || len(results.Contents) != 1 || aws.StringValue(results.Contents[0].Key) != *fresh {
		t.Fatalf("LIST: %v %v", results, err)
	}
	unavailable.Store(true)
	if _, e := client.DeleteObject(&awss3.DeleteObjectInput{Bucket: bucket, Key: fresh}); e == nil {
		t.Fatal("delete reported success despite driver failure")
	}
	unavailable.Store(false)
	if _, err := client.DeleteObject(&awss3.DeleteObjectInput{Bucket: bucket, Key: fresh}); err != nil {
		t.Fatal(err)
	}
	var failure awserr.RequestFailure
	if _, err := client.HeadObject(&awss3.HeadObjectInput{Bucket: bucket, Key: fresh}); !errors.As(err, &failure) || failure.StatusCode() != 404 {
		t.Fatalf("HEAD after DELETE: %v", err)
	}
	if err := op.ClearPersistentMetadata(ctx, storage, "/"); err != nil {
		t.Fatal(err)
	}
	rebuild := func(want string) {
		t.Helper()
		if _, err := op.StartPersistentMetadataRebuild(storage, "/"); err != nil {
			t.Fatal(err)
		}
		for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); {
			status, e := op.PersistentMetadataStatus(ctx, storage, "/")
			if e != nil {
				t.Fatal(e)
			}
			data, _ := json.Marshal(status)
			if bytes.Contains(data, []byte(`"state":"`+want+`"`)) {
				return
			}
			if want != "failed" && bytes.Contains(data, []byte(`"state":"failed"`)) {
				t.Fatal(string(data))
			}
			time.Sleep(time.Millisecond)
		}
		t.Fatal("backup job timed out")
	}
	rebuild("succeeded")
	unavailable.Store(true)
	get(multi, "part")
	if _, err := client.HeadObject(&awss3.HeadObjectInput{Bucket: bucket, Key: fresh}); !errors.As(err, &failure) || failure.StatusCode() != 503 {
		t.Fatalf("restored deleted key: %v", err)
	}
	unavailable.Store(false)
	versions, err := filepath.Glob(filepath.Join(root, "backup", "*.json"))
	if err != nil || len(versions) != 1 {
		t.Fatalf("unexpected backup files: %v", versions)
	}
	if err := os.WriteFile(versions[0], []byte("{}"), 0600); err != nil {
		t.Fatal(err)
	}
	rebuild("failed")
	unavailable.Store(true)
	get(multi, "part")

	// The first page fills this directory from a single complete remote list.
	// Take the origin offline for all subsequent AWS continuation requests.
	unavailable.Store(false)
	if err := os.Mkdir(filepath.Join(root, "bulk-list-fixture"), 0700); err != nil {
		t.Fatal(err)
	}
	beforeBulk := listCalls.Load()
	count, pages := 0, 0
	err = client.ListObjectsV2Pages(&awss3.ListObjectsV2Input{Bucket: bucket, Prefix: aws.String("bulk-list-fixture/"), MaxKeys: aws.Int64(1000)}, func(page *awss3.ListObjectsV2Output, last bool) bool {
		pages++
		for _, obj := range page.Contents {
			want := fmt.Sprintf("bulk-list-fixture/object-%05d", count)
			if aws.StringValue(obj.Key) != want || aws.Int64Value(obj.Size) != 42 {
				t.Fatalf("entry %d: got %s", count, aws.StringValue(obj.Key))
			}
			count++
		}
		unavailable.Store(true)
		return true
	})
	if err != nil || count != 10001 || pages != 11 || listCalls.Load() != beforeBulk+1 {
		t.Fatalf("backup enumeration: %d keys, %d pages, %d origin lists, err=%v", count, pages, listCalls.Load()-beforeBulk, err)
	}

}
