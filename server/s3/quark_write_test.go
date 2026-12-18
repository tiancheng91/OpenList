package s3

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/json"
	"fmt"
	"github.com/OpenListTeam/gofakes3"
	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/credentials"
	"github.com/aws/aws-sdk-go/aws/session"
	awss3 "github.com/aws/aws-sdk-go/service/s3"
	"io"
	"net/http"
	"net/http/httptest"
	"path"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/OpenListTeam/OpenList/v4/drivers/base"
	_ "github.com/OpenListTeam/OpenList/v4/drivers/quark_uc"
	"github.com/OpenListTeam/OpenList/v4/internal/conf"
	"github.com/OpenListTeam/OpenList/v4/internal/db"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/internal/op"
	"github.com/go-resty/resty/v2"
)

// No outbound network: both cloud API and object-store requests terminate
// here. Keep the real S3 backend, index, driver, hashing and multipart writer.
const pendingUploadName = "147224f4-ad98-4054-b9fa-5d77bd2c3db5"

type quarkWriteOrigin struct {
	collisionRank                        int
	detailMisses, detailReads            int
	delayedPath                          string
	postUploadReads                      int
	blocking, resume                     chan struct{}
	coldProbes                           int
	watchedPath                          string
	pathLookups, albumLists              int
	allowAlbumList                       bool
	uploadName, uploadParent, uploadPath string
	rapidBody                            []byte
	failRootDetail                       bool
	rootLists                            int
	mkdirParent                          string
	omitCode                             bool
	scheme                               string
	paths                                map[string]string
	content                              map[string][]byte
	pending                              []byte
	taskPolls, deleteRequests            int
	nextID                               int
	renameStillRunning                   bool
	renameChecks, uploadRequests         int
}

func (o *quarkWriteOrigin) RoundTrip(r *http.Request) (*http.Response, error) {
	w := httptest.NewRecorder()
	w.Header().Set("Content-Type", "application/json")
	response := func(data any) {
		msg := map[string]any{"status": 200, "data": data}
		if !o.omitCode {
			msg["code"] = 0
		}
		_ = json.NewEncoder(w).Encode(msg)
	}
	if r.URL.Host == "fixture.oss.invalid" && r.URL.Path == "/object" {
		switch r.Method {
		case "PUT":
			p, e := io.ReadAll(r.Body)
			if e != nil {
				return nil, e
			}
			o.pending = append(o.pending, p...)
			w.Header().Set("ETag", "fixture")
		case "POST":
			response(nil)
		default:
			return nil, fmt.Errorf("unexpected OSS method %s", r.Method)
		}
		return w.Result(), nil
	}
	if r.URL.Host != "drive.quark.cn" {
		return nil, fmt.Errorf("wrong OSS host %q", r.URL.Host)
	}
	switch strings.TrimPrefix(r.URL.Path, "/1/clouddrive") {
	case "/config":
		response(nil)
	case "/file/sort":
		if r.URL.Query().Get("pdir_fid") == "folder" && r.URL.Query().Get("_sort") == "updated_at:desc" {
			o.coldProbes++
			io.WriteString(w, `{"code":0,"metadata":{"_total":1},"data":{"list":[{"fid":"cold-fid","pdir_fid":"folder","file_name":"cold-uuid","file":true,"size":17}]}}`)
			return w.Result(), nil
		}
		if (o.allowAlbumList || r.URL.Query().Get("_sort") == "updated_at:desc") && r.URL.Query().Get("pdir_fid") == "album-folder" {
			o.albumLists++
			var entries []map[string]any
			for p, id := range o.paths {
				if path.Dir(p) == "/ente/12345" {
					entries = append(entries, map[string]any{"fid": id, "file_name": path.Base(p), "file": true, "size": len(o.content[id])})
				}
			}
			total := len(entries)
			if o.collisionRank > 0 {
				query := r.URL.Query()
				if query.Get("_page") != "1" || query.Get("_size") != "200" || query.Get("_sort") != "updated_at:desc" {
					return nil, fmt.Errorf("unexpected collision query")
				}
				entries = nil
				total = 15000
				for len(entries) < o.collisionRank-1 {
					name := fmt.Sprintf("other-%d", len(entries))
					entries = append(entries, map[string]any{"fid": name, "file_name": name, "file": true, "size": 1})
				}
				original := strings.TrimSuffix(o.uploadPath, "(1)")
				entries = append(entries, map[string]any{"fid": o.paths[original], "file_name": path.Base(original), "file": true, "size": 3})
				entries = entries[:200]
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"status": 200, "code": 0, "metadata": map[string]int{"_total": total, "_page": 1}, "data": map[string]any{"list": entries}})
			return w.Result(), nil
		}
		if r.URL.Query().Get("pdir_fid") != "0" {
			return nil, fmt.Errorf("unexpected directory listing inside policy root")
		}
		o.rootLists++
		_, _ = io.WriteString(w, `{"status":200,"code":0,"metadata":{"_total":1,"_page":1},"data":{"list":[{"fid":"folder","file_name":"ente","dir":true}]}}`)
	case "/file/info/path_list":
		var q struct {
			Paths []string `json:"file_path"`
		}
		if err := json.NewDecoder(r.Body).Decode(&q); err != nil {
			return nil, err
		}
		hits := make([]map[string]any, 0)
		for _, p := range q.Paths {
			if p == o.delayedPath && o.paths[p] != "" {
				o.postUploadReads++
				if o.postUploadReads == 1 && o.rapidBody != nil {
					hits = append(hits, map[string]any{"file_path": p, "fid": "stale", "file_name": path.Base(p), "file": true, "size": len(o.rapidBody)})
				}
				if o.postUploadReads == 2 {
					hits = append(hits, map[string]any{"file_path": p, "fid": o.paths[p], "file_name": path.Base(p), "file": true, "size": len(o.content[o.paths[p]])})
				}
				continue
			}
			if p == o.watchedPath {
				o.pathLookups++
			}
			if fid := o.paths[p]; fid != "" && (p == "/ente" || fid == "album-folder") {
				hit := map[string]any{"file_path": p, "fid": fid}
				if fid == "album-folder" || !o.failRootDetail {
					hit["dir"] = true
					hit["file"] = false
					hit["file_name"] = path.Base(p)
				}
				hits = append(hits, hit)
			}
		}
		response(hits)
	case "/file":
		if r.Method == "POST" {
			var q struct {
				Name   string `json:"file_name"`
				Parent string `json:"pdir_fid"`
			}
			if err := json.NewDecoder(r.Body).Decode(&q); err != nil {
				return nil, err
			}
			if q.Name == "chunks" || q.Name == "ab" {
				for parent, fid := range o.paths {
					if fid == q.Parent {
						id := "dir-" + q.Name
						o.paths[path.Join(parent, q.Name)] = id
						response(map[string]any{"fid": id, "file_name": q.Name, "pdir_fid": q.Parent})
						return w.Result(), nil
					}
				}
				return nil, fmt.Errorf("unknown mkdir parent")
			}
			o.mkdirParent = q.Parent
			w.WriteHeader(http.StatusTooManyRequests)
			return w.Result(), nil
		}
		id := r.URL.Query().Get("fids")
		if id == "folder" && !o.failRootDetail {
			var unrelated []map[string]string
			for i := 0; i < 8; i++ {
				unrelated = append(unrelated, map[string]string{"fid": fmt.Sprint(i), "file_name": "ente"})
			}
			response(map[string]any{"list": unrelated})
			return w.Result(), nil
		}
		if o.failRootDetail && id == "folder" {
			response(map[string]any{"list": []any{}})
			return w.Result(), nil
		}
		for p, fid := range o.paths {
			if fid == id {
				record := map[string]any{"fid": fid, "file_name": path.Base(p), "dir": p == "/ente" || fid == "album-folder", "size": len(o.content[fid])}
				if o.omitCode {
					response([]any{record})
				} else if id == "folder" {
					response(record)
				} else {
					response(map[string]any{"list": []any{record}})
				}
				return w.Result(), nil
			}
		}
		return nil, fmt.Errorf("unknown FID")
	case "/file/rename":
		var q struct {
			ID   string `json:"fid"`
			Name string `json:"file_name"`
		}
		if err := json.NewDecoder(r.Body).Decode(&q); err != nil {
			return nil, err
		}
		if q.Name == "reject-uuid" && o.paths["/ente/12345/reject-uuid(1)"] == q.ID {
			w.WriteHeader(http.StatusConflict)
			return w.Result(), nil
		}
		for p, id := range o.paths {
			if id == q.ID && !o.renameStillRunning {
				delete(o.paths, p)
				o.paths[path.Join(path.Dir(p), q.Name)] = id
				break
			}
		}
		response(map[string]any{"task_id": "rename-task", "finish": false})
	case "/file/delete":
		o.deleteRequests++
		var q struct {
			IDs []string `json:"filelist"`
		}
		if err := json.NewDecoder(r.Body).Decode(&q); err != nil {
			return nil, err
		}
		for _, id := range q.IDs {
			for p, fid := range o.paths {
				if fid == id {
					delete(o.paths, p)
					delete(o.content, id)
				}
			}
		}
		response(map[string]any{"task_id": "delete-task", "finish": false})
	case "/task":
		if r.Method == "GET" && r.URL.Query().Get("task_id") == "rename-task" && (r.URL.Query().Get("retry_index") == "0" || r.URL.Query().Get("retry_index") == "1") {
			o.renameChecks++
			status := 2
			if o.renameStillRunning {
				status = 1
			}
			response(map[string]any{"task_id": "rename-task", "status": status})
			break
		}
		o.taskPolls++
		return nil, fmt.Errorf("unexpected task poll after delete acknowledgement")
	case "/file/upload/pre":
		o.uploadRequests++
		var q struct {
			Name   string `json:"file_name"`
			Parent string `json:"pdir_fid"`
		}
		if e := json.NewDecoder(r.Body).Decode(&q); e != nil {
			return nil, e
		}
		if q.Name == "blocking-upload" {
			close(o.blocking)
			<-o.resume
		}
		o.uploadName, o.uploadParent, o.uploadPath = q.Name, q.Parent, ""
		for parent, fid := range o.paths {
			if q.Parent == fid {
				o.uploadPath = path.Join(parent, q.Name)
				break
			}
		}
		if o.uploadPath == "" {
			return nil, fmt.Errorf("unknown upload parent")
		}
		o.pending = nil
		fmt.Fprintf(w, `{"code":0,"data":{"task_id":"t","upload_id":"u","obj_key":"object","upload_url":"%s://oss.invalid","bucket":"fixture"},"metadata":{"part_size":4}}`, o.scheme)
	case "/file/download":
		var q struct {
			IDs []string `json:"fids"`
		}
		if err := json.NewDecoder(r.Body).Decode(&q); err != nil || len(q.IDs) != 1 || q.IDs[0] != o.paths["/ente/uuid"] {
			return nil, fmt.Errorf("unexpected download metadata lookup")
		}
		o.detailReads++
		if o.detailMisses > 0 {
			o.detailMisses--
			response([]any{})
			break
		}
		response([]any{map[string]any{"fid": q.IDs[0], "pdir_fid": "folder", "file_name": "uuid", "size": len(o.content[q.IDs[0]])}})
	case "/file/update/hash":
		if o.rapidBody != nil {
			if o.paths["/ente/uuid"] != "" {
				return nil, fmt.Errorf("existing file was not moved before hash completion")
			}
			o.nextID++
			id := fmt.Sprint(o.nextID)
			o.paths["/ente/uuid"] = id
			o.content[id] = bytes.Clone(o.rapidBody)
			response(map[string]any{"finish": true, "fid": id, "pdir_fid": "folder", "size": len(o.rapidBody)})
			return w.Result(), nil
		}
		response(map[string]any{"finish": false})
	case "/file/upload/auth":
		response(map[string]string{"auth_key": "fixture"})
	case "/file/upload/finish":
		o.nextID++
		id := fmt.Sprint(o.nextID)
		if o.paths[o.uploadPath] != "" {
			return nil, fmt.Errorf("existing file was not moved before replacement")
		}
		if o.collisionRank > 0 || o.uploadName == "reject-uuid" {
			o.paths[o.uploadPath] = "hidden-original"
			o.content["hidden-original"] = []byte("old")
			o.uploadName += "(1)"
			o.uploadPath += "(1)"
		}
		o.paths[o.uploadPath] = id
		o.content[id] = bytes.Clone(o.pending)
		if o.uploadName == pendingUploadName || o.uploadPath == o.delayedPath {
			response(map[string]any{"finish": true})
			return w.Result(), nil
		}
		response(map[string]any{"finish": true, "fid": id, "pdir_fid": o.uploadParent, "file_name": o.uploadName, "size": len(o.pending)})
	default:
		return nil, fmt.Errorf("unexpected directory listing or API %s", r.URL.Path)
	}
	return w.Result(), nil
}

func TestS3QuarkWritesWithDailyBackup(t *testing.T) {
	ctx := context.Background()
	origin := &quarkWriteOrigin{paths: map[string]string{"/ente": "folder"}, content: map[string][]byte{}}
	oldClient, oldResty := base.HttpClient, base.RestyClient
	base.HttpClient = &http.Client{Transport: origin}
	base.RestyClient = resty.NewWithClient(base.HttpClient)
	t.Cleanup(func() { base.HttpClient, base.RestyClient = oldClient, oldResty })
	oldDir := conf.DataDir
	conf.DataDir = t.TempDir()
	t.Cleanup(func() { conf.DataDir = oldDir })
	const mount = "/quark-write-test"
	id, e := op.CreateStorage(ctx, model.Storage{Driver: "Quark", MountPath: mount, Addition: `{"root_folder_id":"0"}`, PersistentCachePolicies: `[{"path":"/ente","recursive":true,"metadata":true}]`})
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() {
		if err := op.DeleteStorageById(ctx, id); err != nil {
			t.Error(err)
		}
	})
	old, oldErr := op.GetSettingItemByKey(conf.S3Buckets)
	if e := op.SaveSettingItem(&model.SettingItem{Key: conf.S3Buckets, Value: `[{"name":"photos","path":"/quark-write-test/ente"}]`}); e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() {
		if oldErr == nil {
			_ = op.SaveSettingItem(old)
		} else {
			_ = db.DeleteSettingItemByKey(conf.S3Buckets)
			op.SettingCacheUpdate()
		}
	})
	d, e := op.GetStorageByMountPath(mount)
	if e != nil {
		t.Fatal(e)
	}
	if e := op.ConfigureMetadataBackup(ctx, d, "/ente", true); e != nil {
		t.Fatal(e)
	}
	backend := &s3Backend{meta: new(sync.Map), uploads: new(sync.Map), listDir: getDirEntries}
	handler := gofakes3.New(backend, gofakes3.WithV4Auth(map[string]string{"fixture-public": "fixture-secret"}), gofakes3.WithIntegrityCheck(true)).Server()
	client := awss3.New(session.Must(session.NewSession(&aws.Config{Endpoint: aws.String("http://s3.invalid"), Region: aws.String("us-east-1"), S3ForcePathStyle: aws.Bool(true), Credentials: credentials.NewStaticCredentials("fixture-public", "fixture-secret", "")})))
	for _, tc := range []struct {
		name, scheme string
		omitCode     bool
	}{{"create", "http", false}, {"overwrite", "http", false}, {"status-without-code", "http", true}, {"identical-retry", "http", false}} {
		t.Run(tc.name, func(t *testing.T) {
			origin.scheme, origin.omitCode = tc.scheme, tc.omitCode
			body := "encrypted-" + tc.name
			if tc.name == "identical-retry" {
				origin.detailMisses = 1
				origin.rapidBody = bytes.Clone(origin.content[origin.paths["/ente/uuid"]])
				body = string(origin.rapidBody)
			}
			uploads := origin.uploadRequests
			request, _ := client.PutObjectRequest(&awss3.PutObjectInput{Bucket: aws.String("photos"), Key: aws.String("uuid"), Body: strings.NewReader(body)})
			signed, headers, err := request.PresignRequest(time.Minute)
			if err != nil {
				t.Fatal(err)
			}
			put := httptest.NewRequest(http.MethodPut, signed, strings.NewReader(body))
			for k, vs := range headers {
				for _, v := range vs {
					put.Header.Add(k, v)
				}
			}
			out := httptest.NewRecorder()
			handler.ServeHTTP(out, put)
			if out.Code != http.StatusOK || out.Header().Get("ETag") != fmt.Sprintf(`"%x"`, md5.Sum([]byte(body))) {
				t.Fatalf("PUT returned HTTP %d, ETag %q: %s", out.Code, out.Header().Get("ETag"), out.Body.String())
			}
			if tc.name == "identical-retry" && (origin.detailReads != 2 || origin.uploadRequests != uploads+1) {
				t.Fatalf("expected one upload and two detail reads, got %d and %d", origin.uploadRequests-uploads, origin.detailReads)
			}
			if got := string(origin.content[origin.paths["/ente/uuid"]]); got != body {
				t.Fatalf("stored %q instead of %q", got, body)
			}
			if len(origin.content) != 1 {
				t.Fatalf("expected a single stored version after PUT, got %d", len(origin.content))
			}
			head, _ := client.HeadObjectRequest(&awss3.HeadObjectInput{Bucket: aws.String("photos"), Key: aws.String("uuid")})
			signedHead, err := head.Presign(time.Minute)
			if err != nil {
				t.Fatal(err)
			}
			reply := httptest.NewRecorder()
			handler.ServeHTTP(reply, httptest.NewRequest(http.MethodHead, signedHead, nil))
			if reply.Code != http.StatusOK || reply.Header().Get("Content-Length") != strconv.Itoa(len(body)) {
				t.Fatalf("HEAD after stored PUT returned HTTP %d, length %q", reply.Code, reply.Header().Get("Content-Length"))
			}
		})
	}
	t.Run("completed upload with unavailable FID details", func(t *testing.T) {
		origin.detailMisses = 2
		origin.delayedPath = "/ente/uuid"
		defer func() { origin.delayedPath = ""; origin.postUploadReads = 0 }()
		uploads, details := origin.uploadRequests, origin.detailReads
		body := string(origin.rapidBody)
		_, err := backend.PutObject(ctx, "photos", "uuid", nil, strings.NewReader(body), int64(len(body)))
		if err != nil || origin.detailReads != details+2 || origin.uploadRequests != uploads+1 {
			t.Fatalf("completed write failed: %v, detail reads=%d uploads=%d", err, origin.detailReads-details, origin.uploadRequests-uploads)
		}
		head, err := backend.HeadObject(ctx, "photos", "uuid")
		if err != nil || head.Size != int64(len(body)) || origin.postUploadReads != 2 {
			t.Fatalf("HEAD must recover the current FID after stale path response: %v, %v, reads=%d", head, err, origin.postUploadReads)
		}
	})
	t.Run("delayed path after finish without FID", func(t *testing.T) {
		origin.rapidBody = nil
		origin.delayedPath = "/ente/delayed"
		defer func() { origin.delayedPath = "" }()
		uploads, lists := origin.uploadRequests, origin.rootLists
		if _, err := backend.PutObject(ctx, "photos", "delayed", nil, strings.NewReader("data"), 4); err != nil {
			t.Fatal(err)
		}
		head, err := backend.HeadObject(ctx, "photos", "delayed")
		if err != nil || head.Size != 4 || origin.postUploadReads != 2 || origin.uploadRequests != uploads+1 || origin.rootLists != lists {
			t.Fatalf("head=%v err=%v path reads=%d uploads=%d lists=%d", head, err, origin.postUploadReads, origin.uploadRequests-uploads, origin.rootLists-lists)
		}
	})
	t.Run("HEAD of confirmed upload while another PUT is in flight", func(t *testing.T) {
		origin.rapidBody = nil
		origin.blocking, origin.resume = make(chan struct{}), make(chan struct{})
		completed := make(chan error, 1)
		go func() {
			_, err := backend.PutObject(ctx, "photos", "blocking-upload", nil, strings.NewReader("abcd"), 4)
			completed <- err
		}()
		select {
		case <-origin.blocking:
		case err := <-completed:
			t.Fatalf("upload exited before driver write: %v", err)
		case <-time.After(5 * time.Second):
			close(origin.resume)
			t.Fatal("upload did not reach driver")
		}
		// A second PUT in the same directory must commit while the first
		// is parked in the driver's upload/pre call.
		other, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		_, siblingErr := backend.PutObject(other, "photos", "sibling", nil, strings.NewReader("1234"), 4)
		sibling, siblingHeadErr := backend.HeadObject(other, "photos", "sibling")
		// Recover a cold row once, even with the unrelated mutation active.
		for range 2 {
			cold, e := backend.HeadObject(other, "photos", "cold-uuid")
			if e != nil || cold.Size != 17 {
				t.Errorf("cold HEAD during PUT: %v %v", cold, e)
			}
		}
		head, err := backend.HeadObject(ctx, "photos", "uuid")
		close(origin.resume)
		if writeErr := <-completed; writeErr != nil {
			t.Fatal(writeErr)
		}
		if siblingErr != nil || siblingHeadErr != nil || sibling.Size != 4 {
			t.Fatalf("sibling PUT and immediate HEAD: put=%v head=%v object=%v", siblingErr, siblingHeadErr, sibling)
		}
		if origin.coldProbes != 1 {
			t.Fatalf("cold HEAD searched %d times", origin.coldProbes)
		}
		if err != nil || head.Size != int64(len(origin.content[origin.paths["/ente/uuid"]])) {
			t.Fatalf("confirmed object hidden during concurrent PUT: %v %v", head, err)
		}
	})
	t.Run("HEAD restores indexed row after exact path miss", func(t *testing.T) {
		for i := 0; i < 2; i++ {
			head, err := backend.HeadObject(ctx, "photos", "cold-uuid")
			if err != nil || head.Size != 17 {
				t.Fatalf("cold HEAD: %v %v", head, err)
			}
		}
		if origin.coldProbes != 1 {
			t.Fatalf("expected one parent probe across two HEADs, got %d", origin.coldProbes)
		}
		if _, err := backend.HeadObject(ctx, "photos", "other-only"); err == nil {
			t.Fatal("accepted same name from another parent")
		}
	})
	if origin.rootLists != 0 {
		t.Fatalf("S3 writes listed the mount root %d times", origin.rootLists)
	}
	t.Run("multipart completion into cold nested directory", func(t *testing.T) {
		origin.rapidBody = nil
		origin.paths["/ente/12345"] = "album-folder"
		const key = "12345/multipart"
		id, err := backend.CreateMultipartUpload(ctx, "photos", key, nil)
		if err != nil {
			t.Fatal(err)
		}
		etag, err := backend.UploadPart(ctx, "photos", key, id, 1, 4, strings.NewReader("data"))
		if err != nil {
			t.Fatal(err)
		}
		_, _, err = backend.CompleteMultipartUpload(ctx, "photos", key, id, &gofakes3.CompleteMultipartUploadRequest{Parts: []gofakes3.CompletedPart{{PartNumber: 1, ETag: etag}}})
		if err != nil || origin.uploadParent != "album-folder" || string(origin.content[origin.paths["/ente/"+key]]) != "data" || origin.rootLists != 0 {
			t.Fatalf("parent=%s lists=%d err=%v", origin.uploadParent, origin.rootLists, err)
		}
	})
	t.Run("accepted delete in incomplete parent", func(t *testing.T) {
		const key = "12345/mldata"
		put := func(body string) {
			t.Helper()
			if _, err := backend.PutObject(ctx, "photos", key, nil, strings.NewReader(body), int64(len(body))); err != nil {
				t.Fatal(err)
			}
		}
		put("old")
		if _, err := backend.DeleteObject(ctx, "photos", key); err != nil {
			t.Fatal(err)
		}
		origin.watchedPath = "/ente/" + key
		origin.pathLookups = 0
		probes, deletes := origin.albumLists, origin.deleteRequests
		if _, err := backend.DeleteObject(ctx, "photos", key); err != nil {
			t.Fatal(err)
		}
		for range 2 {
			if _, err := backend.HeadObject(ctx, "photos", key); s3ErrorCode(err) != gofakes3.ErrNoSuchKey {
				t.Fatalf("HEAD after delete: %v", err)
			}
		}
		if _, err := backend.GetObject(ctx, "photos", key, nil); s3ErrorCode(err) != gofakes3.ErrNoSuchKey {
			t.Fatalf("GET after delete: %v", err)
		}
		if origin.pathLookups != 0 || origin.albumLists != probes || origin.deleteRequests != deletes {
			t.Fatal("recent delete reached remote lookup")
		}
		put("replacement")
		head, err := backend.HeadObject(ctx, "photos", key)
		if err != nil || head.Size != 11 {
			t.Fatalf("HEAD after recreation: %v, %v", head, err)
		}
		if _, err := backend.DeleteObject(ctx, "photos", key); err != nil {
			t.Fatal(err)
		}
		origin.pathLookups = 0
	})
	t.Run("UUID PUT uses published membership and preserves overwrite", func(t *testing.T) {
		const first = "12345/ab112233445566778899aabbccddeeff"
		const second = "12345/53cab700-9df5-438e-aa0f-c3c3746115d3"
		put := func(key, body string) {
			t.Helper()
			if _, e := backend.PutObject(ctx, "photos", key, nil, strings.NewReader(body), int64(len(body))); e != nil {
				t.Fatal(e)
			}
		}
		origin.watchedPath = "/ente/" + first
		put(first, "cold")
		if origin.pathLookups != 1 {
			t.Fatalf("incomplete directory: %d target lookups", origin.pathLookups)
		}
		origin.allowAlbumList = true
		_, e := op.List(ctx, d, "/ente/12345", model.ListArgs{SkipHook: true})
		origin.allowAlbumList = false
		if e != nil || origin.albumLists != 1 {
			t.Fatalf("publish album: %v, lists=%d", e, origin.albumLists)
		}
		origin.watchedPath = "/ente/12345/missing-prefix"
		origin.pathLookups = 0
		if _, err := getDirEntries(ctx, mount+origin.watchedPath); err != gofakes3.ErrNoSuchKey || origin.pathLookups != 0 || origin.albumLists != 1 {
			t.Fatalf("indexed absent prefix reached remote: err=%v lookups=%d lists=%d", err, origin.pathLookups, origin.albumLists)
		}
		origin.watchedPath = "/ente/" + second
		origin.pathLookups = 0
		put(second, "new")
		oldID := origin.paths[origin.watchedPath]
		put(second, "replacement")
		id := origin.paths[origin.watchedPath]
		if origin.pathLookups != 0 || id == "" || id == oldID || string(origin.content[id]) != "replacement" {
			t.Fatalf("complete directory: lookups=%d, original=%q, current=%q", origin.pathLookups, oldID, id)
		}
		head, e := backend.HeadObject(ctx, "photos", second)
		if e != nil || head.Size != 11 {
			t.Fatalf("HEAD after replacement: %v %v", head, e)
		}
		pendingKey := "12345/" + pendingUploadName
		put(pendingKey, "pending")
		// The upload finished without a FID. LIST omits only this member and
		// HEAD can still verify it without a negative cache hit.
		listArgs := model.ListArgs{SkipHook: true, Refresh: true}
		for _, args := range []model.ListArgs{{SkipHook: true}, listArgs} {
			visible, e := op.List(ctx, d, "/ente/12345", args)
			if e != nil || len(visible) != 3 || origin.albumLists != 1 {
				t.Fatalf("pending LIST: count=%d lists=%d err=%v", len(visible), origin.albumLists, e)
			}
			for _, o := range visible {
				if o.GetName() == pendingUploadName {
					t.Fatal("LIST exposed pending upload")
				}
			}
		}
		prefix := &gofakes3.Prefix{Prefix: "12345/", HasPrefix: true, Delimiter: "/", HasDelimiter: true}
		listed, listErr := backend.ListBucket(ctx, "photos", prefix, gofakes3.ListBucketPage{})
		if listErr != nil || len(listed.Contents) != 3 || origin.albumLists != 1 {
			t.Fatalf("pending S3 LIST: result=%+v calls=%d err=%v", listed, origin.albumLists, listErr)
		}
		for _, item := range listed.Contents {
			if item.Key == pendingKey {
				t.Fatal("pending key leaked into S3 LIST")
			}
		}
		head, e = backend.HeadObject(ctx, "photos", pendingKey)
		if e != nil || head.Size != 7 {
			t.Fatalf("recover pending upload: %v %v", head, e)
		}
		files, e := op.List(ctx, d, "/ente/12345", listArgs)
		if e != nil || len(files) != 4 || origin.albumLists != 2 {
			t.Fatalf("HEAD failed to restore directory listing: count=%d, lists=%d, err=%v", len(files), origin.albumLists, e)
		}

		// A complete parent plus a confirmed delete is an exact local miss.
		origin.watchedPath = "/ente/" + pendingKey
		origin.pathLookups = 0
		beforeDeletes, beforePolls := origin.deleteRequests, origin.taskPolls
		if _, err := backend.DeleteObject(ctx, "photos", pendingKey); err != nil {
			t.Fatal(err)
		}
		if origin.deleteRequests-beforeDeletes != 1 || origin.taskPolls != beforePolls {
			t.Fatal("expected one DELETE and zero task reads")
		}
		for range 2 {
			if _, err := backend.HeadObject(ctx, "photos", pendingKey); s3ErrorCode(err) != gofakes3.ErrNoSuchKey {
				t.Fatalf("HEAD after delete: %v", err)
			}
		}
		if origin.pathLookups != 0 || origin.albumLists != 2 {
			t.Fatalf("deleted key triggered remote lookup: exact=%d lists=%d", origin.pathLookups, origin.albumLists)
		}

		t.Run("replace missed original using numbered upload FID", func(t *testing.T) {
			const key = "12345/duplicate-uuid"
			origin.collisionRank = 200
			defer func() { origin.collisionRank = 0 }()
			uploads, lists, deletes := origin.uploadRequests, origin.albumLists, origin.deleteRequests
			_, err := backend.PutObject(ctx, "photos", key, nil, strings.NewReader("data"), 4)
			if err != nil || origin.uploadRequests != uploads+1 || origin.albumLists != lists+1 || origin.deleteRequests != deletes+1 {
				t.Fatalf("suffix recovery: %v, writes=%d lists=%d deletes=%d", err, origin.uploadRequests-uploads, origin.albumLists-lists, origin.deleteRequests-deletes)
			}
			if string(origin.content[origin.paths["/ente/"+key]]) != "data" || origin.paths["/ente/"+key+"(1)"] != "" || origin.content["hidden-original"] != nil {
				t.Fatal("original key did not resolve exclusively to the new bytes")
			}
			listed, e := op.List(ctx, d, "/ente/12345", listArgs)
			matches := 0
			for _, entry := range listed {
				if entry.GetName() == path.Base(key) && entry.GetID() == origin.paths["/ente/"+key] {
					matches++
				}
			}
			if e != nil || matches != 1 || origin.albumLists != lists+1 {
				t.Fatalf("numbered overwrite not listed exactly once from index: matches=%d err=%v", matches, e)
			}
			head, err := backend.HeadObject(ctx, "photos", key)
			if err != nil || head.Size != 4 || origin.albumLists != lists+1 {
				t.Fatalf("HEAD did not use the corrected index: %v %v", head, err)
			}
		})

		put(pendingKey, "recreated")
		if origin.pathLookups == 0 {
			t.Fatal("recreation skipped exact lookup after accepted async delete")
		}

		origin.renameStillRunning = true
		checks, uploads := origin.renameChecks, origin.uploadRequests
		_, err := backend.PutObject(ctx, "photos", second, nil, strings.NewReader("retry"), 5)
		origin.renameStillRunning = false
		if err == nil || origin.renameChecks != checks+2 || origin.uploadRequests != uploads || origin.paths["/ente/"+second] != id {
			t.Fatal("unconfirmed rename did not stop overwrite before upload")
		}
	})
	origin.failRootDetail = true
	err := op.CreateMetadataBackup(ctx, d, "/ente")
	if origin.rootLists != 1 || origin.mkdirParent != "folder" || err == nil || !strings.Contains(err.Error(), "create backup directory") {
		t.Fatalf("expected mkdir using remotely resolved root, lists=%d parent=%q err=%v", origin.rootLists, origin.mkdirParent, err)
	}

	t.Run("failed promotion restores old file", func(t *testing.T) {
		const key = "12345/reject-uuid"
		deletes := origin.deleteRequests
		_, err := backend.PutObject(ctx, "photos", key, nil, strings.NewReader("data"), 4)
		if err == nil || origin.deleteRequests != deletes || origin.paths["/ente/"+key] != "hidden-original" || string(origin.content["hidden-original"]) != "old" {
			t.Fatalf("failed promotion lost original: %v", err)
		}
	})
	t.Run("original at rank 201 stays outside the collision page", func(t *testing.T) {
		origin.collisionRank = 201
		defer func() { origin.collisionRank = 0 }()
		const key = "12345/outside-page"
		lists, deletes, renames := origin.albumLists, origin.deleteRequests, origin.renameChecks
		_, err := backend.PutObject(ctx, "photos", key, nil, strings.NewReader("data"), 4)
		if err == nil || !strings.Contains(err.Error(), "one-page limit") || origin.albumLists != lists+1 ||
			origin.deleteRequests != deletes || origin.renameChecks != renames || origin.paths["/ente/"+key] != "hidden-original" {
			t.Fatalf("unexpected out-of-page recovery: %v, lists=%d", err, origin.albumLists-lists)
		}
	})
	t.Run("opt-in shard mkdir returns FID", func(t *testing.T) {
		origin.rapidBody = nil
		layout := Bucket{Name: "photos", Path: mount + "/ente", Layout: &UUIDLayout{Write: true}}
		raw, _ := json.Marshal([]Bucket{layout})
		if err := op.SaveSettingItem(&model.SettingItem{Key: conf.S3Buckets, Value: string(raw)}); err != nil {
			t.Fatal(err)
		}
		const key = "ab112233445566778899aabbccddeeff"
		if _, err := backend.PutObject(ctx, "photos", key, nil, strings.NewReader("data"), 4); err != nil {
			t.Fatal(err)
		}
		if string(origin.content[origin.paths["/ente/chunks/ab/"+key]]) != "data" {
			t.Fatal("wrong physical destination")
		}
		if _, err := backend.HeadObject(ctx, "photos", key); err != nil {
			t.Fatal(err)
		}
		if origin.rootLists != 1 {
			t.Fatal("sharded PUT/HEAD called List")
		}
	})

}
