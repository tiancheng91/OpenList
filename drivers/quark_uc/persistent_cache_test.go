package quark

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/OpenListTeam/OpenList/v4/drivers/base"
	"github.com/OpenListTeam/OpenList/v4/internal/conf"
	"github.com/OpenListTeam/OpenList/v4/internal/errs"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/internal/op"
	"github.com/OpenListTeam/OpenList/v4/internal/stream"
	"github.com/go-resty/resty/v2"
)

func TestQuarkAndUCAdvertiseCache(t *testing.T) {
	for _, name := range []string{"Quark", "UC"} {
		info := op.GetDriverInfoMap()[name]
		_, err := op.GetDriver(name)
		if err != nil {
			t.Fatal(err)
		}
		advertised := false
		for _, item := range info.Common {
			if item.Name == "persistent_cache_policies" {
				advertised = true
			}
		}
		if !advertised {
			t.Fatalf("unexpected cache eligibility for %s", name)
		}
	}
}

func TestPersistentQuarkPaginationAndObjectCodec(t *testing.T) {
	previous := base.RestyClient
	base.RestyClient = resty.New()
	t.Cleanup(func() { base.RestyClient = previous })
	var mode atomic.Int32
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/file/download" {
			var request struct {
				IDs []string `json:"fids"`
			}
			if json.NewDecoder(r.Body).Decode(&request) != nil || len(request.IDs) != 1 || request.IDs[0] != "fid-100" {
				w.WriteHeader(400)
				return
			}
			_, _ = fmt.Fprint(w, `{"status":200,"code":0,"data":[{"download_url":"https://fixture.invalid/object"}]}`)
			return
		}
		page, _ := strconv.Atoi(r.URL.Query().Get("_page"))
		if mode.Load() == 2 {
			w.Header().Set("Retry-After", "2")
			w.WriteHeader(429)
			return
		}
		if r.URL.Path != "/file/sort" || r.URL.Query().Get("pdir_fid") != "root" {
			w.WriteHeader(400)
			return
		}
		count := 100
		if page == 2 {
			count = 2
		}
		files := make([]File, 0, count)
		for index := 0; index < count; index++ {
			i := (page-1)*100 + index
			files = append(files, File{Fid: fmt.Sprintf("fid-%d", i), FileName: fmt.Sprintf("object&amp;%d", i), Category: 2, File: true, Size: 29})
		}
		total := 102
		if mode.Load() == 1 {
			total = 103
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"code": 0, "status": 200, "data": map[string]any{"list": files}, "metadata": map[string]int{"_page": page, "_total": total}})
	}))
	defer origin.Close()
	d := &QuarkOrUC{Addition: Addition{Cookie: "fake-auth-cookie"}, conf: Conf{api: origin.URL}}
	ctx := context.Background()
	dir := &model.Object{ID: "root", IsFolder: true}
	first, next, err := d.ListPage(ctx, dir, "")
	if err != nil || len(first) != 100 || next == "" {
		t.Fatalf("first page: %d %q %v", len(first), next, err)
	}
	second, end, err := d.ListPage(ctx, dir, next)
	if err != nil || len(second) != 2 || end != "" {
		t.Fatalf("last page: %d %q %v", len(second), end, err)
	}
	version, data, err := d.EncodePersistentObject(second[0])
	if err != nil {
		t.Fatal(err)
	}
	obj, err := d.DecodePersistentObject(version, data)
	if err != nil {
		t.Fatal(err)
	}
	file, ok := obj.(*File)
	if !ok || file.GetName() != "object&100" || file.Category != 2 || file.GetID() != "fid-100" {
		t.Fatalf("restored unexpected object: %#v", obj)
	}
	link, err := d.Link(ctx, file, model.LinkArgs{})
	if err != nil || link.URL != "https://fixture.invalid/object" {
		t.Fatalf("restored private object cannot open link: %v %v", link, err)
	}
	mode.Store(1)
	if _, _, err := d.ListPage(ctx, dir, next); err == nil {
		t.Fatal("published a page after total changed")
	}
	mode.Store(2)
	_, _, err = d.ListPage(ctx, dir, "")
	var retry interface{ RetryDelay() (time.Duration, bool) }
	if !errors.Is(err, errs.TemporaryCapacity) || !errors.As(err, &retry) {
		t.Fatalf("lost rate limit status: %v", err)
	}
	delay, retryable := retry.RetryDelay()
	if delay != 2*time.Second || !retryable {
		t.Fatalf("lost Retry-After: %v %t", delay, retryable)
	}
}

func TestUploadResultRequiresConfirmedTarget(t *testing.T) {
	input := &stream.FileStream{Obj: &model.Object{Name: "new.enc", Size: 17}}
	for _, tc := range []struct {
		response string
		verified bool
	}{
		{`{"finish":true,"fid":"abc"}`, false},
		{`{"finish":true,"fid":"abc","file_name":"new.enc","pdir_fid":"parent","size":17}`, true},
		{`{"finish":true,"fid":"abc","file_name":"new.enc","pdir_fid":"parent","size":17,"file":false}`, false},
		{`{"finish":true,"fid":"abc","file_name":"new.enc","pdir_fid":"other","size":17}`, false},
		{`{"finish":false,"fid":"abc","file_name":"new.enc","pdir_fid":"parent","size":17,"file":true,"category":0,"updated_at":1710000000000}`, false},
		{`{"finish":true,"fid":"abc","file_name":"new (1).enc","pdir_fid":"parent","size":17,"file":true,"category":0,"updated_at":1710000000000}`, false},
		{`{"finish":true,"fid":"abc","file_name":"new.enc","pdir_fid":"parent","size":17,"file":true,"category":0,"updated_at":1710000000000}`, true},
	} {
		var result uploadResult
		if err := json.Unmarshal([]byte(tc.response), &result); err != nil {
			t.Fatal(err)
		}
		got := result.verified("parent", input)
		if (got != nil) != tc.verified {
			t.Fatalf("unexpected validation result for %s", tc.response)
		}
	}
}

func TestQuarkRebuildPageSize(t *testing.T) {
	previous := base.RestyClient
	base.RestyClient = resty.New()
	t.Cleanup(func() { base.RestyClient = previous })
	const total = 10736
	d := &QuarkOrUC{}
	d.config.Name = "UC"
	if d.metadataPageSize(true) != 100 {
		t.Fatal("changed UC page size")
	}
	d.config.Name = "Quark"
	if d.metadataPageSize(false) != 100 {
		t.Fatal("changed interactive page size")
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		page, _ := strconv.Atoi(r.URL.Query().Get("_page"))
		if r.URL.Query().Get("_size") != "200" || page < 1 || page > 54 {
			http.Error(w, "bad pagination", 400)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		start := (page - 1) * 200
		files := make([]File, 0, 200)
		for i := start; i < min(start+200, total); i++ {
			files = append(files, File{Fid: strconv.Itoa(i)})
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"data": map[string]any{"list": files}, "metadata": map[string]int{"_page": page, "_total": total}})
	}))
	defer server.Close()
	d.conf.api = server.URL
	cursor := ""
	count := 0
	for page := 1; ; page++ {
		objects, next, err := d.listPage(context.Background(), &model.Object{ID: "root"}, cursor, true, d.metadataPageSize(true))
		if err != nil {
			t.Fatal(err)
		}
		for _, obj := range objects {
			if obj.GetID() != strconv.Itoa(count) {
				t.Fatalf("unexpected ID at %d", count)
			}
			count++
		}
		if next == "" {
			if count != total || page != 54 {
				t.Fatalf("%d entries in %d pages", count, page)
			}
			break
		}
		cursor = next
	}
}

func TestExactUploadLookup(t *testing.T) {
	old := base.RestyClient
	base.RestyClient = resty.New()
	t.Cleanup(func() { base.RestyClient = old })
	for _, tc := range []struct {
		name, response   string
		missing, success bool
	}{
		{"new", `{"code":0,"data":[]}`, true, false},
		{"inline-file", `{"code":0,"data":[{"file_path":"/dir/a","fid":"abc","file_name":"a","file":true,"size":9}]}`, false, true},
		{"existing", `{"code":0,"data":[{"file_path":"/dir/a","fid":"abc"}]}`, false, true},
		{"unrelated-fid-detail", `{"code":0,"data":[{"file_path":"/dir/a","fid":"abc"}]}`, false, true},
		{"status-missing-file", `{"status":200,"data":[]}`, true, false},
		{"missing-envelope", `{"data":[]}`, false, false},
		{"unauthorized", `{"status":401,"data":[]}`, false, false},
		{"business-error", `{"status":200,"code":123,"data":[]}`, false, false},
		{"invalid", `{"code":0}`, false, false},
		{"failed", `{"status":500,"code":0,"data":[]}`, false, false},
		{"mismatch", `{"code":0,"data":[{"file_path":"/dir/b","fid":"abc"}]}`, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				switch r.URL.Path {
				case "/file/info/path_list":
					var q struct {
						Paths     []string `json:"file_path"`
						Namespace string   `json:"namespace"`
					}
					if r.Method != "POST" || json.NewDecoder(r.Body).Decode(&q) != nil || len(q.Paths) != 1 || q.Namespace != "0" {
						t.Error("invalid path request")
						return
					}
					if tc.name == "unrelated-fid-detail" && q.Paths[0] == "/dir" {
						fmt.Fprint(w, `{"code":0,"data":[{"file_path":"/dir","fid":"parent"}]}`)
						return
					}
					if q.Paths[0] != "/dir/a" {
						t.Error("unexpected exact path request")
					}
					fmt.Fprint(w, tc.response)
				case "/file":
					if tc.name == "unrelated-fid-detail" {
						fmt.Fprint(w, `{"code":0,"data":[{"fid":"wrong"}]}`)
						return
					}
					if tc.name != "existing" || r.Method != "GET" || r.URL.Query().Get("fids") != "abc" {
						t.Error("unexpected detail request")
					}
					fmt.Fprint(w, `{"code":0,"data":{"list":[{"fid":"abc","file_name":"a","dir":false,"size":9}]}}`)
				case "/file/sort":
					if tc.name != "unrelated-fid-detail" || r.URL.Query().Get("pdir_fid") != "parent" {
						t.Error("unexpected parent probe")
						return
					}
					fmt.Fprint(w, `{"code":0,"metadata":{"_total":2},"data":{"list":[{"fid":"wrong","file_name":"a","file":true,"size":7},{"fid":"abc","file_name":"a","file":true,"size":9}]}}`)
				default:
					t.Errorf("unexpected endpoint %s", r.URL.Path)
					w.WriteHeader(400)
				}
			}))
			defer srv.Close()
			d := &QuarkOrUC{conf: Conf{api: srv.URL}}
			d.RootFolderID = "0"
			o, err := d.GetUploadObject(context.Background(), "/dir/a")
			if tc.missing != errors.Is(err, errs.ObjectNotFound) || tc.success != (err == nil) || (tc.success && (o.GetSize() != 9 || o.IsDir() || o.GetID() != "abc")) {
				t.Fatalf("lookup: %v, %v", o, err)
			}
		})
	}
}

func TestMutationRequiresRemoteConfirmation(t *testing.T) {
	old := base.RestyClient
	base.RestyClient = resty.New()
	t.Cleanup(func() { base.RestyClient = old })
	for _, tc := range []struct {
		body         string
		ok, accepted bool
	}{
		{`{"code":0,"status":200,"data":{"finish":true}}`, true, true},
		{`{"code":123,"status":200}`, false, false}, {`{}`, false, false},
		{`{"code":0,"data":{"task_id":"task","finish":false}}`, false, true},
	} {
		t.Run(tc.body, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				fmt.Fprint(w, tc.body)
			}))
			defer srv.Close()
			d := &QuarkOrUC{conf: Conf{api: srv.URL}}
			if err := d.Remove(context.Background(), &File{Fid: "test"}); (err == nil) != tc.ok {
				t.Fatalf("delete: %v", err)
			}
			d.config.Name = "Quark"
			if err := d.Remove(context.Background(), &File{Fid: "test"}); (err == nil) != tc.accepted {
				t.Fatalf("Quark delete: %v", err)
			}
			if obj, err := d.Rename(context.Background(), &File{Fid: "test"}, "other"); (err == nil) != tc.accepted || (obj != nil) != tc.ok {
				t.Fatalf("rename: %v", err)
			}
		})
	}
}

func TestParentProbeRejectsIncompleteOrForeignPage(t *testing.T) {
	old := base.RestyClient
	base.RestyClient = resty.New()
	t.Cleanup(func() { base.RestyClient = old })
	for _, tc := range []struct {
		name        string
		total       int
		childParent string
		missing     bool
	}{
		{"empty", 0, "", true}, {"foreign", 1, "another-directory", false}, {"over-budget", 101, "0", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/file/sort" || r.URL.Query().Get("pdir_fid") != "0" || r.URL.Query().Get("_page") != "1" {
					t.Errorf("unexpected request %s", r.URL)
				}
				list := make([]map[string]any, 0)
				for i := 0; i < min(100, tc.total); i++ {
					list = append(list, map[string]any{"fid": strconv.Itoa(i), "file": true, "size": 7, "file_name": fmt.Sprint("other", i), "pdir_fid": tc.childParent})
				}
				w.Header().Set("Content-Type", "application/json")
				json.NewEncoder(w).Encode(map[string]any{"code": 0, "metadata": map[string]int{"_total": tc.total}, "data": map[string]any{"list": list}})
			}))
			defer srv.Close()
			d := &QuarkOrUC{conf: Conf{api: srv.URL}}
			d.RootFolderID = "0"
			_, err := d.FindMissingReadObject(t.Context(), "/mldata")
			if err == nil || errors.Is(err, errs.ObjectNotFound) != tc.missing {
				t.Fatalf("unexpected lookup error: %v", err)
			}
		})
	}
}

func TestQuarkDependentRenameConfirmation(t *testing.T) {
	old := base.RestyClient
	base.RestyClient = resty.New()
	t.Cleanup(func() { base.RestyClient = old })
	for _, tc := range []struct {
		name, first, last string
		success           bool
	}{
		{"completed", `{"code":0,"data":{"status":2,"task_id":"rename"}}`, "", true},
		{"running", `{"code":0,"data":{"status":1}}`, `{"code":0,"data":{"status":1}}`, false},
		{"completed on retry", `{"code":0,"data":{"status":1}}`, `{"code":0,"data":{"status":2}}`, true},
		{"service unavailable", "503", `{"code":0,"data":{"status":2}}`, true},
		{"missing status", `{"code":0,"data":{}}`, `{"code":0,"data":{"status":2}}`, true},
		{"slow first response", "slow running", `{"code":0,"data":{"status":2}}`, true},
		{"failed", `{"code":0,"data":{"status":3}}`, "", false},
		{"wrong-task", `{"code":0,"data":{"status":2,"task_id":"other"}}`, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var submissions, reads atomic.Int32
			firstResponse := make(chan time.Time, 1)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				switch r.URL.Path {
				case "/file/rename":
					submissions.Add(1)
					fmt.Fprint(w, `{"status":200,"data":{"task_id":"rename"}}`)
				case "/task":
					attempt := reads.Add(1) - 1
					if r.Method != "GET" || r.URL.Query().Get("task_id") != "rename" || r.URL.Query().Get("retry_index") != strconv.Itoa(int(attempt)) {
						t.Error("unexpected task request")
					}
					body := tc.first
					if attempt > 0 {
						body = tc.last
						if tc.first == "slow running" && time.Since(<-firstResponse) < 250*time.Millisecond {
							t.Error("retried before the delay after the first response elapsed")
						}
					}
					switch body {
					case "503":
						w.WriteHeader(http.StatusServiceUnavailable)
					case "slow running":
						time.Sleep(300 * time.Millisecond)
						firstResponse <- time.Now()
						fmt.Fprint(w, `{"code":0,"data":{"status":1}}`)
					default:
						fmt.Fprint(w, body)
					}
				default:
					t.Errorf("unexpected endpoint: %s", r.URL.Path)
				}
			}))
			defer srv.Close()
			d := &QuarkOrUC{conf: Conf{api: srv.URL}}
			d.config.Name = "Quark"
			obj, err := d.Rename(context.WithValue(t.Context(), conf.RequireRenameCompletionKey, true), &File{Fid: "id"}, "new")
			wantReads := int32(1)
			if tc.last != "" {
				wantReads++
			}
			if (err == nil) != tc.success || (obj != nil) != tc.success || submissions.Load() != 1 || reads.Load() != wantReads {
				t.Fatalf("obj=%v err=%v submissions=%d reads=%d", obj, err, submissions.Load(), reads.Load())
			}
		})
	}
}

func TestNumberedUploadName(t *testing.T) {
	for _, tc := range []struct {
		want, got string
		match     bool
	}{
		{"uuid", "uuid(1)", true},
		{"uuid", "uuid(123)", true},
		{"uuid.enc", "uuid (2).enc", true},
		{"uuid", "uuid(0)", false},
		{"uuid", "uuid(other)", false},
		{"uuid", "uuid2(1)", false},
		{"uuid", "uuid(1)/other", false},
		{"uuid.enc", "uuid(1).jpg", false},
	} {
		if numberedUploadName(tc.want, tc.got) != tc.match {
			t.Errorf("unexpected collision decision for %q and %q", tc.want, tc.got)
		}
	}
}
