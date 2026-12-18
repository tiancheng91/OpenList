package quark

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/OpenListTeam/OpenList/v4/drivers/base"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/go-resty/resty/v2"
)

func TestRebuildTimeWindows(t *testing.T) {
	old := base.RestyClient
	base.RestyClient = resty.New()
	t.Cleanup(func() { base.RestyClient = old })
	for _, tc := range []struct {
		name  string
		total int
		fail  bool
	}{
		{"normal", 10736, false}, {"small", 10000, false}, {"changed-total", 10736, false}, {"changed-overlap", 10736, true}, {"ignored-sort", 10736, false}, {"boundary", 20000, false}, {"over-window", 20001, false}, {"duplicate", 10736, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				q := r.URL.Query()
				page, _ := strconv.Atoi(q.Get("_page"))
				size, _ := strconv.Atoi(q.Get("_size"))
				start := (page - 1) * size
				if size != 200 || start >= 10000 {
					t.Errorf("unexpected page %d size %d", page, size)
					http.Error(w, "deep page", 400)
					return
				}
				total := tc.total
				order := q.Get("_sort")
				if order != "" && order != "file_type:desc,updated_at:desc" && order != "file_type:asc,updated_at:asc" {
					t.Errorf("unexpected sort %s", order)
				}
				asc := strings.HasSuffix(order, "updated_at:asc")
				if asc && tc.name == "changed-total" {
					total++
				}
				files := make([]File, 0, size)
				for i := start; i < min(total, start+size); i++ {
					key := total - 1 - i
					if asc && tc.name != "ignored-sort" {
						key = i
					}
					id := strconv.Itoa(key)
					f := File{Fid: id, FileName: id, File: true, UpdatedAt: int64(key / 4)}
					if asc && tc.name == "changed-overlap" {
						f.Size++
					}
					if tc.name == "duplicate" && i == 1 {
						f.Fid = strconv.Itoa(total - 1)
					}
					files = append(files, f)
				}
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(map[string]any{"data": map[string]any{"list": files}, "metadata": map[string]int{"_page": page, "_total": total}})
			}))
			defer srv.Close()
			d := &QuarkOrUC{conf: Conf{api: srv.URL}, Addition: Addition{OrderBy: "none"}}
			d.config.Name = "Quark"
			pager := d.NewRebuildLister()
			ids := map[string]bool{}
			for cursor, calls := "", 1; calls <= 101; calls++ {
				files, next, err := pager.ListPage(context.Background(), &model.Object{ID: "root"}, cursor)
				partial := errors.Is(err, driver.ErrPartialListing)
				if err != nil && !partial {
					if !tc.fail {
						t.Fatal(err)
					}
					return
				}
				for _, obj := range files {
					id := obj.GetID()
					if ids[id] {
						t.Fatalf("duplicate published ID %s", id)
					}
					ids[id] = true
				}
				if next == "" {
					want := min(tc.total, 2*indexWindow)
					if tc.name == "ignored-sort" || tc.name == "changed-total" {
						want = indexWindow
					}
					if partial != (tc.total >= 2*indexWindow || tc.name == "ignored-sort" || tc.name == "changed-total") || tc.fail || len(ids) != want {
						t.Fatalf("published %d of %d", len(ids), tc.total)
					}
					if tc.name == "normal" && calls != 55 {
						t.Fatalf("unexpected requests: %d", calls)
					}
					return
				}
				cursor = next
			}
			t.Fatal("scan did not terminate")
		})
	}
}

func TestRecentBackupPageRequestsOnlyNewest(t *testing.T) {
	old := base.RestyClient
	base.RestyClient = resty.New()
	t.Cleanup(func() { base.RestyClient = old })
	calls := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if q.Get("_sort") != "updated_at:desc" || q.Get("_size") != "200" || q.Get("_page") != "1" || q.Get("pdir_fid") != "album" {
			t.Errorf("unexpected query: %v", q)
		}
		calls++
		w.Header().Set("Content-Type", "application/json")
		if calls > 1 {
			_, _ = w.Write([]byte(`{"data":{},"metadata":{"_page":1,"_total":0}}`))
			return
		}
		_, _ = w.Write([]byte(`{"data":{"list":[]},"metadata":{"_page":1,"_total":0}}`))
	}))
	defer srv.Close()
	d := &QuarkOrUC{conf: Conf{api: srv.URL}, Addition: Addition{OrderBy: "file_name"}}
	d.config.Name = "Quark"
	_, next, err := d.RecentBackupPage(t.Context(), &model.Object{ID: "album"}, "")
	if !d.SupportsRecentBackup() || err != nil || next != "" || calls != 1 {
		t.Fatalf("recent page: %q %v calls=%d", next, err, calls)
	}
	if _, _, err := d.RecentBackupPage(t.Context(), &model.Object{ID: "album"}, ""); err == nil {
		t.Fatal("missing list treated as proof of absence")
	}
}

type startupFailureTransport struct{}

func (startupFailureTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, &net.DNSError{Err: "no such host", Name: "fixture.invalid"}
}

func TestHourlyMetadataRetryOnDNSFailure(t *testing.T) {
	old := base.RestyClient
	base.RestyClient = resty.New().SetTransport(startupFailureTransport{})
	t.Cleanup(func() { base.RestyClient = old })
	d := &QuarkOrUC{config: driver.Config{Name: "Quark"}, conf: Conf{api: "https://fixture.invalid"}}
	if d.RetryMetadataAfterInitFailure() {
		t.Fatal("uninitialized driver opted in")
	}
	if err := d.Init(t.Context()); err == nil || !d.RetryMetadataAfterInitFailure() {
		t.Fatalf("DNS failure did not enable retry: %v", err)
	}
	d.config.Name = "UC"
	if d.RetryMetadataAfterInitFailure() {
		t.Fatal("unexpected retry for UC")
	}
}
