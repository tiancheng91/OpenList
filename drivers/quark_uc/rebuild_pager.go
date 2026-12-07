package quark

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
)

const indexWindow = 10000

// RecentBackupPage reads a recovery window in global modification order.
func (d *QuarkOrUC) RecentBackupPage(ctx context.Context, dir model.Obj, cursor string) ([]model.Obj, string, error) {
	return d.listPageSorted(ctx, dir, cursor, true, 200, "updated_at:desc", false)
}

func (d *QuarkOrUC) SupportsRecentBackup() bool {
	return d.SupportsExactUploadLookup() && !d.OnlyListVideoFile
}

// Each pager belongs to a single directory and is discarded if the scan fails.
type rebuildPager struct {
	d         *QuarkOrUC
	total     int
	seen      map[string]File
	ascending map[string]bool
	overlap   bool
}

func (d *QuarkOrUC) NewRebuildLister() driver.PaginatedLister {
	return &rebuildPager{d: d}
}

func (p *rebuildPager) ListPage(ctx context.Context, dir model.Obj, cursor string) ([]model.Obj, string, error) {
	size := p.d.metadataPageSize(true)
	if p.seen == nil {
		files, next, err := p.d.listPage(ctx, dir, cursor, true, size)
		if err == errPageCountMismatch {
			return files, "", driver.ErrPartialListing
		}
		if err != nil || cursor != "" || next == "" {
			return files, next, err
		}
		_, totalStr, _ := strings.Cut(next, ":")
		total, err := strconv.Atoi(totalStr)
		if err != nil {
			return nil, "", err
		}
		if total <= indexWindow {
			return files, next, nil
		}
		// The probe used the mount's normal sort. Start both time windows from
		// scratch so the probe cannot inject rows into either ordered scan.
		p.total = total
		p.seen = make(map[string]File, min(total, 2*indexWindow))
		p.ascending = make(map[string]bool)
		return nil, fmt.Sprintf("desc/1:%d", total), nil
	}
	order, raw, _ := strings.Cut(cursor, "/")
	files, next, err := p.d.listPageSorted(ctx, dir, raw, true, size, "file_type:"+order+",updated_at:"+order, false)
	if err == errPageCountMismatch {
		return nil, "", driver.ErrPartialListing
	}
	if err != nil {
		return nil, "", err
	}
	var fresh []model.Obj
	for _, obj := range files {
		f := obj.(*File)
		if f.Fid == "" {
			return nil, "", quarkCacheError("missing FID in time window")
		}
		if order == "asc" {
			if p.ascending[f.Fid] {
				return nil, "", quarkCacheError("duplicate FID within ascending time window")
			}
			p.ascending[f.Fid] = true
		}
		if previous, exists := p.seen[f.Fid]; exists {
			if order != "asc" || previous != *f {
				return nil, "", quarkCacheError("duplicate or changed FID in time window")
			}
			p.overlap = true
			continue
		}
		p.seen[f.Fid] = *f
		if !p.d.OnlyListVideoFile || f.IsDir() || f.Category == 1 {
			fresh = append(fresh, obj)
		}
	}
	if len(p.seen) > p.total {
		return nil, "", quarkCacheError("unique FIDs exceed reported directory total")
	}
	if order == "desc" && len(p.seen) >= indexWindow {
		return fresh, fmt.Sprintf("asc/1:%d", p.total), nil
	}
	if order == "asc" {
		if len(p.seen) == p.total && p.overlap {
			return fresh, "", nil
		}
		if len(p.ascending) >= indexWindow || next == "" {
			return fresh, "", driver.ErrPartialListing
		}
	}
	if next == "" {
		return nil, "", quarkCacheError("time window ended unexpectedly")
	}
	return fresh, order + "/" + next, nil
}
