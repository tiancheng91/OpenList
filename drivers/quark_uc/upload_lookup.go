package quark

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"net/http"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/OpenListTeam/OpenList/v4/internal/conf"
	"github.com/OpenListTeam/OpenList/v4/internal/errs"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/internal/op"
	"github.com/go-resty/resty/v2"
	log "github.com/sirupsen/logrus"
)

type uploadLookupFile struct {
	File
	Path   string `json:"file_path"`
	Parent string `json:"pdir_fid"`
	IsDir  *bool  `json:"dir"`
	IsFile *bool  `json:"file"`
	Bytes  *int64 `json:"size"`
}

func (f uploadLookupFile) fileKind() (bool, bool) {
	if f.IsFile != nil {
		return *f.IsFile, f.IsDir == nil || *f.IsFile != *f.IsDir
	}
	if f.IsDir != nil {
		return !*f.IsDir, true
	}
	return false, false
}

func (d *QuarkOrUC) SupportsExactUploadLookup() bool { return d.config.Name == "Quark" }

func (d *QuarkOrUC) CanUseListingForUpload(p string) bool {
	return d.SupportsExactUploadLookup() && !d.OnlyListVideoFile && !ambiguousUploadPath(p)
}

func (d *QuarkOrUC) fileByUploadID(ctx context.Context, id string) (uploadLookupFile, error) {
	var result struct {
		Status int             `json:"status"`
		Code   *int            `json:"code"`
		Data   json.RawMessage `json:"data"`
	}
	_, err := d.requestContext(ctx, "/file", http.MethodGet, func(r *resty.Request) { r.SetQueryParam("fids", id) }, &result)
	if err != nil {
		return uploadLookupFile{}, err
	}
	if result.Code != nil && (result.Status >= 400 || *result.Code != 0) {
		return uploadLookupFile{}, quarkCacheError(fmt.Sprintf("Quark FID lookup returned API status %d, code %d", result.Status, *result.Code))
	}
	if !successfulEnvelope(result.Status, result.Code) {
		return uploadLookupFile{}, quarkCacheError("Quark FID lookup returned no success envelope")
	}
	var files []uploadLookupFile
	switch {
	case len(result.Data) > 0 && result.Data[0] == '[':
		err = json.Unmarshal(result.Data, &files)
	case len(result.Data) > 0 && result.Data[0] == '{':
		var object struct {
			uploadLookupFile
			List []uploadLookupFile `json:"list"`
		}
		err = json.Unmarshal(result.Data, &object)
		files = object.List
		if files == nil && object.Fid != "" {
			files = []uploadLookupFile{object.uploadLookupFile}
		}
	default:
		return uploadLookupFile{}, quarkCacheError("Quark FID lookup returned no detail payload")
	}
	if err != nil {
		return uploadLookupFile{}, quarkCacheError("Quark FID details have an invalid field type")
	}
	return matchUploadFID(files, id)
}

type missingFIDDetails int

func (n missingFIDDetails) Error() string {
	return fmt.Sprintf("Quark FID lookup returned %d detail records, none matching the requested FID", int(n))
}
func (n missingFIDDetails) CacheErrorSummary() string { return n.Error() }

func matchUploadFID(files []uploadLookupFile, id string) (uploadLookupFile, error) {
	var match *uploadLookupFile
	for i := range files {
		if files[i].Fid == id {
			if match != nil {
				return uploadLookupFile{}, quarkCacheError("Quark returned duplicate details for the requested FID")
			}
			match = &files[i]
		}
	}
	if match == nil {
		return uploadLookupFile{}, missingFIDDetails(len(files))
	}
	return *match, nil
}

// probeParent reads at most one page of direct children. An incomplete page
// cannot prove absence or uniqueness by name; an already confirmed FID is exact.
func (d *QuarkOrUC) probeParent(ctx context.Context, p, expectedID string) (uploadLookupFile, error) {
	parentID := d.GetRootId()
	if parent := path.Dir(p); parent != "/" {
		hit, err := d.lookupUploadPath(ctx, parent)
		if err != nil {
			return uploadLookupFile{}, err
		}
		if file, known := hit.fileKind(); known && file {
			return uploadLookupFile{}, errs.ObjectNotFound
		}
		parentID = hit.Fid
	}
	return d.probeChild(ctx, parentID, path.Base(p), expectedID, false)
}

func (d *QuarkOrUC) probeChild(ctx context.Context, parentID, name, expectedID string, collision bool) (uploadLookupFile, error) {
	if parentID == "" {
		return uploadLookupFile{}, quarkCacheError("Quark lookup requires a parent FID")
	}
	limit := 100
	if collision {
		limit = 200
	}
	var result struct {
		Status   int
		Code     *int
		Data     struct{ List []uploadLookupFile }
		Metadata struct {
			Total *int `json:"_total"`
			Page  int  `json:"_page"`
		}
	}
	_, err := d.requestContext(ctx, "/file/sort", http.MethodGet, func(r *resty.Request) {
		r.SetQueryParams(map[string]string{"pdir_fid": parentID, "_page": "1", "_size": strconv.Itoa(limit), "_fetch_total": "1", "fetch_all_file": "1", "fetch_risk_file_name": "1", "_sort": "updated_at:desc"})
	}, &result)
	if err != nil {
		return uploadLookupFile{}, err
	}
	list, total := result.Data.List, result.Metadata.Total
	if !successfulEnvelope(result.Status, result.Code) || list == nil || total == nil || *total < 0 || len(list) != min(*total, limit) || (result.Metadata.Page != 0 && result.Metadata.Page != 1) {
		return uploadLookupFile{}, quarkCacheError("Quark parent directory returned an inconsistent page")
	}
	var found *uploadLookupFile
	for i := range list {
		hit := &list[i]
		if hit.FileName == "" || hit.Parent != "" && hit.Parent != parentID {
			return uploadLookupFile{}, quarkCacheError("Quark parent directory returned an invalid child")
		}
		if html.UnescapeString(hit.FileName) != name || expectedID != "" && hit.Fid != expectedID {
			continue
		}
		file, known := hit.fileKind()
		if found != nil || hit.Fid == "" || !known || file && (hit.Bytes == nil || *hit.Bytes < 0) {
			return uploadLookupFile{}, quarkCacheError("Quark parent directory returned ambiguous or incomplete child metadata")
		}
		found = hit
	}
	// A numbered upload establishes a collision in this specific parent.
	// For ordinary reads keep requiring a complete page or a known FID.
	if *total > limit && (found == nil || expectedID == "" && !collision) {
		return uploadLookupFile{}, quarkCacheError("Quark parent lookup exceeded its one-page limit")
	}
	if found == nil {
		if expectedID != "" {
			return uploadLookupFile{}, quarkCacheError("Quark parent directory did not confirm the expected FID")
		}
		return uploadLookupFile{}, errs.ObjectNotFound
	}
	return *found, nil
}

func (d *QuarkOrUC) FindMissingReadObject(ctx context.Context, p string) (model.Obj, error) {
	hit, err := d.probeParent(ctx, p, "")
	if err != nil {
		return nil, err
	}
	hit.FileName = path.Base(p)
	hit.File.File, _ = hit.fileKind()
	if d.OnlyListVideoFile && hit.File.File && hit.Category != 1 {
		return nil, errs.ObjectNotFound
	}
	if hit.Bytes != nil {
		hit.File.Size = *hit.Bytes
	}
	return &hit.File, nil
}

func ambiguousUploadPath(p string) bool {
	for _, name := range strings.Split(p, "/") {
		for raw, display := range conf.FilenameCharMap {
			if raw != display && display != "" && (strings.Contains(name, display) || strings.Contains(name, raw)) {
				return true
			}
		}
	}
	return false
}

func (d *QuarkOrUC) lookupUploadPath(ctx context.Context, p string) (uploadLookupFile, error) {
	if ambiguousUploadPath(p) {
		return uploadLookupFile{}, quarkCacheError("ambiguous mapped name in Quark upload path")
	}
	target := p
	var rootPath string
	root := d.GetRootId()
	if root != "0" {
		f, err := d.fileByUploadID(ctx, root)
		if err != nil {
			return uploadLookupFile{}, err
		}
		isFile, known := f.fileKind()
		if !known || isFile || !strings.HasPrefix(f.Path, "/") || path.Clean(f.Path) != f.Path || f.Path == "/" {
			return uploadLookupFile{}, quarkCacheError("Quark did not confirm the mounted root directory path")
		}
		rootPath = f.Path
		target = path.Join(rootPath, p)
	}
	paths := []string{target}
	if rootPath != "" {
		paths = append(paths, rootPath)
	}
	var result struct {
		Status int                `json:"status"`
		Code   *int               `json:"code"`
		Data   []uploadLookupFile `json:"data"`
	}
	_, err := d.requestContext(ctx, "/file/info/path_list", http.MethodPost, func(r *resty.Request) { r.SetBody(map[string]any{"file_path": paths, "namespace": "0"}) }, &result)
	if err != nil {
		return uploadLookupFile{}, err
	}
	if result.Code != nil && (result.Status >= 400 || *result.Code != 0) {
		return uploadLookupFile{}, quarkCacheError(fmt.Sprintf("Quark path lookup returned API status %d, code %d", result.Status, *result.Code))
	}
	if !successfulEnvelope(result.Status, result.Code) || result.Data == nil {
		return uploadLookupFile{}, quarkCacheError("Quark exact upload path lookup failed")
	}
	var targetHit uploadLookupFile
	rootConfirmed := rootPath == ""
	for _, hit := range result.Data {
		switch {
		case hit.Path == target && hit.Fid != "" && targetHit.Fid == "":
			targetHit = hit
		case rootPath != "" && hit.Path == rootPath && hit.Fid == root && !rootConfirmed:
			rootConfirmed = true
		default:
			return uploadLookupFile{}, quarkCacheError("ambiguous Quark exact upload path result")
		}
	}
	if !rootConfirmed {
		return uploadLookupFile{}, quarkCacheError("Quark mount root changed during upload lookup")
	}
	if targetHit.Fid == "" {
		return uploadLookupFile{}, errs.ObjectNotFound
	}
	return targetHit, nil
}

func (d *QuarkOrUC) GetUploadObject(ctx context.Context, p string) (model.Obj, error) {
	targetHit, err := d.lookupUploadPath(ctx, p)
	if err != nil {
		return nil, err
	}
	// Use exact path metadata directly when all required file attributes are known.
	file, known := targetHit.fileKind()
	completeFile := targetHit.Bytes != nil && *targetHit.Bytes >= 0 && !d.OnlyListVideoFile && !d.UseTransCodingAddress
	if known && (!file || completeFile) && html.UnescapeString(targetHit.FileName) == path.Base(p) {
		targetHit.FileName = path.Base(p)
		targetHit.File.File = file
		if file {
			targetHit.File.Size = *targetHit.Bytes
		}
		return &targetHit.File, nil
	}
	id := targetHit.Fid
	f, err := d.fileByUploadID(ctx, id)
	var missing missingFIDDetails
	if errors.As(err, &missing) {
		f, err = d.probeParent(ctx, p, id)
	}
	if err != nil {
		return nil, err
	}
	f.FileName = html.UnescapeString(f.FileName)
	isFile, known := f.fileKind()
	if f.FileName != path.Base(p) || (f.Path != "" && f.Path != targetHit.Path) || !known || (isFile && (f.Bytes == nil || *f.Bytes < 0)) {
		return nil, quarkCacheError("Quark upload target metadata mismatch")
	}
	f.File.File = isFile
	if f.Bytes != nil {
		f.File.Size = *f.Bytes
	}
	if d.OnlyListVideoFile && f.File.File && f.Category != 1 {
		return nil, quarkCacheError("Quark upload target is hidden by the video filter")
	}
	return &f.File, nil
}

// Quark may append (n) to the whole name or insert it before the extension.
func numberedUploadName(want, got string) bool {
	if want == "" || path.Base(want) != want {
		return false
	}
	for _, ext := range []string{"", path.Ext(want)} {
		stem := strings.TrimSuffix(want, ext)
		tail, ok := strings.CutPrefix(got, stem)
		if !ok {
			continue
		}
		digits, ok := strings.CutSuffix(strings.TrimPrefix(tail, " "), ")"+ext)
		if !ok || !strings.HasPrefix(digits, "(") {
			continue
		}
		if n, err := strconv.ParseUint(digits[1:], 10, 64); err == nil && n > 0 {
			return true
		}
	}
	return false
}

func (d *QuarkOrUC) suffixedUpload(ctx context.Context, r uploadResult, parent string, stream model.FileStreamer) (model.Obj, error) {
	obj := r.verifiedFile(parent, stream)
	if obj == nil || !numberedUploadName(stream.GetName(), r.FileName) || d.OnlyListVideoFile || ambiguousUploadPath(stream.GetName()) {
		return nil, quarkCacheError("Quark stored the upload under a different filename")
	}
	conflict := &op.SuffixedUpload{File: obj}
	old, err := d.probeChild(ctx, parent, stream.GetName(), "", true)
	if errs.IsObjectNotFound(err) {
		return nil, conflict
	}
	if err != nil {
		return nil, err
	}
	isFile, _ := old.fileKind()
	if !isFile || old.Fid == obj.Fid {
		return nil, quarkCacheError("Quark could not identify a distinct original file")
	}
	old.File.File = true
	old.File.Size = *old.Bytes
	old.FileName = stream.GetName()
	conflict.Original = &old.File
	return nil, conflict
}

// Hash-completion responses may omit the filename. Resolve the returned FID
// directly in that case. Download URLs and headers never enter the index.
func (d *QuarkOrUC) uploadedObject(ctx context.Context, r uploadResult, parent string, stream model.FileStreamer) (model.Obj, error) {
	indexed := op.IsIndexedS3Lookup(ctx, d)
	needsCategory := d.OnlyListVideoFile || d.UseTransCodingAddress
	if obj := r.verified(parent, stream); obj != nil && (!needsCategory || r.ReportedCategory != nil) {
		if d.OnlyListVideoFile && obj.Category != 1 {
			return nil, nil
		}
		if indexed {
			log.Debug("Quark upload metadata verified from completion response")
		}
		return obj, nil
	}
	if !indexed {
		return nil, nil
	}
	differentName := r.FileName != "" && r.FileName != stream.GetName()
	if differentName && (r.verifiedFile(parent, stream) != nil || !r.Finish || r.Fid == "" || !numberedUploadName(stream.GetName(), r.FileName)) {
		return d.suffixedUpload(ctx, r, parent, stream)
	}
	if !r.Finish || r.Fid == "" {
		log.Debugf("Quark upload needs exact path lookup (finish=%t, has_fid=%t)", r.Finish, r.Fid != "")
		return nil, nil
	}
	// The upload is complete. Retry only the metadata read, never the write.
	for attempt := 0; attempt < 2; attempt++ {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-time.After(250 * time.Millisecond):
			}
		}
		f, err := d.uploadDetail(ctx, r.Fid)
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if err != nil || f.Fid != r.Fid {
			continue
		}
		f.Finish = true
		if f.FileName != "" && f.FileName != stream.GetName() {
			return d.suffixedUpload(ctx, f, parent, stream)
		}
		if (f.Parent != "" && f.Parent != parent) ||
			(f.ReportedSize != nil && *f.ReportedSize != stream.GetSize()) ||
			(f.ReportedFile != nil && !*f.ReportedFile) {
			return nil, quarkCacheError("Quark upload finished but its target metadata could not be verified")
		}
		if obj := f.verified(parent, stream); obj != nil && (!needsCategory || f.ReportedCategory != nil) {
			if d.OnlyListVideoFile && obj.Category != 1 {
				return nil, nil
			}
			return obj, nil
		}
	}
	if differentName {
		return nil, quarkCacheError("Quark could not verify the suffixed upload")
	}
	// Let the indexed S3 path lookup fill the missing metadata. Returning a
	// write error here would cause clients to submit the completed upload again.
	return nil, &op.PendingUploadMetadata{ID: r.Fid}
}

func (d *QuarkOrUC) uploadDetail(ctx context.Context, fid string) (uploadResult, error) {
	var details struct {
		Status int
		Code   *int
		Data   []uploadResult
	}
	_, err := d.requestContext(ctx, "/file/download", http.MethodPost, func(req *resty.Request) {
		req.SetHeader("User-Agent", d.conf.ua).SetBody(map[string]any{"fids": []string{fid}})
	}, &details)
	if err != nil {
		return uploadResult{}, err
	}
	if !successfulEnvelope(details.Status, details.Code) || len(details.Data) != 1 {
		return uploadResult{}, quarkCacheError("Quark returned no unique upload detail record")
	}
	return details.Data[0], nil
}
