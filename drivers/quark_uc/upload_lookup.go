package quark

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"net/http"
	"path"
	"strings"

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

// Some Quark deployments return unrelated records from GET /file. Search
// one bounded page by basename, using the exact path result's FID as identity.
func (d *QuarkOrUC) searchUploadFID(ctx context.Context, name, id string) (uploadLookupFile, error) {
	hits, err := d.searchByName(ctx, name, false)
	if err != nil {
		return uploadLookupFile{}, err
	}
	f, err := matchUploadFID(hits, id)
	if err != nil {
		return uploadLookupFile{}, fmt.Errorf("Quark exact path confirmed but name search could not verify its object: %w", err)
	}
	return f, nil
}

func (d *QuarkOrUC) searchByName(ctx context.Context, name string, requireComplete bool) ([]uploadLookupFile, error) {
	var result struct {
		Status   int
		Code     *int
		Data     struct{ List []uploadLookupFile }
		Metadata struct {
			Total *int `json:"_total"`
		}
	}
	_, err := d.requestContext(ctx, "/file/search", http.MethodGet, func(r *resty.Request) {
		r.SetQueryParams(map[string]string{"q": name, "_page": "1", "_size": "50", "_fetch_total": "1"})
	}, &result)
	if err != nil {
		return nil, err
	}
	if !successfulEnvelope(result.Status, result.Code) {
		return nil, quarkCacheError("Quark name search did not confirm success")
	}
	hits := result.Data.List
	if hits == nil {
		return nil, quarkCacheError("Quark name search returned no list")
	}
	if requireComplete && ((result.Metadata.Total != nil && *result.Metadata.Total != len(hits)) || (result.Metadata.Total == nil && len(hits) >= 50)) {
		return nil, quarkCacheError("Quark name search was incomplete")
	}
	return hits, nil
}

// Quark path_list can omit regular files. Only accept a unique match in
// the verified physical parent; never adopt a same-name hit from elsewhere.
func (d *QuarkOrUC) FindMissingReadObject(ctx context.Context, p string) (model.Obj, error) {
	parentID := d.GetRootId()
	if parent := path.Dir(p); parent != "/" {
		obj, err := d.GetUploadObject(ctx, parent)
		if err != nil {
			return nil, err
		}
		if !obj.IsDir() {
			return nil, errs.ObjectNotFound
		}
		parentID = obj.GetID()
	}
	name := path.Base(p)
	hits, err := d.searchByName(ctx, name, true)
	if err != nil {
		return nil, err
	}
	var found *File
	for _, hit := range hits {
		if html.UnescapeString(hit.FileName) != name {
			continue
		}
		if hit.Parent == "" {
			return nil, quarkCacheError("Quark name search omitted parent identity")
		}
		if hit.Parent != parentID {
			continue
		}
		file, known := hit.fileKind()
		if found != nil || hit.Fid == "" || !known || (file && (hit.Bytes == nil || *hit.Bytes < 0)) {
			return nil, quarkCacheError("Quark name search returned ambiguous or incomplete metadata")
		}
		hit.FileName = name
		hit.File.File = file
		if hit.Bytes != nil {
			hit.File.Size = *hit.Bytes
		}
		found = &hit.File
	}
	if found == nil || (d.OnlyListVideoFile && found.File && found.Category != 1) {
		return nil, errs.ObjectNotFound
	}
	return found, nil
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

// GetUploadObject resolves a mount-relative path without enumerating siblings.
// Only a successful, explicitly empty path result means the target is absent.
func (d *QuarkOrUC) GetUploadObject(ctx context.Context, p string) (model.Obj, error) {
	if ambiguousUploadPath(p) {
		return nil, quarkCacheError("ambiguous mapped name in Quark upload path")
	}
	target := p
	var rootPath string
	root := d.GetRootId()
	if root != "0" {
		f, err := d.fileByUploadID(ctx, root)
		if err != nil {
			return nil, err
		}
		isFile, known := f.fileKind()
		if !known || isFile || !strings.HasPrefix(f.Path, "/") || path.Clean(f.Path) != f.Path || f.Path == "/" {
			return nil, quarkCacheError("Quark did not confirm the mounted root directory path")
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
		return nil, err
	}
	if result.Code != nil && (result.Status >= 400 || *result.Code != 0) {
		return nil, quarkCacheError(fmt.Sprintf("Quark path lookup returned API status %d, code %d", result.Status, *result.Code))
	}
	if !successfulEnvelope(result.Status, result.Code) || result.Data == nil {
		return nil, quarkCacheError("Quark exact upload path lookup failed")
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
			return nil, quarkCacheError("ambiguous Quark exact upload path result")
		}
	}
	if !rootConfirmed {
		return nil, quarkCacheError("Quark mount root changed during upload lookup")
	}
	if targetHit.Fid == "" {
		return nil, errs.ObjectNotFound
	}
	// path_list can already supply the directory identity, avoiding GET /file
	// which sometimes returns unrelated siblings for a directory FID.
	if file, known := targetHit.fileKind(); known && !file && html.UnescapeString(targetHit.FileName) == path.Base(p) {
		targetHit.FileName = path.Base(p)
		targetHit.File.File = false
		return &targetHit.File, nil
	}
	id := targetHit.Fid
	f, err := d.fileByUploadID(ctx, id)
	var missing missingFIDDetails
	if errors.As(err, &missing) {
		f, err = d.searchUploadFID(ctx, path.Base(p), id)
	}
	if err != nil {
		return nil, err
	}
	f.FileName = html.UnescapeString(f.FileName)
	isFile, known := f.fileKind()
	if f.FileName != path.Base(p) || (f.Path != "" && f.Path != target) || !known || (isFile && (f.Bytes == nil || *f.Bytes < 0)) {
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
	if r.FileName != "" && r.FileName != stream.GetName() {
		return nil, quarkCacheError("Quark stored the upload under a different filename")
	}
	if !r.Finish || r.Fid == "" {
		log.Debugf("Quark upload needs exact path lookup (finish=%t, has_fid=%t)", r.Finish, r.Fid != "")
		return nil, nil
	}
	log.Debug("Quark upload resolving metadata by completion FID")
	var details struct {
		Status int
		Code   *int
		Data   []uploadResult
	}
	_, err := d.requestContext(ctx, "/file/download", http.MethodPost, func(req *resty.Request) {
		req.SetHeader("User-Agent", d.conf.ua).SetBody(map[string]any{"fids": []string{r.Fid}})
	}, &details)
	if err != nil {
		return nil, err
	}
	if !successfulEnvelope(details.Status, details.Code) || len(details.Data) != 1 {
		return nil, quarkCacheError("Quark returned no unique upload detail record")
	}
	f := details.Data[0]
	f.Finish = true
	obj := f.verified(parent, stream)
	if obj == nil || f.Fid != r.Fid || (needsCategory && f.ReportedCategory == nil) {
		return nil, quarkCacheError("Quark upload finished but its target metadata could not be verified")
	}
	if d.OnlyListVideoFile && obj.Category != 1 {
		return nil, nil
	}
	return obj, nil
}
