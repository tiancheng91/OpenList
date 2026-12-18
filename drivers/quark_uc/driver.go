package quark

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"net"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/OpenListTeam/OpenList/v4/drivers/base"
	"github.com/OpenListTeam/OpenList/v4/internal/conf"
	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"github.com/OpenListTeam/OpenList/v4/internal/errs"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	streamPkg "github.com/OpenListTeam/OpenList/v4/internal/stream"
	"github.com/OpenListTeam/OpenList/v4/pkg/utils"
	"github.com/avast/retry-go"
	"github.com/go-resty/resty/v2"
)

type QuarkOrUC struct {
	model.Storage
	Addition
	config             driver.Config
	conf               Conf
	cookieMu           sync.Mutex
	initNetworkFailure bool
}

func (d *QuarkOrUC) Config() driver.Config {
	return d.config
}

func (d *QuarkOrUC) GetAddition() driver.Additional {
	return &d.Addition
}

func (d *QuarkOrUC) Init(ctx context.Context) error {
	_, err := d.request("/config", http.MethodGet, nil, nil)
	var networkError net.Error
	d.initNetworkFailure = errors.As(err, &networkError)
	if err == nil {
		if d.AdditionVersion != 2 {
			d.AdditionVersion = 2
			if !d.UseTransCodingAddress && len(d.DownProxyURL) == 0 {
				d.WebProxy = true
				d.WebdavPolicy = "native_proxy"
			}
		}
	}
	return err
}

// The startup config probe requires network access, but later requests use
// the configured cookie independently. Never opt in after invalid configuration.
func (d *QuarkOrUC) RetryMetadataAfterInitFailure() bool {
	return d.config.Name == "Quark" && d.initNetworkFailure
}

func (d *QuarkOrUC) Drop(ctx context.Context) error {
	return nil
}

func (d *QuarkOrUC) List(ctx context.Context, dir model.Obj, args model.ListArgs) ([]model.Obj, error) {
	var files []model.Obj
	for cursor := ""; ; {
		page, next, err := d.listPage(ctx, dir, cursor, false, 100)
		if err != nil {
			return nil, err
		}
		files = append(files, page...)
		if next == "" {
			return files, nil
		}
		cursor = next
	}
}

func (d *QuarkOrUC) EncodePersistentObject(obj model.Obj) (int, []byte, error) {
	file, ok := obj.(*File)
	if !ok || file.Fid == "" {
		return 0, nil, errors.New("expected a Quark/UC file with a FID")
	}
	data, err := json.Marshal(file)
	return 1, data, err
}

func (d *QuarkOrUC) DecodePersistentObject(version int, data []byte) (model.Obj, error) {
	var file File
	if version != 1 {
		return nil, errors.New("unsupported Quark/UC object codec version")
	}
	if err := json.Unmarshal(data, &file); err != nil {
		return nil, err
	}
	if file.Fid == "" {
		return nil, errors.New("missing Quark/UC FID")
	}
	return &file, nil
}

func (d *QuarkOrUC) Link(ctx context.Context, file model.Obj, args model.LinkArgs) (*model.Link, error) {
	f := file.(*File)

	if d.UseTransCodingAddress && d.config.Name == "Quark" && f.Category == 1 && f.Size > 0 {
		return d.getTranscodingLink(ctx, file)
	}

	return d.getDownloadLink(ctx, file)
}

func (d *QuarkOrUC) MakeDir(ctx context.Context, parentDir model.Obj, dirName string) (model.Obj, error) {
	data := base.Json{
		"dir_init_lock": false,
		"dir_path":      "",
		"file_name":     dirName,
		"pdir_fid":      parentDir.GetID(),
	}
	var response Resp
	body, err := d.requestContext(ctx, "/file", http.MethodPost, func(req *resty.Request) { req.SetBody(data) }, &response)
	if err == nil && (response.Status >= 400 || response.Code != 0) {
		if response.Message == "file is doloading[同名冲突]" {
			return nil, errs.ObjectAlreadyExists
		}
		return nil, quarkCacheError(fmt.Sprintf("Quark/UC create directory returned API status %d, code %d", response.Status, response.Code))
	}
	if err == nil || err.Error() == "file is doloading[同名冲突]" {
		time.Sleep(time.Second)
	}
	if err != nil && err.Error() == "file is doloading[同名冲突]" {
		return nil, errs.ObjectAlreadyExists
	}
	if err != nil {
		return nil, err
	}
	// Only use metadata from the mkdir operation itself. The legacy
	// success decision survives missing or differently shaped metadata.
	var detail struct {
		Data struct {
			File
			Parent string `json:"pdir_fid"`
		} `json:"data"`
	}
	if json.Unmarshal(body, &detail) == nil {
		f := detail.Data
		if f.Fid != "" && f.Parent == parentDir.GetID() && f.FileName == dirName && !f.File.File {
			return &f.File, nil
		}
	}
	return nil, nil
}

func (d *QuarkOrUC) Move(ctx context.Context, srcObj, dstDir model.Obj) error {
	data := base.Json{
		"action_type":  1,
		"exclude_fids": []string{},
		"filelist":     []string{srcObj.GetID()},
		"to_pdir_fid":  dstDir.GetID(),
	}
	_, err := d.request("/file/move", http.MethodPost, func(req *resty.Request) {
		req.SetBody(data)
	}, nil)
	return err
}

// Mutation endpoints may return application errors with HTTP 200.
func (d *QuarkOrUC) mutate(ctx context.Context, endpoint string, data base.Json) (completed bool, err error) {
	var result struct {
		Data struct {
			Finish *bool  `json:"finish"`
			TaskID string `json:"task_id"`
		} `json:"data"`
		Code   *int `json:"code"`
		Status int  `json:"status"`
	}
	_, err = d.requestContext(ctx, endpoint, http.MethodPost, func(req *resty.Request) { req.SetBody(data) }, &result)
	if err != nil {
		return false, err
	}
	if !successfulEnvelope(result.Status, result.Code) {
		return false, errors.New("Quark/UC mutation was not confirmed")
	}
	if result.Data.Finish != nil && !*result.Data.Finish || result.Data.TaskID != "" && result.Data.Finish == nil {
		if d.config.Name == "Quark" {
			if endpoint == "/file/rename" && ctx.Value(conf.RequireRenameCompletionKey) == true {
				if err := d.confirmRenameTask(ctx, result.Data.TaskID); err != nil {
					return false, err
				}
				return true, nil
			}
			return false, nil
		}
		return false, errors.New("Quark/UC mutation completion is pending; retry the operation")
	}
	return true, nil
}

// Check an accepted rename before starting a dependent write.
func (d *QuarkOrUC) confirmRenameTask(ctx context.Context, id string) error {
	if id == "" {
		return errors.New("Quark did not provide a task ID to confirm the rename")
	}
	for attempt := 0; ; attempt++ {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(250 * time.Millisecond):
		}
		retry, err := d.readRenameTask(ctx, id, attempt)
		if !retry || attempt == 1 {
			return err
		}
	}
}

func (d *QuarkOrUC) readRenameTask(ctx context.Context, id string, attempt int) (retry bool, err error) {
	var task struct {
		Status int
		Code   *int
		Data   struct {
			TaskID string `json:"task_id"`
			Status *int
		}
	}
	_, err = d.requestContext(ctx, "/task", http.MethodGet, func(r *resty.Request) {
		r.SetQueryParams(map[string]string{"task_id": id, "retry_index": strconv.Itoa(attempt)})
	}, &task)
	if err != nil {
		return true, err
	}
	if task.Data.TaskID != "" && task.Data.TaskID != id {
		return false, errors.New("Quark returned a different rename task")
	}
	if !successfulEnvelope(task.Status, task.Code) || task.Data.Status == nil {
		return true, errors.New("Quark did not confirm the requested rename task")
	}
	status := *task.Data.Status
	if status != 2 {
		return status == 0 || status == 1, fmt.Errorf("Quark rename task is not complete (status %d)", status)
	}
	return false, nil
}

func (d *QuarkOrUC) Rename(ctx context.Context, srcObj model.Obj, newName string) (model.Obj, error) {
	data := base.Json{
		"fid":       srcObj.GetID(),
		"file_name": newName,
	}
	completed, err := d.mutate(ctx, "/file/rename", data)
	if err != nil || !completed {
		return nil, err
	}
	// This operation renames the given FID in place.
	if f, ok := srcObj.(*File); ok {
		renamed := *f
		renamed.FileName = newName
		return &renamed, nil
	}
	return nil, nil
}

func (d *QuarkOrUC) Copy(ctx context.Context, srcObj, dstDir model.Obj) error {
	return errs.NotSupport
}

func (d *QuarkOrUC) Remove(ctx context.Context, obj model.Obj) error {
	data := base.Json{
		"action_type":  1,
		"exclude_fids": []string{},
		"filelist":     []string{obj.GetID()},
	}
	_, err := d.mutate(ctx, "/file/delete", data)
	return err
}

func (d *QuarkOrUC) Put(ctx context.Context, dstDir model.Obj, stream model.FileStreamer, up driver.UpdateProgress) (model.Obj, error) {
	md5Str, sha1Str := stream.GetHash().GetHash(utils.MD5), stream.GetHash().GetHash(utils.SHA1)
	var (
		md5  hash.Hash
		sha1 hash.Hash
	)
	writers := []io.Writer{}
	if len(md5Str) != utils.MD5.Width {
		md5 = utils.MD5.NewFunc()
		writers = append(writers, md5)
	}
	if len(sha1Str) != utils.SHA1.Width {
		sha1 = utils.SHA1.NewFunc()
		writers = append(writers, sha1)
	}

	if len(writers) > 0 {
		_, err := stream.CacheFullAndWriter(&up, io.MultiWriter(writers...))
		if err != nil {
			return nil, err
		}
		if md5 != nil {
			md5Str = hex.EncodeToString(md5.Sum(nil))
		}
		if sha1 != nil {
			sha1Str = hex.EncodeToString(sha1.Sum(nil))
		}
	}
	// pre
	pre, err := d.upPre(ctx, stream, dstDir.GetID())
	if err != nil {
		return nil, err
	}
	// hash
	completed, err := d.upHash(ctx, md5Str, sha1Str, pre.Data.TaskId)
	if err != nil {
		return nil, err
	}
	if completed.Data.Finish {
		up(100)
		return d.uploadedObject(ctx, completed.Data, dstDir.GetID(), stream)
	}
	// part up
	ss, err := streamPkg.NewStreamSectionReader(stream, pre.Metadata.PartSize, &up)
	if err != nil {
		return nil, err
	}
	total := stream.GetSize()
	partSize := int64(pre.Metadata.PartSize)
	uploadNums := int((total + partSize - 1) / partSize)
	md5s := make([]string, 0, uploadNums)
	for partIndex := range uploadNums {
		if utils.IsCanceled(ctx) {
			return nil, ctx.Err()
		}
		offset := int64(partIndex) * partSize
		size := min(partSize, total-offset)
		rd, err := ss.GetSectionReader(offset, size)
		if err != nil {
			return nil, err
		}
		err = retry.Do(func() error {
			rd.Seek(0, io.SeekStart)
			m, err := d.upPart(ctx, pre, stream.GetMimetype(), partIndex+1, driver.NewLimitedUploadStream(ctx, rd))
			if err != nil {
				return err
			}
			if m == "finish" {
				up(100)
				return nil
			}
			md5s = append(md5s, m)
			return nil
		},
			retry.Context(ctx),
			retry.Attempts(3),
			retry.DelayType(retry.BackOffDelay),
			retry.Delay(time.Second))
		ss.FreeSectionReader(rd)
		if err != nil {
			return nil, err
		}
		up(95 * float64(offset+size) / float64(total))
	}
	up(97)
	err = d.upCommit(ctx, pre, md5s)
	if err != nil {
		return nil, err
	}
	defer up(100)
	completed, err = d.upFinish(ctx, pre)
	if err != nil {
		return nil, err
	}
	return d.uploadedObject(ctx, completed.Data, dstDir.GetID(), stream)
}

func (d *QuarkOrUC) GetDetails(ctx context.Context) (*model.StorageDetails, error) {
	memberInfo, err := d.memberInfo(ctx)
	if err != nil {
		return nil, err
	}
	return &model.StorageDetails{
		DiskUsage: model.DiskUsage{
			TotalSpace: memberInfo.Data.TotalCapacity,
			UsedSpace:  memberInfo.Data.UseCapacity,
		},
	}, nil
}

var _ driver.Driver = (*QuarkOrUC)(nil)

func (d *QuarkOrUC) CacheRawContent(obj model.Obj, args model.LinkArgs) bool {
	file, ok := obj.(*File)
	return ok && args.Type == "" && !args.Redirect &&
		!(d.UseTransCodingAddress && d.config.Name == "Quark" && file.Category == 1)
}
