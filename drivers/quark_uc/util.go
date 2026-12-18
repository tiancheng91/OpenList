package quark

import (
	"context"
	"crypto/md5"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"html"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/OpenListTeam/OpenList/v4/drivers/base"
	"github.com/OpenListTeam/OpenList/v4/internal/errs"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/internal/op"
	"github.com/OpenListTeam/OpenList/v4/pkg/cookie"
	"github.com/OpenListTeam/OpenList/v4/pkg/utils"
	"github.com/go-resty/resty/v2"
	log "github.com/sirupsen/logrus"
)

// do others that not defined in Driver interface

func (d *QuarkOrUC) request(pathname string, method string, callback base.ReqCallback, resp interface{}) ([]byte, error) {
	return d.requestContext(context.Background(), pathname, method, callback, resp)
}

func (d *QuarkOrUC) requestContext(ctx context.Context, pathname, method string, callback base.ReqCallback, resp interface{}) ([]byte, error) {
	u := d.conf.api + pathname
	req := base.RestyClient.R().SetContext(ctx)
	req.SetHeaders(map[string]string{
		"Cookie":  d.cookieHeader(),
		"Accept":  "application/json, text/plain, */*",
		"Referer": d.conf.referer,
	})
	req.SetQueryParam("pr", d.conf.pr)
	req.SetQueryParam("fr", "pc")
	if callback != nil {
		callback(req)
	}
	if resp != nil {
		req.SetResult(resp)
	}
	var e Resp
	req.SetError(&e)
	res, err := req.Execute(method, u)
	if err != nil {
		return nil, err
	}
	d.cookieMu.Lock()
	defer d.cookieMu.Unlock()
	__puus := cookie.GetCookie(res.Cookies(), "__puus")
	if __puus != nil && cookie.SetStr(d.Cookie, "__puus", __puus.Value) != d.Cookie {
		d.Cookie = cookie.SetStr(d.Cookie, "__puus", __puus.Value)
		op.MustSaveDriverStorage(d)
	}

	if d.UseTransCodingAddress && d.config.Name == "Quark" {
		__pus := cookie.GetCookie(res.Cookies(), "__pus")
		if __pus != nil && cookie.SetStr(d.Cookie, "__pus", __pus.Value) != d.Cookie {
			d.Cookie = cookie.SetStr(d.Cookie, "__pus", __pus.Value)
			op.MustSaveDriverStorage(d)
		}
	}

	if res.StatusCode() >= 400 {
		return nil, &pageHTTPError{status: res.StatusCode(), retryAfter: res.Header().Get("Retry-After")}
	}
	if e.Status >= 400 || e.Code != 0 {
		return nil, errors.New(e.Message)
	}
	return res.Body(), nil
}

func (d *QuarkOrUC) cookieHeader() string {
	d.cookieMu.Lock()
	defer d.cookieMu.Unlock()
	return d.Cookie
}

type pageHTTPError struct {
	status     int
	retryAfter string
}

func (e *pageHTTPError) Error() string {
	return fmt.Sprintf("Quark/UC request returned HTTP %d", e.status)
}

func (e *pageHTTPError) CacheErrorSummary() string { return e.Error() }

type quarkCacheError string

func (e quarkCacheError) Error() string             { return string(e) }
func (e quarkCacheError) CacheErrorSummary() string { return string(e) }

func (e *pageHTTPError) Is(target error) bool {
	return e.status == http.StatusTooManyRequests && target == errs.TemporaryCapacity
}

func (e *pageHTTPError) RetryDelay() (time.Duration, bool) {
	if e.status != http.StatusTooManyRequests && (e.status < 500 || e.status > 599) {
		return 0, false
	}
	if seconds, err := strconv.ParseInt(e.retryAfter, 10, 32); err == nil && seconds >= 0 {
		return time.Duration(seconds) * time.Second, true
	}
	if at, err := http.ParseTime(e.retryAfter); err == nil {
		return max(0, time.Until(at)), true
	}
	return 0, true
}

func (d *QuarkOrUC) ListPage(ctx context.Context, dir model.Obj, cursor string) ([]model.Obj, string, error) {
	return d.listPage(ctx, dir, cursor, true, d.metadataPageSize(op.IsMetadataRebuild(ctx)))
}

func (d *QuarkOrUC) metadataPageSize(rebuilding bool) int {
	if rebuilding && d.config.Name == "Quark" {
		return 200
	}
	return 100
}

func (d *QuarkOrUC) listPage(ctx context.Context, dir model.Obj, cursor string, strict bool, size int) ([]model.Obj, string, error) {
	sortOrder := ""
	if d.OrderBy != "none" {
		sortOrder = "file_type:asc," + d.OrderBy + ":" + d.OrderDirection
	}
	return d.listPageSorted(ctx, dir, cursor, strict, size, sortOrder, d.OnlyListVideoFile)
}

const errPageCountMismatch = quarkCacheError("Quark/UC page length or total changed")

func (d *QuarkOrUC) listPageSorted(ctx context.Context, dir model.Obj, cursor string, strict bool, size int, sortOrder string, videoOnly bool) ([]model.Obj, string, error) {
	page := 1
	expected := -1
	if cursor != "" {
		var err error
		number, total, encoded := strings.Cut(cursor, ":")
		if encoded {
			expected, err = strconv.Atoi(total)
			if err != nil || expected < 0 {
				return nil, "", errors.New("invalid Quark/UC page total")
			}
		}
		page, err = strconv.Atoi(number)
		if err != nil || page < 1 || page > 100000 {
			return nil, "", errors.New("invalid Quark/UC page")
		}
	}
	query := map[string]string{
		"pdir_fid":             dir.GetID(),
		"_size":                strconv.Itoa(size),
		"_page":                strconv.Itoa(page),
		"_fetch_total":         "1",
		"fetch_all_file":       "1",
		"fetch_risk_file_name": "1",
	}
	if sortOrder != "" {
		query["_sort"] = sortOrder
	}
	var resp SortResp
	_, err := d.requestContext(ctx, "/file/sort", http.MethodGet, func(req *resty.Request) {
		req.SetQueryParams(query)
	}, &resp)
	if err != nil {
		return nil, "", err
	}
	if resp.Status >= 400 || resp.Code != 0 {
		return nil, "", quarkCacheError(fmt.Sprintf("Quark/UC API status %d, code %d", resp.Status, resp.Code))
	}
	total := 0
	if resp.Metadata.Total != nil {
		total = *resp.Metadata.Total
	}
	offset := (page - 1) * size
	num := len(resp.Data.List)
	// An omitted or null list is not evidence of an empty directory.
	if strict && (resp.Data.List == nil || resp.Metadata.Total == nil || total < 0 || num > size || (resp.Metadata.Page != 0 && resp.Metadata.Page != page)) {
		return nil, "", quarkCacheError(fmt.Sprintf("invalid Quark/UC pagination: requested page %d, reported page %d, total %d, received %d", page, resp.Metadata.Page, total, num))
	}
	files := make([]model.Obj, 0, num)
	for _, file := range resp.Data.List {
		file.FileName = html.UnescapeString(file.FileName)
		if !videoOnly || file.IsDir() || file.Category == 1 {
			files = append(files, &file)
		}
	}
	if strict && ((expected >= 0 && expected != total) || num != min(size, max(0, total-offset)) || (page > 1 && offset >= total)) {
		return files, "", errPageCountMismatch
	}
	next := ""
	if page*size < total {
		next = strconv.Itoa(page + 1)
		if strict {
			next += ":" + strconv.Itoa(total)
		}
	}
	return files, next, nil
}

func (d *QuarkOrUC) getDownloadLink(ctx context.Context, file model.Obj) (*model.Link, error) {
	data := base.Json{
		"fids": []string{file.GetID()},
	}
	var resp DownResp
	ua := d.conf.ua
	_, err := d.requestContext(ctx, "/file/download", http.MethodPost, func(req *resty.Request) {
		req.SetHeader("User-Agent", ua).
			SetBody(data)
	}, &resp)
	if err != nil {
		return nil, err
	}

	if resp.Status >= 400 || resp.Code != 0 || len(resp.Data) == 0 || resp.Data[0].DownloadUrl == "" {
		return nil, quarkCacheError(fmt.Sprintf("Quark/UC returned no download URL (API status %d, code %d)", resp.Status, resp.Code))
	}
	return &model.Link{
		URL: resp.Data[0].DownloadUrl,
		Header: http.Header{
			"Cookie":     []string{d.cookieHeader()},
			"Referer":    []string{d.conf.referer},
			"User-Agent": []string{ua},
		},
		Concurrency: 3,
		PartSize:    10 * utils.MB,
	}, nil
}

func (d *QuarkOrUC) getTranscodingLink(ctx context.Context, file model.Obj) (*model.Link, error) {
	data := base.Json{
		"fid":         file.GetID(),
		"resolutions": "low,normal,high,super,2k,4k",
		"supports":    "fmp4_av,m3u8,dolby_vision",
	}
	var resp TranscodingResp
	ua := d.conf.ua

	_, err := d.requestContext(ctx, "/file/v2/play/project", http.MethodPost, func(req *resty.Request) {
		req.SetHeader("User-Agent", ua).
			SetBody(data)
	}, &resp)
	if err != nil {
		return nil, err
	}

	for _, info := range resp.Data.VideoList {
		if info.VideoInfo.URL != "" {
			return &model.Link{
				URL:           info.VideoInfo.URL,
				ContentLength: info.VideoInfo.Size,
				Concurrency:   3,
				PartSize:      10 * utils.MB,
			}, nil
		}
	}

	return nil, errors.New("no link found")
}

// Some success envelopes include only status. An explicit failing code or
// a non-success status always wins; a missing envelope is not confirmation.
func successfulEnvelope(status int, code *int) bool {
	if code != nil && *code != 0 {
		return false
	}
	if status != 0 {
		return status >= 200 && status < 300
	}
	return code != nil
}

func (d *QuarkOrUC) upPre(ctx context.Context, file model.FileStreamer, parentId string) (UpPreResp, error) {
	now := time.Now()
	data := base.Json{
		"ccp_hash_update": true,
		"dir_name":        "",
		"file_name":       file.GetName(),
		"format_type":     file.GetMimetype(),
		"l_created_at":    now.UnixMilli(),
		"l_updated_at":    now.UnixMilli(),
		"pdir_fid":        parentId,
		"size":            file.GetSize(),
		//"same_path_reuse": true,
	}
	var resp UpPreResp
	_, err := d.requestContext(ctx, "/file/upload/pre", http.MethodPost, func(req *resty.Request) {
		req.SetBody(data)
	}, &resp)
	return resp, err
}

func (d *QuarkOrUC) upHash(ctx context.Context, md5, sha1, taskId string) (HashResp, error) {
	data := base.Json{
		"md5":     md5,
		"sha1":    sha1,
		"task_id": taskId,
	}
	log.Debugf("hash: %+v", data)
	var resp HashResp
	body, err := d.requestContext(ctx, "/file/update/hash", http.MethodPost, func(req *resty.Request) {
		req.SetBody(data)
	}, nil)
	if err != nil {
		return resp, err
	}
	// Keep the existing completion decision even when optional metadata uses an unexpected shape.
	var state struct {
		Data struct {
			Finish bool `json:"finish"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &state); err != nil {
		return resp, err
	}
	if json.Unmarshal(body, &resp) != nil || resp.Code != 0 || resp.Status >= 400 {
		resp = HashResp{}
	}
	resp.Data.Finish = state.Data.Finish
	return resp, nil
}

func (d *QuarkOrUC) upPart(ctx context.Context, pre UpPreResp, mineType string, partNumber int, bytes io.Reader) (string, error) {
	// func (driver QuarkOrUC) UpPart(pre UpPreResp, mineType string, partNumber int, bytes []byte, account *model.Account, md5Str, sha1Str string) (string, error) {
	timeStr := time.Now().UTC().Format(http.TimeFormat)
	data := base.Json{
		"auth_info": pre.Data.AuthInfo,
		"auth_meta": fmt.Sprintf(`PUT

%s
%s
x-oss-date:%s
x-oss-user-agent:aliyun-sdk-js/6.6.1 Chrome 98.0.4758.80 on Windows 10 64-bit
/%s/%s?partNumber=%d&uploadId=%s`,
			mineType, timeStr, timeStr, pre.Data.Bucket, pre.Data.ObjKey, partNumber, pre.Data.UploadId),
		"task_id": pre.Data.TaskId,
	}
	var resp UpAuthResp
	_, err := d.requestContext(ctx, "/file/upload/auth", http.MethodPost, func(req *resty.Request) {
		req.SetBody(data)
	}, &resp)
	if err != nil {
		return "", err
	}
	//if partNumber == 1 {
	//	finish, err := driver.UpHash(md5Str, sha1Str, pre.Data.TaskId, account)
	//	if err != nil {
	//		return "", err
	//	}
	//	if finish {
	//		return "finish", nil
	//	}
	//}
	u := fmt.Sprintf("https://%s.%s/%s", pre.Data.Bucket, pre.Data.UploadUrl[7:], pre.Data.ObjKey)
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, u, bytes)
	if err != nil {
		return "", err
	}
	req.Header.Set("Authorization", resp.Data.AuthKey)
	req.Header.Set("Content-Type", mineType)
	req.Header.Set("Referer", "https://pan.quark.cn/")
	req.Header.Set("x-oss-date", timeStr)
	req.Header.Set("x-oss-user-agent", "aliyun-sdk-js/6.6.1 Chrome 98.0.4758.80 on Windows 10 64-bit")
	q := req.URL.Query()
	q.Add("partNumber", strconv.Itoa(partNumber))
	q.Add("uploadId", pre.Data.UploadId)
	req.URL.RawQuery = q.Encode()
	res, err := base.HttpClient.Do(req)
	if err != nil {
		return "", err
	}
	defer res.Body.Close()

	if res.StatusCode != 200 {
		return "", quarkCacheError(fmt.Sprintf("OSS part upload returned HTTP %d", res.StatusCode))
	}
	return res.Header.Get("Etag"), nil
}

func (d *QuarkOrUC) upCommit(ctx context.Context, pre UpPreResp, md5s []string) error {
	timeStr := time.Now().UTC().Format(http.TimeFormat)
	log.Debugf("md5s: %+v", md5s)
	bodyBuilder := strings.Builder{}
	bodyBuilder.WriteString(`<?xml version="1.0" encoding="UTF-8"?>
<CompleteMultipartUpload>
`)
	for i, m := range md5s {
		bodyBuilder.WriteString(fmt.Sprintf(`<Part>
<PartNumber>%d</PartNumber>
<ETag>%s</ETag>
</Part>
`, i+1, m))
	}
	bodyBuilder.WriteString("</CompleteMultipartUpload>")
	body := bodyBuilder.String()
	m := md5.New()
	m.Write([]byte(body))
	contentMd5 := base64.StdEncoding.EncodeToString(m.Sum(nil))
	callbackBytes, err := utils.Json.Marshal(pre.Data.Callback)
	if err != nil {
		return err
	}
	callbackBase64 := base64.StdEncoding.EncodeToString(callbackBytes)
	data := base.Json{
		"auth_info": pre.Data.AuthInfo,
		"auth_meta": fmt.Sprintf(`POST
%s
application/xml
%s
x-oss-callback:%s
x-oss-date:%s
x-oss-user-agent:aliyun-sdk-js/6.6.1 Chrome 98.0.4758.80 on Windows 10 64-bit
/%s/%s?uploadId=%s`,
			contentMd5, timeStr, callbackBase64, timeStr,
			pre.Data.Bucket, pre.Data.ObjKey, pre.Data.UploadId),
		"task_id": pre.Data.TaskId,
	}
	log.Debugf("xml: %s", body)
	log.Debugf("auth data: %+v", data)
	var resp UpAuthResp
	_, err = d.requestContext(ctx, "/file/upload/auth", http.MethodPost, func(req *resty.Request) {
		req.SetBody(data)
	}, &resp)
	if err != nil {
		return err
	}
	u := fmt.Sprintf("https://%s.%s/%s", pre.Data.Bucket, pre.Data.UploadUrl[7:], pre.Data.ObjKey)
	res, err := base.RestyClient.R().SetContext(ctx).
		SetHeaders(map[string]string{
			"Authorization":    resp.Data.AuthKey,
			"Content-MD5":      contentMd5,
			"Content-Type":     "application/xml",
			"Referer":          "https://pan.quark.cn/",
			"x-oss-callback":   callbackBase64,
			"x-oss-date":       timeStr,
			"x-oss-user-agent": "aliyun-sdk-js/6.6.1 Chrome 98.0.4758.80 on Windows 10 64-bit",
		}).
		SetQueryParams(map[string]string{
			"uploadId": pre.Data.UploadId,
		}).SetBody(body).Post(u)
	if err != nil {
		return err
	}
	if res.StatusCode() != 200 {
		return quarkCacheError(fmt.Sprintf("OSS upload commit returned HTTP %d", res.StatusCode()))
	}
	return nil
}

func (d *QuarkOrUC) upFinish(ctx context.Context, pre UpPreResp) (HashResp, error) {
	data := base.Json{
		"obj_key": pre.Data.ObjKey,
		"task_id": pre.Data.TaskId,
	}
	var resp HashResp
	body, err := d.requestContext(ctx, "/file/upload/finish", http.MethodPost, func(req *resty.Request) {
		req.SetBody(data)
	}, nil)
	if err != nil {
		return resp, err
	}
	if json.Unmarshal(body, &resp) != nil || resp.Code != 0 || resp.Status >= 400 {
		resp = HashResp{}
	}
	return resp, nil
}

func (d *QuarkOrUC) memberInfo(ctx context.Context) (*MemberResp, error) {
	var resp MemberResp
	query := map[string]string{
		"fetch_subscribe": "false",
		"_ch":             "home",
		"fetch_identity":  "false",
	}
	_, err := d.request("/member", http.MethodGet, func(req *resty.Request) {
		req.SetQueryParams(query)
		req.SetContext(ctx)
	}, &resp)
	if err != nil {
		return nil, err
	}
	return &resp, nil
}
