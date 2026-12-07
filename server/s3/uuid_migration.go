package s3

import (
	"context"
	"errors"
	"path"
	"strings"

	"github.com/OpenListTeam/OpenList/v4/internal/op"
	"github.com/OpenListTeam/OpenList/v4/server/common"
	"github.com/gin-gonic/gin"
)

// The cursor walks a bounded batch of indexed direct children. Only the
// administrator's explicit apply request performs remote mutations.
type migrationBatch struct {
	Bucket       string `json:"bucket"`
	Directory    string `json:"directory"`
	After        string `json:"after"`
	Limit        int    `json:"limit"`
	PreviewToken string `json:"preview_token,omitempty"`
	Apply        bool   `json:"apply"`
}
type migrationProgress struct {
	PreviewToken string   `json:"preview_token,omitempty"`
	Candidates   []string `json:"candidates"`
	Moved        int      `json:"moved"`
	Next         string   `json:"next"`
	Done         bool     `json:"done"`
}

func MigrateUUIDBatch(c *gin.Context) {
	var req migrationBatch
	if err := c.ShouldBindJSON(&req); err != nil {
		common.ErrorResp(c, err, 400)
		return
	}
	b, err := getBucketByName(req.Bucket)
	if err != nil {
		common.ErrorResp(c, err, 400)
		return
	}
	progress, err := b.migrateBatch(c.Request.Context(), req)
	if err != nil {
		c.JSON(409, gin.H{"error": err.Error(), "progress": progress})
		return
	}
	common.SuccessResp(c, progress)
}

func (b Bucket) migrateBatch(ctx context.Context, req migrationBatch) (result migrationProgress, err error) {
	if b.Layout == nil || !b.Layout.AllowMigration {
		return result, errors.New("UUID migration is disabled for this bucket")
	}
	if !validLayoutKey(req.Directory) || (req.Directory != "" && path.Clean(req.Directory) != req.Directory) || strings.ContainsAny(req.After, "/\\\x00") || (b.Layout.RootOnly && req.Directory != "") {
		return result, errors.New("invalid migration directory or cursor")
	}
	if req.Limit == 0 {
		req.Limit = 25
	}
	if req.Limit < 1 || req.Limit > 100 {
		return result, errors.New("batch size must be 1..100")
	}
	index, err := op.OpenShardIndex(b.Path)
	if err != nil {
		return result, err
	}
	dir := path.Join(b.Path, req.Directory)
	names, token, err := index.Children(ctx, dir, req.After, req.Limit+1)
	if err != nil {
		return result, err
	}
	if req.Apply && req.PreviewToken != "" && req.PreviewToken != token {
		return result, errors.New("migration preview changed; preview this batch again")
	}
	result.PreviewToken = token
	result.Next = req.After
	for _, name := range names[:min(len(names), req.Limit)] {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		if uuidFile.MatchString(name) {
			key := path.Join(req.Directory, name)
			e := func() error {
				unlock, err := b.lockKey(ctx, key)
				if err != nil {
					return err
				}
				defer unlock()
				src := path.Join(b.Path, key)
				known, sharded, e := index.KnownLocations(ctx, src, shardPath(src))
				if e != nil || !known {
					return e
				}
				if sharded {
					return errors.New("migration destination already indexed")
				}
				obj, e := probe(ctx, src)
				if e != nil {
					return e
				}
				if obj == nil || obj.IsDir() {
					return nil
				}
				result.Candidates = append(result.Candidates, key)
				if !req.Apply {
					return nil
				}
				if e = index.Migrate(ctx, src, path.Dir(shardPath(src))); e != nil {
					return e
				}
				result.Moved++
				return nil
			}()
			if e != nil {
				return result, e
			}
		}
		result.Next = name
	}
	result.Done = len(names) <= req.Limit
	return result, nil
}
