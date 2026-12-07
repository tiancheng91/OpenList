package handles

import (
	"errors"
	"github.com/OpenListTeam/OpenList/v4/internal/db"

	"github.com/OpenListTeam/OpenList/v4/internal/op"
	"github.com/OpenListTeam/OpenList/v4/server/common"
	"github.com/gin-gonic/gin"
)

func PersistentMetadataCache(action string) gin.HandlerFunc {
	return func(c *gin.Context) {
		var req struct {
			Mount   string `json:"mount_path" form:"mount_path" binding:"required"`
			Scope   string `json:"scope" form:"scope" binding:"required"`
			Enabled *bool  `json:"enabled"`
			Base    string `json:"base"`
			Confirm bool   `json:"confirm"`
		}
		if err := c.ShouldBind(&req); err != nil {
			common.ErrorResp(c, err, 400)
			return
		}
		storage, err := op.PersistentMetadataStorage(req.Mount)
		if err != nil {
			common.ErrorResp(c, err, 400)
			return
		}
		ctx := c.Request.Context()
		var result any
		switch action {
		case "status":
			result, err = op.PersistentMetadataStatus(ctx, storage, req.Scope)
		case "backup":
			if req.Enabled == nil {
				err = errors.New("enabled is required")
			} else {
				err = op.ConfigureMetadataBackup(ctx, storage, req.Scope, *req.Enabled)
			}
		case "rebuild":
			result, err = op.StartPersistentMetadataRebuild(storage, req.Scope, req.Base)
		case "cancel":
			if !op.CancelPersistentMetadataRebuild(req.Mount, req.Scope) {
				err = errors.New("no matching active rebuild")
			}
		case "clear":
			if !req.Confirm {
				common.ErrorResp(c, errors.New("confirm must be true to clear the local index"), 400)
				return
			}
			err = op.ClearPersistentMetadata(ctx, storage, req.Scope)
		}
		if err != nil {
			common.ErrorResp(c, err, 409)
			return
		}
		common.SuccessResp(c, result)
	}
}

func PersistentContentCache(clear bool) gin.HandlerFunc {
	return func(c *gin.Context) {
		if !clear {
			status, err := op.PersistentContentStatus()
			if err != nil {
				common.ErrorResp(c, err, 409)
				return
			}
			common.SuccessResp(c, status)
			return
		}
		var req struct {
			Mount string `json:"mount_path"`
			Scope string `json:"scope"`
		}
		if err := c.ShouldBindJSON(&req); err != nil {
			common.ErrorResp(c, err, 400)
			return
		}
		ctx := c.Request.Context()
		if req.Mount == "" && req.Scope == "" {
			if err := op.ClearPersistentContent(ctx, nil, ""); err != nil {
				common.ErrorResp(c, err, 409)
				return
			}
		} else {
			storage, err := op.PersistentMetadataStorage(req.Mount)
			if err == nil {
				err = op.ClearPersistentContent(ctx, storage, req.Scope)
			}
			if err != nil {
				common.ErrorResp(c, err, 409)
				return
			}
		}
		common.SuccessResp(c, nil)
	}
}

func ConfigurePersistentContent(c *gin.Context) {
	var req struct {
		MaxBytes *int64 `json:"max_bytes" binding:"required"`
	}
	if err := c.ShouldBindJSON(&req); err != nil {
		common.ErrorResp(c, err, 400)
		return
	}
	status, err := op.SetPersistentContentCapacity(c.Request.Context(), *req.MaxBytes)
	if err != nil {
		common.ErrorResp(c, err, 409)
		return
	}
	common.SuccessResp(c, status)
}

func CacheMounts(c *gin.Context) {
	storages, _, err := db.GetStorages(1, -1)
	if err != nil {
		common.ErrorResp(c, err, 500)
		return
	}
	result := make([]gin.H, 0)
	for _, s := range storages {
		for _, field := range op.GetDriverInfoMap()[s.Driver].Common {
			if field.Name == "persistent_cache_policies" {
				result = append(result, gin.H{"id": s.ID, "mount": s.MountPath, "driver": s.Driver, "disabled": s.Disabled, "policies": s.PersistentCachePolicies, "revision": s.PersistentCacheRevision})
				break
			}
		}
	}
	common.SuccessResp(c, result)
}

func SaveCachePolicies(c *gin.Context) {
	var req struct {
		ID       uint    `json:"id" binding:"required"`
		Policies *string `json:"policies" binding:"required"`
		Revision *string `json:"revision" binding:"required"`
	}
	if err := c.ShouldBindJSON(&req); err != nil {
		common.ErrorResp(c, err, 400)
		return
	}
	rev, err := op.UpdateCachePolicies(c.Request.Context(), req.ID, *req.Revision, *req.Policies)
	if err != nil {
		common.ErrorResp(c, err, 409)
		return
	}
	common.SuccessResp(c, gin.H{"revision": rev})
}
