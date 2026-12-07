package s3

import (
	"context"
	"errors"

	"path"
	"regexp"
	"strings"

	"github.com/OpenListTeam/OpenList/v4/internal/errs"
	"github.com/OpenListTeam/OpenList/v4/internal/fs"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/internal/op"
	"github.com/OpenListTeam/OpenList/v4/pkg/pathlock"
	"github.com/OpenListTeam/gofakes3"
)

const shardDir = "chunks"
const shardMarker = ".openlist-uuid-write"

var uuidFile = regexp.MustCompile(`(?i)^(?:[0-9a-f]{32}|[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})$`)
var prefixDir = regexp.MustCompile(`^[0-9a-f]{2}$`)

type UUIDLayout struct {
	Write          bool `json:"write"`
	RootOnly       bool `json:"root_only,omitempty"`
	AllowMigration bool `json:"allow_migration,omitempty"`
}

func validLayoutKey(key string) bool {
	for _, part := range strings.Split(key, "/") {
		if part == "." || part == ".." || part == shardDir || part == shardMarker || strings.ContainsAny(part, "\\\x00") {
			return false
		}
	}
	return !strings.HasPrefix(key, "/") && !strings.Contains(key, "//")
}

var shardLocks pathlock.Set

func (b Bucket) lockKey(ctx context.Context, key string) (func(), error) {
	if b.Layout == nil || !uuidFile.MatchString(path.Base(key)) {
		return func() {}, nil
	}
	return shardLocks.Lock(ctx, path.Join(b.Path, key))
}

func shardPath(flat string) string {
	name := path.Base(flat)
	return path.Join(path.Dir(flat), shardDir, strings.ToLower(name[:2]), name)
}

func probe(ctx context.Context, p string) (model.Obj, error) {
	ctx = op.S3ObjectContext(ctx, path.Dir(p), path.Base(p))
	obj, err := fs.Get(ctx, p, &fs.GetArgs{NoLog: true})
	if errs.IsObjectNotFound(err) {
		return nil, nil
	}
	return obj, err
}

func (b Bucket) objectPath(ctx context.Context, key string, write bool) (string, error) {
	flat := path.Join(b.Path, key)
	if b.Layout == nil {
		return flat, nil
	}
	if !validLayoutKey(key) {
		return "", gofakes3.ErrInvalidArgument
	}
	if strings.HasSuffix(key, "/") || !uuidFile.MatchString(path.Base(key)) {
		return flat, nil
	}
	shard := shardPath(flat)
	index, err := op.OpenShardIndex(b.Path)
	if err != nil {
		return "", err
	}
	f, s, err := index.KnownLocations(ctx, flat, shard)
	if err != nil {
		return "", err
	}
	if f && s {
		return "", errors.New("UUID exists at both physical paths")
	}
	if s {
		return shard, nil
	}
	if f {
		return flat, nil
	}
	// Cold index or rebuild: positive evidence wins, remote errors propagate.
	for _, candidate := range []string{flat, shard} {
		if write && index.MissingUploadTarget(ctx, candidate) {
			continue
		}
		obj, e := probe(ctx, candidate)
		if e != nil {
			return "", e
		}
		if obj != nil {
			return candidate, nil
		}
	}
	if !write || !b.Layout.Write || (b.Layout.RootOnly && path.Dir(key) != ".") {
		return flat, nil
	}
	return shard, nil
}

// Project the reserved physical subtree into its logical S3 parent before
// the existing prefix, delimiter, sort and continuation logic runs.
func logicalList(list func(context.Context, string) ([]model.Obj, error)) func(context.Context, string) ([]model.Obj, error) {
	// These directories were present in the parent listing. A missing child
	// means that the projection is incomplete, even if the parent still exists.
	listChild := func(ctx context.Context, p string) ([]model.Obj, error) {
		entries, err := list(ctx, p)
		if err == gofakes3.ErrNoSuchKey {
			return nil, gofakes3.ErrSlowDown
		}
		return entries, err
	}
	return func(ctx context.Context, p string) ([]model.Obj, error) {
		entries, err := list(ctx, p)
		if err != nil {
			return nil, err
		}
		var out []model.Obj
		seen := map[string]bool{}
		for _, obj := range entries {
			name := obj.GetName()
			if name == shardMarker {
				continue
			}
			if name != shardDir {
				out = append(out, obj)
				seen[name] = true
				continue
			}
			if !obj.IsDir() {
				return nil, errors.New("reserved chunks path is not a directory")
			}
		}
		for _, obj := range entries {
			if obj.GetName() != shardDir {
				continue
			}
			prefixes, e := listChild(ctx, path.Join(p, shardDir))
			if e != nil {
				return nil, e
			}
			for _, prefix := range prefixes {
				if !prefix.IsDir() || !prefixDir.MatchString(prefix.GetName()) {
					return nil, errors.New("unexpected entry in reserved chunks directory")
				}
				files, e := listChild(ctx, path.Join(p, shardDir, prefix.GetName()))
				if e != nil {
					return nil, e
				}
				for _, f := range files {
					name := f.GetName()
					if f.IsDir() || !uuidFile.MatchString(name) || strings.ToLower(name[:2]) != prefix.GetName() || seen[name] {
						return nil, errors.New("invalid or duplicate UUID in chunks directory")
					}
					out = append(out, f)
					seen[name] = true
				}
			}
		}
		return out, nil
	}
}
