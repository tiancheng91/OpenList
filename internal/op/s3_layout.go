package op

import (
	"context"
	"errors"
	"path"
	"strings"

	"github.com/OpenListTeam/OpenList/v4/internal/model"
	pc "github.com/OpenListTeam/OpenList/v4/internal/persistentcache"
)

// ShardIndex uses the physical path already stored alongside the driver's
// encoded object. Both candidate paths are deterministic; a second catalog
// would have to be kept consistent with rebuilds, invalidation and restore.
type ShardIndex struct {
	m    *metadataMount
	db   *pc.Store
	root string
}

func OpenShardIndex(root string) (*ShardIndex, error) {
	mounts := getStoragesByPath(root)
	if len(mounts) != 1 {
		return nil, errors.New("UUID layout requires a single mounted storage")
	}
	root = path.Clean(root)
	m := metadataFor(mounts[0])
	if m == nil || m.codec == nil {
		return nil, errors.New("UUID layout requires persistent metadata")
	}
	db, err := metadataStore()
	if err != nil {
		return nil, err
	}
	return &ShardIndex{m: m, db: db, root: root}, nil
}

func (s *ShardIndex) actual(p string) (string, error) {
	mounts := getStoragesByPath(p)
	if (p != s.root && !strings.HasPrefix(p, strings.TrimSuffix(s.root, "/")+"/")) || len(mounts) != 1 || mounts[0] != s.m.storage {
		return "", errors.New("UUID layout path crosses a mount boundary")
	}
	_, a, err := GetStorageAndActualPath(p)
	if err != nil {
		return "", err
	}
	if _, ok := pc.Resolve(s.m.policies, a); !ok {
		return "", errors.New("UUID layout requires metadata coverage on both paths")
	}
	return a, nil
}

func (s *ShardIndex) KnownLocations(ctx context.Context, flat, shard string) (bool, bool, error) {
	first, err := s.actual(flat)
	if err != nil {
		return false, false, err
	}
	second, err := s.actual(shard)
	if err != nil {
		return false, false, err
	}
	return s.db.KnownLocations(ctx, s.m.namespace, first, pc.Match(s.m.policies, first).Path, second, pc.Match(s.m.policies, second).Path, ctx.Value(s3ReadLookupKey{}) == true)
}

func (s *ShardIndex) MissingUploadTarget(ctx context.Context, candidate string) bool {
	p, err := s.actual(candidate)
	return err == nil && s.m.uploadedUUIDAbsent(ctx, p)
}

func (s *ShardIndex) Children(ctx context.Context, p, after string, limit int) ([]string, string, error) {
	a, err := s.actual(p)
	if err != nil {
		return nil, "", err
	}
	return s.db.ChildPage(ctx, s.m.namespace, a, after, limit)
}

// Validate the physical destination by listing only its shard. This avoids
// treating an empty exact-path reply from Quark as proof of absence.
func (s *ShardIndex) Migrate(ctx context.Context, src, dst string) error {
	a, err := s.actual(src)
	if err != nil {
		return err
	}
	b, err := s.actual(dst)
	if err != nil {
		return err
	}
	ctx, release, err := cacheWrite(ctx, s.m.storage, a, path.Join(b, path.Base(a)))
	if err != nil {
		return err
	}
	defer release()
	ctx = S3ObjectContext(ctx, path.Dir(src), path.Base(src))
	obj, err := GetUnwrap(ctx, s.m.storage, a)
	if err != nil {
		return err
	}
	if obj.IsDir() {
		return errors.New("cannot migrate a directory")
	}
	if err = MakeDir(ctx, s.m.storage, b); err != nil {
		return err
	}
	dir, err := GetUnwrap(ctx, s.m.storage, b)
	if err != nil {
		return err
	}
	find := func() (model.Obj, error) {
		entries, e := s.m.storage.List(ctx, dir, model.ListArgs{Refresh: true, SkipHook: true})
		if e != nil {
			return nil, e
		}
		var found model.Obj
		for _, entry := range entries {
			if entry.GetName() == obj.GetName() {
				if found != nil {
					return nil, errors.New("ambiguous migration destination")
				}
				found = entry
			}
		}
		return found, nil
	}
	existing, err := find()
	if err != nil {
		return err
	}
	if existing != nil {
		return errors.New("migration destination already exists")
	}
	if err = Move(ctx, s.m.storage, a, b); err != nil {
		return err
	}
	moved, err := find()
	if err != nil {
		return err
	}
	if moved == nil || moved.IsDir() || moved.GetSize() != obj.GetSize() || (obj.GetID() != "" && moved.GetID() != obj.GetID()) {
		return errors.New("move not confirmed at destination; refresh before retrying")
	}
	target := path.Join(b, path.Base(a))
	row, err := s.m.encode(target, pc.Match(s.m.policies, target).Path, wrapObjName(s.m.storage, moved))
	if err != nil {
		return err
	}
	return s.db.Put(ctx, s.m.namespace, row)
}
