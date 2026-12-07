package fs

import (
	"context"
	"strings"

	"github.com/OpenListTeam/OpenList/v4/internal/conf"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	"github.com/OpenListTeam/OpenList/v4/internal/op"
	"github.com/pkg/errors"
)

func link(ctx context.Context, path string, args model.LinkArgs) (*model.Link, model.Obj, error) {
	return resolveLink(ctx, path, args, false)
}

// ProxyLink is for an already authorized native byte proxy.
func ProxyLink(ctx context.Context, path string, args model.LinkArgs) (*model.Link, model.Obj, error) {
	return resolveLink(ctx, path, args, true)
}

func resolveLink(ctx context.Context, path string, args model.LinkArgs, proxy bool) (*model.Link, model.Obj, error) {
	storage, actualPath, err := op.GetStorageAndActualPath(path)
	if err != nil {
		return nil, nil, errors.WithMessage(err, "failed get storage")
	}
	open := op.Link
	if proxy {
		open = op.ProxyLink
	}
	l, obj, err := open(ctx, storage, actualPath, args)
	if err != nil {
		return nil, nil, errors.WithMessage(err, "failed link")
	}
	if l.URL != "" && !strings.HasPrefix(l.URL, "http://") && !strings.HasPrefix(l.URL, "https://") {
		l.URL = conf.GetApiUrl(ctx) + l.URL
	}
	return l, obj, nil
}
