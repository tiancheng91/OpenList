package driver

import (
	"context"
	"errors"

	"github.com/OpenListTeam/OpenList/v4/internal/model"
)

// PersistentObjectCodec opts a driver into restoration of objects passed to its
// read and mutation methods. Payloads must exclude URLs and credentials.
type PersistentObjectCodec interface {
	EncodePersistentObject(model.Obj) (version int, data []byte, err error)
	DecodePersistentObject(version int, data []byte) (model.Obj, error)
}

// PaginatedLister returns an empty next cursor only after a complete listing.
type PaginatedLister interface {
	ListPage(ctx context.Context, dir model.Obj, cursor string) (objects []model.Obj, next string, err error)
}

// RebuildLister creates an isolated pager for one directory during a metadata index rebuild.
type RebuildLister interface {
	NewRebuildLister() PaginatedLister
}

// RawContentCache opts a driver into the proxy cache when the returned link
// uses ordinary byte ranges and the raw representation is independent of
// request headers. Transcodes, thumbnails and redirects must return false.
type RawContentCache interface {
	CacheRawContent(obj model.Obj, args model.LinkArgs) bool
}

// ErrPartialListing signals that a rebuild obtained valid positive entries
// but exhausted the remote directory window. It cannot publish a complete list.
var ErrPartialListing = errors.New("directory scan reached remote window limit")
