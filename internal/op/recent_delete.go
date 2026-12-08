package op

import (
	"path"
	"time"

	"github.com/OpenListTeam/OpenList/v4/internal/cache"
)

// Both caches have the same fixed lifetime. A directory change later than a
// delete will therefore outlive that delete. Reads never extend the deadline.
const recentDeleteTTL = time.Hour

var recentDeletes = cache.NewKeyedCache[time.Time](recentDeleteTTL)
var changedDeleteDirectories = cache.NewKeyedCache[time.Time](recentDeleteTTL)

func (m *metadataMount) deletionKey(p string) string { return m.namespace + "\x00" + p }

func (m *metadataMount) forgetDeleted(p string, subtree bool) {
	key := m.deletionKey(p)
	recentDeletes.Delete(key)
	if subtree {
		// Invalidate descendants without scanning or locking all deletion records.
		changedDeleteDirectories.Set(key, time.Now())
	}
}

func (m *metadataMount) recentlyDeleted(p string) bool {
	when, ok := recentDeletes.Get(m.deletionKey(p))
	if !ok {
		return false
	}
	for dir := path.Dir(p); ; dir = path.Dir(dir) {
		if changed, ok := changedDeleteDirectories.Get(m.deletionKey(dir)); ok && !when.After(changed) {
			return false
		}
		if dir == "/" || dir == "." {
			return true
		}
	}
}
