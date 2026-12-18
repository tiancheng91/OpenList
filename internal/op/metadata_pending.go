package op

import (
	"context"
	"maps"
	"path"
	"slices"

	"github.com/OpenListTeam/OpenList/v4/internal/errs"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	pc "github.com/OpenListTeam/OpenList/v4/internal/persistentcache"
	log "github.com/sirupsen/logrus"
)

const recentRepairLimit = 1000

// Repair only journaled names. A recent page cannot establish absence in a
// large directory. Bound the additional exact-path work per policy and day.
func (m *metadataMount) repairPending(ctx context.Context, db *pc.Store, scope string, d recentBackupDriver, day string) {
	if !m.state.gate.TryRLock() {
		return
	}
	defer m.state.gate.RUnlock()
	pending, err := db.PendingListings(ctx, m.namespace, scope)
	if err != nil {
		log.WithError(err).Warn("read pending listings")
		return
	}
	if len(pending) == 0 {
		return
	}
	resume, run, err := db.BeginRepair(ctx, m.namespace, scope, day)
	if err != nil {
		log.WithError(err).Warn("claim daily listing repair")
		return
	}
	if !run {
		return
	}
	next := ""
	budget := 64
	var verified, cleared, failed, total int
	for _, dir := range slices.Sorted(maps.Keys(pending)) {
		names := pending[dir]
		total += len(names)
		if ctx.Err() != nil {
			break
		}
		policy, ok := m.listPolicy(dir)
		if !ok || policy.Path != scope {
			continue
		}
		epoch, stable := m.readEpoch(dir, true)
		if !stable {
			continue
		}
		var parent model.Obj
		if row, e := db.Get(ctx, m.namespace, dir); e == nil && row.Scope == scope {
			if o, e := m.codec.DecodePersistentObject(row.Version, row.Data); e == nil && o != nil && wrapObjName(m.storage, o).GetName() == path.Base(dir) {
				parent = o
			}
		}
		var err error
		if parent == nil {
			parent, err = m.backupObject(ctx, dir)
		}
		if err != nil || parent == nil || !parent.IsDir() || parent.GetID() == "" {
			failed++
			continue
		}
		entries, _, partial, err := m.readRecentWindow(ctx, recoveryDir{dir, parent}, d, recentRepairLimit, nil)
		if err != nil {
			failed++
			continue
		}
		recent := make(map[string]model.Obj, len(entries))
		for _, o := range entries {
			recent[o.GetName()] = o
		}
		for _, name := range names {
			if !validCacheName(name) || ctx.Err() != nil {
				continue
			}
			p := path.Join(dir, name)
			if p == path.Join(scope, "backup") {
				continue
			}
			obj := recent[name]
			if obj == nil && partial {
				// Resume at the first unprobed key, even if earlier keys
				// were inconclusive. This cursor never affects recent hits.
				key := dir + "\x00" + name
				if key < resume {
					continue
				}
				if budget == 0 {
					if next == "" {
						next = key
					}
					continue
				}
				if waitScanPage(ctx) != nil {
					continue
				}
				budget--
				hit, e := d.GetUploadObject(ctx, p)
				switch {
				case errs.IsObjectNotFound(e):
				case e != nil || hit == nil || hit.GetID() == "":
					failed++
					continue
				default:
					obj = wrapObjName(m.storage, hit)
				}
			}
			changed, e := m.resolvePending(ctx, db, scope, p, epoch, obj)
			if e != nil {
				failed++
				continue
			}
			if changed {
				if obj == nil {
					cleared++
				} else {
					verified++
				}
			}
		}
	}
	if err := db.EndRepair(ctx, m.namespace, scope, day, next); err != nil {
		log.WithError(err).Warn("save listing repair cursor")
	}
	log.Infof("persistent listing repair: directories=%d verified=%d cleared=%d deferred=%d errors=%d", len(pending), verified, cleared, total-verified-cleared, failed)
}

func (m *metadataMount) resolvePending(ctx context.Context, db *pc.Store, scope, p string, epoch uint64, obj model.Obj) (bool, error) {
	row := pc.Row{Scope: scope, Path: p}
	if obj != nil {
		var err error
		row, err = m.encode(p, scope, obj)
		if err != nil {
			return false, err
		}
	}
	m.state.mu.Lock()
	defer m.state.mu.Unlock()
	if !m.state.unchanged(epoch, p, true) {
		return false, nil
	}
	changed, err := db.ResolvePending(ctx, m.namespace, row, obj)
	if err == nil && changed {
		m.state.note([]string{p})
		m.state.webListRevision.Add(1)
		if obj != nil {
			m.forgetDeleted(p, false)
		}
	}
	return changed, err
}
