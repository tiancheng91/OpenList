package op

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"os"
	"path"
	"slices"
	"sync"
	"syscall"
	"time"

	"github.com/OpenListTeam/OpenList/v4/internal/driver"
	"github.com/OpenListTeam/OpenList/v4/internal/errs"
	"github.com/OpenListTeam/OpenList/v4/internal/model"
	internalnet "github.com/OpenListTeam/OpenList/v4/internal/net"
	pc "github.com/OpenListTeam/OpenList/v4/internal/persistentcache"
	"github.com/OpenListTeam/OpenList/v4/pkg/utils"
	log "github.com/sirupsen/logrus"
	"golang.org/x/time/rate"
)

type MetadataJob struct {
	Mount       string     `json:"mount"`
	Scope       string     `json:"scope"`
	State       string     `json:"state"`
	Started     time.Time  `json:"started"`
	Finished    *time.Time `json:"finished,omitempty"`
	Directories int        `json:"directories"`
	Pages       int        `json:"pages"`
	Objects     int        `json:"objects"`
	Error       string     `json:"error,omitempty"`
}

var metadataRebuild struct {
	sync.Mutex
	job       MetadataJob
	namespace string
	cancel    context.CancelFunc
}

func exactMetadataPolicy(storage driver.Driver, scope string) (*metadataMount, pc.Policy, error) {
	m := metadataFor(storage)
	if m != nil && m.codec != nil {
		for _, policy := range m.policies {
			if policy.Path == scope && policy.Metadata {
				return m, policy, nil
			}
		}
	}
	return nil, pc.Policy{}, errors.New("scope has no enabled metadata policy or driver codec")
}

func PersistentMetadataStatus(ctx context.Context, storage driver.Driver, scope string) (any, error) {
	m, _, err := exactMetadataPolicy(storage, scope)
	if err != nil {
		return nil, err
	}
	db, err := metadataStore()
	if err != nil {
		return nil, err
	}
	status, err := db.Status(ctx, m.namespace, scope)
	if err != nil {
		return nil, err
	}
	backup, err := db.BackupInfo(ctx, m.namespace, scope)
	if err != nil {
		return nil, err
	}
	if dates, ok := m.state.backupDates.Load([2]string{m.namespace, scope}); ok {
		backup.Versions = append(backup.Versions, dates.([]string)...)
		slices.Sort(backup.Versions)
		backup.Versions = slices.Compact(backup.Versions)
		slices.Reverse(backup.Versions)
	}
	metadataRebuild.Lock()
	defer metadataRebuild.Unlock()
	var job *MetadataJob
	current := metadataRebuild.job
	if current.Scope == scope && metadataRebuild.namespace == m.namespace {
		job = &current
	}
	_, paged := storage.(driver.PaginatedLister)
	return struct {
		pc.Status
		Backup pc.BackupInfo `json:"backup"`
		Paged  bool          `json:"paged"`
		Hits   uint64        `json:"hits"`
		Misses uint64        `json:"misses"`
		Job    *MetadataJob  `json:"job,omitempty"`
	}{status, backup, paged, m.state.hits.Load(), m.state.misses.Load(), job}, nil
}

func StartPersistentMetadataRebuild(storage driver.Driver, scope string, base ...string) (MetadataJob, error) {
	return startMetadataRebuild(storage, scope, time.Second, base...)
}

func startMetadataRebuild(storage driver.Driver, scope string, interval time.Duration, base ...string) (MetadataJob, error) {
	m, policy, err := exactMetadataPolicy(storage, scope)
	if err != nil {
		return MetadataJob{}, err
	}
	if storage.Config().CheckStatus && storage.GetStorage().Status != WORK {
		return MetadataJob{}, errs.StorageNotInit
	}
	db, err := metadataStore()
	if err != nil {
		return MetadataJob{}, err
	}
	version := "latest"
	if len(base) > 0 && base[0] != "" {
		version = base[0]
	}
	if version == "latest" {
		enabled, latest, err := db.BackupSchedule(context.Background(), m.namespace, scope)
		if err != nil {
			return MetadataJob{}, err
		}
		switch {
		case enabled:
			version = "discover"
		case latest != "":
			version = latest
		default:
			version = "full"
		}
	}
	if version != "full" && version != "discover" {
		if _, err := time.Parse(time.DateOnly, version); err != nil {
			return MetadataJob{}, errors.New("invalid backup date")
		}
	}
	metadataRebuild.Lock()
	defer metadataRebuild.Unlock()
	if metadataRebuild.cancel != nil || !m.state.gate.TryLock() {
		return MetadataJob{}, errCacheMaintenance
	}
	ctx, cancel := context.WithTimeout(context.Background(), 24*time.Hour)
	ctx = context.WithValue(ctx, scanMetadataKey{}, rate.NewLimiter(rate.Every(interval), 1))
	job := MetadataJob{Mount: storage.GetStorage().MountPath, Scope: scope, State: "running", Started: time.Now()}
	if err := db.RebuildJob(ctx, m.namespace, scope, job.Started.Unix(), "running", ""); err != nil {
		cancel()
		m.state.gate.Unlock()
		return MetadataJob{}, err
	}
	metadataRebuild.job, metadataRebuild.cancel, metadataRebuild.namespace = job, cancel, m.namespace
	go func() {
		var err error
		if version == "full" {
			err = m.rebuild(ctx, db, policy)
		} else {
			day := version
			if version == "discover" {
				day = ""
			}
			obj, lookupErr := m.remoteBackup(ctx, scope, day)
			switch {
			case lookupErr != nil:
				err = rebuildError("locate dated backup", scope, 0, lookupErr)
			case obj == nil && day == "":
				err = m.rebuild(ctx, db, policy)
			case obj == nil:
				err = errors.New("cannot locate requested backup date")
			default:
				day, _ = parseBackupName(obj.GetName())
				err = m.restoreBackup(ctx, db, scope, day, obj)
			}
		}
		// SQLite may report an interrupted statement instead of context.Canceled.
		if err != nil && ctx.Err() != nil {
			err = ctx.Err()
		}
		if clearErr := db.ClearStage(context.Background()); clearErr != nil {
			log.WithError(clearErr).Warn("clean staging metadata")
		}
		cancel()
		metadataRebuild.Lock()
		defer metadataRebuild.Unlock()
		defer m.state.gate.Unlock()
		metadataRebuild.cancel = nil
		now := time.Now()
		metadataRebuild.job.Finished = &now
		switch {
		case err == nil:
			metadataRebuild.job.State = "succeeded"
		case errors.Is(err, context.Canceled):
			metadataRebuild.job.State = "canceled"
		default:
			metadataRebuild.job.State = "failed"
			// Driver errors can contain signed URLs or credentials.
			metadataRebuild.job.Error = err.Error()
			log.Warn("persistent metadata rebuild failed: ", err)
		}
		if err := db.RebuildJob(context.Background(), m.namespace, scope, job.Started.Unix(), metadataRebuild.job.State, metadataRebuild.job.Error); err != nil {
			log.WithError(err).Warn("record persistent metadata rebuild status")
		}
	}()
	return job, nil
}

func CancelPersistentMetadataRebuild(mount, scope string) bool {
	metadataRebuild.Lock()
	defer metadataRebuild.Unlock()
	if metadataRebuild.cancel == nil || metadataRebuild.job.Mount != mount || metadataRebuild.job.Scope != scope {
		return false
	}
	metadataRebuild.cancel()
	return true
}

func ClearPersistentMetadata(ctx context.Context, storage driver.Driver, scope string) error {
	m, _, err := exactMetadataPolicy(storage, scope)
	if err != nil {
		return err
	}
	if !m.state.gate.TryLock() {
		return errCacheMaintenance
	}
	defer m.state.gate.Unlock()
	db, err := metadataStore()
	if err != nil {
		return err
	}
	m.state.mu.Lock()
	defer m.state.mu.Unlock()
	m.forgetDeleted(scope, true)
	m.state.epoch++
	return db.ClearScope(ctx, m.namespace, scope)
}

type freshMetadataKey struct{}
type scanMetadataKey struct{}
type rebuildTreeKey struct{}

// IsMetadataRebuild reports whether a paginated read belongs to a background index scan.
func IsMetadataRebuild(ctx context.Context) bool { return ctx.Value(scanMetadataKey{}) != nil }

// Only trusted summaries and the configured directory path reach the admin API.
func rebuildError(stage, dir string, page int, cause error) error {
	if errors.Is(cause, context.Canceled) {
		return context.Canceled
	}
	reason := ""
	var safe interface{ CacheErrorSummary() string }
	var network net.Error
	var httpStatus internalnet.HttpStatusCodeError
	var sqlite interface{ Code() int }
	var syntax *json.SyntaxError
	var shape *json.UnmarshalTypeError
	switch {
	case errors.As(cause, &safe):
		reason = safe.CacheErrorSummary()
	case errors.As(cause, &httpStatus):
		reason = fmt.Sprintf("HTTP %d", httpStatus)
	case errors.As(cause, &sqlite):
		reason = fmt.Sprintf("database error code %d", sqlite.Code())
	case errors.As(cause, &shape):
		reason = "unexpected JSON response shape"
	case errors.As(cause, &syntax):
		reason = "invalid JSON response"
	case errors.Is(cause, pc.ErrSnapshotRowLimit):
		reason = pc.ErrSnapshotRowLimit.Error()
	case errors.Is(cause, syscall.ECONNRESET):
		reason = "connection reset"
	case errors.Is(cause, syscall.ECONNREFUSED):
		reason = "connection refused"
	case errors.Is(cause, io.ErrUnexpectedEOF):
		reason = "response ended early"
	case errors.Is(cause, errs.PermissionDenied):
		reason = "permission denied"
	case errors.Is(cause, context.DeadlineExceeded):
		reason = "deadline exceeded"
	case errors.As(cause, &network) && network.Timeout():
		reason = "network timeout"
	case errors.Is(cause, errs.TemporaryCapacity):
		reason = "rate limited"
	case errors.Is(cause, errDuplicateCacheName):
		reason = "duplicate object name"
	case errors.Is(cause, errRepeatedCacheCursor):
		reason = "repeated pagination cursor"
	case errors.Is(cause, os.ErrPermission):
		reason = "permission denied"
	case errors.Is(cause, syscall.ENOSPC):
		reason = "disk full"
	case errs.IsObjectNotFound(cause):
		reason = "object no longer exists"
	}
	location := fmt.Sprintf("%s in %q", stage, dir)
	if page > 0 {
		location += fmt.Sprintf(" (directory page %d)", page)
	}
	if reason != "" {
		location += ": " + reason
	}
	return errors.New(location)
}

func (m *metadataMount) rebuild(ctx context.Context, db *pc.Store, policy pc.Policy) error {
	if err := db.ClearStage(ctx); err != nil {
		return rebuildError("clear SQLite staging failed", policy.Path, 0, err)
	}
	ctx = context.WithValue(ctx, freshMetadataKey{}, m.state)
	obj, err := Get(ctx, m.storage, policy.Path, true)
	if err != nil {
		return rebuildError("resolve policy directory failed", policy.Path, 0, err)
	}
	if !obj.IsDir() {
		return errs.NotFolder
	}
	if policy.Path != "/" {
		row, err := m.encode(policy.Path, policy.Path, obj)
		if err != nil {
			return rebuildError("encode root object failed", policy.Path, 0, err)
		}
		if err := db.Stage(ctx, []pc.Row{row}); err != nil {
			return rebuildError("write root to SQLite staging failed", policy.Path, 0, err)
		}
	}
	ctx = context.WithValue(ctx, rebuildTreeKey{}, true)
	partial := make(map[string]map[string]bool)
	if err := m.scanTree(ctx, db, policy, policy.Path, obj, 0, partial); err != nil {
		return err
	}
	m.state.mu.Lock()
	defer m.state.mu.Unlock()
	m.state.epoch++
	digest := func(row pc.Row) string {
		// Partial scans copy historical rows for unseen children into staging.
		// Those rows still serve point lookups but cannot validate cached bytes.
		if len(partial) > 0 {
			for child := row.Path; child != policy.Path && child != "/"; child = path.Dir(child) {
				if seen, ok := partial[path.Dir(child)]; ok && !seen[path.Base(child)] {
					return ""
				}
			}
		}
		return m.stagedContentDigest(row)
	}
	if err := db.PublishRecovery(ctx, m.namespace, policy.Path, len(partial) == 0, digest); err != nil {
		return rebuildError("publish SQLite index failed", policy.Path, 0, err)
	}
	m.forgetDeleted(policy.Path, true)
	return nil
}

func (m *metadataMount) scanTree(ctx context.Context, db *pc.Store, policy pc.Policy, dir string, obj model.Obj, depth int, partial map[string]map[string]bool) error {
	if depth > 256 {
		return errors.New("persistent cache scan exceeded directory depth limit")
	}
	type child struct {
		p   string
		obj model.Obj
	}
	var children []child
	seen := make(map[string]bool)
	_, catalog := m.listPolicy(dir)
	page := 1
	stage := "remote directory listing failed"
	err := m.readPages(ctx, model.UnwrapObjName(obj), func(objects []model.Obj) (bool, error) {
		if catalog {
			if err := db.StageListing(ctx, policy.Path, dir, objects); err != nil {
				return false, err
			}
		}
		rows := make([]pc.Row, 0, len(objects))
		for _, entry := range objects {
			if !validCacheName(entry.GetName()) || seen[entry.GetName()] {
				stage = "duplicate or invalid object name"
				return false, errors.New(stage)
			}
			seen[entry.GetName()] = true
			p := path.Join(dir, entry.GetName())
			selected, ok := pc.Resolve(m.policies, p)
			if !ok || selected.Path != policy.Path {
				continue
			}
			row, err := m.encode(p, policy.Path, entry)
			if err != nil {
				stage = "encode directory entry failed"
				return false, err
			}
			rows = append(rows, row)
			if entry.IsDir() && policy.Recursive && !(dir == policy.Path && entry.GetName() == "backup") {
				children = append(children, child{p, entry})
			}
		}
		if len(rows) != 0 {
			if err := db.Stage(ctx, rows); err != nil {
				stage = "write page to SQLite staging failed"
				return false, err
			}
		}
		metadataRebuild.Lock()
		metadataRebuild.job.Pages++
		metadataRebuild.job.Objects += len(rows)
		metadataRebuild.Unlock()
		page++
		return false, nil
	})
	if errors.Is(err, driver.ErrPartialListing) {
		partial[dir] = seen
		catalog = false
		if err := db.StagePartialDirectory(ctx, m.namespace, policy.Path, dir); err != nil {
			return rebuildError("retain partial directory", dir, page, err)
		}
	} else if err != nil {
		return rebuildError(stage, dir, page, err)
	}
	// A paginated driver can finish without yielding any entries.
	if catalog && len(seen) == 0 {
		if err := db.StageListing(ctx, policy.Path, dir, nil); err != nil {
			return err
		}
	}
	metadataRebuild.Lock()
	metadataRebuild.job.Directories++
	metadataRebuild.Unlock()
	for _, child := range children {
		if err := m.scanTree(ctx, db, policy, child.p, child.obj, depth+1, partial); err != nil {
			return err
		}
	}
	return nil
}

func waitScanPage(ctx context.Context) error {
	if limiter, ok := ctx.Value(scanMetadataKey{}).(*rate.Limiter); ok {
		return limiter.Wait(ctx)
	}
	return nil
}

func listPageWithRetry(ctx context.Context, lister driver.PaginatedLister, dir model.Obj, cursor string, retryTransient bool) ([]model.Obj, string, error) {
	for attempt := 0; ; attempt++ {
		if err := waitScanPage(ctx); err != nil {
			return nil, "", err
		}
		objects, next, err := lister.ListPage(ctx, dir, cursor)
		if err == nil || errors.Is(err, driver.ErrPartialListing) || attempt == 3 || !retryTransient || ctx.Err() != nil {
			return objects, next, err
		}
		var retry interface{ RetryDelay() (time.Duration, bool) }
		var netErr net.Error
		var minimum time.Duration
		var transient bool
		switch {
		case errors.As(err, &retry):
			minimum, transient = retry.RetryDelay()
		case errors.As(err, &netErr):
			transient = netErr.Timeout()
		default:
			transient = errors.Is(err, errs.TemporaryCapacity)
		}
		if !transient || minimum > time.Minute {
			return nil, "", err
		}
		delay := max(minimum, time.Second<<attempt) + time.Duration(rand.IntN(250))*time.Millisecond
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, "", ctx.Err()
		case <-timer.C:
		}
	}
}

// Resolve the policy root against its configured mount only. Balanced aliases
// must be addressed by their exact administrative mount name.
func PersistentMetadataStorage(mount string) (driver.Driver, error) {
	if mount == "" || utils.FixAndCleanPath(mount) != mount {
		return nil, errors.New("canonical mount_path is required")
	}
	return GetStorageByMountPath(mount)
}

// UTC+8 has no daylight saving changes. Anchor both slots to the wall
// clock so restarting OpenList never shifts the daily backup time.
func nextRepairSlot(now time.Time) time.Time {
	return now.Add(30 * time.Minute).Truncate(time.Hour).Add(30 * time.Minute)
}

type metadataSchedule struct {
	nextBackup, nextRepair time.Time
}

func (s metadataSchedule) due(now time.Time) (backup, repair bool) {
	backup = now.In(backupZone).Hour() >= 6 && !now.Before(s.nextBackup)
	repair = !backup && !now.Before(s.nextRepair)
	return
}

// RunPersistentMetadataScheduler starts at most one scheduled rebuild per tick.
func RunPersistentMetadataScheduler(ctx context.Context) {
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	schedule := metadataSchedule{nextRepair: nextRepairSlot(time.Now())}
	for {
		select {
		case <-ctx.Done():
			metadataRebuild.Lock()
			if metadataRebuild.cancel != nil {
				metadataRebuild.cancel()
			}
			metadataRebuild.Unlock()
			return
		case now := <-ticker.C:
			backup, repair := schedule.due(now)
			if schedulePersistentMetadata(ctx, now, backup, repair) {
				if backup {
					schedule.nextBackup = now.Truncate(time.Hour).Add(time.Hour)
				}
				if repair {
					schedule.nextRepair = nextRepairSlot(now)
				}
			}
		}
	}
}

func schedulePersistentMetadata(ctx context.Context, now time.Time, backup, repair bool) bool {
	metadataRebuild.Lock()
	busy := metadataRebuild.cancel != nil
	metadataRebuild.Unlock()
	if busy {
		return false
	}
	var candidate driver.Driver
	var scope string
	var earliest int64
	for _, storage := range GetAllStorages() {
		m := metadataFor(storage)
		if m == nil || m.codec == nil || storage.GetStorage().Disabled {
			continue
		}
		ready := storage.GetStorage().Status == WORK
		if !ready {
			retry, ok := storage.(interface{ RetryMetadataAfterInitFailure() bool })
			if (!backup && !repair) || !ok || !retry.RetryMetadataAfterInitFailure() {
				continue
			}
		}
		if ctx.Err() != nil {
			return false
		}
		for _, policy := range m.policies {
			if !policy.Metadata || (!backup && !repair && policy.RebuildIntervalSeconds == 0) {
				continue
			}
			db, err := metadataStore()
			if err != nil {
				return false
			}
			if backup {
				m.runScheduledBackup(ctx, db, policy.Path, backupDate(now))
			}
			if repair {
				if d, ok := storage.(recentBackupDriver); ok && d.SupportsRecentBackup() {
					timeout, cancel := context.WithTimeout(ctx, 10*time.Minute)
					m.repairPending(context.WithValue(timeout, scanMetadataKey{}, rate.NewLimiter(rate.Every(time.Second), 1)), db, policy.Path, d)
					cancel()
				}
			}
			if !ready || policy.RebuildIntervalSeconds == 0 {
				continue
			}
			status, err := db.Status(ctx, m.namespace, policy.Path)
			if err != nil {
				continue
			}
			due := max(status.LastAttempt, status.LastSuccess) + policy.RebuildIntervalSeconds
			if due <= now.Unix() && (candidate == nil || due < earliest) {
				candidate, scope, earliest = storage, policy.Path, due
			}
		}
	}
	if ctx.Err() == nil && candidate != nil {
		_, _ = StartPersistentMetadataRebuild(candidate, scope, "full")
	}
	return true
}

func (m *metadataMount) runScheduledBackup(ctx context.Context, db *pc.Store, scope, day string) {
	if dates, ok := m.state.backupDates.Load([2]string{m.namespace, scope}); ok && slices.Contains(dates.([]string), day) {
		return
	}
	enabled, latest, err := db.BackupSchedule(ctx, m.namespace, scope)
	if err != nil {
		log.WithError(err).Warn("read backup schedule")
		return
	}
	if !enabled {
		return
	}
	timeout, cancel := context.WithTimeout(ctx, 10*time.Minute)
	defer cancel()
	message := ""
	if err := m.dailyBackup(timeout, db, scope, day, latest); err != nil {
		message = err.Error()
		log.Warn(message)
	}
	if err := db.SetBackupError(ctx, m.namespace, scope, message); err != nil {
		log.WithError(err).Warn("record backup status")
	}
}
