package op

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/OpenListTeam/OpenList/v4/internal/model"
	pc "github.com/OpenListTeam/OpenList/v4/internal/persistentcache"
)

type repairFixture struct {
	*recentRecoveryFixture
	failLookup bool
}

func (d *repairFixture) GetUploadObject(ctx context.Context, p string) (model.Obj, error) {
	if d.failLookup {
		return nil, fixtureListFailure
	}
	return d.recentRecoveryFixture.GetUploadObject(ctx, p)
}

func setupRepair(t *testing.T, n int, targets ...string) (*repairFixture, *metadataMount, *pc.Store) {
	t.Helper()
	isolateMetadataStore(t)
	d := &repairFixture{recentRecoveryFixture: &recentRecoveryFixture{backupRecoveryFixture: &backupRecoveryFixture{indexedFixture(n)}}}
	m := metadataFor(d)
	db, _ := metadataStore()
	var files []model.Obj
	var rows []pc.Row
	for _, o := range d.objects {
		row, err := m.encode("/"+o.Name, "/", o)
		if err != nil {
			t.Fatal(err)
		}
		rows = append(rows, row)
		files = append(files, o)
	}
	if err := db.ReplaceListing(t.Context(), m.namespace, "/", "/", files, rows); err != nil {
		t.Fatal(err)
	}
	if err := db.Invalidate(t.Context(), m.namespace, targets...); err != nil {
		t.Fatal(err)
	}
	return d, m, db
}

func TestDailyPendingWindow(t *testing.T) {
	ctx := t.Context()
	d, m, db := setupRepair(t, 23000, "/object-00001", "/object-00999", "/object-22000", "/missing")
	if visible, handled, err := indexedDirectoryList(ctx, d, "/", model.ListArgs{Refresh: true}); err != nil || !handled || len(visible) != 22997 || d.pages.Load() != 0 {
		t.Fatalf("pending listing: count=%d handled=%t err=%v", len(visible), handled, err)
	}
	d.failAt.Store(500)
	m.repairPending(ctx, db, "/", d, "2026-12-01")
	if pending, err := db.PendingListings(ctx, m.namespace, "/"); err != nil || len(pending["/"]) != 4 {
		t.Fatalf("failed scan published changes %v %v", pending, err)
	}
	d.failAt.Store(0)
	d.pages.Store(0)
	d.failLookup = true
	m.repairPending(ctx, db, "/", d, "2026-12-02")
	if pending, err := db.PendingListings(ctx, m.namespace, "/"); err != nil || len(pending["/"]) != 2 {
		t.Fatalf("inconclusive exact lookup %v %v", pending, err)
	}
	if d.pages.Load() != 10 || d.fullCalls.Load() != 0 {
		t.Fatalf("100-entry fixture pages %d full %d", d.pages.Load(), d.fullCalls.Load())
	}
	d.failLookup = false
	m.repairPending(ctx, db, "/", d, "2026-12-03")
	if pending, err := db.PendingListings(ctx, m.namespace, "/"); err != nil || len(pending) != 0 {
		t.Fatalf("still pending %v %v", pending, err)
	}
	if d.probes != 2 {
		t.Fatalf("exact lookups %d", d.probes)
	}
	d.fail.Store(true)
	files, ok, err := indexedDirectoryList(ctx, d, "/", model.ListArgs{Refresh: true})
	if err != nil || !ok || len(files) != 23000 {
		t.Fatalf("indexed LIST got %d %v %v", len(files), ok, err)
	}
	if missing, e := db.MissingUploadTarget(ctx, m.namespace, "/", "/missing"); e != nil || !missing {
		t.Fatal("negative not resolved", e)
	}
	if row, err := db.Get(ctx, m.namespace, "/object-22000"); err != nil || row.Version != 1 {
		t.Fatal("historical object lost", err)
	}
	m.repairPending(ctx, db, "/", d, "2026-12-04")
	if d.pages.Load() != 20 || d.fullCalls.Load() != 0 {
		t.Fatal("unexpected scan without pending")
	}
}

func TestDailyPendingConcurrentChange(t *testing.T) {
	ctx := t.Context()
	d, m, db := setupRepair(t, 1, "/object-00000")
	epoch, _ := m.readEpoch("/", true)
	_, finish, err := cacheWrite(ctx, d, "/object-00000")
	if err != nil {
		t.Fatal(err)
	}
	defer finish()
	end, err := invalidateForWrite(ctx, d, false, "/object-00000")
	if err != nil {
		t.Fatal(err)
	}
	end()
	if changed, e := m.resolvePending(ctx, db, "/", "/object-00000", epoch, d.objects[0]); changed || e != nil {
		t.Fatalf("racing update %v %v", changed, e)
	}
	epoch, _ = m.readEpoch("/", true)
	if err := db.ConfirmRemoved(ctx, m.namespace, "/object-00000"); err != nil {
		t.Fatal(err)
	}
	if changed, e := m.resolvePending(ctx, db, "/", "/object-00000", epoch, d.objects[0]); changed || e != nil {
		t.Fatalf("resurrected removed entry %v %v", changed, e)
	}
}

func TestDailyRepairWithoutBackup(t *testing.T) {
	d, m, db := setupRepair(t, 1, "/missing")
	d.Status = WORK
	storagesMap.Store(d.MountPath, d)
	t.Cleanup(func() { storagesMap.Delete(d.MountPath) })
	schedulePersistentMetadata(t.Context(), time.Now(), false, false)
	if d.pages.Load() != 0 {
		t.Fatal("minute tick contacted remote")
	}
	schedulePersistentMetadata(t.Context(), time.Now(), false, true)
	if missing, err := db.MissingUploadTarget(t.Context(), m.namespace, "/", "/missing"); err != nil || !missing || d.pages.Load() != 1 || d.probes != 0 {
		t.Fatal("daily check did not resolve absence", err)
	}
}

type retryBackupFixture struct {
	*dailyPresenceFixture
	retry bool
}

func (d *retryBackupFixture) RetryMetadataAfterInitFailure() bool { return d.retry }
func TestHourlyBackupAfterStartupNetworkFailure(t *testing.T) {
	isolateMetadataStore(t)
	ctx := t.Context()
	d := &retryBackupFixture{dailyPresenceFixture: &dailyPresenceFixture{&backupRecoveryFixture{indexedFixture(1)}}}
	d.Status = "DNS unavailable"
	d.objects[0].Name = "2026-12-13.json"
	storagesMap.Store(d.MountPath, d)
	t.Cleanup(func() { storagesMap.Delete(d.MountPath) })
	if err := ConfigureMetadataBackup(ctx, d, "/", true); err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 13, 1, 0, 0, 0, time.UTC)
	schedulePersistentMetadata(ctx, now, true, false)
	if d.fullCalls.Load() != 0 {
		t.Fatal("uninitialized storage accessed")
	}
	d.retry = true
	schedulePersistentMetadata(ctx, now, true, false)
	schedulePersistentMetadata(ctx, now.Add(time.Hour), true, false)
	db, _ := metadataStore()
	m := metadataFor(d)
	if d.fullCalls.Load() != 1 {
		t.Fatal("hourly backup skipped")
	}
	if registered, e := db.HasBackup(ctx, m.namespace, "/", "2026-12-13"); e != nil || registered {
		t.Fatal("remote discovery authorized journal replay", e)
	}
	status, e := PersistentMetadataStatus(ctx, d, "/")
	if e != nil {
		t.Fatal(e)
	}
	data, _ := json.Marshal(status)
	var s struct{ Backup pc.BackupInfo }
	if e := json.Unmarshal(data, &s); e != nil || len(s.Backup.Versions) != 1 || s.Backup.Versions[0] != "2026-12-13" {
		t.Fatal("missing discovered backup", e)
	}
}

func TestMetadataSchedule(t *testing.T) {
	// 05:48 in UTC+8
	start := time.Date(2026, 12, 12, 21, 48, 0, 0, time.UTC)
	var s metadataSchedule
	check := func(after time.Duration, wantBackup, wantRepair bool) {
		t.Helper()
		b, r := s.due(start.Add(after))
		if b != wantBackup || r != wantRepair {
			t.Fatalf("+%s backup=%v repair=%v", after, b, r)
		}
	}
	check(11*time.Minute, false, false)
	check(12*time.Minute, true, true)
	s.nextBackup = start.Add(72 * time.Minute)
	check(41*time.Minute, false, false)
	check(42*time.Minute, false, false)
	check(72*time.Minute, true, false)
	check(18*time.Hour+12*time.Minute, false, false)
	check(24*time.Hour+12*time.Minute, true, true)
	// Restart at 08:48, catch up immediately without starting repair.
	start = start.Add(3 * time.Hour)
	s = metadataSchedule{}
	check(0, true, false)
}

func TestPendingAbsenceProtectsLocalTree(t *testing.T) {
	ctx := t.Context()
	d, m, db := setupRepair(t, 0, "/folder", "/empty", "/known", "/other", "/percent_%", "/percent_xyz")
	for _, p := range []string{"/folder/sub/child", "/known", "/percent_xyz/file"} {
		if err := db.Put(ctx, m.namespace, pc.Row{Path: p, Scope: "/", Version: 1, Data: []byte("keep")}); err != nil {
			t.Fatal(err)
		}
	}
	for _, dir := range []string{"/empty", "/other/sub"} {
		if err := db.ReplaceListing(ctx, m.namespace, "/", dir, nil, nil); err != nil {
			t.Fatal(err)
		}
	}
	m.repairPending(ctx, db, "/", d, "2026-12-05")
	pending, err := db.PendingListings(ctx, m.namespace, "/")
	if err != nil || len(pending["/"]) != 5 {
		t.Fatalf("protected pending changed: %v %v", pending, err)
	}
	if absent, e := db.MissingUploadTarget(ctx, m.namespace, "/", "/percent_%"); e != nil || !absent {
		t.Fatal("literal wildcard path unresolved", e)
	}
	for _, p := range []string{"/folder/sub/child", "/known", "/percent_xyz/file"} {
		if r, e := db.Get(ctx, m.namespace, p); e != nil || string(r.Data) != "keep" {
			t.Fatalf("%s changed %v", p, e)
		}
	}
	for _, dir := range []string{"/empty", "/other/sub"} {
		if _, ok, e := db.ReadListing(ctx, m.namespace, "/", dir, nil); e != nil || !ok {
			t.Fatalf("lost directory %s %v", dir, e)
		}
	}
}

func TestDailyRepairResumesAfterUnresolvedKeys(t *testing.T) {
	names := []string{}
	for i := 0; i < 64; i++ {
		names = append(names, fmt.Sprintf("/a-%02d", i))
	}
	names = append(names, "/object-01200")
	d, m, db := setupRepair(t, 1300, names...)
	for _, n := range names[:64] {
		if err := db.Put(t.Context(), m.namespace, pc.Row{Path: n, Scope: "/", Version: 1, Data: []byte("protected")}); err != nil {
			t.Fatal(err)
		}
	}
	for range 2 {
		m.repairPending(t.Context(), db, "/", d, "2026-12-18")
	}
	if d.probes != 64 || d.pages.Load() != 10 {
		t.Fatalf("repeated daily scan or incorrect budget: %d %d", d.probes, d.pages.Load())
	}
	m.repairPending(t.Context(), db, "/", d, "2026-12-19")
	if _, err := db.Get(t.Context(), m.namespace, "/object-01200"); err != nil || d.probes != 65 {
		t.Fatalf("did not resume at key 65: %d %v", d.probes, err)
	}
}

func TestListSnapshotDuringWrite(t *testing.T) {
	ctx := t.Context()
	d, m, db := setupRepair(t, 2)
	d.fail.Store(true)
	end, err := invalidateForWrite(ctx, d, false, "/object-00000")
	if err != nil {
		t.Fatal(err)
	}
	defer end()
	check := func(want int) {
		t.Helper()
		for _, args := range []model.ListArgs{{}, {WebDirectory: true}, {Refresh: true}} {
			files, err := List(ctx, d, "/", args)
			if err != nil || len(files) != want || d.pages.Load() != 0 || d.fullCalls.Load() != 0 {
				t.Fatalf("LIST during write: %d entries, %d pages, %d full calls, %v", len(files), d.pages.Load(), d.fullCalls.Load(), err)
			}
			if files[want-1].GetID() != "fid-1" {
				t.Fatal("unrelated member changed")
			}
		}
	}
	check(1)
	if absent, e := db.MissingUploadTarget(ctx, m.namespace, "/", "/object-00000"); e != nil || absent {
		t.Fatal("pending became a negative lookup", e)
	}
	cacheWriteResult(ctx, d, "/object-00000", d.objects[0])
	check(2)
}

func TestListInvalidMemberDoesNotScanRemote(t *testing.T) {
	d, m, db := setupRepair(t, 1)
	if err := db.Put(t.Context(), m.namespace, pc.Row{Scope: "/", Path: "/object-00000", Version: 1, Data: []byte("invalid")}); err != nil {
		t.Fatal(err)
	}
	if _, err := List(t.Context(), d, "/", model.ListArgs{}); err == nil || d.pages.Load() != 0 || d.fullCalls.Load() != 0 {
		t.Fatalf("invalid listing triggered remote scan or silently lost a member: %v", err)
	}
}

func TestListPendingWithLocalMetadata(t *testing.T) {
	ctx := t.Context()
	d, m, db := setupRepair(t, 1, "/file-data", "/photo", "/missing", "/broken", "/wrong", "/temp", "/hint")
	d.fail.Store(true)
	for _, o := range []model.Object{
		{Name: "file-data", ID: "dir-fid", IsFolder: true},
		{Name: "photo", ID: "photo-fid", Size: 123},
		{Name: "broken", ID: "broken-fid"},
		{Name: "wrong", ID: "wrong-fid"},
		{Name: "temp", ID: "temp-fid", Mask: model.Temp},
		{Name: "hint", ID: "hint-fid"},
	} {
		name := o.Name
		if name == "wrong" {
			o.Name = "another-name"
		}
		version, data, err := d.EncodePersistentObject(&indexedTestObject{Object: o})
		if err != nil {
			t.Fatal(err)
		}
		if name == "broken" {
			data = []byte("invalid")
		}
		if name == "hint" {
			version = pc.BackupPathHintVersion
		}
		if err := db.Put(ctx, m.namespace, pc.Row{Scope: "/", Path: "/" + name, Version: version, Data: data}); err != nil {
			t.Fatal(err)
		}
	}
	for _, args := range []model.ListArgs{{}, {WebDirectory: true}, {Refresh: true}} {
		files, err := List(ctx, d, "/", args)
		if err != nil || len(files) != 3 || files[0].GetID() != "fid-0" || files[1].GetID() != "dir-fid" || !files[1].IsDir() || files[2].GetID() != "photo-fid" || files[2].GetSize() != 123 {
			t.Fatalf("unexpected local listing: %v %v", files, err)
		}
	}
	pending, err := db.PendingListings(ctx, m.namespace, "/")
	if err != nil || len(pending["/"]) != 7 || d.pages.Load() != 0 || d.fullCalls.Load() != 0 || d.probes != 0 {
		t.Fatalf("listing changed pending or queried remote: %v %v pages=%d full=%d probes=%d", pending, err, d.pages.Load(), d.fullCalls.Load(), d.probes)
	}
}
