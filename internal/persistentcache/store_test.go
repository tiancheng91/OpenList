package persistentcache

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"path/filepath"
	"testing"

	"github.com/OpenListTeam/OpenList/v4/internal/model"
)

func TestMigrateVersionOneRetainsObjects(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	old, err := sql.Open(sqliteDriver, filepath.Join(dir, "metadata.db"))
	if err != nil {
		t.Fatal(err)
	}
	for _, stmt := range []string{
		"CREATE TABLE objects(namespace TEXT, path TEXT, scope TEXT, version INTEGER, data BLOB, PRIMARY KEY(namespace,path)) WITHOUT ROWID",
		"CREATE TABLE staging(path TEXT PRIMARY KEY, scope TEXT NOT NULL, version INTEGER NOT NULL, data BLOB NOT NULL) WITHOUT ROWID",
		"CREATE TABLE scans(namespace TEXT, scope TEXT, completed_at INTEGER, dirty INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(namespace,scope)) WITHOUT ROWID",
		"INSERT INTO objects VALUES ('mount','/key','/',1,x'6162')",
		"PRAGMA user_version = 1",
	} {
		if _, err := old.Exec(stmt); err != nil {
			old.Close()
			t.Fatal(err)
		}
	}
	if err := old.Close(); err != nil {
		t.Fatal(err)
	}
	store, err := Open(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	row, err := store.Get(ctx, "mount", "/key")
	if err != nil || string(row.Data) != "ab" {
		t.Fatalf("migration lost an existing object: %v %v", row, err)
	}
	var version int
	if err := store.db.QueryRow("PRAGMA user_version").Scan(&version); err != nil || version != 6 {
		t.Fatalf("schema version=%d, %v", version, err)
	}
}

func TestSnapshotReplayInvalidationsAndWrites(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	s, err := Open(ctx, dir)
	if err != nil {
		t.Fatal(err)
	}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	const ns = "account"
	const scope = "/ente"
	must(s.ConfigureBackup(ctx, ns, scope, true))
	put := func(p, value string) {
		must(s.Put(ctx, ns, Row{Path: scope + p, Scope: scope, Version: 1, Data: []byte(value)}))
	}
	put("/album/a", "old")
	put("/album/b", "remove")
	put("/album2/c", "keep")
	put("/backup/2026-11-01.json", "skip")
	snap, err := s.Snapshot(ctx, ns, scope, "2026-12-05")
	must(err)
	if len(snap.Entries) != 3 {
		t.Fatalf("snapshot includes unexpected paths: %+v", snap.Entries)
	}
	data, err := json.Marshal(snap)
	must(err)
	must(s.Invalidate(ctx, ns, "/ente/album"))
	put("/album/a", "new")
	put("/latest", "added")
	must(s.Close())
	s, err = Open(ctx, dir)
	must(err)
	defer s.Close()
	must(s.ClearScope(ctx, ns, scope))
	must(s.Restore(ctx, ns, scope, snap.Date, bytes.NewReader(data), nil))
	for p, want := range map[string]string{"/album/a": "new", "/latest": "added", "/album2/c": "keep"} {
		r, err := s.Get(ctx, ns, scope+p)
		must(err)
		if string(r.Data) != want {
			t.Fatalf("%s = %s", p, r.Data)
		}
	}
	for _, p := range []string{"/album/b", "/backup/2026-11-01.json"} {
		if _, err := s.Get(ctx, ns, scope+p); err != sql.ErrNoRows {
			t.Fatalf("unexpected restored entry %s (%v)", p, err)
		}
	}
	if err := s.Restore(ctx, "other-account", scope, snap.Date, bytes.NewReader(data), nil); err == nil {
		t.Fatal("accepted snapshot from another account")
	}
}

func TestMissingUploadTarget(t *testing.T) {
	ctx := t.Context()
	s, err := Open(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	check := func(ns, scope, path string, want bool) {
		t.Helper()
		got, err := s.MissingUploadTarget(ctx, ns, scope, path)
		if err != nil || got != want {
			t.Fatalf("%s %s %s: got %t, %v; want %t", ns, scope, path, got, err, want)
		}
	}
	check("ns", "/", "/dir/a", false)
	if err := s.ReplaceListing(ctx, "ns", "/", "/dir", nil, nil); err != nil {
		t.Fatal(err)
	}
	check("ns", "/", "/dir/a", true)
	check("other", "/", "/dir/a", false)
	check("ns", "/dir", "/dir/a", false)
	if err := s.Invalidate(ctx, "ns", "/dir/a"); err != nil {
		t.Fatal(err)
	}
	check("ns", "/", "/dir/a", false)
	obj := &model.Object{Name: "a", Size: 42}
	readComplete := func(want bool) {
		t.Helper()
		objects, complete, err := s.ReadListing(ctx, "ns", "/", "/dir", func(int, []byte) (model.Obj, error) { return obj, nil })
		if err != nil || complete != want || (want && (len(objects) != 1 || objects[0].GetName() != "a")) {
			t.Fatalf("listing after invalidation/confirmation: complete=%t, count=%d, err=%v", complete, len(objects), err)
		}
	}
	readComplete(false)
	if err := s.PutVerified(ctx, "ns", Row{Path: "/dir/a", Scope: "/", Data: []byte("verified-a")}, obj); err != nil {
		t.Fatal(err)
	}
	readComplete(true)
	check("ns", "/", "/dir/a", false)
	check("ns", "/", "/dir/b", true)
	if err := s.Put(ctx, "ns", Row{Scope: "/", Path: "/dir/b", Data: []byte("verified")}); err != nil {
		t.Fatal(err)
	}
	check("ns", "/", "/dir/b", false)
	if err := s.Invalidate(ctx, "ns", "/dir"); err != nil {
		t.Fatal(err)
	}
	check("ns", "/", "/dir/c", false)
}

func TestRestoreRetainsUnchangedDirectoryListings(t *testing.T) {
	ctx := t.Context()
	s, err := Open(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	const ns = "quark"
	const scope = "/ente"
	obj := &model.Object{Name: "file", Size: 4}
	const day = "2026-12-05"
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(s.ConfigureBackup(ctx, ns, scope, true))
	for _, dir := range []string{"/ente/a", "/ente/b"} {
		r := Row{Path: dir + "/file", Scope: scope, Version: 1, Data: []byte("old")}
		must(s.ReplaceListing(ctx, ns, scope, dir, []model.Obj{obj}, []Row{r}))
	}
	snap, err := s.Snapshot(ctx, ns, scope, day)
	must(err)
	data, err := json.Marshal(snap)
	must(err)
	// Replay an overwrite already reflected in the live index.
	must(s.PutVerified(ctx, ns, Row{Path: "/ente/a/file", Scope: scope, Version: 1, Data: []byte("new")}, obj))
	check := func(dir string, want bool) {
		t.Helper()
		items, ok, err := s.ReadListing(ctx, ns, scope, dir, func(int, []byte) (model.Obj, error) { return obj, nil })
		if err != nil || ok != want || (want && len(items) != 1) {
			t.Fatalf("%s complete=%v items=%d err=%v", dir, ok, len(items), err)
		}
	}
	must(s.Restore(ctx, ns, scope, day, bytes.NewReader(data), nil))
	check("/ente/a", true)
	check("/ente/b", true)
	row, err := s.Get(ctx, ns, "/ente/a/file")
	must(err)
	if string(row.Data) != "new" {
		t.Fatal("restore reverted overwrite")
	}
	// Simulate a lost live row. Restoring it requires rechecking only its directory.
	_, err = s.db.ExecContext(ctx, "DELETE FROM objects WHERE namespace=? AND path=?", ns, "/ente/b/file")
	must(err)
	must(s.Restore(ctx, ns, scope, day, bytes.NewReader(data), nil))
	check("/ente/a", true)
	check("/ente/b", false)
	row, err = s.Get(ctx, ns, "/ente/b/file")
	must(err)
	if string(row.Data) != "old" {
		t.Fatal("missing row not restored")
	}
}

func TestPublishPartialDirectory(t *testing.T) {
	ctx := t.Context()
	db, err := Open(ctx, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	must := func(e error) {
		t.Helper()
		if e != nil {
			t.Fatal(e)
		}
	}
	row := func(p string) Row { return Row{Path: p, Scope: "/ente", Version: 1, Data: []byte(p)} }
	for _, p := range []string{"/ente/dir/middle", "/ente/dir/middle/leaf", "/ente/dir/seen/stale", "/ente/dir2/unrelated"} {
		must(db.Put(ctx, "n", row(p)))
	}
	must(db.Stage(ctx, []Row{row("/ente/dir/seen"), row("/ente/dir/new")}))
	must(db.StageListing(ctx, "/ente", "/ente/dir", nil))
	must(db.StagePartialDirectory(ctx, "n", "/ente", "/ente/dir"))
	must(db.PublishRecovery(ctx, "n", "/ente", false, nil))
	for _, p := range []string{"/ente/dir/middle", "/ente/dir/middle/leaf", "/ente/dir/seen", "/ente/dir/new"} {
		_, e := db.Get(ctx, "n", p)
		must(e)
	}
	for _, p := range []string{"/ente/dir2/unrelated", "/ente/dir/seen/stale"} {
		if _, e := db.Get(ctx, "n", p); e != sql.ErrNoRows {
			t.Fatalf("unexpected retained row %s: %v", p, e)
		}
	}
	_, complete, e := db.ReadListing(ctx, "n", "/ente", "/ente/dir", nil)
	must(e)
	if complete {
		t.Fatal("published a truncated listing")
	}
}
