package db

import (
	"testing"

	"github.com/OpenListTeam/OpenList/v4/internal/model"
)

func TestDriverSaveCannotRevertStorageRevision(t *testing.T) {
	prior := db
	db = openTestDB(t, "")
	sqlDB, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { sqlDB.Close(); db = prior })
	if err := db.AutoMigrate(&model.Storage{}); err != nil {
		t.Fatal(err)
	}
	storage := model.Storage{MountPath: "/revision-fixture", Driver: "fixture", Addition: "old"}
	if err := CreateStorage(&storage); err != nil {
		t.Fatal(err)
	}
	old := storage
	if err := db.Model(&model.Storage{}).Where("id = ?", old.ID).Update("persistent_cache_revision", nil).Error; err != nil {
		t.Fatal(err)
	}
	old.Addition = "legacy refresh"
	if err := SaveDriverStorage(&old); err != nil {
		t.Fatal(err)
	}
	current, err := GetStorageById(storage.ID)
	if err != nil || current.Addition != "legacy refresh" {
		t.Fatalf("legacy refresh did not update the matching row: %v", err)
	}
	storage.Addition = "new account"
	storage.PersistentCacheRevision = "new configuration"
	if err := UpdateStorage(&storage); err != nil {
		t.Fatal(err)
	}
	if err := SaveDriverStorage(&old); err != nil {
		t.Fatal(err)
	}
	current, err = GetStorageById(storage.ID)
	if err != nil || current.Addition != "new account" || current.PersistentCacheRevision != storage.PersistentCacheRevision {
		t.Fatalf("old driver reverted the newer account: %+v %v", current, err)
	}
}
