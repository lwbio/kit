package gormquery

import (
	"testing"

	"gorm.io/driver/mysql"
	"gorm.io/gorm"
)

type row struct {
	ID        int64 `gorm:"primaryKey"`
	Title     string
	ProjectID int64
	Completed bool
}

func (row) ReadOnlyFields() []string { return []string{"project_id"} }

func dryDB(t *testing.T) *gorm.DB {
	t.Helper()
	db, err := gorm.Open(mysql.New(mysql.Config{DSN: "user@tcp(localhost)/test", SkipInitializeWithVersion: true}), &gorm.Config{DryRun: true, DisableAutomaticPing: true})
	if err != nil {
		t.Fatal(err)
	}
	sqlDB, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { sqlDB.Close() })
	return db
}

func TestValidate(t *testing.T) {
	if err := Validate[row](dryDB(t)); err != nil {
		t.Fatal(err)
	}
}
