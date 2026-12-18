package main

import (
	"context"

	"github.com/lwbio/kit/aip/gormquery"
	"go.einride.tech/aip/ordering"
	expr "google.golang.org/genproto/googleapis/api/expr/v1alpha1"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
)

type itemRow struct {
	ID        int64 `gorm:"primaryKey"`
	ProjectID int64
	Title     string
	Completed bool
}

type mysqlRepo struct{ db *gorm.DB }

func (r mysqlRepo) List(ctx context.Context, f *expr.Expr, order ordering.OrderBy, limit int) ([]*Item, error) {
	var rows []itemRow
	err := r.db.WithContext(ctx).Scopes(gormquery.Filter[itemRow](f), gormquery.OrderBy[itemRow](order)).Limit(limit).Find(&rows).Error
	if err != nil {
		return nil, err
	}
	items := make([]*Item, len(rows))
	for i, row := range rows {
		items[i] = &Item{ID: row.ID, Title: row.Title, Completed: row.Completed}
	}
	return items, nil
}

func openMySQL(ctx context.Context) (mysqlRepo, func(), error) {
	db, err := gorm.Open(mysql.Open("demo:demo@tcp(127.0.0.1:18306)/demo?timeout=3s"))
	if err != nil {
		return mysqlRepo{}, nil, err
	}
	pool, err := db.DB()
	if err != nil {
		return mysqlRepo{}, nil, err
	}
	pool.SetMaxOpenConns(1)
	db = db.WithContext(ctx)
	err = db.Exec("CREATE TEMPORARY TABLE item_rows (id BIGINT PRIMARY KEY, project_id BIGINT, title VARCHAR(40), completed BOOLEAN)").Error
	if err == nil {
		err = db.Create(&[]itemRow{{1, 7, "pump", false}, {2, 7, "pump", false}, {3, 7, "valve", true}, {4, 8, "pump", false}}).Error
	}
	if err != nil {
		pool.Close()
		return mysqlRepo{}, nil, err
	}
	return mysqlRepo{db}, func() { pool.Close() }, nil
}
