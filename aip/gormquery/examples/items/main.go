// Query a connection-local MySQL table with a stable keyset cursor.
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/lwbio/kit/aip"
	"github.com/lwbio/kit/aip/gormquery"
	pb "github.com/lwbio/kit/internal/testpb"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
)

type Item struct {
	ID        int64
	Title     string
	Completed bool
}

func (Item) SortableFields() []string { return []string{"title"} }
func (Item) ReadOnlyFields() []string { return nil }

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	db, err := gorm.Open(mysql.Open("demo:demo@tcp(127.0.0.1:18306)/demo?timeout=3s"))
	if err != nil {
		return err
	}
	pool, err := db.DB()
	if err != nil {
		return err
	}
	defer pool.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	pool.SetMaxOpenConns(1)
	db = db.WithContext(ctx)
	if err := db.Exec("CREATE TEMPORARY TABLE items (id BIGINT PRIMARY KEY, title VARCHAR(40), completed BOOLEAN)").Error; err != nil {
		return err
	}
	items := []Item{{ID: 1, Title: "pump"}, {ID: 2, Title: "pump"}, {ID: 3, Title: "valve", Completed: true}}
	if err := db.Create(&items).Error; err != nil {
		return err
	}
	req := &pb.ListItemsRequest{Filter: "NOT completed", OrderBy: "title", PageSize: 1}
	// The primary key breaks ties when both pages contain the same title.
	for _, want := range []int64{1, 2} {
		list, err := aip.Parse(req)
		if err != nil {
			return err
		}
		expr, err := gormquery.Filter[Item](db, list.Filter)
		if err != nil {
			return err
		}
		rows, cursor, err := gormquery.Find[Item](db.Where(expr), list.OrderBy, list.Page)
		if err != nil {
			return err
		}
		if len(rows) != 1 || rows[0].ID != want {
			return fmt.Errorf("unexpected page: %v", rows)
		}
		req.PageToken = list.NextPageToken(cursor)
		fmt.Printf("id=%d title=%s more=%t\n", rows[0].ID, rows[0].Title, req.PageToken != "")
	}
	if req.PageToken != "" {
		return fmt.Errorf("unexpected third page")
	}
	return nil
}
