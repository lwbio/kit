package aip_test

import (
	"os"
	"slices"
	"testing"
	"time"

	"github.com/lwbio/kit/aip"
	"github.com/lwbio/kit/aip/filtering"
	"github.com/lwbio/kit/aip/gormquery"
	pb "github.com/lwbio/kit/internal/testpb"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
)

type pageRecord struct {
	Tenant     int `aip:"unique"`
	ID         int `aip:"unique"`
	Title      string
	CreateTime time.Time
	Completed  bool
}

// Compare the actual scoped queries with one unpaginated SQL statement.
// Only a connection-local temporary table is used.
func TestMySQLPageWalk(t *testing.T) {
	dsn := os.Getenv("AIP_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("set AIP_TEST_MYSQL_DSN with parseTime=true")
	}
	db, err := gorm.Open(mysql.Open(dsn))
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	pool.SetMaxOpenConns(1)
	if err := db.Exec(`CREATE TEMPORARY TABLE page_records (
 tenant INT NOT NULL, id INT NOT NULL, title VARCHAR(20) NOT NULL,
 create_time DATETIME(6) NOT NULL, completed BOOLEAN NOT NULL, PRIMARY KEY (tenant,id))`).Error; err != nil {
		t.Fatal(err)
	}
	var rows []pageRecord
	for tenant := 1; tenant <= 3; tenant++ {
		for id := 1; id <= 12; id++ {
			rows = append(rows, pageRecord{tenant, id, []string{"a", "b", "c"}[id%3], time.Unix(1700000000, int64(id%2)*1000).UTC(), id > 6})
		}
	}
	if err := db.Create(&rows).Error; err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ order, sql string }{
		{"title desc, create_time", "title DESC, create_time, tenant, id"},
		{"create_time, title desc", "create_time, title DESC, tenant DESC, id DESC"},
	} {
		t.Run(tc.order, func(t *testing.T) {
			var want []pageRecord
			err := db.Where("title IN ('a','b') AND NOT (completed = true AND (tenant = 1 OR tenant = 3))").Order(tc.sql).Find(&want).Error
			if err != nil || len(want) != 16 {
				t.Fatalf("reference query: %d rows, %v", len(want), err)
			}
			req := &pb.ListItemsRequest{Filter: `title = "a" OR title = "b"`, OrderBy: tc.order, PageSize: 1}
			for offset := 0; offset < len(want); {
				p, err := aip.NewPager[pageRecord](req)
				if err != nil {
					t.Fatal(err)
				}
				f := filtering.And(p.Filter, filtering.Not(filtering.And(filtering.Eq("completed", filtering.Bool(true)),
					filtering.Or(filtering.Eq("tenant", filtering.Int(1)), filtering.Eq("tenant", filtering.Int(3))))))
				var batch []pageRecord
				if err := db.Scopes(gormquery.Filter[pageRecord](f), gormquery.OrderBy[pageRecord](p.OrderBy)).Limit(p.Limit).Find(&batch).Error; err != nil {
					t.Fatal(err)
				}
				got, next, err := p.Result(batch)
				end := min(offset+int(req.PageSize), len(want))
				if err != nil || !slices.Equal(got, want[offset:end]) || (next == "") != (end == len(want)) {
					t.Fatalf("offset %d: got %v, want %v, token present=%v, err=%v", offset, got, want[offset:end], next != "", err)
				}
				offset = end
				req.PageToken = next
				req.PageSize = req.PageSize%3 + 1
			}
		})
	}
}
