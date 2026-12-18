// Parse an annotated list, match rows, and resolve a partial update.
package main

import (
	"context"
	"flag"
	"fmt"
	"go.einride.tech/aip/ordering"
	expr "google.golang.org/genproto/googleapis/api/expr/v1alpha1"
	"log"
	"strings"
	"time"

	"github.com/lwbio/kit/aip"
	"github.com/lwbio/kit/aip/filtering"
	"github.com/lwbio/kit/idem"
	pb "github.com/lwbio/kit/internal/testpb"
	"github.com/lwbio/kit/validate"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
)

// Item is the domain result. The storage model lives in mysql.go.
type Item struct {
	ID         int64 `aip:"unique"`
	Title      string
	Completed  bool
	CreateTime time.Time
	UpdateTime time.Time
}

type repository interface {
	List(context.Context, *expr.Expr, ordering.OrderBy, int) ([]*Item, error)
}

func listItems(ctx context.Context, repo repository, req *pb.ListItemsRequest) ([]*Item, string, error) {
	pager, err := aip.NewPager[*Item](req)
	if err != nil {
		return nil, "", err
	}
	// Add the server constraint on every request, including subsequent pages.
	pager.Filter = filtering.And(pager.Filter, filtering.Eq("project_id", filtering.Int(7)))
	rows, err := repo.List(ctx, pager.Filter, pager.OrderBy, pager.Limit)
	if err != nil {
		return nil, "", err
	}
	return pager.Result(rows)
}

func main() {
	mysql := flag.Bool("mysql", false, "use a temporary MySQL table")
	flag.Parse()
	if err := aip.CheckPager[*Item](); err != nil {
		log.Fatal(err)
	}
	check := validate.Validator()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var repo repository = memory{}
	if *mysql {
		db, closeDB, err := openMySQL(ctx)
		if err != nil {
			log.Fatal(err)
		}
		defer closeDB()
		repo = db
	}
	req := &pb.ListItemsRequest{Parent: "projects/demo", Filter: "NOT completed", OrderBy: "title", PageSize: 1}
	for _, want := range []int64{1, 2} {
		rows, next, err := listItems(ctx, repo, req)
		if err != nil {
			log.Fatal(err)
		}
		if len(rows) != 1 || rows[0].ID != want {
			log.Fatalf("unexpected page: %v", rows)
		}
		fmt.Printf("id=%d title=%s more=%t\n", rows[0].ID, rows[0].Title, next != "")
		req.PageToken = next
	}
	if req.PageToken != "" {
		log.Fatal("unexpected third page")
	}
	handle := check(func(ctx context.Context, req any) (any, error) {
		return aip.UpdatePaths(req.(*pb.UpdateItemRequest))
	})
	// Title exceeds the fixture's 20-character limit but is initially unselected.
	change := &pb.UpdateItemRequest{RequestId: idem.NewRequestID(), Item: &pb.Item{Title: strings.Repeat("x", 21), Completed: false}, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"completed"}}}
	paths, err := handle(context.Background(), change)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("accepted paths=%v completed=%t\n", paths, change.Item.Completed)
	change.UpdateMask.Paths = []string{"title"}
	if _, err := handle(context.Background(), change); err == nil {
		log.Fatal("accepted an oversized title")
	} else {
		fmt.Println("rejected:", err)
	}
}

// The example data is already sorted by title, then ID.
type memory struct{}

func (memory) List(_ context.Context, f *expr.Expr, order ordering.OrderBy, limit int) ([]*Item, error) {
	if len(order.Fields) != 2 || order.Fields[0] != (ordering.Field{Path: "title"}) || order.Fields[1] != (ordering.Field{Path: "id"}) {
		return nil, fmt.Errorf("unexpected order: %v", order)
	}
	pred, err := filtering.Compile(f, map[string]string{"project_id": "int", "completed": "bool", "title": "string", "id": "int"})
	if err != nil {
		return nil, err
	}
	var rows []*Item
	for _, item := range []*Item{{ID: 1, Title: "pump"}, {ID: 2, Title: "pump"}, {ID: 3, Title: "valve", Completed: true}} {
		if pred.Matches(func(name string) any {
			switch name {
			case "id":
				return item.ID
			case "title":
				return item.Title
			case "completed":
				return item.Completed
			case "project_id":
				return int64(7)
			}
			return nil
		}) {
			rows = append(rows, item)
			if len(rows) == limit {
				break
			}
		}
	}
	return rows, nil
}
