// Parse public list options declared in internal/testpb/fixture.proto.
package main

import (
	"fmt"
	"log"

	"github.com/lwbio/kit/aip"
	pb "github.com/lwbio/kit/internal/testpb"
)

func main() {
	req := &pb.ListItemsRequest{Parent: "projects/demo", Filter: `title = "pump"`, OrderBy: "title desc", PageSize: 200}
	list, err := aip.Parse(req)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("requested=%d effective=%d order=%v\n", req.PageSize, list.Page.Size, list.OrderBy.Fields)
	// The fixture permits filtering by completed, but excludes it from ordering.
	req.OrderBy = "completed"
	if _, err := aip.Parse(req); err == nil {
		log.Fatal("unexpectedly accepted order_by")
	} else {
		fmt.Println("rejected:", err)
	}
}
