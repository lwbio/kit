// Compile a filter once and apply it to each item.
package main

import (
	"fmt"
	"log"

	"github.com/lwbio/kit/aip"
	"github.com/lwbio/kit/aip/filtering"
	pb "github.com/lwbio/kit/internal/testpb"
)

func main() {
	list, err := aip.Parse(&pb.ListItemsRequest{Filter: `title = "pump" AND NOT completed`})
	if err != nil {
		log.Fatal(err)
	}
	predicate, err := filtering.Compile(list.Filter, map[string]string{"title": "string", "completed": "bool"})
	if err != nil {
		log.Fatal(err)
	}
	for _, item := range []*pb.Item{{Title: "pump"}, {Title: "pump", Completed: true}, {Title: "valve"}} {
		match := predicate.Matches(func(field string) any {
			switch field {
			case "title":
				return item.Title
			case "completed":
				return item.Completed
			}
			return nil
		})
		fmt.Printf("%s completed=%t match=%t\n", item.Title, item.Completed, match)
	}
}
