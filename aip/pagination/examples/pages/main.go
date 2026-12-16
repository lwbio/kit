// Page through an already authorized set of unique IDs sorted by name.
package main

import (
	"fmt"
	"log"
	"sort"

	"github.com/lwbio/kit/aip/pagination"
	pb "github.com/lwbio/kit/internal/testpb"
)

func main() {
	ids := []string{"a", "b", "c", "d", "e"}
	req := &pb.ListItemsRequest{Parent: "projects/demo", PageSize: 2}
	for {
		parsed, err := pagination.Parse(req)
		if err != nil {
			log.Fatal(err)
		}
		start := 0
		if cursor := parsed.Page.Cursor; !cursor.IsZero() {
			values := cursor.Values()
			if len(values) != 1 {
				log.Fatal("expected one cursor value")
			}
			start = sort.Search(len(ids), func(i int) bool { return ids[i] > values[0] })
		}
		end := min(start+parsed.Page.Size, len(ids))
		fmt.Println(ids[start:end])
		if end == len(ids) {
			return
		}
		req.PageToken = parsed.NextPageToken(pagination.NewCursor(ids[end-1]))
	}
}
