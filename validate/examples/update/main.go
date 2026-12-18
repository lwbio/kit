// Show how an update mask controls validation and explicit zero-value writes.
package main

import (
	"context"
	"fmt"
	"log"
	"strings"

	"github.com/lwbio/kit/idem"
	pb "github.com/lwbio/kit/internal/testpb"
	"github.com/lwbio/kit/validate"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
)

func main() {
	handle := validate.Validator()(func(ctx context.Context, req any) (any, error) {
		return validate.UpdatePaths(req.(*pb.UpdateItemRequest))
	})
	// Title exceeds the fixture's 20-character limit but is initially unselected.
	req := &pb.UpdateItemRequest{RequestId: idem.NewRequestID(), Item: &pb.Item{Title: strings.Repeat("x", 21), Completed: false}, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"completed"}}}
	paths, err := handle(context.Background(), req)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("accepted paths=%v completed=%t\n", paths, req.Item.Completed)
	req.UpdateMask.Paths = []string{"title"}
	if _, err := handle(context.Background(), req); err == nil {
		log.Fatal("accepted an oversized title")
	} else {
		fmt.Println("rejected:", err)
	}
}
