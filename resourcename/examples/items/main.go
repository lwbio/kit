// Use the generated name helpers from internal/testpb/fixture_resource.pb.go.
package main

import (
	"fmt"
	"log"

	pb "github.com/lwbio/kit/internal/testpb"
)

func main() {
	name := &pb.ItemName{Project: "demo", Item: "pump"}
	if err := name.Validate(); err != nil {
		log.Fatal(err)
	}
	req := &pb.GetItemRequest{Name: name.String()}
	key, err := req.ParseNameResource()
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("%s -> project=%s item=%s\n", req.Name, key.Project, key.Item)
	if _, err := pb.ParseItemName("projects/demo/items/"); err != nil {
		fmt.Println("rejected:", err)
	} else {
		log.Fatal("accepted an empty item ID")
	}
}
