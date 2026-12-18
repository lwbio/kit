package grpcclient_test

import (
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/lwbio/kit/grpcclient"
	pb "github.com/lwbio/kit/internal/testpb"
)

func TestPrepareRequestID(t *testing.T) {
	const method = pb.InventoryService_ReserveStock_FullMethodName
	req := &pb.ReserveStockRequest{OrderId: "order", SkuId: "sku", Quantity: 1}
	cloned, id, err := grpcclient.PrepareRequest(method, req)
	if err != nil || uuid.MustParse(id).Version() != 7 || cloned.(*pb.ReserveStockRequest).RequestId != id || req.RequestId != "" {
		t.Fatal(id, err)
	}
	req.RequestId = strings.ToUpper(id)
	if _, got, err := grpcclient.PrepareRequest(method, req); err != nil || got != id {
		t.Fatal(got, err)
	}
	req.RequestId = uuid.NewString()
	if _, _, err := grpcclient.PrepareRequest(method, req); err == nil {
		t.Fatal("accepted UUIDv4")
	}
}
