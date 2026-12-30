package grpcclient_test

import (
	"strings"
	"testing"

	"github.com/lwbio/kit/grpcclient"
	pb "github.com/lwbio/kit/internal/testpb"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/emptypb"
)

func TestDelegationCannotBeQueued(t *testing.T) {
	if _, _, err := grpcclient.PrepareRequest(pb.DelegatedService_Refund_FullMethodName, &emptypb.Empty{}); err == nil || !strings.Contains(err.Error(), "delegated") {
		t.Fatal(err)
	}
	if err := grpcclient.WithMetadata(metadata.Pairs("x-user-authorization", "opaque"))(metadata.MD{}); err == nil {
		t.Fatal("persisted delegated credentials")
	}
}

func TestOutboxReservedMetadata(t *testing.T) {
	for _, key := range []string{"x-user-authorization", "x-user-binding-bin", "x-actor", "X-Tenant", "Cookie", "Authorization", "Proxy-Authorization"} {
		if err := grpcclient.WithMetadata(metadata.MD{key: {"forged"}})(metadata.MD{}); err == nil {
			t.Fatal("accepted", key)
		}
	}
	if err := grpcclient.WithMetadata(metadata.Pairs("x-request-id", "id"))(metadata.MD{}); err != nil {
		t.Fatal(err)
	}
}
