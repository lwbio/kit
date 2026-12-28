package grpcclient_test

import (
	"errors"
	"testing"

	"github.com/lwbio/kit/grpcclient"
	pb "github.com/lwbio/kit/internal/testpb"
	"github.com/lwbio/kit/outbox"
)

func TestDeliveryIdentity(t *testing.T) {
	for _, tc := range []struct{ method, code string }{
		{"/unknown.Unlinked/Send", "MISSING_DESCRIPTOR"},
		{"invalid", "INVALID_METHOD"},
		{pb.DelegatedService_Refund_FullMethodName, "DELEGATION_REQUIRED"},
	} {
		err := grpcclient.Deliver(t.Context(), outbox.Message{Topic: tc.method})
		var e *outbox.DeliveryError
		if !errors.As(err, &e) || e.Code != tc.code {
			t.Fatalf("%s: %v", tc.method, err)
		}
	}
}
