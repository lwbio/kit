package auth_test

import (
	"testing"

	"github.com/lwbio/kit/auth"
	"google.golang.org/grpc/codes"
	pb "google.golang.org/grpc/interop/grpc_testing"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func TestAuthenticationOnly(t *testing.T) {
	custom := auth.WithService(customVerifier{})
	a := auth.Server(custom)
	g := probeGRPC(t, a)
	ctx := metadata.AppendToOutgoingContext(t.Context(), "authorization", "Bearer caller")
	if _, err := g.UnaryCall(ctx, &pb.SimpleRequest{}); err != nil {
		t.Fatal(err)
	}
	stream, err := g.StreamingInputCall(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = stream.CloseAndRecv(); err != nil {
		t.Fatal(err)
	}
	if _, err := g.UnaryCall(t.Context(), &pb.SimpleRequest{}); status.Code(err) != codes.Unauthenticated {
		t.Fatal(err)
	}
}

func TestInvalidServerRoles(t *testing.T) {
	for _, opts := range [][]auth.Option{nil, {auth.WithService(customVerifier{}), auth.WithService(customVerifier{})}} {
		func() {
			defer func() {
				if recover() == nil {
					t.Fatal("accepted invalid role configuration")
				}
			}()
			auth.Server(opts...)
		}()
	}
}
