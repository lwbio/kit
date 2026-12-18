package auth_test

import (
	"context"
	"testing"

	"github.com/lwbio/kit/auth"
	"google.golang.org/grpc/codes"
	pb "google.golang.org/grpc/interop/grpc_testing"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func TestAuthenticationOnly(t *testing.T) {
	custom := auth.WithServiceTokenVerifier(customVerifier{})
	only := auth.WithServiceAuthenticationOnly()
	for _, options := range [][]auth.Option{{custom}, {only}, {custom, only, auth.WithEnforce(auth.AuthorizerFunc(func(context.Context, string, string, string) (bool, error) { return true, nil }))}} {
		if a, err := auth.New(t.Context(), options...); err == nil {
			a.Close()
			t.Fatal("invalid options accepted")
		}
	}
	a, err := auth.New(t.Context(), custom, only)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(a.Close)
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
