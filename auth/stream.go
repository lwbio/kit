package auth

import (
	"context"

	kerrors "github.com/go-kratos/kratos/v3/errors"
	"github.com/go-kratos/kratos/v3/middleware"
	"google.golang.org/grpc"
)

type authenticatedStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s *authenticatedStream) Context() context.Context { return s.ctx }

// Stream runs once at stream creation after Kratos sets the transport.
func Stream(ms ...middleware.Middleware) grpc.StreamServerInterceptor {
	chain := middleware.Chain(ms...)
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		var handlerErr error
		_, err := chain(func(ctx context.Context, _ any) (any, error) {
			handlerErr = handler(srv, &authenticatedStream{ss, ctx})
			return nil, nil
		})(ss.Context(), nil)
		if err != nil {
			return kerrors.FromError(err).GRPCStatus().Err()
		}
		return handlerErr
	}
}
