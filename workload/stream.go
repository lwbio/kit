package workload

import (
	"context"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type securedStream struct {
	grpc.ServerStream
	ctx    context.Context
	verify func() error
}

func (s *securedStream) Context() context.Context { return s.ctx }
func (s *securedStream) SendMsg(v any) error {
	if err := s.verify(); err != nil {
		return err
	}
	return s.ServerStream.SendMsg(v)
}

func (s *securedStream) RecvMsg(v any) error {
	if err := s.ServerStream.RecvMsg(v); err != nil {
		return err
	}
	return s.verify()
}

// Stream rechecks both sides of application I/O and cancels idle handlers.
// The client must reconnect with fresh credentials at the original deadline.
func (s Server) Stream(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
	raw := stream.Context()
	verified, expiry, err := s.authenticate(raw, info.FullMethod, nil)
	if err != nil {
		return err
	}
	original, _ := FromContext(verified)
	m, _ := s.Contract.Lookup(info.FullMethod)
	return serveStream(srv, stream, handler, verified, expiry, func(ctx context.Context) error {
		current, _, err := s.authenticate(ctx, info.FullMethod, nil)
		if err != nil {
			return err
		}
		if id, ok := FromContext(current); !ok || id != original || m.RequireUser && !s.Users.SameUser(verified, current) {
			return status.Error(codes.Unauthenticated, "stream identity changed")
		}
		return nil
	})
}

// serveStream checks each message and periodically revalidates idle streams.
// The handler sees the sanitized identity context. Only the verifier receives the original credentials.
func serveStream(srv any, stream grpc.ServerStream, handler grpc.StreamHandler, verified context.Context, expiry time.Time, check func(context.Context) error) error {
	if check == nil || !time.Now().Before(expiry) {
		return status.Error(codes.Unauthenticated, "invalid stream authority")
	}
	ctx, cancel := context.WithDeadline(verified, expiry)
	defer cancel()
	evidence, stop := context.WithDeadline(stream.Context(), expiry)
	defer stop()
	refresh := func() error {
		if ctx.Err() != nil {
			return status.FromContextError(ctx.Err()).Err()
		}
		if err := check(evidence); err != nil {
			cancel()
			stop()
			return err
		}
		if ctx.Err() != nil {
			return status.FromContextError(ctx.Err()).Err()
		}
		return nil
	}
	go func() {
		timer := time.NewTicker(30 * time.Second)
		defer timer.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-timer.C:
				if refresh() != nil {
					return
				}
			}
		}
	}()
	return handler(srv, &securedStream{ServerStream: stream, ctx: ctx, verify: refresh})
}
