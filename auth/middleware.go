// Package auth authenticates bearer JWTs in Kratos server middleware.
package auth

import (
	"context"
	"errors"
	"strings"

	kerrors "github.com/go-kratos/kratos/v3/errors"
	"github.com/go-kratos/kratos/v3/middleware"
	"github.com/go-kratos/kratos/v3/transport"
	"github.com/lwbio/kit/pubsub"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

type Identity struct {
	UserID string
}

type identityKey struct{}

type principal struct {
	identity Identity
	token    string
}

func FromContext(ctx context.Context) (Identity, bool) {
	p, ok := ctx.Value(identityKey{}).(principal)
	return p.identity, ok
}

// Actor identifies the original initiator for audit purposes. Message headers
// are unverified, so an Actor must never be used to authorize an operation.
type Actor struct {
	UserID string
}

func ActorFromContext(ctx context.Context) (Actor, bool) {
	if id, ok := FromContext(ctx); ok {
		return Actor{UserID: id.UserID}, true
	}
	a, ok := ctx.Value(identityKey{}).(Actor)
	return a, ok && a.UserID != ""
}

// Publisher snapshots the initiator without copying bearer credentials.
func Publisher() pubsub.PublisherMiddleware {
	return func(next pubsub.PublishHandler) pubsub.PublishHandler {
		return func(ctx context.Context, req pubsub.Publication) error {
			if actor, ok := ActorFromContext(ctx); ok {
				if req.Headers == nil {
					req.Headers = make(map[string]any)
				}
				req.Headers[pubsub.UserIDHeader] = actor.UserID
			} else {
				delete(req.Headers, pubsub.UserIDHeader)
			}
			return next(ctx, req)
		}
	}
}

// Subscriber shadows any parent principal, including its bearer token.
func Subscriber() pubsub.Middleware {
	return func(next pubsub.Handler) pubsub.Handler {
		return func(ctx context.Context, m pubsub.Message) error {
			id, _ := m.Headers[pubsub.UserIDHeader].(string)
			if strings.TrimSpace(id) == "" {
				id = ""
			}
			return next(context.WithValue(ctx, identityKey{}, Actor{UserID: id}), m)
		}
	}
}

// Server skips authentication only for exact, nonempty Kratos operation names.
func (v *Verifier) Server(publicOperations ...string) middleware.Middleware {
	public := make(map[string]bool, len(publicOperations))
	for _, op := range publicOperations {
		if op != "" {
			public[op] = true
		}
	}
	return func(next middleware.Handler) middleware.Handler {
		return func(ctx context.Context, req any) (any, error) {
			tr, ok := transport.FromServerContext(ctx)
			if !ok {
				return nil, errUnauthorized()
			}
			if public[tr.Operation()] {
				return next(ctx, req)
			}
			headers := tr.RequestHeader().Values("Authorization")
			if len(headers) != 1 {
				return nil, errUnauthorized()
			}
			scheme, token, ok := strings.Cut(headers[0], " ")
			if !ok || !strings.EqualFold(scheme, "Bearer") {
				return nil, errUnauthorized()
			}
			id, err := v.Verify(ctx, token)
			if errors.Is(err, errJWKS) {
				return nil, kerrors.ServiceUnavailable("JWKS_UNAVAILABLE", "authentication unavailable")
			}
			if err != nil {
				return nil, errUnauthorized()
			}
			return next(context.WithValue(ctx, identityKey{}, principal{identity: id, token: token}), req)
		}
	}
}

// Client forwards the verified bearer token on unary calls to trusted gRPC services.
// Register it after middleware that sets explicit credentials.
func Client() middleware.Middleware {
	return func(next middleware.Handler) middleware.Handler {
		return func(ctx context.Context, req any) (any, error) {
			return next(forwardToken(ctx, false), req)
		}
	}
}

// StreamClientInterceptor attaches credentials when the stream opens, before
// Kratos runs its per-message middleware.
func StreamClientInterceptor() grpc.StreamClientInterceptor {
	return func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string,
		streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
		return streamer(forwardToken(ctx, true), desc, cc, method, opts...)
	}
}

func forwardToken(ctx context.Context, stream bool) context.Context {
	p, ok := ctx.Value(identityKey{}).(principal)
	if !ok {
		return ctx
	}
	const key = "authorization"
	md, _ := metadata.FromOutgoingContext(ctx)
	if len(md.Get(key)) != 0 {
		return ctx
	}
	if tr, ok := transport.FromClientContext(ctx); ok {
		if tr.Kind() != transport.KindGRPC || len(tr.RequestHeader().Values(key)) != 0 {
			return ctx
		}
		if !stream {
			tr.RequestHeader().Set(key, "Bearer "+p.token)
			return ctx
		}
	}
	// Streams and borrowed gRPC connections use outgoing metadata directly.
	return metadata.AppendToOutgoingContext(ctx, key, "Bearer "+p.token)
}

func errUnauthorized() error {
	return kerrors.Unauthorized("UNAUTHENTICATED", "valid bearer token required")
}
