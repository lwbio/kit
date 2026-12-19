// Package authmq propagates audit actors through kit/pubsub.
package authmq

import (
	"context"

	"github.com/lwbio/kit/auth"
	v1 "github.com/lwbio/kit/auth/api/v1"
	"github.com/lwbio/kit/auth/internal/identityctx"
	"github.com/lwbio/kit/pubsub"
)

// Publisher replaces any supplied actor header with the current actor.
func Publisher() pubsub.PublisherMiddleware {
	return func(next pubsub.PublishHandler) pubsub.PublishHandler {
		return func(ctx context.Context, req pubsub.Publication) error {
			delete(req.Headers, auth.ActorHeader)
			if a, ok := auth.ActorFromContext(ctx); ok {
				if req.Headers == nil {
					req.Headers = map[string]any{}
				}
				req.Headers[auth.ActorHeader] = a.Encode()
			}
			return next(ctx, req)
		}
	}
}

// Subscriber restores only the message actor and clears ambient credentials.
func Subscriber() pubsub.Middleware {
	return func(next pubsub.Handler) pubsub.Handler {
		return func(ctx context.Context, m pubsub.Message) error {
			var a auth.Actor
			if raw, present := m.Headers[auth.ActorHeader]; present {
				s, _ := raw.(string)
				var ok bool
				a, ok = auth.ParseActor(s)
				if !ok {
					return v1.ErrorInvalidActor("invalid actor metadata")
				}
			}
			return next(auth.WithActor(identityctx.Clear(ctx), a), m)
		}
	}
}
