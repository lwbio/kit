// Package actormq propagates audit actors through kit/pubsub.
package actormq

import (
	"context"
	"errors"

	audit "github.com/lwbio/kit/actor"
	"github.com/lwbio/kit/pubsub"
)

// Publisher replaces any supplied actor header with the current actor.
func Publisher() pubsub.PublisherMiddleware {
	return func(next pubsub.PublishHandler) pubsub.PublishHandler {
		return func(ctx context.Context, req pubsub.Publication) error {
			delete(req.Headers, audit.ActorHeader)
			if a, ok := audit.FromContext(ctx); ok {
				if req.Headers == nil {
					req.Headers = map[string]any{}
				}
				req.Headers[audit.ActorHeader] = a.Encode()
			}
			return next(ctx, req)
		}
	}
}

// Subscriber restores only the message actor without creating credentials.
func Subscriber() pubsub.Middleware {
	return func(next pubsub.Handler) pubsub.Handler {
		return func(ctx context.Context, m pubsub.Message) error {
			var a audit.Actor
			if raw, present := m.Headers[audit.ActorHeader]; present {
				s, _ := raw.(string)
				var ok bool
				a, ok = audit.ParseActor(s)
				if !ok {
					return errors.New("invalid actor metadata")
				}
			}
			return next(audit.With(ctx, a), m)
		}
	}
}
