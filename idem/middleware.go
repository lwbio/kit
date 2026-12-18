package idem

import (
	"context"
	"log/slog"
	"sync/atomic"

	"github.com/go-kratos/kratos/v3/middleware"
	"github.com/go-kratos/kratos/v3/transport"
	"github.com/lwbio/kit/internal/requestid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"google.golang.org/protobuf/proto"
)

type requestIDGetter interface{ GetRequestId() string }

// Server prepares identity for unary protobuf RPCs with a generated GetRequestId getter.
func Server() middleware.Middleware {
	return func(next middleware.Handler) middleware.Handler {
		return func(ctx context.Context, req any) (any, error) {
			keyed, ok := req.(requestIDGetter)
			if !ok {
				return next(unkeyed(ctx), req)
			}
			id, valid := requestid.Normalize(keyed.GetRequestId())
			if !valid {
				return nil, ErrInvalidRequestID
			}
			tr, ok := transport.FromServerContext(ctx)
			if !ok || tr.Operation() == "" {
				return nil, ErrUnavailable
			}
			op := tr.Operation()
			msg, ok := req.(proto.Message)
			if !ok {
				return nil, ErrInvalidArgument
			}
			fp, err := Fingerprint(msg)
			if err != nil {
				return nil, ErrUnavailable
			}
			r := Request{ID: id, Operation: op, Fingerprint: fp}
			// Middleware can be re-entered with a cloned message. Keep the same execution guard.
			if prev := current(ctx); prev != nil && prev.request.ID == id {
				if prev.request != r {
					return nil, ErrConflict
				}
				return next(ctx, req)
			}
			s := &scope{called: new(atomic.Bool), request: r}
			ctx = context.WithValue(ctx, requestKey{}, s)
			reply, err := next(ctx, req)
			if err == nil && !s.called.Load() {
				slog.WarnContext(ctx, "successful RPC skipped idem.Do", "operation", op, "request_id", id)
				count, _ := otel.Meter("github.com/lwbio/kit/idem").Int64Counter("idempotency.skipped")
				count.Add(ctx, 1, metric.WithAttributes(attribute.String("operation", op)))
			}
			return reply, err
		}
	}
}

func unkeyed(ctx context.Context) context.Context {
	if current(ctx) != nil {
		return context.WithValue(ctx, requestKey{}, (*scope)(nil))
	}
	return ctx
}
