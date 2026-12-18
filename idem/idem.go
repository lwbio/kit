// Package idem implements explicit request idempotency with Redis or SQL.
package idem

import (
	"context"
	"errors"
	"reflect"

	"github.com/lwbio/kit/internal/requestid"
	"github.com/lwbio/kit/transaction"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

type callback func(context.Context) ([]byte, error)

// Executor owns the claim, execution and persistence of one request.
// A non-nil payload is a committed replay.
type Executor interface {
	execute(context.Context, Request, callback) ([]byte, error)
}

// Do runs fn once per request identity or returns a decoded committed result.
// Each attempt requires a fresh context from Server, WithRequest or WithScopedRequest.
func Do[T any](ctx context.Context, executor Executor, fn func(context.Context) (T, error)) (result T, replayed bool, err error) {
	if executor == nil || fn == nil || reflect.TypeFor[T]().Kind() == reflect.Interface {
		return result, false, ErrInvalidArgument
	}
	s := current(ctx)
	if s == nil {
		return result, false, ErrMissingRequest
	}
	r := s.request
	if _, ok := requestid.Normalize(r.ID); !s.scoped && !ok {
		return result, false, ErrInvalidRequestID
	}
	if r.Operation == "" || r.Fingerprint == "" {
		return result, false, ErrMissingRequest
	}
	if !s.called.CompareAndSwap(false, true) {
		return result, false, ErrAlreadyExecuted
	}

	// Redis cannot publish success before an enclosing transaction commits either.
	if transaction.InTx(ctx) {
		return result, false, ErrInTransaction
	}
	var fresh T
	data, err := executor.execute(ctx, r, func(ctx context.Context) ([]byte, error) {
		value, err := fn(ctx)
		if err != nil {
			return nil, err
		}
		fresh = value
		return encode(value)
	})
	if err == nil {
		if data != nil {
			result, err = decode[T](data)
			replayed = err == nil
		} else {
			result = fresh
		}
	}
	observe(ctx, r.Operation, replayed, err)
	return result, replayed, err
}

func observe(ctx context.Context, operation string, replayed bool, err error) {
	outcome := "executed"
	switch {
	case replayed:
		outcome = "replay"
	case errors.Is(err, ErrConflict):
		outcome = "conflict"
	case errors.Is(err, ErrProcessing):
		outcome = "processing"
	case errors.Is(err, ErrUnknown):
		outcome = "unknown"
	case err != nil:
		outcome = "error"
	}
	attrs := []attribute.KeyValue{attribute.String("operation", operation), attribute.String("outcome", outcome)}
	trace.SpanFromContext(ctx).AddEvent("idempotency", trace.WithAttributes(attrs...))
	count, _ := otel.Meter("github.com/lwbio/kit/idem").Int64Counter("idempotency.executions")
	count.Add(ctx, 1, metric.WithAttributes(attrs...))
}
