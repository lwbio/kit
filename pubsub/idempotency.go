package pubsub

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"

	"github.com/lwbio/kit/idem"
)

// Keep private handler errors and any nested storage-specific markers out
// of the executor. Only pubsub's retry decision may release a Redis claim.
var errHandlerFailed = errors.New("pubsub: handler failed")

// Idempotency suppresses successful redeliveries per subscription queue and
// message ID for the executor's retention period. Install once, before any
// side effects. SQL handlers must use the supplied transaction context.
func Idempotency(executor idem.Executor) Middleware {
	if executor == nil {
		return nil
	}
	return func(next Handler) Handler {
		return func(ctx context.Context, m Message) error {
			d, _ := ctx.Value(deliveryKey{}).(delivery)
			if d.queue == "" || m.ID == "" {
				return idem.ErrMissingRequest
			}
			h := sha256.New()
			fmt.Fprintf(h, "%d:%s", len(m.ContentType), m.ContentType)
			h.Write(m.Body)
			ctx = idem.WithScopedRequest(ctx, "pubsub:"+d.queue, idem.Request{
				ID: m.ID, Operation: m.Operation, Fingerprint: hex.EncodeToString(h.Sum(nil)),
			})
			var handlerErr error
			_, _, err := idem.Do(ctx, executor, func(work context.Context) (struct{}, error) {
				handlerErr = next(work, m)
				if handlerErr == nil {
					return struct{}{}, nil
				}
				if isRetryable(handlerErr) {
					return struct{}{}, idem.Retryable(errHandlerFailed)
				}
				return struct{}{}, errHandlerFailed
			})
			if errors.Is(err, errHandlerFailed) {
				return handlerErr
			}
			// Redis keeps a non-retryable failure as UNKNOWN. Preserve the original
			// dead-letter decision, but never retry an unconfirmed release.
			if handlerErr != nil && errors.Is(err, idem.ErrUnknown) && !isRetryable(handlerErr) {
				return handlerErr
			}
			return idempotencyError(err)
		}
	}
}

func idempotencyError(err error) error {
	switch {
	case errors.Is(err, idem.ErrProcessing), errors.Is(err, idem.ErrUnavailable):
		return Retryable(err)
	case errors.Is(err, idem.ErrConflict):
		return Permanent("MESSAGE_ID_CONFLICT", "message ID reused with different content")
	default:
		return err
	}
}
