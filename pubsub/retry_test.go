package pubsub

import (
	"errors"
	"fmt"
	"testing"

	"github.com/lwbio/kit/idem"
)

func TestExplicitRetry(t *testing.T) {
	cause := errors.New("temporary")
	marked := Retryable(cause)
	if Retryable(nil) != nil || !errors.Is(marked, cause) {
		t.Fatal("retry marker changed the cause")
	}
	for _, tc := range []struct {
		err   error
		retry bool
	}{
		{cause, false},
		{marked, true},
		{fmt.Errorf("wrapped: %w", marked), true},
		{Retryable(Permanent("INVALID", "invalid")), false},
		{errors.Join(marked, cause), false},
		{Retryable(errors.Join(cause, cause)), true},
		{idem.Retryable(cause), false},
		{idem.ErrUnavailable, false},
		{idempotencyError(idem.ErrUnavailable), true},
		{idempotencyError(idem.ErrProcessing), true},
		{idempotencyError(idem.ErrUnknown), false},
		{idempotencyError(idem.ErrConflict), false},
	} {
		if isRetryable(tc.err) != tc.retry {
			t.Errorf("%T %v: want retry=%t", tc.err, tc.err, tc.retry)
		}
	}
}
