package idem

import kerrors "github.com/go-kratos/kratos/v3/errors"

var (
	ErrInvalidRequestID = kerrors.BadRequest("INVALID_REQUEST_ID", "request_id must be a hyphenated UUIDv7")
	ErrMissingRequest   = kerrors.InternalServer("IDEMPOTENCY_MISSING_REQUEST", "missing request identity")
	ErrConflict         = kerrors.BadRequest("REQUEST_ID_CONFLICT", "request_id reused with different operation or arguments")
	ErrProcessing       = kerrors.New(409, "REQUEST_PROCESSING", "request is processing")
	ErrUnknown          = kerrors.New(409, "REQUEST_UNKNOWN", "request outcome is unknown")
	ErrUnavailable      = kerrors.ServiceUnavailable("IDEMPOTENCY_UNAVAILABLE", "idempotency storage unavailable")
	ErrAlreadyExecuted  = kerrors.InternalServer("IDEMPOTENCY_ALREADY_EXECUTED", "Do already called for this request")
	ErrInTransaction    = kerrors.InternalServer("IDEMPOTENCY_IN_TRANSACTION", "Do cannot run inside an existing transaction")
	ErrInvalidArgument  = kerrors.InternalServer("IDEMPOTENCY_INVALID_ARGUMENT", "invalid idempotency argument")
)

type retryable struct{ error }

func (e retryable) Unwrap() error { return e.error }

// Retryable asserts that no side effects occurred and Redis can release the claim.
func Retryable(err error) error {
	if err == nil {
		return nil
	}
	return retryable{err}
}
