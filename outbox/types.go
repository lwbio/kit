package outbox

import (
	"context"
	"errors"
	"time"
	"unicode/utf8"

	"github.com/lwbio/kit/transaction"
)

// Route identifies a single set of competing relay workers.
type Route struct{ Transport, Destination string }

func (r Route) valid() bool {
	return r.Transport != "" && len(r.Transport) <= 32 && utf8.ValidString(r.Transport) && r.Destination != "" && utf8.ValidString(r.Destination) && utf8.RuneCountInString(r.Destination) <= 128
}

// Readiness allows a transport to pause claiming during an outage.
type Readiness interface{ Ready() bool }

// Message identifies one delivery task. An empty ID is assigned a UUID on append.
type Message struct {
	// AvailableAt schedules initial delivery. Zero means immediately.
	AvailableAt            time.Time
	ID, Topic, ContentType string
	Headers                map[string]string
	Body                   []byte
}
type Status uint8

const (
	StatusPending Status = iota
	StatusProcessing
	StatusDelivered
	StatusDead
)

type Record struct {
	ID                       uint64
	Message                  Message
	Status                   Status
	Attempt, Failures        uint32
	Recovered                bool
	NextRetryAt              time.Time
	LockedBy, LockToken      string
	LockedUntil              time.Time
	LastErrorCode, LastError string
	CreatedAt, UpdatedAt     time.Time
	DeliveredAt              *time.Time
}
type Writer interface {
	Append(context.Context, ...Message) error
}
type TransactionalWriter interface {
	Append(context.Context, []Message, func()) error
}
type RelayStore interface {
	Claim(context.Context, ClaimRequest) (ClaimResult, error)
	Complete(context.Context, CompleteRequest) error
}
type Store interface {
	TransactionalWriter
	RelayStore
}
type Transport interface {
	Deliver(context.Context, Message) error
}
type ClaimRequest struct {
	WorkerID      string
	Limit         int
	LeaseDuration time.Duration
}
type ClaimResult struct {
	Records    []Record
	NextWakeAt *time.Time
}
type Outcome uint8

const (
	OutcomeDelivered Outcome = iota + 1
	OutcomeRetry
	OutcomeDead
)

type CompleteRequest struct {
	RecordID                uint64
	LockToken               string
	Outcome                 Outcome
	RetryAfter              time.Duration
	FailureDelta            uint32
	ErrorCode, ErrorMessage string
}
type Cleaner interface {
	Purge(context.Context, time.Duration, int) (int64, error)
}
type DeliveryErrorKind uint8

const (
	DeliveryErrorRetryable DeliveryErrorKind = iota + 1
	DeliveryErrorPermanent
	DeliveryErrorInfrastructure
	DeliveryErrorUnknown
)

type DeliveryError struct {
	Kind DeliveryErrorKind
	Code string
	Err  error
}

func (e *DeliveryError) Error() string {
	if e.Err != nil {
		return e.Err.Error()
	}
	return e.Code
}
func (e *DeliveryError) Unwrap() error { return e.Err }

var (
	ErrInvalidConfig       = errors.New("outbox: invalid config")
	ErrInvalidMessage      = errors.New("outbox: invalid message")
	ErrTransactionRequired = transaction.ErrTransactionRequired
	ErrDuplicateMessage    = errors.New("outbox: duplicate message")
	ErrLeaseLost           = errors.New("outbox: lease lost")
	ErrWriteDisabled       = errors.New("outbox: writing disabled")
	ErrRouteNotFound       = errors.New("outbox: route not found")
	ErrAlreadyRunning      = errors.New("outbox: already running")
	ErrNotFound            = errors.New("outbox: record not found")
)

type Observation struct {
	Type, MessageID, Transport, Destination, Topic string
	Attempt                                        uint32
	Duration                                       time.Duration
	Err                                            error
}
type Observer interface {
	Observe(context.Context, Observation)
}
