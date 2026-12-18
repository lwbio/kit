package worker

import (
	"context"
	"time"
)

// Coordinator supplies the shared clock and atomically reserves attempts.
type Coordinator interface {
	Now(context.Context) (time.Time, error)
	Claim(context.Context, Request) (Claim, error)
}

// Request identifies one version or scheduled window [ScheduledAt, Until).
// Once and Continuous have no window. Continuous needs only mutual exclusion.
type Request struct {
	Name               string
	Kind               Kind
	Version            string
	ScheduledAt, Until time.Time
	Retries            int
}

// Claim returns a lease, a positive delay before polling again, or the zero
// value when this batch is complete, skipped or exhausted.
type Claim struct {
	Lease   Lease
	Attempt int
	Wait    time.Duration
}

// Lease is owned by one invocation. Maintain blocks until canceled or lost.
// Finish must check ownership and bound its own I/O after cancellation.
type Lease interface {
	Maintain(context.Context) error
	Finish(context.Context, Result) error
}

// Result refunds a reservation on shutdown, or records success or failure.
type Result struct {
	Success    bool
	Refund     bool
	RetryAfter time.Duration
}
