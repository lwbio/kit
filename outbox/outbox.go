// Package outbox stores messages in a business transaction and delivers them
// asynchronously with at-least-once semantics.
package outbox

import (
	"context"
	"fmt"
	"maps"
	"sync"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/lwbio/kit/transaction"
	"go.opentelemetry.io/otel/propagation"
)

type Outbox struct {
	store                  Store
	route                  Route
	transport              Transport
	config                 Config
	wake                   chan struct{}
	mu                     sync.Mutex
	stopClaims, cancelWork context.CancelFunc
	done, stopped          chan struct{}
	stopErr                error
	workerID               string
	metrics                instruments
}

func New(tx transaction.Database, route Route, t Transport, opts ...Option) (*Outbox, error) {
	store, err := NewStore(tx, route)
	if err != nil {
		return nil, err
	}
	return NewWithStore(store, route, t, opts...)
}

// NewWithStore accepts a store already scoped to route.
func NewWithStore(s Store, route Route, t Transport, opts ...Option) (*Outbox, error) {
	c := DefaultConfig()
	for _, opt := range opts {
		if opt == nil {
			return nil, ErrInvalidConfig
		}
		if err := opt(&c); err != nil {
			return nil, err
		}
	}
	if s == nil || !route.valid() || (!c.WriteOnly && t == nil) || (c.WriteOnly && c.RelayOnly) || !c.valid() {
		return nil, ErrInvalidConfig
	}
	if scoped, ok := s.(*sqlStore); ok && scoped.route != route {
		return nil, ErrInvalidConfig
	}
	return &Outbox{store: s, route: route, transport: t, config: c, wake: make(chan struct{}, 1), workerID: uuid.NewString(), metrics: newInstruments(route)}, nil
}
func (o *Outbox) notify() {
	select {
	case o.wake <- struct{}{}:
	default:
	}
}

// Append stages all messages on the caller's active transaction.
func (o *Outbox) Append(ctx context.Context, msgs ...Message) error {
	if o.config.RelayOnly {
		return ErrWriteDisabled
	}
	if len(msgs) == 0 {
		return nil
	}
	seen := make(map[string]bool, len(msgs))
	batch := make([]Message, len(msgs))
	for i, m := range msgs {
		if m.ID == "" {
			m.ID = uuid.NewString()
		}
		if len(m.ID) > 64 || m.Topic == "" || !utf8.ValidString(m.Topic) || utf8.RuneCountInString(m.Topic) > 255 || len(m.ContentType) > 128 || len(m.Body) > o.config.MaxBodyBytes {
			return fmt.Errorf("%w: %s", ErrInvalidMessage, m.ID)
		}
		for _, v := range m.ID {
			if v < 33 || v > 126 {
				return ErrInvalidMessage
			}
		}
		if seen[m.ID] {
			return ErrDuplicateMessage
		}
		seen[m.ID] = true
		h := make(map[string]string, len(m.Headers)+2)
		maps.Copy(h, m.Headers)
		delete(h, "traceparent")
		delete(h, "tracestate")
		propagation.TraceContext{}.Inject(ctx, propagation.MapCarrier(h))
		m.Headers = h
		batch[i] = m
	}
	count := int64(len(batch))
	return o.store.Append(ctx, batch, func() {
		o.notify()
		o.metrics.appended.Add(context.WithoutCancel(ctx), count, o.metrics.labels)
	})
}

// Start launches the worker once. Stop controls its lifetime.
func (o *Outbox) Start(ctx context.Context) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if o.done != nil {
		return ErrAlreadyRunning
	}
	o.done = make(chan struct{})
	if o.config.WriteOnly {
		close(o.done)
		return nil
	}
	run, stopClaims := context.WithCancel(context.Background())
	work, cancelWork := context.WithCancel(context.Background())
	o.stopClaims, o.cancelWork = stopClaims, cancelWork
	go func() {
		defer close(o.done)
		defer cancelWork()
		defer stopClaims()
		o.loop(run, work)
	}()
	return nil
}

// Stop closes admission immediately. Only the first caller controls the drain
// budget. Later callers can leave early without canceling in-flight deliveries.
func (o *Outbox) Stop(ctx context.Context) error {
	o.mu.Lock()
	if o.stopClaims == nil {
		o.mu.Unlock()
		return nil
	}
	if stopped := o.stopped; stopped != nil {
		o.mu.Unlock()
		select {
		case <-stopped:
			return o.stopErr
		default:
		}
		select {
		case <-stopped:
			return o.stopErr
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	o.stopped = make(chan struct{})
	ctx, cancel := context.WithTimeout(ctx, o.config.Worker.ShutdownTimeout)
	defer cancel()
	o.stopClaims()
	o.mu.Unlock()

	select {
	case <-o.done:
	case <-ctx.Done():
		o.cancelWork()
		o.stopErr = ctx.Err()
	}
	close(o.stopped)
	return o.stopErr
}

// Requeue resets a dead message on this route while preserving its ID and attempt count.
func (o *Outbox) Requeue(ctx context.Context, id string) error {
	if o.config.RelayOnly {
		return ErrWriteDisabled
	}
	store, ok := o.store.(interface {
		Requeue(context.Context, string) error
	})
	if !ok {
		return ErrInvalidConfig
	}
	if err := store.Requeue(ctx, id); err != nil {
		return err
	}
	if transaction.InTx(ctx) {
		return transaction.AfterCommit(ctx, o.notify)
	}
	o.notify()
	return nil
}
