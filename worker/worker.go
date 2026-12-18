// Package worker runs registered background tasks under a Kratos server lifecycle.
package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"

	"github.com/go-kratos/kratos/v3/transport"
)

var (
	ErrInvalidTask    = errors.New("worker: invalid task")
	ErrDuplicateTask  = errors.New("worker: duplicate task")
	ErrAlreadyStarted = errors.New("worker: already started")
	ErrStopped        = errors.New("worker: stopped")
	ErrLeaseLost      = errors.New("worker: lease lost")
)

var _ transport.Server = (*Worker)(nil)

// Worker has a single lifecycle. Construct it with New.
type Worker struct {
	logger      *slog.Logger
	coordinator Coordinator
	middleware  []Middleware
	mu          sync.Mutex
	tasks       map[string]Task
	run         context.Context
	cancel      context.CancelFunc
	stopped     bool
	done        chan struct{}
}

type Option func(*Worker)

func WithLogger(l *slog.Logger) Option {
	return func(w *Worker) {
		if l != nil {
			w.logger = l
		}
	}
}

// WithCoordinator supplies coordination only for tasks using WithDistributed.
func WithCoordinator(c Coordinator) Option { return func(w *Worker) { w.coordinator = c } }

// WithMiddleware wraps every invocation in registration order.
func WithMiddleware(m ...Middleware) Option {
	return func(w *Worker) { w.middleware = append(w.middleware, m...) }
}

func New(opts ...Option) *Worker {
	w := &Worker{logger: slog.Default(), tasks: make(map[string]Task), done: make(chan struct{})}
	for _, opt := range opts {
		if opt != nil {
			opt(w)
		}
	}
	return w
}

func (w *Worker) stateError() error {
	if w.stopped || w.run != nil && w.run.Err() != nil {
		return ErrStopped
	}
	if w.run != nil {
		return ErrAlreadyStarted
	}
	return nil
}

// Register validates the whole batch before publishing any of its tasks.
func (w *Worker) Register(tasks ...Task) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.stateError(); err != nil {
		return err
	}
	pending := make(map[string]Task, len(tasks))
	for _, t := range tasks {
		if _, ok := w.tasks[t.name]; ok || pending[t.name].kind != "" {
			return fmt.Errorf("%w: %q", ErrDuplicateTask, t.name)
		}
		t.middleware = append(append([]Middleware{}, w.middleware...), t.middleware...)
		if err := t.validate(w.coordinator); err != nil {
			return fmt.Errorf("%w %q: %w", ErrInvalidTask, t.name, err)
		}
		pending[t.name] = t
	}
	for name, t := range pending {
		w.tasks[name] = t
	}
	return nil
}

// Start launches independent task loops and returns immediately.
func (w *Worker) Start(ctx context.Context) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.stateError(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	w.run, w.cancel = context.WithCancel(ctx)
	var group sync.WaitGroup
	for _, t := range w.tasks {
		group.Go(func() { w.loop(w.run, t) })
	}
	go func() {
		w.logger.DebugContext(w.run, "worker started", "tasks", len(w.tasks))
		<-w.run.Done()
		group.Wait()
		w.logger.DebugContext(w.run, "worker stopped")
		close(w.done)
	}()
	return nil
}

// Stop cancels all tasks. A caller deadline bounds only this wait.
func (w *Worker) Stop(ctx context.Context) error {
	w.mu.Lock()
	if !w.stopped {
		w.stopped = true
		if w.cancel == nil {
			close(w.done)
		} else {
			w.cancel()
		}
	}
	w.mu.Unlock()
	select {
	case <-w.done:
		return nil
	default:
	}
	select {
	case <-w.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
