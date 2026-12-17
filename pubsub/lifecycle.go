package pubsub

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

const defaultShutdownTimeout = 15 * time.Second

type shutdownTimeoutOption time.Duration

// WithShutdownTimeout caps the entire drain of one Publisher or Subscriber.
func WithShutdownTimeout(d time.Duration) shutdownTimeoutOption { return shutdownTimeoutOption(d) }
func (o shutdownTimeoutOption) applyPublisher(c *publisherConfig) error {
	c.ShutdownTimeout = time.Duration(o)
	return nil
}
func (o shutdownTimeoutOption) applySubscriber(c *subscriberConfig) error {
	c.ShutdownTimeout = time.Duration(o)
	return nil
}

// moduleLifecycle is the common upper-level state machine. It owns one lease,
// its own setup/recovery loop, and admission/draining of its own calls only.
// Runtime has no reference to these objects and never starts another module.
type moduleLifecycle struct {
	runtime          *Runtime
	mu               sync.Mutex
	state            State
	lastErr, stopErr error
	ctx              context.Context
	cancel           context.CancelFunc
	setupCancel      context.CancelFunc
	stop, done       chan struct{}
	drainCtx         context.Context
	gen              *generation
	active           int
	idle             chan struct{}
}
type generationHooks struct {
	start func()
	drain func(context.Context) error
	close func()
}

func newModuleLifecycle(r *Runtime) *moduleLifecycle {
	ctx, cancel := context.WithCancel(context.Background())
	return &moduleLifecycle{runtime: r, state: Created, ctx: ctx, cancel: cancel, stop: make(chan struct{}), done: make(chan struct{})}
}
func (l *moduleLifecycle) configure(apply func() error) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.state != Created {
		return fmt.Errorf("pubsub: configure this object before Start")
	}
	return apply()
}
func (l *moduleLifecycle) State() State {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.state == Ready && l.gen.ctx.Err() != nil {
		return Recovering
	}
	return l.state
}
func (l *moduleLifecycle) LastError() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.lastErr == nil && l.state == Ready && l.gen.ctx.Err() != nil {
		return ErrUnavailable
	}
	return l.lastErr
}

// A background task starts without waiting for a connection. Start only
// schedules the task. Stop lets its admitted work finish before lease release.
type backgroundTask interface {
	Start(context.Context) error
	Stop(context.Context) error
}

type prepareGeneration func(context.Context, *generation) (generationHooks, error)

func (l *moduleLifecycle) start(ctx context.Context, prepare prepareGeneration, task backgroundTask, retryStartup func(error) bool) error {
	l.mu.Lock()
	switch l.state {
	case Closed, Draining:
		l.mu.Unlock()
		return ErrClosed
	case Created:
		l.state = Starting
	default:
		l.mu.Unlock()
		return ErrAlreadyStarted
	}
	if err := ctx.Err(); err != nil {
		l.finish(err, nil)
		l.mu.Unlock()
		return err
	}
	lease := l.runtime.start()
	if task != nil {
		defer l.mu.Unlock()
		// Serialize scheduling with Stop. No connection setup runs under the lock.
		if err := task.Start(ctx); err != nil {
			lease.release()
			l.finish(err, nil)
			return err
		}
		go l.run(lease, prepare, task, nil)
		return nil
	}
	pending := &startup{ctx: ctx, result: make(chan error, 1), detach: context.AfterFunc(ctx, l.cancel), retry: retryStartup}
	go l.run(lease, prepare, nil, pending)
	l.mu.Unlock()
	return <-pending.result
}

type startup struct {
	retry  func(error) bool
	ctx    context.Context
	result chan error
	detach func() bool
}

// finish publishes the final result under mu, after releasing the lease.
func (l *moduleLifecycle) finish(err, stopErr error) {
	l.state, l.gen, l.stopErr = Closed, nil, stopErr
	if err != nil {
		l.lastErr = err
	}
	l.cancel()
	close(l.done)
}

func (l *moduleLifecycle) run(lease *connectionLease, prepare prepareGeneration, task backgroundTask, pending *startup) {
	var hooks generationHooks
	var resultErr error
	defer func() {
		if pending != nil {
			pending.detach()
			if err := pending.ctx.Err(); err != nil {
				resultErr = err
			}
		}
		l.mu.Lock()
		drainCtx := l.drainCtx
		l.mu.Unlock()
		var stopErr error
		if drainCtx != nil {
			if pending == nil {
				stopErr = l.drain(drainCtx, task, hooks)
				resultErr = stopErr
			} else {
				stopErr = drainCtx.Err()
			}
		}
		l.cancel()
		if hooks.close != nil {
			hooks.close()
		}
		lease.release()
		l.mu.Lock()
		l.finish(resultErr, stopErr)
		l.mu.Unlock()
		if pending != nil {
			pending.result <- resultErr
		}
	}()
	backoff := time.Second
	for {
		l.mu.Lock()
		if l.state == Draining || l.ctx.Err() != nil {
			l.mu.Unlock()
			if pending != nil {
				resultErr = ErrClosed
			}
			return
		}
		setupCtx, setupCancel := context.WithCancel(l.ctx)
		l.setupCancel = setupCancel
		l.mu.Unlock()
		g, err := lease.wait(setupCtx)
		var stopGeneration func() bool
		if err == nil {
			stopGeneration = context.AfterFunc(g.ctx, setupCancel)
			hooks, err = prepareWithContext(setupCtx, g, prepare)
		}
		cleanup := func() {
			if stopGeneration != nil {
				stopGeneration()
			}
			setupCancel()
			if hooks.close != nil {
				hooks.close()
			}
			hooks = generationHooks{}
		}
		l.mu.Lock()
		l.setupCancel = nil
		if l.state == Draining {
			l.mu.Unlock()
			cleanup()
			if pending != nil {
				resultErr = ErrClosed
			}
			return
		}
		if err == nil {
			err = setupCtx.Err()
		}
		if pending != nil {
			// Retain cancellation while initial setup is retrying. Detach only
			// once setup succeeds; a terminal failure detaches on exit.
			if err == nil {
				pending.detach()
			}
			// Cancellation may already have won the race with detach.
			if cause := pending.ctx.Err(); cause != nil {
				err = cause
			}
		}
		if err != nil {
			l.lastErr = err
			l.mu.Unlock()
			cleanup()
			if pending != nil && (pending.retry == nil || !pending.retry(err)) {
				resultErr = err
				return
			}
			if !waitBackoff(l.ctx, l.stop, backoff) {
				if pending != nil {
					resultErr = ErrClosed
				}
				return
			}
			backoff = min(2*backoff, 30*time.Second)
			continue
		}
		l.state, l.gen, l.lastErr = Ready, g, nil
		if hooks.start != nil {
			hooks.start()
		}
		if pending != nil {
			pending.result <- nil
			pending = nil
		}
		l.mu.Unlock()
		backoff = time.Second
		select {
		case <-l.stop:
			stopGeneration()
			return
		case <-g.ctx.Done():
			l.mu.Lock()
			if l.state != Draining {
				l.state, l.gen, l.lastErr = Recovering, nil, ErrUnavailable
			}
			l.mu.Unlock()
			cleanup()
		}
	}
}

func (l *moduleLifecycle) begin() (*generation, context.Context, func(), error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.state != Ready {
		return nil, nil, nil, ErrUnavailable
	}
	return l.admit()
}

// Only a task already claimed by the background worker can enter during drain.
func (l *moduleLifecycle) beginDelivery() (*generation, context.Context, func(), error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.state != Ready && l.state != Draining {
		return nil, nil, nil, ErrUnavailable
	}
	return l.admit()
}

func (l *moduleLifecycle) admit() (*generation, context.Context, func(), error) {
	if l.gen == nil || l.gen.ctx.Err() != nil || l.ctx.Err() != nil {
		return nil, nil, nil, ErrUnavailable
	}
	l.active++
	return l.gen, l.ctx, l.complete, nil
}

func (l *moduleLifecycle) complete() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.active--
	if l.active == 0 && l.idle != nil {
		close(l.idle)
	}
}

func (l *moduleLifecycle) drain(ctx context.Context, task backgroundTask, hooks generationHooks) error {
	var err error
	if task != nil {
		err = task.Stop(ctx)
	}
	l.mu.Lock()
	l.gen = nil // No further deliveries can enter after task.Stop.
	var idle chan struct{}
	if l.active > 0 {
		idle = make(chan struct{})
		l.idle = idle
	}
	l.mu.Unlock()
	if hooks.drain != nil {
		err = errors.Join(err, hooks.drain(ctx))
	}
	if idle != nil {
		select {
		case <-idle:
		case <-ctx.Done():
		}
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return err
}

func (l *moduleLifecycle) stopModule(ctx context.Context) error {
	l.mu.Lock()
	switch l.state {
	case Closed:
		defer l.mu.Unlock()
		return l.stopErr
	case Created:
		l.finish(nil, nil)
		l.mu.Unlock()
		return nil
	case Draining:
		l.mu.Unlock()
		select {
		case <-l.done:
			return l.stopErr
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	l.state, l.drainCtx = Draining, ctx
	close(l.stop)
	if l.setupCancel != nil {
		l.setupCancel()
	}
	l.mu.Unlock()
	// Only the first caller owns cancellation. Wait for resource release
	// even if the deadline interrupted setup or an in-flight call.
	cancel := context.AfterFunc(ctx, l.cancel)
	defer cancel()
	<-l.done
	return l.stopErr
}

func callContext(ctx, lifetime context.Context) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(lifetime, cancel)
	return ctx, func() { stop(); cancel() }
}

// AMQP declarations have no context-aware variant. Cancellation stops the owner
// immediately; a late setup result is disposed without ever activating it.
func prepareWithContext(ctx context.Context, g *generation, prepare prepareGeneration) (generationHooks, error) {
	type outcome struct {
		hooks generationHooks
		err   error
	}
	result := make(chan outcome)
	go func() {
		hooks, err := prepare(ctx, g)
		select {
		case result <- outcome{hooks, err}:
		case <-ctx.Done():
			if hooks.close != nil {
				hooks.close()
			}
		}
	}()
	select {
	case value := <-result:
		return value.hooks, value.err
	case <-ctx.Done():
		return generationHooks{}, ctx.Err()
	}
}
