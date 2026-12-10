package pubsub

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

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
	calls            sync.WaitGroup
}
type generationHooks struct {
	start func()
	drain func(context.Context) error
	close func()
}
type retrySetup struct{ error }

func (e *retrySetup) Unwrap() error { return e.error }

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
func (l *moduleLifecycle) start(ctx context.Context, prepare func(context.Context, *generation) (generationHooks, error)) error {
	l.mu.Lock()
	if l.state != Created {
		l.mu.Unlock()
		return fmt.Errorf("pubsub: object can only start once")
	}
	l.state = Starting
	l.mu.Unlock()
	result := make(chan error, 1)
	stopStartup := context.AfterFunc(ctx, l.cancel)
	go l.run(ctx, stopStartup, prepare, result)
	return <-result
}
func (l *moduleLifecycle) run(startCtx context.Context, stopStartup func() bool, prepare func(context.Context, *generation) (generationHooks, error), result chan<- error) {
	lease := l.runtime.start()
	started, drained := false, false
	var hooks generationHooks
	var closeSetup func()
	var resultErr error
	cleanup := func() {
		if closeSetup != nil {
			closeSetup()
			closeSetup = nil
		}
		if hooks.close != nil {
			hooks.close()
		}
		hooks = generationHooks{}
	}
	defer func() {
		if !started && startCtx.Err() != nil {
			resultErr = startCtx.Err()
		}
		l.mu.Lock()
		stopping, drainCtx := l.state == Draining, l.drainCtx
		l.mu.Unlock()
		if started && stopping && !drained {
			resultErr = l.drain(drainCtx, hooks)
		}
		stopStartup()
		cleanup()
		l.cancel()
		lease.release()
		l.mu.Lock()
		if stopping {
			if drainCtx.Err() != nil {
				l.stopErr = drainCtx.Err()
			} else if started {
				l.stopErr = resultErr
			}
		}
		l.state, l.gen = Closed, nil
		if resultErr != nil {
			l.lastErr = resultErr
		}
		l.mu.Unlock()
		close(l.done)
		if !started {
			result <- resultErr
		}
	}()
	backoff := time.Second
	for {
		l.mu.Lock()
		if l.state == Draining || l.ctx.Err() != nil {
			l.mu.Unlock()
			if !started {
				resultErr = l.ctx.Err()
				if resultErr == nil {
					resultErr = ErrClosed
				}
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
		if err == nil {
			err = setupCtx.Err()
		}
		if err != nil {
			if stopGeneration != nil {
				stopGeneration()
			}
			setupCancel()
			if hooks.close != nil {
				hooks.close()
			}
			hooks = generationHooks{}
			l.mu.Lock()
			l.lastErr = err
			l.setupCancel = nil
			stopping := l.state == Draining
			l.mu.Unlock()
			var retry *retrySetup
			if !started && (!errors.As(err, &retry) || l.ctx.Err() != nil || stopping) {
				resultErr = err
				return
			}
			if !waitBackoff(l.ctx, l.stop, backoff) {
				if !started {
					resultErr = l.ctx.Err()
					if resultErr == nil {
						resultErr = ErrClosed
					}
				}
				return
			}
			backoff = min(2*backoff, 30*time.Second)
			continue
		}
		closeSetup = func() { stopGeneration(); setupCancel() }
		l.mu.Lock()
		l.setupCancel = nil
		if l.state == Draining || l.ctx.Err() != nil || !started && startCtx.Err() != nil {
			l.mu.Unlock()
			resultErr = l.ctx.Err()
			if resultErr == nil {
				resultErr = ErrClosed
			}
			return
		}
		if !started {
			stopStartup()
			// The startup callback may already have begun when it was detached.
			// Do not announce Ready if cancellation won that race.
			if startCtx.Err() != nil || l.ctx.Err() != nil {
				resultErr = startCtx.Err()
				if resultErr == nil {
					resultErr = l.ctx.Err()
				}
				l.mu.Unlock()
				return
			}
		}
		l.state, l.gen, l.lastErr = Ready, g, nil
		if hooks.start != nil {
			hooks.start()
		}
		l.mu.Unlock()
		if !started {
			started = true
			result <- nil
		}
		backoff = time.Second
		select {
		case <-l.stop:
			l.mu.Lock()
			drainCtx := l.drainCtx
			l.mu.Unlock()
			drained = true
			resultErr = l.drain(drainCtx, hooks)
			l.mu.Lock()
			l.stopErr = resultErr
			l.mu.Unlock()
			return
		case <-l.ctx.Done():
			resultErr = l.ctx.Err()
			return
		case <-g.ctx.Done():
			cleanup()
			l.mu.Lock()
			if l.state != Draining {
				l.state, l.gen, l.lastErr = Recovering, nil, ErrUnavailable
			}
			l.mu.Unlock()
		}
	}
}
func (l *moduleLifecycle) begin() (*generation, context.Context, func(), error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.state != Ready || l.gen == nil || l.gen.ctx.Err() != nil {
		return nil, nil, nil, ErrUnavailable
	}
	l.calls.Add(1)
	return l.gen, l.ctx, l.calls.Done, nil
}
func (l *moduleLifecycle) drain(ctx context.Context, hooks generationHooks) error {
	done := make(chan error, 1)
	go func() {
		var err error
		if hooks.drain != nil {
			err = hooks.drain(ctx)
		}
		if err != nil {
			l.cancel()
		}
		l.calls.Wait()
		done <- err
	}()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		l.cancel()
		return ctx.Err()
	}
}
func (l *moduleLifecycle) stopModule(ctx context.Context) error {
	l.mu.Lock()
	switch l.state {
	case Closed:
		err := l.stopErr
		l.mu.Unlock()
		return err
	case Created:
		l.state = Closed
		l.cancel()
		close(l.stop)
		close(l.done)
	case Starting, Ready, Recovering:
		starting := l.state == Starting
		l.state, l.drainCtx = Draining, ctx
		close(l.stop)
		if l.setupCancel != nil {
			l.setupCancel()
		}
		if starting {
			l.cancel()
		}
	}
	l.mu.Unlock()
	select {
	case <-l.done:
		l.mu.Lock()
		defer l.mu.Unlock()
		return l.stopErr
	case <-ctx.Done():
		l.cancel()
		// Wait for resource ownership to be released; canceled setup and drain
		// paths never wait for an uncooperative application handler.
		<-l.done
		return ctx.Err()
	}
}

func callContext(ctx, lifetime context.Context) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(lifetime, cancel)
	return ctx, func() { stop(); cancel() }
}

// AMQP declarations have no context-aware variant. Cancellation stops the owner
// immediately; a late setup result is disposed without ever activating it.
func prepareWithContext(ctx context.Context, g *generation, prepare func(context.Context, *generation) (generationHooks, error)) (generationHooks, error) {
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
