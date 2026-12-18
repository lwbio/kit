package worker

import (
	"context"
	"errors"
	"fmt"
	"math"
	"runtime/debug"
	"time"
)

// acquire retries coordination failures independently of the handler budget.
func (w *Worker) acquire(ctx context.Context, r Request) Claim {
	delay := time.Second
	for ctx.Err() == nil {
		claim, err := w.coordinator.Claim(ctx, r)
		if err != nil {
			if ctx.Err() != nil {
				break
			}
			w.logger.ErrorContext(ctx, "worker claim failed", "task", r.Name, "err", err)
			wait(ctx, delay)
			delay = doubled(delay, 30*time.Second)
			continue
		}
		if claim.Wait <= 0 {
			return claim
		}
		delay = time.Second
		wait(ctx, claim.Wait)
	}
	return Claim{}
}

func (t Task) retryDelay(attempt int) time.Duration {
	delay := t.retry
	for i := 1; i < attempt && delay > 0 && delay < math.MaxInt64; i++ {
		delay = doubled(delay, math.MaxInt64)
	}
	return delay
}

// execute returns the most recent start time for Continuous restart backoff.
func (w *Worker) execute(ctx context.Context, t Task, r Request) time.Time {
	started := time.Now()
	for attempt := 1; ctx.Err() == nil; attempt++ {
		var lease Lease
		if t.distributed {
			reservation := w.acquire(ctx, r)
			if reservation.Lease == nil {
				break
			}
			lease, attempt = reservation.Lease, reservation.Attempt
		} else if attempt > 1 && !r.Until.IsZero() && !time.Now().Before(r.Until) {
			break
		}
		started = time.Now()
		info := TaskInfo{
			Name: t.name, Kind: t.kind, Attempt: attempt, Distributed: t.distributed,
			ScheduledAt: r.ScheduledAt, StartedAt: started,
		}
		err := invoke(ctx, t, info, lease)
		refund := ctx.Err() != nil && errors.Is(err, ctx.Err()) && !errors.Is(err, ErrLeaseLost)
		if err != nil && !refund {
			w.logger.ErrorContext(ctx, "worker task failed", "task", t.name, "kind", t.kind,
				"attempt", attempt, "duration", time.Since(started), "err", err)
		}
		retry := t.retryDelay(attempt)
		if lease != nil {
			result := Result{Success: err == nil, Refund: refund, RetryAfter: retry}
			finishErr := lease.Finish(context.WithoutCancel(ctx), result)
			if finishErr != nil {
				w.logger.ErrorContext(ctx, "worker lease finish failed", "task", t.name, "err", finishErr)
			}
			if t.kind == KindContinuous || (err == nil && finishErr == nil) {
				break
			}
			// Recheck shared state even if we lost the commit response.
			continue
		}
		if err == nil || attempt > t.retries || ctx.Err() != nil {
			break
		}
		if !r.Until.IsZero() && !time.Now().Add(retry).Before(r.Until) {
			break
		}
		w.logger.DebugContext(ctx, "retrying worker task", "task", t.name, "delay", retry)
		wait(ctx, retry)
	}
	return started
}

func invoke(parent context.Context, t Task, info TaskInfo, lease Lease) error {
	ctx, cancel := context.WithCancelCause(context.WithValue(parent, infoKey{}, info))
	defer cancel(nil)
	var renewed chan error
	if lease != nil {
		renewed = make(chan error, 1)
		go func() {
			err := lease.Maintain(ctx)
			if err != nil {
				cancel(ErrLeaseLost)
			}
			renewed <- err
		}()
	}
	run := ctx
	if t.timeout > 0 {
		var stop context.CancelFunc
		run, stop = context.WithTimeout(ctx, t.timeout)
		defer stop()
	}
	err := call(run, t)
	if run.Err() != nil {
		err = run.Err()
	}
	cancel(nil)
	if renewed != nil {
		if lost := <-renewed; lost != nil {
			return fmt.Errorf("%w: %w", ErrLeaseLost, lost)
		}
	}
	return err
}

func call(ctx context.Context, t Task) (err error) {
	defer func() {
		if v := recover(); v != nil {
			err = fmt.Errorf("panic: %v\n%s", v, debug.Stack())
		}
	}()
	h := t.run
	for i := len(t.middleware) - 1; i >= 0; i-- {
		h = t.middleware[i](h)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return h(ctx)
}
