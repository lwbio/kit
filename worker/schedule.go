package worker

import (
	"context"
	"math/rand/v2"
	"time"
)

func wait(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return ctx.Err() == nil
	}
}

func doubled(d, limit time.Duration) time.Duration {
	if d >= limit-d {
		return limit
	}
	return 2 * d
}

func (w *Worker) now(ctx context.Context, t Task) time.Time {
	if !t.distributed {
		return time.Now()
	}
	for delay := time.Second; ctx.Err() == nil; delay = doubled(delay, 30*time.Second) {
		now, err := w.coordinator.Now(ctx)
		if err == nil {
			return now
		}
		w.logger.ErrorContext(ctx, "worker clock unavailable", "task", t.name, "err", err)
		if !wait(ctx, delay) {
			break
		}
	}
	return time.Time{}
}

// next advances from the original phase even when an invocation spans ticks.
func (t Task) next(anchor, now time.Time) time.Time {
	if t.kind == KindCron {
		return t.schedule.Next(now.In(t.location))
	}
	return now.Add(t.interval - now.Sub(anchor)%t.interval)
}

func (w *Worker) loop(ctx context.Context, t Task) {
	now := w.now(ctx, t)
	if ctx.Err() != nil {
		return
	}
	r := Request{Name: t.name, Kind: t.kind, Version: t.version, ScheduledAt: now, Retries: t.retries}
	switch t.kind {
	case KindOnce:
		w.execute(ctx, t, r)
		return
	case KindContinuous:
		delay := t.restart
		for ctx.Err() == nil {
			start := w.execute(ctx, t, r)
			if time.Since(start) >= time.Minute {
				delay = t.restart
			}
			jitter := time.Duration(rand.Float64() * float64(delay/10))
			if !wait(ctx, delay-jitter) {
				return
			}
			delay = doubled(delay, t.maximum)
			r.ScheduledAt = w.now(ctx, t)
		}
		return
	}

	anchor := now
	if t.kind == KindEvery && t.distributed {
		// Align replicas to the same Unix interval.
		anchor = now.Add(-time.Duration(now.UnixNano() % int64(t.interval)))
	}
	due := anchor
	if t.kind == KindCron || !t.immediate {
		due = t.next(anchor, now)
	}
	for !due.IsZero() && ctx.Err() == nil {
		if due.After(now) {
			if !wait(ctx, due.Sub(now)) {
				return
			}
			now = w.now(ctx, t)
			if ctx.Err() != nil {
				return
			}
			if now.Before(due) {
				continue
			}
		}
		r.ScheduledAt = due
		r.Until = t.next(anchor, due)
		if !t.distributed || r.Until.IsZero() || now.Before(r.Until) {
			w.execute(ctx, t, r)
		}
		now = w.now(ctx, t)
		if ctx.Err() != nil {
			return
		}
		due = t.next(anchor, now)
	}
}
