package worker

import (
	"context"
	"errors"
	"log/slog"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func noop(context.Context) error { return nil }

func TestRegister(t *testing.T) {
	w := New()
	good := Once("a", noop)
	for i, bad := range []Task{
		{}, Once("", noop), Once("b", nil), Once("b", noop, WithTimeout(0)),
		Every("b", 0, noop), Cron("b", "@daily", noop), Cron("b", "* * * * 99", noop),
		Cron("b", "* * * * *", noop, WithLocation(nil)), Once("b", noop, WithLocation(time.UTC)),
		Continuous("b", noop, WithRetry(1, time.Second)), Once("b", noop, WithRestartBackoff(1, 2)),
		Once("b", noop, WithImmediate(false)), Once("b", noop, WithDistributed()),
		Once("b", noop, WithTaskMiddleware(nil)),
	} {
		if err := w.Register(good, bad); !errors.Is(err, ErrInvalidTask) {
			t.Errorf("%d: %v", i, err)
		}
	}
	if err := w.Register(good, good); !errors.Is(err, ErrDuplicateTask) {
		t.Fatal(err)
	}
	if err := w.Register(good); err != nil {
		t.Fatal(err)
	}
	if err := w.Register(good); !errors.Is(err, ErrDuplicateTask) {
		t.Fatal(err)
	}
	w = New(WithCoordinator(&fakeCoordinator{}))
	for _, bad := range []Task{Once("a", noop, WithDistributed("")), Once("a", noop, WithDistributed("a", "b")), Every("a", time.Second, noop, WithDistributed("v2")), Every("a", time.Microsecond, noop, WithDistributed())} {
		if err := w.Register(bad); !errors.Is(err, ErrInvalidTask) {
			t.Fatal(err)
		}
	}
}

func start(t *testing.T, w *Worker, tasks ...Task) {
	t.Helper()
	if err := w.Register(tasks...); err != nil {
		t.Fatal(err)
	}
	if err := w.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestLifecycle(t *testing.T) {
	for range 50 {
		w := New()
		var wg sync.WaitGroup
		for range 4 {
			wg.Go(func() {
				err := w.Start(t.Context())
				if err != nil && !errors.Is(err, ErrStopped) && !errors.Is(err, ErrAlreadyStarted) {
					t.Error(err)
				}
			})
			wg.Go(func() {
				if err := w.Stop(t.Context()); err != nil {
					t.Error(err)
				}
			})
		}
		wg.Wait()
		if !errors.Is(w.Start(t.Context()), ErrStopped) || !errors.Is(w.Register(), ErrStopped) {
			t.Fatal("reopened")
		}
	}
}

func TestStopDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		w := New()
		start(t, w, Once("slow", func(context.Context) error { <-release; return nil }))
		synctest.Wait()
		if !errors.Is(w.Start(t.Context()), ErrAlreadyStarted) || !errors.Is(w.Register(), ErrAlreadyStarted) {
			t.Fatal("worker should be frozen")
		}
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if !errors.Is(w.Stop(ctx), context.DeadlineExceeded) {
			t.Fatal("expected timeout")
		}
		close(release)
		if err := w.Stop(t.Context()); err != nil {
			t.Fatal(err)
		}
	})
}

func TestSchedule(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		origin := time.Now()
		var every, cron, delayed []time.Duration
		record := func(out *[]time.Duration) Handler {
			return func(ctx context.Context) error {
				info, _ := FromContext(ctx)
				*out = append(*out, info.ScheduledAt.Sub(origin))
				wait(ctx, 90*time.Second)
				return nil
			}
		}
		w := New()
		loc := time.FixedZone("UTC+8", 8*3600)
		spec := origin.In(loc).Format("04 15") + " * * *"
		start(t, w, Every("ticks", time.Minute, record(&every)), Every("delayed", time.Minute, record(&delayed), WithImmediate(false)), Cron("cron", "* * * * *", record(&cron)), Cron("daily", spec, noop, WithLocation(loc)))
		if n := w.tasks["daily"].next(origin, origin); n.Sub(origin) != 24*time.Hour || n.Location() != loc {
			t.Fatal(n)
		}
		time.Sleep(190 * time.Second)
		if err := w.Stop(t.Context()); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(every, []time.Duration{0, 2 * time.Minute}) || !reflect.DeepEqual(cron, []time.Duration{time.Minute, 3 * time.Minute}) || !reflect.DeepEqual(delayed, cron) {
			t.Fatal(every, cron, delayed)
		}
	})
}

func TestMiddlewareRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var order string
		var attempts []time.Duration
		origin := time.Now()
		wrap := func(name string) Middleware {
			return func(next Handler) Handler {
				return func(ctx context.Context) error {
					order += name
					defer func() { order += name }()
					return next(ctx)
				}
			}
		}
		w := New(WithLogger(slog.New(slog.DiscardHandler)), WithMiddleware(wrap("w")))
		start(t, w, Once("test", func(ctx context.Context) error {
			info, ok := FromContext(ctx)
			if !ok || info.Name != "test" || info.Attempt != len(attempts)+1 {
				t.Error(info)
			}
			attempts = append(attempts, info.StartedAt.Sub(origin))
			if info.Attempt == 1 {
				panic("recover")
			}
			<-ctx.Done()
			return nil
		}, WithRetry(2, time.Second), WithTimeout(time.Second), WithTaskMiddleware(wrap("t"))))
		time.Sleep(10 * time.Second)
		w.Stop(t.Context())
		if order != "wttwwttwwttw" || !reflect.DeepEqual(attempts, []time.Duration{0, time.Second, 4 * time.Second}) {
			t.Fatal(order, attempts)
		}
	})
}

func TestContinuous(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls []time.Time
		w := New()
		start(t, w, Continuous("loop", func(ctx context.Context) error {
			calls = append(calls, time.Now())
			if len(calls) == 3 {
				wait(ctx, time.Minute)
			}
			return nil
		}))
		time.Sleep(64500 * time.Millisecond)
		w.Stop(t.Context())
		if len(calls) != 4 {
			t.Fatal(calls)
		}
	})
}

type fakeCoordinator struct {
	calls  atomic.Int32
	result chan Result
}

func (f *fakeCoordinator) Now(context.Context) (time.Time, error) { return time.Now(), nil }
func (f *fakeCoordinator) Claim(context.Context, Request) (Claim, error) {
	switch f.calls.Add(1) {
	case 1:
		return Claim{}, errors.New("offline")
	case 2:
		return Claim{Lease: f, Attempt: 1}, nil
	default:
		return Claim{}, nil
	}
}
func (f *fakeCoordinator) Maintain(ctx context.Context) error {
	wait(ctx, time.Second)
	return ErrLeaseLost
}
func (f *fakeCoordinator) Finish(_ context.Context, r Result) error { f.result <- r; return nil }

func TestLostLease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fakeCoordinator{result: make(chan Result, 1)}
		w := New(WithCoordinator(f))
		start(t, w, Once("x", func(ctx context.Context) error {
			<-ctx.Done()
			if !errors.Is(context.Cause(ctx), ErrLeaseLost) {
				t.Error(context.Cause(ctx))
			}
			return nil
		}, WithDistributed()))
		if r := <-f.result; r.Success || r.Refund {
			t.Fatal(r)
		}
		w.Stop(t.Context())
	})
}

func TestParentCancellationAndMiddlewarePanic(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var calls int
		panics := func(next Handler) Handler {
			calls++
			if calls == 1 {
				panic("construction failed")
			}
			return next
		}
		ready := make(chan struct{})
		w := New()
		if err := w.Register(Once("recover", func(ctx context.Context) error {
			close(ready)
			<-ctx.Done()
			return ctx.Err()
		}, WithTaskMiddleware(panics), WithRetry(1, time.Second))); err != nil {
			t.Fatal(err)
		}
		if err := w.Start(ctx); err != nil {
			t.Fatal(err)
		}
		<-ready
		cancel()
		<-w.done
		if calls != 2 || !errors.Is(w.Start(t.Context()), ErrStopped) {
			t.Fatal(calls)
		}
		if err := w.Stop(t.Context()); err != nil {
			t.Fatal(err)
		}
	})
}

func TestRetriesEndAtNextTick(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		w := New()
		var attempts []int
		start(t, w, Every("refresh", time.Minute, func(ctx context.Context) error {
			info, _ := FromContext(ctx)
			attempts = append(attempts, info.Attempt)
			return errors.New("temporary")
		}, WithRetry(5, 25*time.Second)))
		time.Sleep(61 * time.Second)
		if err := w.Stop(t.Context()); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(attempts, []int{1, 2, 1}) {
			t.Fatal(attempts)
		}
	})
}
