package idem

import (
	"context"
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/redis/go-redis/v9"
)

func watchdogClient(t *testing.T) *redis.Client {
	t.Helper()
	addr := os.Getenv("TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("set TEST_REDIS_ADDR")
	}
	c := redis.NewClient(&redis.Options{Addr: addr})
	t.Cleanup(func() { c.Close() })
	return c
}

func TestRedisWatchdogLongCallback(t *testing.T) {
	client := watchdogClient(t)
	const lease = 300 * time.Millisecond
	e := Redis(client, WithProcessingTimeout(lease), WithRetention(lease))
	r := request()
	parent, cancel := context.WithCancel(t.Context())
	defer cancel()
	attempt := func() context.Context { return WithRequest(t.Context(), r) }
	var calls atomic.Int32
	retry := func(context.Context) (int, error) { calls.Add(1); return 0, nil }
	v, replayed, err := Do(WithRequest(parent, r), e, func(ctx context.Context) (int, error) {
		calls.Add(1)
		cancel()
		if ctx.Err() == nil {
			t.Error("caller cancellation not propagated")
		}
		// Keep running past the original processing deadline AND key expiry.
		time.Sleep(3 * lease)
		var wg sync.WaitGroup
		for range 16 {
			wg.Go(func() {
				_, replayed, err := Do(attempt(), e, retry)
				if replayed || !errors.Is(err, ErrProcessing) {
					t.Errorf("concurrent retry: replay=%v err=%v", replayed, err)
				}
			})
		}
		wg.Wait()
		return 42, nil
	})
	if calls.Load() != 1 || v != 42 || replayed || err != nil {
		t.Fatalf("calls=%d result=%d replay=%v err=%v", calls.Load(), v, replayed, err)
	}
	if v, replayed, err := Do(attempt(), e, retry); v != 42 || !replayed || err != nil {
		t.Fatal(v, replayed, err)
	}
}

func TestRedisWatchdogOwnershipLost(t *testing.T) {
	client := watchdogClient(t)
	prefix := NewRequestID() + ":"
	e := Redis(client, WithPrefix(prefix), WithProcessingTimeout(300*time.Millisecond), WithRetention(time.Minute))
	r := request()
	key := prefix + r.ID
	ctx := t.Context()
	_, replayed, err := Do(WithRequest(ctx, r), e, func(work context.Context) (int, error) {
		if err := client.HSet(ctx, key, "owner", "another", "deadline", 123).Err(); err != nil {
			t.Fatal(err)
		}
		select {
		case <-work.Done():
			if !errors.Is(context.Cause(work), ErrUnknown) {
				t.Fatal(context.Cause(work))
			}
		case <-time.After(2 * time.Second):
			t.Error("owner loss did not stop work")
		}
		return 42, nil
	})
	if replayed || !errors.Is(err, ErrUnknown) {
		t.Fatal(replayed, err)
	}
	fields, err := client.HGetAll(ctx, key).Result()
	if err != nil || fields["deadline"] != "123" || fields["state"] != "PROCESSING" || fields["owner"] != "another" {
		t.Fatal(fields, err)
	}
}

// Inject errors only on renewal. Claims and finalization still hit real Redis.
type renewalHook struct {
	failures int32
	attempts atomic.Int32
	renewed  chan struct{}
}

func (*renewalHook) DialHook(next redis.DialHook) redis.DialHook { return next }
func (*renewalHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}
func (h *renewalHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if cmd.Name() == "evalsha" && cmd.Args()[1] == renewRequest.Hash() {
			if n := h.attempts.Add(1); h.failures < 0 || n <= h.failures {
				return errors.New("injected network failure")
			}
		}
		if err := next(ctx, cmd); err != nil {
			return err
		}
		if (cmd.Name() == "evalsha" && cmd.Args()[1] == renewRequest.Hash()) || (cmd.Name() == "eval" && cmd.Args()[1] == renewScript) {
			select {
			case h.renewed <- struct{}{}:
			default:
			}
		}
		return nil
	}
}

func TestRedisWatchdogFailures(t *testing.T) {
	for _, tc := range []struct {
		name     string
		failures int32
	}{{"recover", 1}, {"outage", -1}} {
		t.Run(tc.name, func(t *testing.T) {
			client := watchdogClient(t)
			hook := &renewalHook{failures: tc.failures, renewed: make(chan struct{}, 1)}
			client.AddHook(hook)
			r := request()
			e := Redis(client, WithProcessingTimeout(600*time.Millisecond), WithRetention(time.Minute))
			attempt := func() context.Context { return WithRequest(t.Context(), r) }
			v, replay, err := Do(attempt(), e, func(work context.Context) (int, error) {
				select {
				case <-hook.renewed:
					return 42, nil
				case <-work.Done():
					if !errors.Is(context.Cause(work), ErrUnknown) {
						t.Fatal(context.Cause(work))
					}
					return 0, Retryable(work.Err())
				case <-time.After(3 * time.Second):
					t.Fatal("watchdog stalled")
					return 0, nil
				}
			})
			if hook.attempts.Load() < 2 || replay {
				t.Fatal(hook.attempts.Load(), replay)
			}
			if tc.failures < 0 {
				if !errors.Is(err, ErrUnknown) {
					t.Fatal("unconfirmed lease released", err)
				}
			} else if v != 42 || err != nil {
				t.Fatal(v, err)
			}
			v, replay, err = Do(attempt(), e, func(context.Context) (int, error) { t.Fatal("unexpected re-execution"); return 0, nil })
			if tc.failures < 0 {
				if replay || !errors.Is(err, ErrUnknown) {
					t.Fatal(replay, err)
				}
			} else if !replay || err != nil || v != 42 {
				t.Fatal(v, replay, err)
			}
		})
	}
}

func TestRenewLease(t *testing.T) {
	const lease = 30 * time.Second
	if configure(true, nil).processing != lease {
		t.Fatal("unexpected default lease")
	}
	synctest.Test(t, func(t *testing.T) {
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		work, cancel := context.WithCancelCause(t.Context())
		defer cancel(nil)
		start := time.Now()
		done := make(chan error, 1)
		calls := 0
		go func() {
			done <- renewLease(ctx, start, lease, cancel, func(ctx context.Context) (int, error) {
				calls++
				if calls == 3 {
					<-ctx.Done()
					return 0, ctx.Err()
				}
				return 1, nil
			})
		}()
		time.Sleep(lease)
		synctest.Wait()
		if calls != 3 || work.Err() != nil {
			t.Fatal(calls, work.Err())
		}
		stop()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		time.Sleep(2 * lease)
		if calls != 3 || work.Err() != nil {
			t.Fatal("renewal or expiry after stop")
		}
	})
}

func TestRenewLeaseStalledIO(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const lease = 30 * time.Second
		work, cancel := context.WithCancelCause(t.Context())
		defer cancel(nil)
		done := make(chan error, 1)
		unblock := make(chan struct{})
		go func() {
			done <- renewLease(t.Context(), time.Now(), lease, cancel, func(context.Context) (int, error) {
				// Simulate a client that cannot interrupt a blocked read.
				<-unblock
				return 1, nil
			})
		}()
		time.Sleep(lease)
		synctest.Wait()
		if !errors.Is(context.Cause(work), ErrUnknown) {
			t.Error("stalled renewal did not cancel work")
		}
		close(unblock)
		if err := <-done; !errors.Is(err, ErrUnknown) {
			t.Fatal("stale renewal revived lease", err)
		}
	})
}

func TestRedisExpiredOwnerCannotRelease(t *testing.T) {
	client := watchdogClient(t)
	ctx := t.Context()
	keys := []string{NewRequestID()}
	if err := client.HSet(ctx, keys[0], "state", "PROCESSING", "owner", "a", "deadline", 1).Err(); err != nil {
		t.Fatal(err)
	}
	defer client.Del(ctx, keys...)
	if n, err := renewRequest.Run(ctx, client, keys, "a", 30000, 60000).Int(); n != -1 || err != nil {
		t.Fatal(n, err)
	}
	if n, err := finishRequest.Run(ctx, client, keys, "a", "RELEASE", "", 60000).Int(); n != 0 || err != nil {
		t.Fatal("expired claim released", n, err)
	}
	if n, err := finishRequest.Run(ctx, client, keys, "a", "SUCCEEDED", "ok", 60000).Int(); n != 1 || err != nil {
		t.Fatal("late success rejected", n, err)
	}
	if n, err := renewRequest.Run(ctx, client, keys, "a", 30000, 60000).Int(); n != 0 || err != nil {
		t.Fatal("terminal record renewed", n, err)
	}
}
