package idem

import (
	"context"
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func TestRedis(t *testing.T) {
	addr := os.Getenv("TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("set TEST_REDIS_ADDR")
	}
	client := redis.NewClient(&redis.Options{Addr: addr})
	defer client.Close()
	prefix := NewRequestID() + ":"
	e := Redis(client, WithPrefix(prefix), WithRetention(time.Minute))
	ctx := t.Context()
	r := request()
	attempt := func() context.Context { return WithRequest(ctx, r) }
	fail := func(context.Context) (int, error) { t.Fatal("unexpected callback"); return 0, nil }
	assertErr := func(want error) {
		t.Helper()
		if _, replay, err := Do(attempt(), e, fail); replay || !errors.Is(err, want) {
			t.Fatalf("got %v, want %v", err, want)
		}
	}
	business := errors.New("validation failed")
	_, _, err := Do(attempt(), e, func(context.Context) (int, error) { return 0, Retryable(business) })
	if err != business {
		t.Fatal(err)
	}

	first, cancel := context.WithCancel(attempt())
	defer cancel()
	v, replay, err := Do(first, e, func(context.Context) (int, error) {
		// Simulate an expired lease with an intact owner for late finalization.
		if err := client.HSet(ctx, prefix+r.ID, "deadline", 0).Err(); err != nil {
			t.Fatal(err)
		}
		assertErr(ErrUnknown)
		cancel()
		return 42, nil
	})
	if v != 42 || replay || err != nil {
		t.Fatal(v, replay, err)
	}
	if v, replay, err = Do(attempt(), e, fail); v != 42 || !replay || err != nil {
		t.Fatal(v, replay, err)
	}
	r.Fingerprint = "changed"
	assertErr(ErrConflict)
	r.Fingerprint = "abc"
	r.Operation = "other"
	assertErr(ErrConflict)
	r.Operation = "create"
	if err := client.HSet(ctx, prefix+r.ID, "response", "broken").Err(); err != nil {
		t.Fatal(err)
	}
	assertErr(ErrUnavailable)
	r = request()
	_, _, err = Do(attempt(), e, func(context.Context) (int, error) { return 0, business })
	if !errors.Is(err, ErrUnknown) {
		t.Fatal(err)
	}
	assertErr(ErrUnknown)
	r = request()
	func() {
		defer func() {
			if recover() != "panic" {
				t.Fatal("panic lost")
			}
		}()
		Do(attempt(), e, func(context.Context) (int, error) { panic("panic") })
	}()
	assertErr(ErrUnknown)
	r = request()
	_, _, err = Do(attempt(), e, func(context.Context) (int, error) {
		assertErr(ErrProcessing)
		if err := client.HSet(ctx, prefix+r.ID, "owner", "different").Err(); err != nil {
			t.Fatal(err)
		}
		return 0, Retryable(business)
	})
	if !errors.Is(err, ErrUnknown) {
		t.Fatal(err)
	}
	assertErr(ErrProcessing)
}

func TestRedisFailureBoundary(t *testing.T) {
	addr := os.Getenv("TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("set TEST_REDIS_ADDR")
	}
	client := redis.NewClient(&redis.Options{Addr: addr})
	defer client.Close()
	e := Redis(client, WithRetention(30*time.Millisecond), WithProcessingTimeout(time.Minute))
	ctx := t.Context()
	t.Run("joined", func(t *testing.T) {
		r := request()
		_, _, err := Do(WithRequest(ctx, r), e, func(context.Context) (int, error) {
			return 0, errors.Join(Retryable(errors.New("validation")), errors.New("unconfirmed write"))
		})
		if !errors.Is(err, ErrUnknown) {
			t.Fatalf("lost uncertain error: %v", err)
		}
	})
	t.Run("processing", func(t *testing.T) {
		r := request()
		_, _, err := Do(WithRequest(ctx, r), e, func(context.Context) (int, error) {
			time.Sleep(60 * time.Millisecond)
			_, _, err := Do(WithRequest(ctx, r), e, func(context.Context) (int, error) {
				t.Error("second callback ran while first still active")
				return 2, nil
			})
			if !errors.Is(err, ErrProcessing) {
				t.Errorf("retry: %v", err)
			}
			return 1, nil
		})
		if err != nil {
			t.Fatal(err)
		}
	})
}

func TestRedisConcurrentAttempts(t *testing.T) {
	addr := os.Getenv("TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("set TEST_REDIS_ADDR")
	}
	client := redis.NewClient(&redis.Options{Addr: addr})
	defer client.Close()
	e := Redis(client, WithRetention(time.Minute))
	r := request()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	var calls atomic.Int32
	var wg sync.WaitGroup
	start := make(chan struct{})
	fn := func(context.Context) (int, error) { calls.Add(1); return 42, nil }
	for range 32 {
		wg.Go(func() {
			<-start
			value, replay, err := Do(WithRequest(ctx, r), e, fn)
			if errors.Is(err, ErrProcessing) && !replay {
				return
			}
			if err != nil || value != 42 {
				t.Errorf("value=%v replay=%v err=%v", value, replay, err)
			}
		})
	}
	close(start)
	wg.Wait()
	value, replay, err := Do(WithRequest(ctx, r), e, fn)
	if calls.Load() != 1 || !replay || err != nil || value != 42 {
		t.Fatal(calls.Load(), value, replay, err)
	}
}
