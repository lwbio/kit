package redis

import (
	"context"
	"errors"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/lwbio/kit/worker"
	"github.com/redis/go-redis/v9"
)

func TestConfiguration(t *testing.T) {
	if _, err := New(nil, "x"); err == nil {
		t.Fatal("accepted nil client")
	}
	client := redis.NewClient(&redis.Options{})
	defer client.Close()
	if _, err := New(client, ""); err == nil {
		t.Fatal("accepted empty namespace")
	}
	for _, o := range []Option{WithLease(0), WithPollInterval(0), WithOperationTimeout(0)} {
		if _, err := New(client, "ns", o); err == nil {
			t.Fatal("invalid option")
		}
	}
}

func setup(t *testing.T) *Coordinator {
	addr := os.Getenv("WORKER_REDIS_ADDR")
	if addr == "" {
		t.Skip("set WORKER_REDIS_ADDR for Redis integration tests")
	}
	client := redis.NewClient(&redis.Options{Addr: addr, ContextTimeoutEnabled: true})
	ns := "test:" + uuid.NewString()
	t.Cleanup(func() {
		defer client.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		it := client.Scan(ctx, 0, ns+":*", 100).Iterator()
		for it.Next(ctx) {
			if err := client.Del(ctx, it.Val()).Err(); err != nil {
				t.Error(err)
			}
		}
		if err := it.Err(); err != nil {
			t.Error(err)
		}
	})
	c, err := New(client, ns, WithLease(300*time.Millisecond), WithPollInterval(10*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func reserve(t *testing.T, c *Coordinator, r worker.Request) worker.Claim {
	t.Helper()
	a, err := c.Claim(t.Context(), r)
	if err != nil {
		t.Fatal(err)
	}
	return a
}
func complete(t *testing.T, a worker.Claim, result worker.Result) {
	t.Helper()
	if a.Lease == nil {
		t.Fatal("no lease", a)
	}
	if err := a.Lease.Finish(t.Context(), result); err != nil {
		t.Fatal(err)
	}
}

func TestOnceVersions(t *testing.T) {
	c := setup(t)
	r := worker.Request{Name: "init", Kind: worker.KindOnce, Version: "v1"}
	v2 := r
	v2.Version = "v2"
	a := reserve(t, c, r)
	if reserve(t, c, v2).Wait <= 0 {
		t.Fatal("versions overlapped")
	}
	complete(t, a, worker.Result{Refund: true})
	a = reserve(t, c, r)
	if a.Attempt != 1 {
		t.Fatal("refund", a)
	}
	complete(t, a, worker.Result{Success: true})
	if x := reserve(t, c, r); x != (worker.Claim{}) {
		t.Fatal(x)
	}
	complete(t, reserve(t, c, v2), worker.Result{})
	if x := reserve(t, c, v2); x != (worker.Claim{}) {
		t.Fatal("exhausted", x)
	}
}

func TestPeriodicCompetition(t *testing.T) {
	for _, kind := range []worker.Kind{worker.KindEvery, worker.KindCron} {
		t.Run(string(kind), func(t *testing.T) {
			c := setup(t)
			now, err := c.Now(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			r := worker.Request{Name: "sync", Kind: kind, ScheduledAt: now.Add(-time.Minute), Until: now.Add(time.Minute), Retries: 1}
			var wg sync.WaitGroup
			claims := make(chan worker.Claim, 8)
			for range 8 {
				wg.Go(func() {
					a, err := c.Claim(t.Context(), r)
					if err != nil {
						t.Error(err)
					}
					if a.Lease != nil {
						claims <- a
					}
				})
			}
			wg.Wait()
			if len(claims) != 1 {
				t.Fatal(len(claims))
			}
			complete(t, <-claims, worker.Result{RetryAfter: 100 * time.Millisecond})
			if reserve(t, c, r).Wait <= 0 {
				t.Fatal("retry too early")
			}
			time.Sleep(110 * time.Millisecond)
			a := reserve(t, c, r)
			if a.Attempt != 2 {
				t.Fatal(a)
			}
			complete(t, a, worker.Result{Success: true})
			if x := reserve(t, c, r); x != (worker.Claim{}) {
				t.Fatal(x)
			}
			r.ScheduledAt = now
			if x := reserve(t, c, r); x != (worker.Claim{}) {
				t.Fatal("late overlapping tick", x)
			}
		})
	}
}

func TestRenewAndTakeover(t *testing.T) {
	c := setup(t)
	r := worker.Request{Name: "live", Kind: worker.KindContinuous}
	a := reserve(t, c, r)
	if a.Lease == nil {
		t.Fatal(a)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- a.Lease.Maintain(ctx) }()
	time.Sleep(450 * time.Millisecond)
	if reserve(t, c, r).Wait <= 0 {
		t.Fatal("renewal failed")
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	time.Sleep(320 * time.Millisecond)
	b := reserve(t, c, r)
	if err := a.Lease.Finish(t.Context(), worker.Result{}); !errors.Is(err, worker.ErrLeaseLost) {
		t.Fatal(err)
	}
	complete(t, b, worker.Result{})
}

func TestShutdownHandoff(t *testing.T) {
	c := setup(t)
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	entered := make(chan struct{}, 2)
	start := func() *worker.Worker {
		w := worker.New(worker.WithCoordinator(c))
		err := w.Register(worker.Once("seed", func(ctx context.Context) error {
			entered <- struct{}{}
			<-ctx.Done()
			return ctx.Err()
		}, worker.WithDistributed()))
		if err != nil {
			t.Fatal(err)
		}
		if err := w.Start(ctx); err != nil {
			t.Fatal(err)
		}
		return w
	}
	a := start()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	b := start()
	if err := a.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := b.Stop(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestCrashConsumesAttempt(t *testing.T) {
	c := setup(t)
	r := worker.Request{Name: "crash", Kind: worker.KindOnce, Version: "v1", Retries: 1}
	first := reserve(t, c, r)
	if first.Attempt != 1 {
		t.Fatal(first)
	}
	// Simulate an owner disappearing without renewing or finishing.
	time.Sleep(350 * time.Millisecond)
	second := reserve(t, c, r)
	if second.Attempt != 2 {
		t.Fatal(second)
	}
	complete(t, second, worker.Result{})
	if got := reserve(t, c, r); got != (worker.Claim{}) {
		t.Fatal(got)
	}
}
