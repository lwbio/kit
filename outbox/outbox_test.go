package outbox

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type mem struct {
	mu     sync.Mutex
	rows   []Record
	staged []Message
	hooks  []func()
	tx     bool
	fail   bool
	claims int
}

func (s *mem) Append(_ context.Context, m []Message, f func()) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.tx {
		return ErrTransactionRequired
	}
	s.staged = append(s.staged, m...)
	s.hooks = append(s.hooks, f)
	return nil
}
func (s *mem) begin() { s.mu.Lock(); s.tx = true; s.mu.Unlock() }
func (s *mem) end(commit, notify bool) {
	s.mu.Lock()
	if commit {
		for _, m := range s.staged {
			s.rows = append(s.rows, Record{ID: uint64(len(s.rows) + 1), Message: m, NextRetryAt: time.Now()})
		}
	}
	h := s.hooks
	s.staged = nil
	s.hooks = nil
	s.tx = false
	s.mu.Unlock()
	if commit && notify {
		for _, f := range h {
			f()
		}
	}
}
func (s *mem) Claim(_ context.Context, q ClaimRequest) (ClaimResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.claims++
	var res ClaimResult
	now := time.Now()
	for i := range s.rows {
		r := &s.rows[i]
		var at time.Time
		switch r.Status {
		case StatusPending:
			at = r.NextRetryAt
		case StatusProcessing:
			at = r.LockedUntil
		default:
			continue
		}
		if !at.After(now) {
			if len(res.Records) < q.Limit {
				r.Status = StatusProcessing
				r.Attempt++
				r.LockToken = fmt.Sprint(r.ID, "/", r.Attempt)
				r.LockedUntil = now.Add(q.LeaseDuration)
				at = r.LockedUntil
				res.Records = append(res.Records, *r)
			}
		}
		if res.NextWakeAt == nil || at.Before(*res.NextWakeAt) {
			v := at
			res.NextWakeAt = &v
		}
	}
	return res, nil
}
func (s *mem) Complete(_ context.Context, q CompleteRequest) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fail {
		s.fail = false
		return errors.New("db failure")
	}
	r := &s.rows[q.RecordID-1]
	if r.Status != StatusProcessing || r.LockToken != q.LockToken || !r.LockedUntil.After(time.Now()) {
		return ErrLeaseLost
	}
	r.Failures += q.FailureDelta
	switch q.Outcome {
	case OutcomeDelivered:
		r.Status = StatusDelivered
	case OutcomeRetry:
		r.Status = StatusPending
		r.NextRetryAt = time.Now().Add(q.RetryAfter)
	case OutcomeDead:
		r.Status = StatusDead
	}
	return nil
}
func (s *mem) all(status Status, n int) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(s.rows) != n {
		return false
	}
	for _, r := range s.rows {
		if r.Status != status {
			return false
		}
	}
	return true
}

type fn func(context.Context, Message) error

func (f fn) Deliver(c context.Context, m Message) error { return f(c, m) }
func cfg() Config {
	c := DefaultConfig()
	c.Worker.FallbackInterval = 200 * time.Millisecond
	c.Worker.DeliveryTimeout = 15 * time.Millisecond
	c.Worker.StoreTimeout = 10 * time.Millisecond
	c.Worker.LeaseDuration = 100 * time.Millisecond
	c.Worker.ShutdownTimeout = time.Second
	c.Retry.InitialInterval = 30 * time.Millisecond
	c.Retry.MaxInterval = 30 * time.Millisecond
	c.Retry.Jitter = 0
	c.Cleanup.Enabled = false
	return c
}
func msg(id string) Message {
	return Message{ID: id, Topic: "grant", Body: []byte{1, 2, 3}}
}
func wait(t *testing.T, f func() bool) {
	t.Helper()
	d := time.Now().Add(3 * time.Second)
	for !f() {
		if time.Now().After(d) {
			t.Fatal("timeout")
		}
		time.Sleep(time.Millisecond)
	}
}
func start(t *testing.T, o *Outbox) {
	t.Helper()
	if err := o.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		c, stop := context.WithTimeout(context.Background(), 2*time.Second)
		defer stop()
		if e := o.Stop(c); e != nil {
			t.Error(e)
		}

	})
}
func appendTx(t *testing.T, s *mem, o *Outbox, commit, notify bool, ms ...Message) {
	t.Helper()
	s.begin()
	if e := o.Append(context.Background(), ms...); e != nil {
		t.Fatal(e)
	}
	s.end(commit, notify)
}
func TestCommitWakeRollback(t *testing.T) {
	s := &mem{}
	var n atomic.Int32
	c := cfg()
	c.Worker.FallbackInterval = 10 * time.Second
	o, e := NewWithStore(s, Route{"grpc", "coupon"}, fn(func(context.Context, Message) error { n.Add(1); return nil }), WithConfig(c))
	if e != nil {
		t.Fatal(e)
	}
	start(t, o)
	if !errors.Is(o.Append(context.Background(), msg("outside")), ErrTransactionRequired) {
		t.Fatal("outside tx")
	}
	s.begin()
	if e = o.Append(context.Background(), msg("rollback")); e != nil {
		t.Fatal(e)
	}
	time.Sleep(30 * time.Millisecond)
	if n.Load() != 0 {
		t.Fatal("precommit")
	}
	s.end(false, true)
	appendTx(t, s, o, true, true, msg("commit"))
	wait(t, func() bool { return s.all(StatusDelivered, 1) })
	if n.Load() != 1 {
		t.Fatal(n.Load())
	}
}
func TestFallbackRetry(t *testing.T) {
	s := &mem{}
	var n atomic.Int32
	o, _ := NewWithStore(s, Route{"grpc", "coupon"}, fn(func(context.Context, Message) error {
		if n.Add(1) == 1 {
			return errors.New("retry")
		}
		return nil
	}), WithConfig(cfg()))
	start(t, o)
	wait(t, func() bool { s.mu.Lock(); defer s.mu.Unlock(); return s.claims > 0 })
	appendTx(t, s, o, true, false, msg("x"))
	wait(t, func() bool { return s.all(StatusDelivered, 1) })
	if n.Load() != 2 {
		t.Fatal(n.Load())
	}
}
func TestLeaseRecovery(t *testing.T) {
	s := &mem{fail: true}
	var n atomic.Int32
	o, _ := NewWithStore(s, Route{"grpc", "coupon"}, fn(func(context.Context, Message) error { n.Add(1); return nil }), WithConfig(cfg()))
	start(t, o)
	appendTx(t, s, o, true, true, msg("x"))
	wait(t, func() bool { return s.all(StatusDelivered, 1) })
	if n.Load() != 2 {
		t.Fatal(n.Load())
	}
}
func TestDead(t *testing.T) {
	s := &mem{}
	c := cfg()
	c.Retry.MaxFailures = 2
	o, _ := NewWithStore(s, Route{"grpc", "coupon"}, fn(func(_ context.Context, m Message) error {
		if m.ID == "p" {
			return &DeliveryError{Kind: DeliveryErrorPermanent, Code: "INVALID"}
		}
		return errors.New("retry")
	}), WithConfig(c))
	start(t, o)
	appendTx(t, s, o, true, true, msg("p"), msg("r"))
	wait(t, func() bool { return s.all(StatusDead, 2) })
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.rows[0].Attempt != 1 || s.rows[1].Attempt != 2 {
		t.Fatal(s.rows)
	}
}
func TestConcurrentWorkers(t *testing.T) {
	s := &mem{}
	var n, active, peak atomic.Int32
	c := cfg()
	c.Worker.Concurrency = 2
	c.Worker.LeaseDuration = time.Second
	f := fn(func(context.Context, Message) error {
		a := active.Add(1)
		for p := peak.Load(); a > p && !peak.CompareAndSwap(p, a); p = peak.Load() {
		}
		time.Sleep(2 * time.Millisecond)
		active.Add(-1)
		n.Add(1)
		return nil
	})
	a, _ := NewWithStore(s, Route{"grpc", "coupon"}, f, WithConfig(c))
	b, _ := NewWithStore(s, Route{"grpc", "coupon"}, f, WithConfig(c))
	start(t, a)
	start(t, b)
	var ms []Message
	for i := 0; i < 30; i++ {
		ms = append(ms, msg(fmt.Sprint(i)))
	}
	appendTx(t, s, a, true, true, ms...)
	b.notify()
	wait(t, func() bool { return s.all(StatusDelivered, 30) })
	if n.Load() != 30 || peak.Load() > 4 {
		t.Fatal(n.Load(), peak.Load())
	}
}
func TestStaleToken(t *testing.T) {
	s := &mem{rows: []Record{{ID: 1, Message: msg("x")}}}
	q := ClaimRequest{"a", 1, time.Millisecond}
	r, _ := s.Claim(context.Background(), q)
	time.Sleep(5 * time.Millisecond)
	q.WorkerID = "b"
	q.LeaseDuration = time.Second
	r2, _ := s.Claim(context.Background(), q)
	if e := s.Complete(context.Background(), CompleteRequest{RecordID: 1, LockToken: r.Records[0].LockToken, Outcome: OutcomeDelivered}); !errors.Is(e, ErrLeaseLost) {
		t.Fatal(e)
	}
	if e := s.Complete(context.Background(), CompleteRequest{RecordID: 1, LockToken: r2.Records[0].LockToken, Outcome: OutcomeDelivered}); e != nil {
		t.Fatal(e)
	}
}
func TestValidation(t *testing.T) {
	s := &mem{}
	f := fn(func(context.Context, Message) error { return nil })
	if _, e := NewWithStore(s, Route{"grpc", "coupon"}, f, WithConcurrency(0)); !errors.Is(e, ErrInvalidConfig) {
		t.Fatal(e)
	}
	o, _ := NewWithStore(s, Route{"grpc", "coupon"}, f)
	if e := o.Append(context.Background(), Message{}); !errors.Is(e, ErrInvalidMessage) {
		t.Fatal(e)
	}
	if e := o.Append(context.Background(), msg("a"), msg("a")); !errors.Is(e, ErrDuplicateMessage) {
		t.Fatal(e)
	}
}

func TestDynamicRetryWithoutFallback(t *testing.T) {
	s := &mem{}
	var n atomic.Int32
	c := cfg()
	c.Worker.FallbackInterval = 10 * time.Second
	o, _ := NewWithStore(s, Route{"grpc", "coupon"}, fn(func(context.Context, Message) error {
		if n.Add(1) == 1 {
			return errors.New("retry")
		}
		return nil
	}), WithConfig(c))
	start(t, o)
	appendTx(t, s, o, true, true, msg("x"))
	wait(t, func() bool { return s.all(StatusDelivered, 1) })
	if n.Load() != 2 {
		t.Fatal(n.Load())
	}
}
func TestStartupRecovery(t *testing.T) {
	s := &mem{rows: []Record{{ID: 1, Message: msg("x")}}}
	o, _ := NewWithStore(s, Route{"grpc", "coupon"}, fn(func(context.Context, Message) error { return nil }), WithConfig(cfg()))
	start(t, o)
	wait(t, func() bool { return s.all(StatusDelivered, 1) })
}
func TestGracefulStop(t *testing.T) {
	s := &mem{}
	entered := make(chan struct{})
	release := make(chan struct{})
	c := cfg()
	c.Worker.DeliveryTimeout = time.Second
	c.Worker.LeaseDuration = 3 * time.Second
	o, _ := NewWithStore(s, Route{"grpc", "coupon"}, fn(func(ctx context.Context, _ Message) error {
		close(entered)
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}), WithConfig(c))
	start(t, o)
	appendTx(t, s, o, true, true, msg("x"))
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("not started")
	}
	ctx, stop := context.WithTimeout(context.Background(), time.Second)
	defer stop()
	done := make(chan error, 1)
	go func() { done <- o.Stop(ctx) }()
	select {
	case <-done:
		t.Fatal("returned before delivery")
	case <-time.After(10 * time.Millisecond):
	}
	close(release)
	if e := <-done; e != nil {
		t.Fatal(e)
	}
	if !s.all(StatusDelivered, 1) {
		t.Fatal("inflight not completed")
	}
}

func TestStopBudgetAndLeaseRecovery(t *testing.T) {
	for _, mode := range []string{"caller", "worker"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			s := &mem{}
			c := cfg()
			c.Worker.DeliveryTimeout = time.Second
			c.Worker.LeaseDuration = 2 * time.Second
			if mode == "worker" {
				c.Worker.ShutdownTimeout = 100 * time.Millisecond
			}
			entered, canceled, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
			defer close(release)
			route := Route{"grpc", "shutdown"}
			o, err := NewWithStore(s, route, fn(func(ctx context.Context, _ Message) error {
				close(entered)
				<-ctx.Done()
				close(canceled)
				<-release // A late transport result must not finalize the expired claim.
				return nil
			}), WithConfig(c))
			if err != nil {
				t.Fatal(err)
			}
			if err := o.Start(ctx); err != nil {
				t.Fatal(err)
			}
			appendTx(t, s, o, true, true, msg("shutdown"))
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			owner, stop := context.WithCancel(ctx)
			defer stop()
			done := make(chan error, 1)
			go func() { done <- o.Stop(owner) }()
			wait(t, func() bool { o.mu.Lock(); defer o.mu.Unlock(); return o.stopped != nil })
			other, quit := context.WithCancel(ctx)
			quit()
			if err := o.Stop(other); !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
			select {
			case <-canceled:
				t.Fatal("second caller canceled the delivery")
			default:
			}
			want := context.DeadlineExceeded
			if mode == "caller" {
				stop()
				want = context.Canceled
			}
			if err := <-done; !errors.Is(err, want) {
				t.Fatalf("stop: %v", err)
			}
			if err := o.Stop(ctx); !errors.Is(err, want) {
				t.Fatalf("repeat: %v", err)
			}
			select {
			case <-canceled:
			case <-ctx.Done():
				t.Fatal("delivery was not canceled")
			}
			if !s.all(StatusProcessing, 1) {
				t.Fatal("canceled work lost its lease")
			}
			s.mu.Lock()
			s.rows[0].LockedUntil = time.Now().Add(-time.Second)
			s.mu.Unlock()
			replacement, err := NewWithStore(s, route, fn(func(context.Context, Message) error { return nil }), WithConfig(c))
			if err != nil {
				t.Fatal(err)
			}
			start(t, replacement)
			wait(t, func() bool { return s.all(StatusDelivered, 1) })
			s.mu.Lock()
			defer s.mu.Unlock()
			if s.rows[0].Attempt != 2 || s.rows[0].Failures != 0 {
				t.Fatal(s.rows[0])
			}
		})
	}
}
