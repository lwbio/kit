// Package redis implements worker coordination with Redis TIME and Lua scripts.
package redis

import (
	"context"
	"crypto/sha256"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/lwbio/kit/worker"
	"github.com/redis/go-redis/v9"
)

type Coordinator struct {
	client               *redis.Client
	prefix               string
	lease, poll, timeout time.Duration
}

type Option func(*Coordinator)

func WithLease(d time.Duration) Option            { return func(c *Coordinator) { c.lease = d } }
func WithPollInterval(d time.Duration) Option     { return func(c *Coordinator) { c.poll = d } }
func WithOperationTimeout(d time.Duration) Option { return func(c *Coordinator) { c.timeout = d } }

// New validates configuration without opening a connection. The caller owns client.
func New(client *redis.Client, namespace string, opts ...Option) (*Coordinator, error) {
	c := &Coordinator{client: client, prefix: namespace, lease: 30 * time.Second, poll: time.Second, timeout: 2 * time.Second}
	for _, opt := range opts {
		if opt != nil {
			opt(c)
		}
	}
	if client == nil || strings.TrimSpace(namespace) == "" || c.lease < time.Millisecond || c.poll <= 0 || c.timeout <= 0 {
		return nil, fmt.Errorf("worker/redis: require client, namespace, lease >= 1ms and positive poll and operation timeouts")
	}
	c.client = client.WithTimeout(c.timeout)
	return c, nil
}

func (c *Coordinator) Now(ctx context.Context) (time.Time, error) {
	ctx, stop := context.WithTimeout(ctx, c.timeout)
	defer stop()
	return c.client.Time(ctx).Result()
}

type lease struct {
	c     *Coordinator
	keys  []string
	owner string
	ttl   int64
}

func (c *Coordinator) Claim(ctx context.Context, r worker.Request) (worker.Claim, error) {
	key := fmt.Sprintf("%s:{%x}", c.prefix, sha256.Sum256([]byte(r.Name)))
	batch := string(r.Kind)
	var start, end, ttl int64
	switch r.Kind {
	case worker.KindOnce:
		batch += ":" + r.Version
	case worker.KindEvery, worker.KindCron:
		batch += ":" + strconv.FormatInt(r.ScheduledAt.UnixNano(), 10)
		start = r.ScheduledAt.UnixMicro()
		end = r.Until.UnixMicro()
		ttl = max((24 * time.Hour).Milliseconds(), 2*r.Until.Sub(r.ScheduledAt).Milliseconds())
	}
	l := &lease{
		c: c, ttl: ttl, owner: uuid.NewString() + ":" + batch,
		keys: []string{key + ":owner", key + ":batch:" + batch, key + ":last"},
	}
	ctx, stop := context.WithTimeout(ctx, c.timeout)
	defer stop()
	code, err := claim.Run(ctx, c.client, l.keys,
		l.owner, c.lease.Milliseconds(), ttl, start, end, r.Retries, r.Kind == worker.KindContinuous, batch).Int64()
	switch {
	case err != nil:
		return worker.Claim{}, err
	case code < 0:
		return worker.Claim{Wait: min(c.poll, time.Duration(-code)*time.Microsecond)}, nil
	case code == 0:
		return worker.Claim{}, nil
	default:
		return worker.Claim{Lease: l, Attempt: int(code)}, nil
	}
}

func (l *lease) Maintain(ctx context.Context) error {
	ticker := time.NewTicker(l.c.lease / 3)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			op, stop := context.WithTimeout(ctx, min(l.c.timeout, l.c.lease/3))
			ok, err := renew.Run(op, l.c.client, l.keys[:1], l.owner, l.c.lease.Milliseconds()).Int()
			stop()
			if ctx.Err() != nil {
				return nil
			}
			if err != nil {
				return err
			}
			if ok != 1 {
				return worker.ErrLeaseLost
			}
		}
	}
}

func (l *lease) Finish(ctx context.Context, r worker.Result) error {
	ctx, stop := context.WithTimeout(ctx, l.c.timeout)
	defer stop()
	ok, err := finish.Run(ctx, l.c.client, l.keys, l.owner, r.Success, r.Refund, r.RetryAfter.Microseconds(), l.ttl).Int()
	if err != nil {
		return err
	}
	if ok != 1 {
		return worker.ErrLeaseLost
	}
	return nil
}
