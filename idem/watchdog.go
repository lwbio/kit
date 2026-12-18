package idem

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/redis/go-redis/v9"
)

// A timed-out owner can still finalize a result, but cannot restart its lease.
const renewScript = `
local key=KEYS[1]
local r=redis.call('HMGET',key,'owner','state','deadline')
if r[1]~=ARGV[1] or r[2]~='PROCESSING' then return 0 end
local now=redis.call('TIME')
local ms=now[1]*1000+math.floor(now[2]/1000)
if not tonumber(r[3]) or ms>=tonumber(r[3]) then return -1 end
redis.call('HSET',key,'deadline',ms+ARGV[2])
redis.call('PEXPIRE',key,ARGV[2]+ARGV[3])
return 1
`

var renewRequest = redis.NewScript(renewScript)

var errOwnershipLost = errors.New("idempotency claim no longer owned")

// The caller may disconnect before the callback stops producing side effects.
// Stop waits for the last renewal so it cannot race with release or finalization.
func (s *redisExecutor) watch(parent context.Context, keys []string, owner string, started time.Time) (context.Context, func() error) {
	work, cancelWork := context.WithCancelCause(parent)
	ctx, stop := context.WithCancel(context.WithoutCancel(parent))
	done := make(chan error, 1)
	go func() {
		err := renewLease(ctx, started, s.processing, cancelWork, func(attempt context.Context) (int, error) {
			return renewRequest.Run(attempt, s.renewalClient, keys, owner, s.processing.Milliseconds(), s.retention.Milliseconds()).Int()
		})
		if err != nil {
			cancelWork(ErrUnknown)
			slog.WarnContext(ctx, "idempotency lease no longer confirmed", "key", keys[0], "err", err)
		}
		done <- err
	}()
	return work, func() error {
		stop()
		err := <-done
		cancelWork(nil)
		return err
	}
}

func renewLease(ctx context.Context, started time.Time, lease time.Duration, cancelWork context.CancelCauseFunc, renew func(context.Context) (int, error)) (result error) {
	// Measure from send time, not receipt of the reply. A stalled Redis command
	// must not delay cancellation of work past the last confirmed lease.
	interval := lease / 3
	deadline := started.Add(lease)
	expiry := time.AfterFunc(time.Until(deadline), func() { cancelWork(ErrUnknown) })
	defer func() {
		// Cancellation of the callback can race with stop() after expiry.
		if result == nil && !time.Now().Before(deadline) {
			result = ErrUnknown
		}
		expiry.Stop()
	}()
	timer := time.NewTimer(time.Until(started.Add(interval)))
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-timer.C:
		}
		sent := time.Now()
		if !sent.Before(deadline) {
			return ErrUnknown
		}
		attempt, cancel := context.WithTimeout(ctx, min(interval, deadline.Sub(sent)))
		n, err := renew(attempt)
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			remaining := time.Until(deadline)
			if remaining <= 0 {
				return ErrUnknown
			}
			slog.WarnContext(ctx, "idempotency renewal failed, retrying", "err", err)
			timer.Reset(min(interval/2, remaining))
			continue
		}
		if n == 0 {
			return errOwnershipLost
		}
		if n != 1 || !expiry.Stop() {
			return ErrUnknown
		}
		deadline = sent.Add(lease)
		expiry.Reset(time.Until(deadline))
		timer.Reset(time.Until(sent.Add(interval)))
	}
}
