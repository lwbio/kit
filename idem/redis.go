package idem

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/lwbio/kit/internal/requestid"
	"github.com/redis/go-redis/v9"
)

type redisExecutor struct {
	client, renewalClient *redis.Client
	options
}

// Redis borrows the client. The caller owns its lifecycle.
func Redis(client *redis.Client, opts ...Option) Executor {
	if client == nil {
		panic("idem: nil Redis client")
	}
	o := configure(true, opts)
	o.processing = o.processing.Truncate(time.Millisecond)
	// go-redis may ignore context deadlines for socket I/O. Cap the watchdog's
	// read/write waits without changing the caller's client or pool.
	timeout := o.processing / 3
	for _, d := range []time.Duration{client.Options().ReadTimeout, client.Options().WriteTimeout} {
		if d > 0 {
			timeout = min(timeout, d)
		}
	}
	return &redisExecutor{client: client, renewalClient: client.WithTimeout(timeout), options: o}
}

// Use Redis time for all workers. Timeout changes the answer to a retry,
// never ownership. Only the original worker can complete a late success.
var claimRequest = redis.NewScript(`
local key=KEYS[1]
local now=redis.call('TIME')
local ms=now[1]*1000+math.floor(now[2]/1000)
if redis.call('EXISTS',key)==0 then
 redis.call('HSET',key,'operation',ARGV[1],'fingerprint',ARGV[2],'owner',ARGV[3],'state','PROCESSING','deadline',ms+ARGV[4])
 -- Allow the full processing interval before the unknown-outcome window.
 redis.call('PEXPIRE',key,ARGV[4]+ARGV[5])
 return {'NEW'}
end
local r=redis.call('HMGET',key,'operation','fingerprint','state','deadline','response')
if not r[1] or not r[2] then return {'INVALID'} end
if r[1]~=ARGV[1] or r[2]~=ARGV[2] then return {'CONFLICT'} end
if r[3]=='SUCCEEDED' then return {'SUCCEEDED',r[5]} end
if r[3]=='PROCESSING' and tonumber(r[4]) and ms<tonumber(r[4]) then return {'PROCESSING'} end
return {'UNKNOWN'}
`)

var finishRequest = redis.NewScript(`
local key=KEYS[1]
if redis.call('HGET',key,'owner')~=ARGV[1] or redis.call('HGET',key,'state')~='PROCESSING' then return 0 end
if ARGV[2]=='RELEASE' then
 local now=redis.call('TIME')
 local deadline=tonumber(redis.call('HGET',key,'deadline'))
 if not deadline or now[1]*1000+math.floor(now[2]/1000)>=deadline then return 0 end
 return redis.call('DEL',key)
end
redis.call('HSET',key,'state',ARGV[2],'response',ARGV[3])
if ARGV[2]=='SUCCEEDED' then redis.call('PEXPIRE',key,ARGV[4]) end
return 1
`)

func (s *redisExecutor) execute(ctx context.Context, r Request, fn callback) (data []byte, err error) {
	keys := []string{s.prefix + r.ID}
	owner := requestid.New()
	started := time.Now()
	reply, err := claimRequest.Run(ctx, s.client, keys, r.Operation, r.Fingerprint, owner, s.processing.Milliseconds(), s.retention.Milliseconds()).Slice()
	if err != nil || len(reply) == 0 {
		slog.ErrorContext(ctx, "idempotency claim failed", "request_id", r.ID, "err", err)
		return nil, ErrUnavailable
	}
	switch reply[0] {
	case "SUCCEEDED":
		if len(reply) == 2 {
			if raw, ok := reply[1].(string); ok {
				return []byte(raw), nil
			}
		}
		return nil, ErrUnavailable
	case "CONFLICT":
		return nil, ErrConflict
	case "PROCESSING":
		return nil, ErrProcessing
	case "UNKNOWN":
		return nil, ErrUnknown
	case "NEW":
	default:
		return nil, ErrUnavailable
	}

	work, stop := s.watch(ctx, keys, owner, started)
	state := "UNKNOWN"
	var payload []byte
	// Finalize exactly once, including during panic unwinding or cancellation.
	defer func() {
		watchErr := stop()
		if errors.Is(watchErr, errOwnershipLost) {
			err = ErrUnknown
			return
		}
		// A confirmed late success is safe only through the owner-checked script.
		// Never release an uncertain claim because cancellation looked retryable.
		if watchErr != nil && state != "SUCCEEDED" {
			state = "UNKNOWN"
			err = ErrUnknown
		}
		finish, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.finalize)
		defer cancel()
		n, cause := finishRequest.Run(finish, s.client, keys, owner, state, payload, s.retention.Milliseconds()).Int()
		if cause == nil && n != 1 {
			cause = errors.New("claim expired or ownership lost")
		}
		if cause != nil {
			slog.ErrorContext(ctx, "idempotency finalization failed", "request_id", r.ID, "err", cause)
			err = ErrUnknown
		}
	}()
	// Never start side effects on a stale claim response.
	if time.Since(started) >= s.processing {
		return nil, ErrUnknown
	}
	payload, err = fn(work)
	if err == nil {
		state = "SUCCEEDED"
		return nil, nil
	}
	// A retryable branch of errors.Join cannot vouch for its siblings.
	for cause := err; cause != nil; cause = errors.Unwrap(cause) {
		if retry, ok := cause.(retryable); ok {
			state = "RELEASE"
			return nil, retry.error
		}
	}
	slog.ErrorContext(ctx, "idempotency outcome unknown", "request_id", r.ID, "err", err)
	return nil, ErrUnknown
}
