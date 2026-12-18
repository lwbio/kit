# kit/worker

Register background tasks before startup and let Kratos manage their lifetime.
Local workers require no Redis connection.

## Register tasks

Import `context`, `time`, `github.com/go-kratos/kratos/v3` and
`github.com/lwbio/kit/worker`. Each handler has the signature
`func(context.Context) error`.

```go
func run(initCache, refresh, report, listen worker.Handler) error {
    w := worker.New()
    err := w.Register(
        worker.Once("init-cache", initCache),
        worker.Every("refresh", time.Minute, refresh,
            worker.WithTimeout(10*time.Second),
            worker.WithRetry(2, time.Second),
        ),
        worker.Cron("report", "0 2 * * *", report, worker.WithLocation(time.UTC)),
        worker.Continuous("listen", listen),
    )
    if err != nil {
        return err
    }
    return kratos.New(kratos.Server(w), kratos.StopTimeout(15*time.Second)).Run()
}
```

Register the worker alongside HTTP and gRPC servers in the same
`kratos.Server(...)` call. Each registration batch is atomic. Names must be
unique and nonempty. Invalid options, schedules, missing handlers and missing
coordinators fail registration. Use `errors.Is` with `ErrInvalidTask` or
`ErrDuplicateTask`.

## Execution

| Task | First run | Subsequent runs |
| --- | --- | --- |
| Once | At startup | Only configured retries |
| Every | Immediately by default | Fixed intervals, skipping overlaps |
| Cron | Next matching minute | Matching calendar times, skipping overlaps |
| Continuous | At startup | Restart after every return, including nil |

Tasks run independently. Each registered task waits for its previous handler
to return. Missed ticks are skipped. A startup task can run concurrently with
other tasks and servers. Complete any required readiness checks before startup.

- `WithImmediate(false)` delays Every until the first interval boundary.
  Local intervals start at worker launch and accept any positive duration.
- Cron accepts five fields from minute through weekday. Set `WithLocation`
  to override `time.Local`. A local time skipped by daylight saving may never
  occur. The worker calculates the next time and sleeps on a timer.
- `WithTimeout(d)` sets a deadline for each invocation. By default there is
  no deadline. Handlers must cooperate with cancellation.
- `WithRetry(3, time.Second)` allows three additional attempts after 1, 2 and
  4 seconds. Every and Cron only retry within the current window. Once, Every
  and Cron default to zero retries.
- Continuous uses `WithRestartBackoff(time.Second, 30*time.Second)` by default.
  The delay doubles with up to 10% downward jitter and resets after a minute
  of stable execution. Continuous rejects `WithRetry`.
- Errors and recovered panics are logged through `slog.Default()` or
  `WithLogger`. A panic includes the stack of the invocation goroutine.
  Handlers own any additional goroutines they spawn.

## Lifecycle

`Start(ctx)` freezes registration and returns after launching the task loops.
Zero tasks are allowed. A repeated start or late registration returns
`ErrAlreadyStarted` while running. Parent cancellation or `Stop(ctx)` stops
scheduling and cancels handlers and backoff waits. Calling Stop before Start
permanently closes the worker. Create a new instance to restart.

Stop waits for handlers, renewals and lease cleanup. A caller deadline limits
that wait. Cleanup continues after a timeout and another Stop can wait again.
Keep external resources open until cleanup finishes. See the
[standalone example](examples/basic/main.go) and [Kratos example](examples/kratos/main.go).

## Middleware

Use `worker.WithMiddleware(trace, metrics)` on the worker and
`worker.WithTaskMiddleware(audit)` on an individual task. Each attempt runs
through trace, metrics, audit and the handler, in that order. Panic recovery
wraps the chain. Scheduling and lease waits are outside the chain.

```go
func trace(next worker.Handler) worker.Handler {
    return func(ctx context.Context) error {
        info, _ := worker.FromContext(ctx)
        slog.DebugContext(ctx, "running task", "name", info.Name,
            "attempt", info.Attempt, "scheduled", info.ScheduledAt)
        return next(ctx)
    }
}
```

## Redis coordination

Import `workerredis "github.com/lwbio/kit/worker/redis"`. The application
owns the go-redis client. Enable `ContextTimeoutEnabled` on the client to
apply operation deadlines to network I/O. Construction validates configuration
without connecting. Use a stable namespace per deployment. All replicas must
agree on task names, schedules, time zones and retry policies.

```go
c, err := workerredis.New(rdb, "production:inventory")
if err != nil {
    return err
}
w := worker.New(worker.WithCoordinator(c))
if err := w.Register(
    worker.Once("seed", seed, worker.WithDistributed("v2")),
    worker.Every("reconcile", time.Hour, reconcile,
        worker.WithDistributed(), worker.WithRetry(2, 5*time.Second)),
    worker.Continuous("watch", watch, worker.WithDistributed()),
    worker.Every("refresh-local", time.Minute, refresh),
); err != nil {
    return err
}
return kratos.New(kratos.Server(w)).Run()
```

Only tasks with `WithDistributed()` compete for leases. Coordination failures
pause those tasks and trigger backoff. Local tasks continue independently.

| Kind | Shared execution unit |
| --- | --- |
| Once | Task name and version, default v1. Only Once accepts a version argument. |
| Every | Unix interval using Redis time, minimum 1 ms. Immediate execution claims the current interval. |
| Cron | Scheduled timestamp in the configured zone. No replay of pre-start ticks. |
| Continuous | One renewable lease, with standby replicas polling for takeover. |

Once retains success and exhausted attempt records indefinitely. Change the
version to run again. Versions share a task lock. Periodic records live for
at least two intervals and at least 24 hours. Account for this storage cost
when choosing very short intervals.

The Redis defaults are `WithLease(30*time.Second)`, renewal every third of
the lease, `WithPollInterval(time.Second)` and `WithOperationTimeout(2*time.Second)`.
Lua scripts reserve attempts and check ownership before renewal or completion.
The attempt budget is shared. A crash, timeout or lost lease consumes an
attempt. Configure retries to allow takeover after a crash. An orderly
shutdown can refund a canceled attempt while the worker still owns its lease.

Lease loss cancels the handler. Expiration, failover or lost Redis data can
still produce duplicate writes. Make handlers idempotent.

## Migrating from scheduler

Replace `scheduler.New` and blocking `Run` with registration and the server
lifecycle. For previous Redis jobs, explicitly set `WithDistributed()`,
`WithTimeout` and any desired retries. The new Redis key layout is independent
of the old one. Drain old schedulers before enabling workers for the same jobs.

## Run examples and tests

Run from the repository root. The [replicas example](examples/replicas/main.go)
uses a unique namespace and checks that two workers perform one initialization.

```sh
go run ./worker/examples/basic
go run ./worker/examples/kratos
docker compose -f compose.examples.yaml up -d --wait redis
go run ./worker/examples/replicas
WORKER_REDIS_ADDR=127.0.0.1:18379 go test -race ./worker/...
docker compose -f compose.examples.yaml stop redis
```

Without `WORKER_REDIS_ADDR`, the Redis integration tests are skipped.
