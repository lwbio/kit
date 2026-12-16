# kit/scheduler

Run fixed-interval jobs across replicas using Redis leases. Give replicas of
one deployment the same key prefix, task names and intervals. Use a separate
prefix for each environment.

## Run the example

Run two scheduler instances against a fresh shared prefix for three seconds. The example checks that one replica executes the task in this run.

From the repository root, run the [example](examples/replicas/main.go) using the local [Redis service](../compose.examples.yaml).

```sh
docker compose -f compose.examples.yaml up -d --wait redis
go run ./scheduler/examples/replicas
# Stop this dependency when you have finished using it.
docker compose -f compose.examples.yaml stop redis
```

## Run a reconciliation job

Import `context`, `time`, `github.com/redis/go-redis/v9` and
`github.com/lwbio/kit/scheduler`. Pass a function that reconciles the current
state and can safely run again.

```go
func runJobs(ctx context.Context, rdb *redis.Client, reconcile func(context.Context) error) error {
    jobs, err := scheduler.New(rdb, "production:inventory", nil, scheduler.Task{
        Name:     "reconcile-stock",
        Interval: time.Minute,
        Timeout:  20 * time.Second,
        Run:      reconcile,
    })
    if err != nil {
        return err
    }
    jobs.Run(ctx)
    return nil
}
```

The application owns the Redis client. A nil logger selects `slog.Default()`.
`New` checks configuration before starting any goroutines. Each task needs a
unique nonempty name, an interval from one second through seven days, a
positive timeout and a handler.

## Timing and shutdown

- Each task attempts a claim immediately and polls every five seconds. Redis
  time determines the current interval. Short intervals can be skipped.
- A successful run marks the interval complete. A failed run can retry in
  that interval after 5 seconds and then 10 seconds, up to three attempts
  including crashed owners. Handler failures are logged.
- The worker renews a 30-second lease. Lease expiry or Redis failover can
  cause duplicate execution. Make business writes idempotent.
- `Run` blocks until all task loops and lease renewals finish. Cancel the
  application context to stop them. Handlers must honor their context so
  timeouts and shutdown can take effect.
