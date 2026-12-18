# kit/idem

Register `idem.Server()` once after authentication. Authorize the operation
before calling `Do`, including on retries. The middleware recognizes unary protobuf requests through the generated
`GetRequestId() string` getter. When present, it must return a hyphenated UUIDv7. Generate it once with
`idem.NewRequestID()` and reuse it across retries. Requests without the getter
pass through without identity.

The middleware normalizes UUID case and fingerprints the deterministic protobuf
bytes, preserving repeated field order. It never executes a storage operation.
A successful handler that skips `Do` keeps its response and emits a warning and
the `idempotency.skipped` metric. The warning cannot undo business writes.

## Choose the executor in code

Create executors once using the application's open Redis client or
[transaction manager](../transaction/README.md). The application owns both.
Run `idem.Migrate(ctx, manager)` before serving SQL commands.

```go
normal := idem.Redis(rdb)
commands := idem.SQL(manager, idem.WithRetention(30 * 24 * time.Hour))
```

Choose one executor per operation. Use the callback context for every database
write. SQL opens the outermost transaction and commits the result with the
business writes. Use the [Outbox](../outbox/examples/kratosoutbox/README.md)
for external delivery.

```go
order, replayed, err := idem.Do(ctx, commands, func(ctx context.Context) (*pb.Order, error) {
    return repo.Create(ctx, req)
})
```

Redis claims the request before the callback and stores its successful result.
Use `Retryable` only when you know the callback produced no side effects.

```go
_, _, err := idem.Do(ctx, normal, func(ctx context.Context) (struct{}, error) {
    if err := validate(req); err != nil {
        return struct{}{}, idem.Retryable(err)
    }
    return struct{}{}, notify(ctx, req)
})
```

Only a successfully decoded replay sets `replayed` to true. Use a concrete
result type. Protobuf pointers use protobuf bytes, `struct{}` records success
only, and other types use JSON. Keep result types stable across deployments.
A corrupt or incompatible result fails with `ErrUnavailable` without rerunning
the callback. Keep side effects inside the callback.

For non-RPC callers, derive a fresh context from the original parent for
each attempt. Supply a stable operation and a fingerprint covering all
business arguments. `idem.Fingerprint(msg)` is available for protobuf inputs.

```go
attempt := idem.WithRequest(parent, idem.Request{
    ID: message.ID, Operation: "order.created", Fingerprint: fingerprint,
})
result, replayed, err := idem.Do(attempt, commands, process)
```

## Execution and recovery

The sole key is the normalized UUID within one Redis prefix or SQL table.
The operation and fingerprint detect conflicts. The key has no caller or tenant
scope. An ID is never proof of authorization. Keep the executor and namespace
stable across retries. Separate stores cannot detect each other's claims.

Use `errors.Is` to distinguish outcomes.

| Outcome | Behavior |
| --- | --- |
| Missing identity, invalid ID, invalid arguments | `ErrMissingRequest`, `ErrInvalidRequestID`, `ErrInvalidArgument` |
| Repeated, nested or concurrent Do on one attempt | `ErrAlreadyExecuted` |
| Either executor inside an active kit transaction | `ErrInTransaction` |
| ID reused with another operation or payload | `ErrConflict` |
| SQL concurrent attempts | Wait for the row lock within the caller's context, then replay or execute after rollback |
| SQL business failure | Return the original error after rollback. A new attempt may retry |
| SQL commit or rollback failure | `ErrUnknown`. Retry with the same ID to check the committed record |
| Redis concurrent attempt | `ErrProcessing`, then `ErrUnknown` if the lease expires |
| Redis Retryable | Release the current owner's claim and return the original error |
| Other Redis callback or finalization failure | `ErrUnknown`. A panic propagates after best-effort finalization |

Both executors default to 30 days of retention from result persistence.
Keep retention longer than the retry horizon. After expiry the same ID can
execute again. Schedule `idem.CleanExpired(ctx, manager, time.Now())` for SQL.

### Redis automatic renewal

`WithProcessingTimeout` sets the lease duration (default 30 seconds).
While a callback runs, the executor renews every third of a lease (10 seconds
by default). Each renewal atomically checks owner, processing state and the
unexpired deadline using Redis time. It moves the deadline forward and resets
the key TTL to the lease plus retention. The processing timeout does not limit
callback duration. Use `WithPrefix` (default `idem:requests:`) to isolate keys
and `WithFinalizeTimeout` (default 2 seconds) to bound finalization.
Invalid constructor options panic.

Caller cancellation reaches the callback. Renewal continues independently
until the callback exits, including during panic unwinding. Finalization waits
for any in-flight renewal. Temporary failures retry inside the last confirmed
lease. Losing ownership or failing to confirm the lease in time cancels the
callback context with cause `ErrUnknown` if still active. Honor cancellation
in the callback. A stale worker cannot release a claim or overwrite a successor.
A late success can still be saved if Redis verifies the original owner.

Renewal cannot protect a key lost to eviction, failover or an outage longer
than the remaining TTL. Use transactional SQL for writes that must commit
atomically with their idempotency record.

Only mark the entire error as retryable when all effects are known to be absent.
A retryable branch inside `errors.Join` cannot release the claim.

A Redis processing timeout keeps the claim. Its original owner can still
complete it until expiry. For an unknown outcome, inspect the hash's state,
deadline, owner, operation and fingerprint. Reconcile durable writes and
external effects. If execution succeeded, recover the business result.
Only after confirming no effects and stopping the worker may an operator
atomically compare the unchanged owner and state and remove the claim.
Keep uncertain records and investigate before expiry.

## Migration

Drain UUIDv4 Outbox tasks and outstanding retries before switching clients and
servers together. Old IDs are rejected. Replace both forms of `Server(client)`
and `Server(nil)` with `Server()`. Wrap work explicitly in `Do` using `Redis`
or `SQL`. Replace `ExecTransaction`, result pointers and the replay sentinel
with the typed callback and replay flag. The storage protocol is private.
The existing SQL table is reused. Version 2 results use a shared envelope and
cannot replay older encodings.

## Examples and tests

Run the [Redis RPC](examples/replay/main.go) and [SQL command](examples/transaction/main.go)
from the repository root with disposable services.

```sh
docker compose -f compose.examples.yaml up -d --wait redis mysql
go run ./idem/examples/replay
go run ./idem/examples/transaction
TEST_REDIS_ADDR=127.0.0.1:18379 \
PUBSUB_TEST_MYSQL_DSN='demo:demo@tcp(127.0.0.1:18306)/demo?parseTime=true' \
go test -race ./idem
docker compose -f compose.examples.yaml stop redis mysql
```
