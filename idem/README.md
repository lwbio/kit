# kit/idem

## Run the example

Start a loopback gRPC server, send the same request twice and verify one handler execution. Changing the payload while reusing the ID triggers a conflict.

From the repository root, run the [example](examples/replay/main.go) using the local [Redis service](../compose.examples.yaml).

```sh
docker compose -f compose.examples.yaml up -d --wait redis
go run ./idem/examples/replay
# Stop this dependency when you have finished using it.
docker compose -f compose.examples.yaml stop redis
```

## Request idempotency

Register `idem.Server` once after authentication. It automatically handles
unary protobuf requests implementing `GetRequestId() string` across all RPCs.
Missing or empty IDs pass through. A nonempty ID must be a hyphenated UUIDv4.
Reuse it only for retries of the same operation with the same arguments.

Handlers can read the ID, operation and fingerprint from
`idem.RequestFromContext(ctx)` in either storage mode. Only SQL mode
automatically uses this identity in `idem.ExecTransaction`.

- `idem.Server(redisClient)` claims the ID before calling the handler and
  replays the stored response on a successful retry. Use `idem.WithStore`
  to supply a custom response store.
- `idem.Server(nil)` puts the request identity in the context. Pass that
  context to **one** `idem.ExecTransaction` per command to persist the
  idempotency record with the business writes. A plain database transaction
  skips this check. Run `idem.Migrate` before startup.

SQL replay returns `idem.ErrIdempotencyReplayed`. Treat it as success for
empty responses. To restore a result, pass
`idem.WithIdempotency(idem.RequestFromContext(ctx), &result)` to
`idem.ExecTransaction` and return the restored result on replay.

See [transaction adapters](../transaction/README.md) for database setup and
the [orders example](../outbox/examples/kratosoutbox/README.md) for replay across services.

## Integration tests

Set `TEST_REDIS_ADDR` to a disposable Redis instance and run
`go test ./idem` from the repository root.
