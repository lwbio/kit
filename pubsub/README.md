# kit/pubsub

## Run the example

Declare an exchange and subscription, publish one typed item event and wait for the audit consumer to receive it. Run one copy at a time because the examples share the audit queue.

From the repository root, run the [example](examples/delivery/main.go) using the local [RabbitMQ service](../compose.examples.yaml).

```sh
docker compose -f compose.examples.yaml up -d --wait rabbitmq
go run ./pubsub/examples/delivery
# Stop this dependency when you have finished using it.
docker compose -f compose.examples.yaml stop rabbitmq
```

## Exchanges and subscriptions

Each event owns a durable topic exchange. Each event/subscription pair owns one
durable quorum queue, named from the namespace and a hash of the final event ID
and subscription ID. Replicas of the same event subscription compete for that
queue. Different subscriptions each receive a copy. The namespace defaults to
empty. There is no project component.

The publisher declares each exchange on first use. Use `WithEvents` to declare
exchanges before the first publication. Subscribers declare queues and bindings.
A missing exchange fails Subscriber.Start, so provision it with the publisher
before starting subscribers.

```go
// Put this definition in code shared by publisher and subscriber.
created, err := pubsub.DefineEvent(pb.Event_EVENT_TODO_CREATED,
    pubsub.WithEventID("todo.created.v1"))
if err != nil { return err }

r, err := pubsub.New(rabbitURL)
if err != nil { return err }
naming := pubsub.WithNamespace("production")
publisher, err := pubsub.NewPublisher(r, naming,
    pubsub.WithEvents(created),
    pubsub.WithPublishTimeout(10*time.Second),
)
if err != nil { return err }
subscriber, err := pubsub.NewSubscriber(r, naming,
    pubsub.WithShutdownTimeout(30*time.Second),
)
if err != nil { return err }
if err := subscriber.Subscribe(audit.HandleCreated, created,
    pubsub.WithSubscription("audit"),
    pubsub.WithBindingKeys("tenant.*")); err != nil { return err }
if err := subscriber.Subscribe(search.HandleCreated, created,
    pubsub.WithSubscription("search"),
    pubsub.WithBindingKeys("tenant.*")); err != nil { return err }
// Manual lifecycle: start the publisher first.
if err := publisher.Start(ctx); err != nil { return err }
if err := subscriber.Start(ctx); err != nil {
    _ = publisher.Stop(context.Background())
    return err
}
// For existing exchanges, register both with kratos.Server(publisher, subscriber),
// and let Kratos own their Start/Stop. Do not also start them manually.
id, err := publisher.Publish(ctx, created, event,
    pubsub.WithRoutingKey("tenant.example"),
    pubsub.WithErrorOnUnroutable())
```

Without `WithEventID`, the event ID is the protobuf message full name supplied by
`event_message`. Unannotated enum events use the enum full name plus value name.
Without `WithSubscription`, the full handler function name supplies the ID.
Anonymous handlers require an explicit ID. Renaming protobuf types or handlers
can change resource identities. Explicit IDs preserve them across refactors.

## Runtime and configuration

`New(url, opts...)` takes only the required RabbitMQ URL as a positional argument.
Runtime owns the connection, shared confirm-channel pool, and reconnects. It has
no public Start/Stop and is not a Kratos transport.Server. Its options are `WithPublishConcurrency` (default 2),
`WithTracing`, `WithLogger`, and `WithMeterProvider`. These configure resources
and shared observability dependencies, not event or handler policy.

Publisher owns exchange declarations, encoding, message IDs and publish outcomes.
`WithEvents` and `Publisher.Register` select exchanges to declare at startup.
Other events are declared on demand. `WithPublishTimeout` bounds sends.

Subscriber owns subscriptions, queue declarations, consumption, acknowledgements,
retry/dead-letter transfers, replay, and consumer recovery. Use
`WithSubscriberMiddleware`, `WithTransferTimeout` (default 10s), and
`WithShutdownTimeout` on `NewSubscriber`. Per-subscription settings remain on
`Subscribe`. Middleware and deadlines on one subscriber do not affect another.

`WithNamespace` is a shared topology option accepted by both constructors, not
by Runtime. Reuse it for matching publishers and subscribers. Multiple independent
namespaces can share a Runtime.

## Lifecycle and readiness

Publisher and Subscriber each implement Kratos `transport.Server`, with their
own `Start`, `Stop`, `State`, and `LastError`. Starting one never starts another.
Publisher.Start waits for initial declarations in direct mode. With Outbox
enabled, it starts the connection in the background. Check `Publisher.State()`
for `Ready` before relying on predeclared exchanges. Subscriber.Start waits for
its own bindings and consumers. If initial setup encounters missing topology
(AMQP 404), it retries with exponential backoff from 1s up to 30s. A subscriber
can therefore start before its publisher declares the exchange. It remains
Starting, with the latest error available through LastError, until setup succeeds.
Cancelling the startup context or calling Stop interrupts the retry. Incompatible
declarations (such as AMQP 406) and other initial setup errors remain terminal.

The first active object acquires the shared connection. The last object to
stop releases it. A new object can reuse the same Runtime. Registration
freezes at Start. A second Start returns `ErrAlreadyStarted` while active
and `ErrClosed` after shutdown begins. A failed Start releases the object's
resources and leaves it permanently Closed. Stop can interrupt setup.

| Publisher state | Direct Publish | Outbox Append |
| --- | --- | --- |
| Created, Starting, Recovering | ErrUnavailable | Allowed |
| Ready | Allowed | Allowed |
| Draining, Closed | ErrUnavailable | Allowed |

Append requires a writable Outbox and an active transaction. Write-only
publishers still connect for direct calls. Publisher.Stop enters Draining
before waiting for the relay. It stops new claims and allows claimed messages
to use the current connection. Direct calls count as in flight before their
middleware runs. The publisher waits for these calls before releasing its
connection lease. Subscriber.Stop drains its own consumers and transfers.
An uncertain send or connection failure can still affect other active users.

Both objects accept `pubsub.WithShutdownTimeout` (default 15 seconds).
The first Stop sets one budget for the entire drain, capped by its context.
Other callers can stop waiting independently. Repeated calls after shutdown
return the final result. The Outbox also caps its own drain at the worker
shutdown timeout. When the budget expires, outstanding work is canceled.
Messages without a completed writeback can be reclaimed after lease expiry.

On connection recovery, each still-running object restores its own declarations
and consumers and reports its own readiness. A publisher may become Ready while
a subscriber remains Recovering. Stopped and failed objects never reactivate.
The Start context bounds startup only. Canceling it after successful Start does
not stop the running object.

`Runtime.Stats()` reports connection reconnects. `Publisher.Stats()` reports that
publisher's sends and outcomes. `Subscriber.Stats()` reports its transfers,
retries, dead letters, and in-flight processing. Business metrics are recorded by
the module performing the operation.

## Routing, retries and replay

The same subscription ID can be used for different events. Each event gets an
independent queue, retry budget, concurrency, and prefetch configuration. This
also applies when the ID is derived from the same handler function. Duplicate
registrations for the same event and subscription ID are rejected. Multiple
binding keys filter messages for that one handler. Configuration agreement
across replicas of an event subscription is the deployment's responsibility.

The default routing key is empty and the default binding is `#`. Unroutable
messages are logged and return success after broker confirmation unless
`WithErrorOnUnroutable` is supplied. `ErrUnknown` means the outcome is uncertain.
Reuse the returned message ID with `WithMessageID` when retrying. Confirmation
does not mean handlers have completed, nor prove every expected group is bound.
The application owns reliability between its database transaction and publication.

**Migration** — Ordinary handler and middleware errors now go directly to
dead letters, including when idempotency is disabled. Review existing error
returns and wrap only failures that are safe to repeat in
`pubsub.Retryable(err)`. Replace any consumer use of `idem.Retryable` with
`pubsub.Retryable`.

| Handler or middleware result | Subscriber action |
| --- | --- |
| `nil` | ACK the delivery |
| `pubsub.Retryable(err)` | Schedule a retry, or dead-letter with `RETRIES_EXHAUSTED` if exhausted |
| `pubsub.Permanent(code, message)` | Dead-letter with the supplied code |
| Other error | Dead-letter with `HANDLER_ERROR` |
| Panic | Recover and dead-letter with `HANDLER_PANIC` |

`Retryable(nil)` returns nil. A single wrapping chain preserves the marker.
A permanent failure takes precedence. For joined errors, mark the entire
error retryable only if every branch is safe to repeat.

The default retry delays are 1s, 10s and 60s. `WithRetries` overrides that
schedule (no arguments disables retries). The subscriber waits for broker
confirmation of the retry or dead-letter transfer before acknowledging the
original. A failed transfer leaves the delivery unacknowledged for redelivery.
Retry queues use quorum at-least-once dead lettering back to that group.
Messages can repeat and ordering is not guaranteed. Business handlers should
implement idempotency using the group and message ID or a business identifier.

`Subscriber.Replay(ctx, subscriptionID, message)` sends a repaired dead-letter
message only to the queue identified by its event ID and the subscription ID,
preserves its ID, and resets the retry budget. Only
acknowledge the original dead-letter delivery after replay succeeds. Malformed
messages must be repaired before replay. Replay requires a locally registered
group and event and bypasses topic filtering.

Each instance defaults to one worker and prefetch 4. `WithConcurrency` changes
both limits. `Subscriber.Stop` drains handlers until its context deadline or
`WithShutdownTimeout` (default 15s), then closes consumer channels
to release unacknowledged deliveries. Offline queues retain messages. New subscriptions do
not receive historical events.

## Optional consumer idempotency

Install [idem](../idem/README.md) once, either on a single subscription as
shown below or on the subscriber with `WithSubscriberMiddleware(pubsub.Idempotency(executor))`.
Place it before middleware that performs writes. The default is disabled.

```go
// Run idem.Migrate(ctx, tx) during deployment.
executor := idem.SQL(tx, idem.WithRetention(30*24*time.Hour))
if err := subscriber.Subscribe(audit.HandleCreated, created,
    pubsub.WithSubscription("audit"),
    pubsub.WithMiddleware(pubsub.Idempotency(executor))); err != nil {
    return err
}
```

The key combines the subscription queue (namespace, event and subscription ID)
with the exact message ID. Keep IDs stable across retries. Within retention,
a successful duplicate skips the inner handler and returns success for ACK.
Reusing the key with different content type or body bytes sends the delivery
to the dead-letter queue with `MESSAGE_ID_CONFLICT`. Headers and retry metadata
are ignored. Preserve the serialized bytes when republishing. Choose retention
to cover delayed deliveries and manual replay.

SQL commits the success record with business writes made through the same
manager and handler context. Handler errors roll back both. Avoid nested
`idem.Do` calls. Use an outbox for external effects.

With `idem.Redis(client)`, `pubsub.Retryable(err)` authorizes releasing the
claim. Use it only when no side effects occurred. Ordinary errors, permanent
failures and panics leave the outcome unknown. Reconcile uncertain claims
before replay. An unconfirmed release also goes to dead letters.

The middleware retries `idem.ErrProcessing` and `idem.ErrUnavailable` from
the executor using the same retry budget as explicit handler retries.
`idem.ErrUnknown` and conflicts go directly to dead letters.

## Transactional publication

Use the [outbox](../outbox/README.md) to publish after commit. This example
uses the RabbitMQ runtime `r` and event definition `created` from the first
example and a [GORM transaction manager](../transaction/README.md).

Run schema creation explicitly during deployment. The initial schemas target
fresh tables named `outbox_messages` and `idempotency_records`.

```go
tx, err := gormtx.New(db)
if err != nil { return err }
if err := outbox.Migrate(ctx, tx); err != nil { return err }
if err := idem.Migrate(ctx, tx); err != nil { return err }

publisher, err := pubsub.NewPublisher(r,
    pubsub.WithEvents(created),
    pubsub.WithOutbox(tx),
)
if err != nil { return err }

// ctx carries a UUIDv7 request identity from idem.Server() or idem.WithRequest.
_, _, err = idem.Do(ctx, idem.SQL(tx), func(ctx context.Context) (struct{}, error) {
    if err := tx.DB(ctx).Create(todo).Error; err != nil { return struct{}{}, err }
    _, err := publisher.Append(ctx, created, event,
        pubsub.WithRoutingKey("tenant.example"), pubsub.WithErrorOnUnroutable())
    return struct{}{}, err
})
return err
```

The [Kratos example](../outbox/examples/kratosoutbox/README.md) embeds
`*gormtx.Manager` in Data and uses `idem.Do` at the outermost
level. A replay skips both the business write and the appended event.

Register the publisher with `kratos.Server(api, publisher)`. Publish sends
directly. Append needs an active transaction and accepts string headers.
It works before Start, after Stop and while RabbitMQ is offline. An unroutable
message logs a warning and counts as delivered by default. With
`WithErrorOnUnroutable()`, Publish returns an error and the relay retries an
appended message until the failure limit.

Each publisher claims AMQP records for one destination (default `default`).
Pass `pubsub.WithDestinationName(name)` to NewPublisher for each distinct
cluster or namespace sharing a table. Replicas share the same name.
Pass `outbox.WithWriteOnly()` or `outbox.WithRelayOnly()` inside WithOutbox
to split writing and delivery across deployments. Both allow direct Publish.

## Migration

This topology replaces the former shared event exchange and project-based
queue identities. Existing queues and bindings are never deleted automatically.
Migrate existing subscriptions explicitly and drain their backlog before removing
old resources. Binding removal and incompatible queue changes also require an
explicit migration. Adding a different event under an existing subscription ID
creates a separate queue for the new event.

When migrating from the previous interface, move `WithNamespace` from `New` to
both module constructors, move `WithPublishTimeout` to `NewPublisher`, replace
`WithRuntimeMiddleware` with `WithSubscriberMiddleware` on `NewSubscriber`, and
move `WithShutdownTimeout` there as well. Wrap constructor event lists with
`WithEvents`. Replace `Runtime.Start/Stop` with the separate Publisher and
Subscriber Start/Stop calls, or register both upper-level objects with Kratos.
Read State/LastError from the object whose readiness matters. These lifecycle
changes preserve the existing event exchanges and event/subscription queue names.

## Integration tests

From the repository root, run `go test -race ./pubsub`. Set
`PUBSUB_TEST_AMQP_URL` to a disposable RabbitMQ 4.2+ broker. The transactional
tests also require `PUBSUB_TEST_MYSQL_DSN` for a disposable MySQL database
with `parseTime=true`.
