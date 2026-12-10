# Kratos Kit

Shared Go packages for Kratos v3 services. Use the package paths under
`github.com/lwbio/kit`.

| Packages | Purpose |
| --- | --- |
| `aip`, `gormquery`, `resourcename` | List parsing, cursor queries, and resource name generation |
| `validate`, `idem` | Protobuf validation and request idempotency |
| `pubsub`, `scheduler` | RabbitMQ events and distributed scheduled jobs |
| `grpcclient`, `stream` | Outbound gRPC and streaming helpers |
| `project` | Application identity and build version |
| `storage/v1` | Example external gRPC contract for streaming file transfers |

Go packages, the resource name generator, and shared Proto sources are versioned
together. When generating a consumer API, read `aip/list.proto`,
`pubsub/pubsub.proto`, and `validate/validate.proto` from the same module version
used at runtime. The source import paths are relative to the module root.

Use `project.Name`, `project.Version`, and `project.ID` directly. Set the name
before startup; the version defaults to `dev` and the ID defaults to the hostname.
The name and version can also be set at build time:

```sh
go build -ldflags "-X github.com/lwbio/kit/project.Name=my-service -X github.com/lwbio/kit/project.Version=v1.2.3" ./cmd/server
```

To work on the library, install the Go version in `go.mod` and Buf. Run
`make generate` to regenerate bindings and the internal test fixture, then
`make test`. The pubsub broker test runs when `PUBSUB_TEST_AMQP_URL` points to
a disposable RabbitMQ instance. The Redis middleware integration cases in
`idem` run when `TEST_REDIS_ADDR` points to a disposable Redis instance.


## Pubsub

Each event owns a durable topic exchange. Each event/subscription pair owns one
durable quorum queue, named from the namespace and a hash of the final event ID
and subscription ID. Replicas of the same event subscription compete for that
queue. Different subscriptions each receive a copy. The namespace defaults to
empty; there is no project component.

Declare publisher events before starting that Publisher, so exchanges exist before
its first publication. Subscribers declare queues and bindings, never event
exchanges. A subscriber started first waits with backoff for missing exchanges;
`Start` returns only after bindings and consumers are ready. Its startup context
can cancel that wait. Other declaration errors, including incompatible queue
parameters, fail startup.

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
// Manual lifecycle: start the publisher first, or start both concurrently.
if err := publisher.Start(ctx); err != nil { return err }
if err := subscriber.Start(ctx); err != nil {
    _ = publisher.Stop(context.Background())
    return err
}
// Alternatively register both with kratos.Server(publisher, subscriber),
// and let Kratos own their Start/Stop; do not also start them manually.
id, err := publisher.Publish(ctx, created, event,
    pubsub.WithRoutingKey("tenant.example"),
    pubsub.WithErrorOnUnroutable())
```

Without `WithEventID`, the event ID is the protobuf message full name supplied by
`event_message`; unannotated enum events use the enum full name plus value name.
Without `WithSubscription`, the full handler function name supplies the ID.
Anonymous handlers require an explicit ID. Renaming protobuf types or handlers
can change resource identities; explicit IDs preserve them across refactors.

`New(url, opts...)` takes only the required RabbitMQ URL as a positional argument.
Runtime owns the connection, shared confirm-channel pool, and reconnects. It has
no public Start/Stop and is not a Kratos transport.Server. Its options are `WithPublishConcurrency`,
`WithTracing`, `WithLogger`, and `WithMeterProvider`; these configure resources
and shared observability dependencies, not event or handler policy.

Publisher owns its event registry, exchange declarations, encoding, message IDs,
and publish outcomes. Use `WithEvents` (or `Publisher.Register` before startup)
and `WithPublishTimeout` on `NewPublisher`. Each publisher's registry is local;
an event registered on another publisher does not authorize publishing it here.

Subscriber owns subscriptions, queue declarations, consumption, acknowledgements,
retry/dead-letter transfers, replay, and consumer recovery. Use
`WithSubscriberMiddleware`, `WithTransferTimeout` (default 10s), and
`WithShutdownTimeout` on `NewSubscriber`. Per-subscription settings remain on
`Subscribe`. Middleware and deadlines on one subscriber do not affect another.

`WithNamespace` is a shared topology option accepted by both constructors, not
by Runtime. Reuse it for matching publishers and subscribers. Multiple independent
namespaces can share a Runtime.

Publisher and Subscriber each implement Kratos `transport.Server`, with their
own `Start`, `Stop`, `State`, and `LastError`. Starting one never starts another.
Publisher.Start waits for its exchange declarations; Subscriber.Start waits for
its own bindings and consumers. A subscriber can wait for missing exchanges
while a publisher starts concurrently on the same Runtime. When manually
starting both, start the publisher first or start them concurrently. Do not wait
synchronously for Subscriber.Start before starting its publisher.

The first active object acquires the shared connection; the last object to stop
releases and closes it. A stopped subscriber does not prevent other publishers
from sending. Newly constructed objects can reuse the same Runtime, even after
all previous objects have stopped. Each upper-level object itself has only one
lifecycle: duplicate Start fails, Stop is idempotent, and a failed Start cleans up
its own usage and leaves that object permanently Closed. Stop can interrupt an
in-progress Start. Registration is frozen by that object's Start, independently
of when any other object starts.

Publisher.Stop rejects new publications and waits only for its own admitted
calls, up to the Stop context deadline. Subscriber.Stop stops its consumers,
drains its own handlers/transfers, and releases its channels up to the Stop
context deadline or `WithShutdownTimeout`. A stalled AMQP setup is canceled
without activating a late result. Stopping one object does not explicitly close
the shared connection while others still use it. A genuinely uncertain send or
connection failure can invalidate the connection and affect all active users.

On connection recovery, each still-running object restores its own declarations
and consumers and reports its own readiness. A publisher may become Ready while
a subscriber remains Recovering. Stopped and failed objects never reactivate.
The Start context bounds startup only; canceling it after successful Start does
not stop the running object.

`Runtime.Stats()` reports connection reconnects. `Publisher.Stats()` reports that
publisher's sends and outcomes; `Subscriber.Stats()` reports its transfers,
retries, dead letters, and in-flight processing. Business metrics are recorded by
the module performing the operation.

The same subscription ID can be used for different events; each event gets an
independent queue, retry budget, concurrency, and prefetch configuration. This
also applies when the ID is derived from the same handler function. Duplicate
registrations for the same event and subscription ID are rejected. Multiple
binding keys filter messages for that one handler. Configuration agreement
across replicas of an event subscription is the deployment's responsibility.

The default routing key is empty and the default binding is `#`. Unroutable
messages are logged and return success after broker confirmation unless
`WithErrorOnUnroutable` is supplied. `ErrUnknown` means the outcome is uncertain;
reuse the returned message ID with `WithMessageID` when retrying. Confirmation
does not mean handlers have completed, nor prove every expected group is bound.
The application owns reliability between its database transaction and publication.

Successful handler return acknowledges the delivery. Failures retry after 1s,
10s, and 60s by default; `WithRetries` overrides that schedule (no arguments
means no retries). Permanent errors, invalid payloads, and unknown events go to
the group's `.dead` queue. Transfers are confirmed before acknowledging the
original; retry queues use quorum at-least-once dead lettering back to that group.
Messages can repeat and ordering is not guaranteed. Business handlers should
implement idempotency using the group and message ID or a business identifier.

`Subscriber.Replay(ctx, subscriptionID, message)` sends a repaired dead-letter
message only to the queue identified by its event ID and the subscription ID,
preserves its ID, and resets the retry budget. Only
acknowledge the original dead-letter delivery after replay succeeds. Malformed
messages must be repaired before replay. Replay requires a locally registered
group and event and bypasses topic filtering.

Each instance defaults to one worker and prefetch 16. `WithConcurrency` changes
both limits. `Subscriber.Stop` drains handlers until its context deadline or
`WithShutdownTimeout` (default 30s), then closes consumer channels
to release unacknowledged deliveries. Offline queues retain messages; new subscriptions do
not receive historical events.

This topology replaces the former shared event exchange and project-based
queue identities. Existing queues and bindings are never deleted automatically.
Migrate existing subscriptions explicitly and drain their backlog before removing
old resources. Binding removal and incompatible queue changes also require an
explicit migration. Adding a different event under an existing subscription ID
creates a separate queue rather than binding to the original event's queue.

When migrating from the previous interface, move `WithNamespace` from `New` to
both module constructors, move `WithPublishTimeout` to `NewPublisher`, replace
`WithRuntimeMiddleware` with `WithSubscriberMiddleware` on `NewSubscriber`, and
move `WithShutdownTimeout` there as well. Wrap constructor event lists with
`WithEvents`. Replace `Runtime.Start/Stop` with the separate Publisher and
Subscriber Start/Stop calls, or register both upper-level objects with Kratos.
Read State/LastError from the object whose readiness matters. These lifecycle
changes preserve the existing event exchanges and event/subscription queue names.
