# Kratos Kit

Shared Go packages for Kratos v3 services. Use the package paths under
`github.com/lwbio/kit`.

| Packages | Purpose |
| --- | --- |
| `aip`, `aip/gormquery`, `resourcename` | List parsing, cursor queries, and resource name generation |
| `validate`, `idem` | Protobuf validation and request idempotency |
| `auth` | Bearer JWT verification and request identity |
| `pubsub`, `scheduler` | RabbitMQ events and distributed scheduled jobs |
| `grpcclient`, `stream` | Direct gRPC, transactional unary calls and streams |
| `transaction`, `outbox` | Shared SQL transactions and durable background delivery |
| `project` | Application identity and build version |
| [`grpcclient/examples/storage`](grpcclient/examples/storage/example.go) | Streaming upload and download with a shared gRPC client and an external storage service |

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


## Authentication

Create one verifier per issuer and API audience. Import
`github.com/lwbio/kit/auth` and the Kratos gRPC and HTTP transports.

```go
verifier, err := auth.NewVerifier(auth.Config{
    Issuer:   issuer,
    Audience: apiAudience,
    JWKSURL:  jwksURL,
})
if err != nil {
    return err
}
authenticate := verifier.Server("/grpc.health.v1.Health/Check")
grpcServer := grpc.NewServer(grpc.Middleware(authenticate))
httpServer := http.NewServer(http.Middleware(authenticate))
```

Pass exact public operation names to `Server`. Public operations skip identity
injection. In protected handlers, use `id, ok := auth.FromContext(ctx)` and
read `id.UserID` when `ok` is true. This registration covers unary RPCs and
Kratos HTTP handlers that invoke the middleware chain.

For a trusted downstream that accepts the same access token, register
`grpcclient.WithMiddleware(auth.Client())` on a kit client. With the Kratos
gRPC transport, use these options directly:

```go
conn, err := grpc.NewClient(ctx,
    grpc.WithEndpoint(endpoint),
    grpc.WithTLSConfig(tlsConfig),
    grpc.WithMiddleware(auth.Client()),
    grpc.WithStreamInterceptor(auth.StreamClientInterceptor()),
)
```

Pass the handler's context to each RPC. The client forwards only the bearer
token verified by `Server`. Public and background calls without a verified
identity get no automatic credentials. Explicit outgoing authorization
metadata takes precedence. Register `Client` after any middleware that sets
authorization headers. Avoid combining it with per-RPC credentials that
also add authorization. The optional stream interceptor sends the token
when opening a stream. The receiving service must verify it separately.

Use an audience exclusive to API access tokens. The verifier checks RS256,
`kid`, `iss`, `aud`, `exp`, nonempty `sub` (the user ID), and optional
`nbf` and `iat` with zero clock skew. It does not distinguish token types
sharing these claims. Configure a trusted HTTPS JWKS URL (HTTP is allowed on
loopback). Keys are cached for five minutes. Rotate with a new key ID.
Unknown IDs trigger an early refresh subject to a 30-second cooldown.

### Event actors

See [RunAuthenticatedOrders and RunOrderAudit](examples/kratosoutbox/example.go)
for a complete publisher and subscriber pair using the transactional outbox.

Register the two options independently on the publisher and subscriber:

```go
pubsub.WithPublisherMiddleware(auth.Publisher())
pubsub.WithSubscriberMiddleware(auth.Subscriber())
```

Pass the handler context to `Publish` or `Append`. Both run the publisher
middleware in registration order before sending or staging the event.
Each middleware receives writable headers and calls `next(ctx, publication)`
once or returns an error to abort. The outbox relay reuses stored headers.

`auth.ActorFromContext(ctx)` returns the authenticated initiator on HTTP
and unary gRPC requests. On messages it reads the actor restored from
`x-user-id`. Follow-up events retain that ID across retries and dead-letter
replay. Missing or malformed IDs yield no actor. The auth publisher copies
only the ID. Treat the message actor as unverified audit metadata. It grants
no permissions and supplies no credentials for downstream RPCs.

## Choosing between direct gRPC, gRPC Outbox and Pubsub Outbox

Does the caller need the result to proceed? If the work can wait until
commit, decide who owns the next step.

| Caller’s intent | Use | Order example |
| --- | --- | --- |
| I need the answer now. | Direct gRPC | Call `inventory.GetStock(ctx, req)` to display availability. |
| I need a specific service to perform a command after commit. | [gRPC Outbox](#transactional-grpc) | Call `inventoryOutbox.ReserveStock(ctx, req)` to ask inventory to reserve stock. |
| I want to announce a fact. Each subscriber decides how to react. | [Pubsub Outbox](#pubsub) | Call `publisher.Append(ctx, pb.Event_EVENT_ORDER_CREATED, event)` so audit, search and reporting can react independently. |

Use `publisher.Publish` for immediate event publication. It bypasses the
outbox, so rolling back a database transaction cannot retract the event.

In the [orders and inventory example](#orders-and-inventory-example), one
local transaction saves the order and stages both `ReserveStock` and
`OrderCreated`. The two deliveries can happen in either order. A subscriber
can receive `OrderCreated` while inventory is still pending. If shipping
requires a reservation, wait for explicit confirmation from inventory.

**A successful commit makes the tasks durable.** The gRPC relay marks a
command delivered when the RPC succeeds. The AMQP relay uses broker
confirmation and the configured routing policy. It does not wait for
subscriber handlers. Both paths can redeliver, so make handlers idempotent
and plan how to handle permanent failures.

## Pubsub

Each event owns a durable topic exchange. Each event/subscription pair owns one
durable quorum queue, named from the namespace and a hash of the final event ID
and subscription ID. Replicas of the same event subscription compete for that
queue. Different subscriptions each receive a copy. The namespace defaults to
empty; there is no project component.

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
no public Start/Stop and is not a Kratos transport.Server. Its options are `WithPublishConcurrency` (default 2),
`WithTracing`, `WithLogger`, and `WithMeterProvider`; these configure resources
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

Publisher and Subscriber each implement Kratos `transport.Server`, with their
own `Start`, `Stop`, `State`, and `LastError`. Starting one never starts another.
Publisher.Start waits for initial declarations in direct mode. With Outbox
enabled, it starts the connection in the background. Check `Publisher.State()`
for `Ready` before relying on predeclared exchanges. Subscriber.Start waits for
its own bindings and consumers.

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

Each instance defaults to one worker and prefetch 4. `WithConcurrency` changes
both limits. `Subscriber.Stop` drains handlers until its context deadline or
`WithShutdownTimeout` (default 15s), then closes consumer channels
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

## Transactions and Outbox

Use the adapter for the application's existing pool. All three implement
`transaction.Manager` for MySQL 8 and PostgreSQL. The business interface
`transaction.Transaction` only requires `ExecTx`.

| Adapter import | Constructor | Repository access |
| --- | --- | --- |
| `github.com/lwbio/kit/transaction/gorm` | `gormtx.New(db)` | `tx.DB(ctx)` |
| `github.com/lwbio/kit/transaction/ent` | `enttx.New(pool, transaction.PostgreSQL, client, client.BeginTx)` | `tx.Client(ctx)` |
| `github.com/lwbio/kit/transaction/sql` | `sqltx.New(pool, transaction.MySQL)` | `tx.ExecContext(ctx, ...)` and `tx.QueryContext(ctx, ...)` |

Generate Ent with `--feature sql/execquery` and supply the pool backing the
client. Pass the callback context to each repository. Outbox accepts
`transaction.Database` and executes SQL inside that scope. Calling ExecContext
or QueryContext outside an active transaction returns `ErrTransactionRequired`.
`idem.ExecTransaction` uses the full Manager to open and commit its own scope.
Nested calls on one
manager reuse the transaction. A nested error marks it for rollback even when
the caller ignores the error. A foreign or expired transaction is rejected.
`transaction.AfterCommit` runs callbacks after the outer commit. Use
`transaction.WithReadOnly()` and `transaction.WithIsolation(level)` on ExecTx.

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

return tx.ExecTx(ctx, func(ctx context.Context) error {
    if err := tx.DB(ctx).Create(todo).Error; err != nil { return err }
    _, err := publisher.Append(ctx, created, event,
        pubsub.WithRoutingKey("tenant.example"), pubsub.WithErrorOnUnroutable())
    return err
})
```

The [Kratos example](examples/kratosoutbox/example.go) embeds
`*gormtx.Manager` in Data and uses `idem.ExecTransaction` at the outermost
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

### Transactional gRPC

Use a normal generated client when the caller needs the reply. For a command
that can run after commit, opt in on the method in your service definition.

```proto
import "grpcclient/options.proto";
import "google/protobuf/empty.proto";

message ReserveStockRequest {
  string request_id = 1;
  string order_id = 2;
  string sku_id = 3;
  int32 quantity = 4;
}

service InventoryService {
  rpc ReserveStock(ReserveStockRequest) returns (google.protobuf.Empty) {
    option (kit.grpcclient.v1.outbox) = true;
  }
}
```

Run `make install-grpc-outbox` in this checkout. Put the Go binary directory
on PATH and make the kit module root available for proto imports. Add this
entry to the Buf v2 plugins list alongside `protoc-gen-go` and
`protoc-gen-go-grpc`, matching their output paths.

```yaml
  - local: protoc-gen-go-grpc-outbox
    out: .
    opt: paths=source_relative
```

The plugin generates `*_grpc_outbox.pb.go` for annotated unary methods. Each
request needs a singular string `request_id` outside a oneof. The generated
code uses the full method constants from the regular gRPC bindings.

```go
client, err := grpcclient.New(
    grpcclient.WithDestinationName("inventory"),
    grpcclient.WithEndpoint("inventory.example.com:443"),
    grpcclient.WithOutbox(tx),
)
if err != nil { return err }
stock := pb.NewInventoryServiceOutboxClient(client)

return tx.ExecTx(ctx, func(ctx context.Context) error {
    if err := tx.DB(ctx).Create(order).Error; err != nil { return err }
    _, err := stock.ReserveStock(ctx, &pb.ReserveStockRequest{
        OrderId: order.ID, SkuId: order.SKU, Quantity: order.Quantity,
    })
    return err
})
```

Register the shared client once with `kratos.Server(api, client)`. The call
above returns a task ID and an append error. Only the outer commit makes the
task durable. The relay discards the RPC response. Use
`pb.NewInventoryServiceClient(client)` for immediate calls. Direct unary calls
default to 3 seconds, streams use the caller's context, and the outbox owns
the delivery deadline. TLS is on by default. Use `WithInsecure()` for local
plaintext or `WithConn(conn)` to borrow a connection. Both direct endpoints
and borrowed connections accept an omitted or empty service name. For Kratos
discovery, pair `WithDiscovery(registry)` with `WithServiceName("inventory")`
instead of an endpoint. Stop drains calls and closes only owned connections.
Owned clients default to round_robin and disable configured gRPC retries.
Borrowed connections retain their interceptors and retry policy.

Append copies the request, fills a missing UUIDv4 and runs Protovalidate.
Each call needs its own ID, unique across the table. Retries reuse the same
ID. Multiple calls in one transaction can share an OpenTelemetry trace.
The default body limit is 1 MiB. Adjust it with `outbox.WithMaxBodyBytes`
and check the receiver's size limit too.

Use `grpcclient.WithForwardMetadata("x-tenant")` to persist selected values.
Explicit `grpcclient.WithMetadata(md)` overrides outgoing, incoming and Kratos
request headers in that order. Authorization, cookies and trace headers are
reserved. Supply fresh service credentials with `WithPerRPCCredentials`.
`WithMiddleware` applies to direct unary calls. `WithDeliveryMiddleware`
receives serialized request bytes during delivery.

The `grpc` route uses `WithDestinationName` when set, then `WithServiceName`,
then `default`. When multiple gRPC targets share one table, give each a
distinct, stable destination so workers only claim their own tasks. For
separate deployments, use `outbox.WithWriteOnly()` without an endpoint on
the writer and `outbox.WithRelayOnly()` with an endpoint on the worker.
Use the same database and route. The worker needs no application protobuf
bindings. Keep old RPC methods compatible until their queued calls drain.

Unavailable endpoints pause claims or retry without spending the failure
budget. InvalidArgument and AlreadyExists are permanent by default.
DeadlineExceeded consumes a retry. Customize with `WithErrorClassifier`
and return `DeliveryDefault` for unhandled cases. Inspect dead tasks and use
`client.Requeue(ctx, id)` after correcting the cause.

#### Orders and inventory example

[RunOrders and RunInventory](examples/kratosoutbox/example.go) start separate
Kratos services. Run `idem.Migrate` on each database and `outbox.Migrate`
on the orders database. Create the business tables on their respective
databases and seed the inventory row.

```sql
-- Orders
CREATE TABLE orders (id VARCHAR(64) PRIMARY KEY, sku_id VARCHAR(64), quantity INT);
-- Inventory
CREATE TABLE inventory (sku_id VARCHAR(64) PRIMARY KEY, quantity INT);
INSERT INTO inventory VALUES ('sku-1', 10);
```

Start the inventory service on 127.0.0.1:9001 and pass that address to
RunOrders. To include the initiating user, start `RunAuthenticatedOrders`
instead with an additional `auth.Config{Issuer: issuer, Audience: apiAudience,
JWKSURL: jwksURL}` argument. Send `authorization: Bearer <access-token>` as
gRPC metadata on CreateOrder. Use loopback or a trusted TLS proxy.

After the publisher declares the OrderCreatedEvent exchange, start
`RunOrderAudit(ctx, rabbitURL)` in another process using the same broker.
It binds `orders.created` and logs `order_id` plus `actor_user_id` when present.
The example retries unroutable
events. Call CreateOrder with a UUIDv4 request_id, a new order_id, sku_id
`sku-1` and quantity 3. Repeating the same request leaves 7 units in stock.

The order, event and RPC task commit together. The two deliveries run
independently and may arrive in either order. An accepted order can still
fail inventory reservation. The example leaves business compensation to
the application. The inventory service commits its idempotency record with
the stock update so a lost reply can safely trigger a replay. SQL and Redis
idempotency default to 30 days. Use `idem.WithRetention` for SQL and
`idem.WithRedisRetention` for Redis. Keep the replay window long enough
for manual recovery as well as automated retries.

### Custom transports

```go
route := outbox.Route{Transport: "webhook", Destination: "billing"}
box, err := outbox.New(tx, route, transport, outbox.WithConcurrency(2))
if err != nil { return err }
```

Supply a transport implementing `Deliver(context.Context, outbox.Message) error`.
An optional `Ready() bool` pauses claims during outages. Register the box
as a Kratos server or call Start and Stop directly. Append inside ExecTx.
Each task has a unique message ID, generated when omitted. Retries reuse it.
A valid OpenTelemetry trace is persisted and restored for every delivery
attempt. AMQP maps the trace ID to CorrelationId.

The default relay claims up to two messages with two workers. Commit wakes
local workers immediately. A 30-second scan covers external writes and missed
wakeups. Each attempt has a 10-second delivery timeout and 60-second lease.
Expired leases allow redelivery, so consumers should deduplicate by message ID.
Infrastructure errors preserve the failure budget. Other retryable failures
back off from 10 seconds to 10 minutes with jitter. The tenth failure or a
permanent error moves the task to dead. Requeue resets its failure budget.
Every six hours cleanup removes up to 100 delivered messages older than
**30 days** per route. Configure retention with `outbox.WithRetention`.

Set `PUBSUB_TEST_MYSQL_DSN` (with `parseTime=true`) and `PUBSUB_TEST_AMQP_URL`
to disposable instances for `go test -race ./pubsub`.
