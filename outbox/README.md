# kit/outbox

The outbox stores delivery tasks in the same [database transaction](../transaction/README.md)
as the business change. A relay delivers committed tasks and retries failures.

## Run the orders example

Run `make examples` for the full suite or start just MySQL and RabbitMQ
from the repository root and run the [orders demo](examples/kratosoutbox/README.md).

```sh
docker compose -f compose.examples.yaml up -d --wait mysql rabbitmq
go run ./outbox/examples/kratosoutbox
```

The demo checks that replaying an order leaves a single reservation and
both outbox tasks complete. Run `make examples-down` when finished to remove
the shared example containers and their data.

## Choosing between direct gRPC, gRPC Outbox and Pubsub Outbox

Does the caller need the result to proceed? If the work can wait until
commit, decide who owns the next step.

| Caller’s intent | Use | Order example |
| --- | --- | --- |
| I need the answer now. | Direct gRPC | Call `inventory.GetStock(ctx, req)` to display availability. |
| I need a specific service to perform a command after commit. | [gRPC Outbox](../grpcclient/README.md#transactional-grpc) | Call `inventoryOutbox.ReserveStock(ctx, req)` to ask inventory to reserve stock. |
| I want to announce a fact. Each subscriber decides how to react. | [Pubsub Outbox](../pubsub/README.md#transactional-publication) | Call `publisher.Append(ctx, pb.Event_EVENT_ORDER_CREATED, event)` so audit, search and reporting can react independently. |

Use `publisher.Publish` for immediate event publication. It bypasses the
outbox, so rolling back a database transaction cannot retract the event.

In the [orders and inventory example](examples/kratosoutbox/README.md), one
local transaction saves the order and stages both `ReserveStock` and
`OrderCreated`. The two deliveries can happen in either order. A subscriber
can receive `OrderCreated` while inventory is still pending. If shipping
requires a reservation, wait for explicit confirmation from inventory.

**A successful commit makes the tasks durable.** The gRPC relay marks a
command delivered when the RPC succeeds. The AMQP relay uses broker
confirmation and the configured routing policy. It does not wait for
subscriber handlers. Both paths can redeliver, so make handlers idempotent
and plan how to handle permanent failures.

## Schema

Run `outbox.Migrate(ctx, tx)` during deployment to create `outbox_messages`.
Use a [transaction manager](../transaction/README.md) backed by the same database
as the business writes. See the [publisher example](../pubsub/README.md#transactional-publication)
for migration and append calls.

## Custom transports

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

## Delivery and retention

The default relay claims up to two messages with two workers. Commit wakes
local workers immediately. A 30-second scan covers external writes and missed
wakeups. Each attempt has a 10-second delivery timeout and 60-second lease.
Expired leases allow redelivery, so consumers should deduplicate by message ID.
Infrastructure errors preserve the failure budget. Other retryable failures
back off from 10 seconds to 10 minutes with jitter. The tenth failure or a
permanent error moves the task to dead. Requeue resets its failure budget.
Every six hours cleanup removes up to 100 delivered messages older than
**30 days** per route. Configure retention with `outbox.WithRetention`.
