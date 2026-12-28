# kit/grpcclient

Use a shared client for direct RPCs and [outbox delivery](../outbox/README.md).
The [storage example](examples/storage/example.go) shows streaming calls.
The [orders example](../outbox/examples/kratosoutbox/README.md) combines a deferred
inventory command with event publication.

## Run the storage example

From the repository root, run the standalone example or include it with
`make examples-local`.

```sh
go run ./grpcclient/examples/storage
```

The [runner](examples/storage/main.go) starts an in-memory gRPC service on
an ephemeral loopback port. The [client](examples/storage/example.go) reuses
one connection to upload and download a 600,000-byte report and an empty file.
It sends metadata first, then chunks of at most 256 KiB. The runner compares
the downloaded bytes with each original and shuts down the server.

## Connections and direct calls

Register the shared client once with `kratos.Server(api, client)`. Use
`pb.NewInventoryServiceClient(client)` for immediate calls. Direct unary calls
default to 3 seconds, streams use the caller's context, and the outbox owns
the delivery deadline. TLS is on by default. Use `WithInsecure()` for local
plaintext or `WithConn(conn)` to borrow a connection. Both direct endpoints
and borrowed connections accept an omitted or empty service name. For Kratos
discovery, pair `WithDiscovery(registry)` with `WithServiceName("inventory")`
instead of an endpoint. Stop drains calls and closes only owned connections.
Owned clients default to round_robin and disable configured gRPC retries.
Borrowed connections retain their interceptors and retry policy.

## Transactional gRPC

The `kit.grpcclient.v1.outbox` method option uses field 52001. Projects upgrading
from field 50001 must regenerate their protobuf descriptors and outbox clients
with the updated `grpcclient/options.proto`. Field 50001 conflicts with
`protomcp.v1.tool`. The RPC request and response wire formats are unchanged.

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

Initialize `tx` with a [transaction adapter](../transaction/README.md) and
run `outbox.Migrate(ctx, tx)` before accepting commands.
Configure `WithOutboxPolicy(policy)` on every gRPC outbox writer and relay.
The injected `OutboxPolicy` implements `ValidateMethod(method string) error`
using the receiver contract. Missing policies fail construction. A rejected
method fails before enqueue and produces a permanent `OUTBOX_POLICY_DENIED`
on delivery. Removing the outbox annotation also prevents delivery.
The inventory example limits the policy to the ReserveStock RPC.

```go
client, err := grpcclient.New(
    grpcclient.WithDestinationName("inventory"),
    grpcclient.WithEndpoint("inventory.example.com:443"),
    grpcclient.WithOutboxPolicy(policy),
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

The call above returns a task ID and an append error. Only the outer commit
makes the task durable. The relay discards the RPC response.

Append copies the request, fills a missing request_id with a UUIDv7 and runs Protovalidate.
Explicit IDs must be hyphenated UUIDv7 values. Drain old UUIDv4 tasks before upgrading receivers.
Each call needs its own ID, unique across the table. Retries reuse the same
ID. Multiple calls in one transaction can share an OpenTelemetry trace.
The default body limit is 1 MiB. Adjust it with `outbox.WithMaxBodyBytes`
and check the receiver's size limit too.

## Metadata and authentication

Delegated calls requiring a user must run synchronously. The outbox rejects
these methods and reserves the `x-user-authorization` metadata key.
Link generated RPC descriptors in both the writer and the relay. A standalone
relay can use a blank import of the generated business package. Missing
descriptors produce an infrastructure error (`MISSING_DESCRIPTOR`) before
network I/O. A linked delegated method produces a permanent error
(`DELEGATION_REQUIRED`), including tasks written before a policy change.

Use `grpcclient.WithForwardMetadata("x-tenant")` to persist selected values.
Explicit `grpcclient.WithMetadata(md)` overrides outgoing, incoming and Kratos
request headers in that order. Authorization, cookies and trace headers are
reserved. Use `WithServiceName` and `WithAuth(auth.Client(source))` for TLS service
credentials and context extraction of the [audit actor](../auth/api/v1/actor.proto).
The `x-actor` value is unpadded Base64URL over Protobuf. Use the same wire
format on all publishers, consumers and relays. Configure them
on both writer and relay. Alternatively supply `WithPerRPCCredentials` alone.
`WithMiddleware` applies to direct unary calls. `WithDeliveryMiddleware`
receives serialized request bytes during delivery.

## Routing and retries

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
