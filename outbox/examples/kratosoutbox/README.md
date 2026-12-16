# Orders and inventory

This example combines [transactional gRPC](../../../grpcclient/README.md#transactional-grpc),
[Pubsub](../../../pubsub/README.md#transactional-publication) and
[request idempotency](../../../idem/README.md).

## Run locally

Run `make examples` from the repository root or run this example on its own.

```sh
docker compose -f compose.examples.yaml up -d --wait mysql rabbitmq
go run ./outbox/examples/kratosoutbox
```

The [runner](main.go) prepares tables in the shared demo MySQL schema and
starts two loopback Kratos servers, both relays and an audit subscriber. It
sends the same request twice and waits up to 30 seconds for the audit event,
both delivery records and the stock update. A successful run prints

```text
CreateOrder calls=2 orders=1 delivered=2 audited=true remaining=7
```

Each run seeds 10 units for a fresh SKU and uses a unique order ID and outbox
destination. Use stable destinations for long-running deployments so workers
can resume pending work after restarts. Run one demo at a time because the
audit queue is shared. Run `make examples-down` to remove all module example
containers and their disposable data.

## Separate service deployment

The following setup applies when adapting the [service code](example.go)
to separate deployments. The local runner performs its own setup.

### Database setup

[RunOrders and RunInventory](example.go) start separate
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

### Run the services

Start the inventory service on 127.0.0.1:9001 and pass that address to
RunOrders for the local plaintext demo. For authenticated calls, use
`RunAuthenticatedOrders` with `auth.WithUserJWT(tokens)`, `auth.WithPolicySource(load)`
and `auth.WithOutbound(source)`. Grant the user `order.create`. Send the user access token as
Bearer metadata to CreateOrder. Point the inventory client at a trusted TLS
endpoint serving `RunAuthenticatedInventory`. Its service ACL must allow the
orders principal to invoke `kit.testing.v1.InventoryService`. Restrict the
example's plaintext listeners to the TLS proxies.

After the publisher declares the OrderCreatedEvent exchange, start
`RunOrderAudit(ctx, rabbitURL)` in another process using the same broker.
It binds `orders.created` and logs `order_id` and the structured actor fields when present.
The example retries unroutable events. Call CreateOrder with a UUIDv4 request_id, a new order_id, sku_id
`sku-1` and quantity 3. Repeating the same request leaves 7 units in stock.

## Delivery and replay

The order, event and RPC task commit together. The two deliveries run
independently and may arrive in either order. An accepted order can still
fail inventory reservation. The example leaves business compensation to
the application. The inventory service commits its idempotency record with
the stock update so a lost reply can safely trigger a replay. SQL and Redis
idempotency default to 30 days. Use `idem.WithRetention` for SQL and
`idem.WithRedisRetention` for Redis. Keep the replay window long enough
for manual recovery as well as automated retries.
