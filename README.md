# Kratos Kit

Shared Go packages for building [Kratos v3](https://github.com/go-kratos/kratos)
services. Import packages under `github.com/lwbio/kit`.

## Packages

| Package | Purpose |
| --- | --- |
| [aip](aip/README.md), [aip/gormquery](aip/README.md#gorm-queries), [resourcename](resourcename/README.md) | List queries, update masks, cursor pagination and resource name generation |
| [aip/filtering](aip/README.md#in-memory-filtering), [aip.NewPager](aip/README.md#pagination) | In-memory predicates and query-bound page tokens |
| [auth](auth/README.md) | User sessions, service authentication and audit actors |
| [authz](authz/README.md) | Access declarations, user permissions and service ACLs |
| [grpcclient](grpcclient/README.md), [stream](stream/README.md) | Shared gRPC connections, transactional RPCs and streaming |
| [idem](idem/README.md) | Request idempotency and replay with Redis or SQL |
| [outbox](outbox/README.md) | Durable delivery, retries and custom transports |
| [project](project/README.md) | Application identity for service registration and telemetry |
| [pubsub](pubsub/README.md) | RabbitMQ publishing and subscriptions |
| [worker](worker/README.md) | Background tasks with optional Redis coordination |
| [transaction](transaction/README.md) | SQL, GORM and Ent transaction adapters |
| [validate](validate/README.md) | Protobuf request validation |

## Examples

Run `make examples-local` for seven Go-only demonstrations. Run `make examples`
for all fourteen example runs, including seven that use [Docker Compose](compose.examples.yaml).
The latter starts dedicated MySQL, Redis and RabbitMQ containers on loopback
ports 18306, 18379 and 18672. Run `make examples-down` to remove these containers
and their disposable data volumes afterward. Each package guide includes an individual command.

The suite includes [streaming storage transfers](grpcclient/README.md#run-the-storage-example)
and [orders with two outbox transports](outbox/examples/kratosoutbox/README.md).
The interactive [Casdoor demo](auth/examples/casdoor/README.md) runs separately.

## Development

Go packages, the resource name generator, and shared Proto sources are versioned
together. When generating a consumer API, read `authz/options.proto`, `aip/aip.proto`,
and `pubsub/pubsub.proto` from the same module version
used at runtime. The source import paths are relative to the module root.

To work on the library, install the Go version in `go.mod` and Buf. Run
`make generate` to regenerate bindings and the internal test fixture, then
`make test`. Generation runs `make proto-deps` to stage Kratos error annotations
from the selected Go module in `.proto-deps/`. Run that target first when using
Buf directly after checkout or after upgrading Kratos.
