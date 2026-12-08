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

Set the application's version at build time:

```sh
go build -ldflags "-X github.com/lwbio/kit/project.Version=v1.2.3" ./cmd/server
```

To work on the library, install the Go version in `go.mod` and Buf. Run
`make generate` to regenerate bindings and the internal test fixture, then
`make test`. The pubsub broker test runs when `PUBSUB_TEST_AMQP_URL` points to
a disposable RabbitMQ instance. The Redis middleware integration cases in
`idem` run when `TEST_REDIS_ADDR` points to a disposable Redis instance.
