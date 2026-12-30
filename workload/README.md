# Service authentication and local authorization

Compile [method declarations](../authz/README.md) once per receiver. Bind a
certificate URI to a service ID in the workload file. Grant exact method names
in the receiving application's ACL. Unknown services and missing grants fail closed.

```yaml
expires: 2030-01-01T00:00:00Z
services:
  spiffe://example.test/worker: worker
  spiffe://example.test/inventory: inventory
revoked: []
```

```yaml
allow:
  worker: [/inventory.v1.Stock/GetStock]
```

Use a hexadecimal string for each revoked leaf serial. Uppercase and leading
zeroes are normalized. A serial is blocked across all trusted issuers.
Reload runs every five seconds. Invalid replacements leave the last accepted
policy active until expiry. Rotate the CA and leaf certificate by restarting
the application. Distribute ACL and certificate policy files separately.

```go
rt, stop, err := workload.New(ctx, "inventory", path, contract, nil)
if err != nil {
    return err
}
defer stop()
server := grpc.NewServer(
    grpc.Creds(credentials.NewTLS(rt.TLS)),
    grpc.UnaryInterceptor(rt.Server.Unary),
    grpc.StreamInterceptor(rt.Server.Stream),
)
```

For an existing TLS listener use NewServer and WatchACL. For user RPCs supply a
UserVerifier. The verifier receives a verified workload, sanitized metadata and
opaque user evidence. Streams revalidate the original identities on send, receive
and idle checks. A missing verifier prevents startup for user methods.

Use grpcclient.WithWorkload(runtime, target, targetContract, users) to connect.
Outbound loads an outbound-only runtime. When a user verifier needs a machine
connection, first call Outbound, create the connection and verifier, then call
rt.Bind(ctx, contract, verifier) once. Stop the returned watcher on shutdown. The config keys are ca, certificate,
key, workloads, acl and targets. Each target maps to address and servername.
The client verifies the configured destination before each call. An optional
UserCredentials implementation receives the verified target. Calling a machine
method requires no user evidence. Do not send cookies, bearer service credentials
or caller-controlled identity headers. Audit snapshots belong in actor and
actor/pubsub. They have no authority to establish a caller or user identity.
