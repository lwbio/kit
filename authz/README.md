# RPC method contracts

Keep the public import `authz/options.proto` and extensions in `kit.authz.v1`.
Compile only services registered by the receiving process.

```go
contract, err := authz.Compile(serviceDescriptor)
if err != nil {
    return err
}
method, err := contract.Lookup(fullMethod)
if err != nil {
    return err
}
version := method.Version()
```

An explicit method requirement overrides the service default. Permissions imply a
user. A permission combined with an explicit false requirement is invalid.
Machine methods still require peer authentication and a local ACL entry.
LookupLinked is for reflection across registered descriptors, including Outbox
validation. It never grants access to a method.

The package contains no user directory, service accounts, policy engine or
online decision client. See [workload](../workload/README.md) for enforcement.
