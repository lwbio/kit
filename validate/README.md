# kit/validate

Validate inbound protobuf messages with Protovalidate before the business handler runs.

## Register with Kratos

Import `github.com/lwbio/kit/validate` and alias the Kratos v3 transports
`github.com/go-kratos/kratos/v3/transport/grpc` and
`github.com/go-kratos/kratos/v3/transport/http` as `kgrpc` and `khttp`.

```go
func servers() (*khttp.Server, *kgrpc.Server) {
    check := validate.Validator()
    return khttp.NewServer(khttp.Middleware(check)),
        kgrpc.NewServer(
            kgrpc.Middleware(check),
            kgrpc.StreamInterceptor(validate.StreamInterceptor()),
        )
}
```

The validator compiles registered RPC input schemas once during initialization.
It calls `aip.CheckRules` for each RPC input to precompile filter, ordering and
update mask declarations. Invalid schemas panic at construction. Handlers use
[the AIP parsers](../aip/README.md#parse-a-request) to validate list values. The stream interceptor validates each
received message. Outbound events bypass it.

For partial updates, the middleware validates selected resource fields using
[the AIP update mask](../aip/README.md#resolve-an-update-mask).

Import `buf/validate/validate.proto` and set `(buf.validate.field).ignore = IGNORE_ALWAYS`
to skip a field and its nested validation. When a downstream RPC handles an update,
apply this option to both the resource and its `update_mask` to skip local mask
resolution. See the [fixture](../internal/testpb/fixture.proto)
and [validation tests](validate_test.go) for full request definitions and cases.
