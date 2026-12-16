# kit/validate

Validate inbound protobuf messages with Protovalidate and apply update masks
before the business handler runs.

## Run the example

Submit an explicit false value through the validation middleware, then select an oversized title and observe the validation error.

From the repository root, run the [example](examples/update/main.go) with the following command.

```sh
go run ./validate/examples/update
```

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
Invalid schemas panic at construction. The stream interceptor validates each
received message. Outbound events bypass it.

## Validate a partial update

Import the [kit extensions](validate.proto) alongside the standard field mask
and Protovalidate definitions. The annotation names the resource field in the
request and the mutable paths inside that resource.

```proto
import "buf/validate/validate.proto";
import "google/protobuf/field_mask.proto";
import "validate/validate.proto";

message Item {
  string title = 1 [(buf.validate.field).string.max_len = 20];
  bool completed = 2;
}

message UpdateItemRequest {
  Item item = 1;
  google.protobuf.FieldMask update_mask = 2 [(validate.v1.fieldmask) = {
    object: "item"
    rules: ["title", "completed"]
  }];
}
```

Use `validate.UpdatePaths` in the handler to resolve the same paths used
during validation. Here `pb` is your generated package and `fieldmaskpb` is
`google.golang.org/protobuf/types/known/fieldmaskpb`.

```go
func selectedPaths() ([]string, error) {
    return validate.UpdatePaths(&pb.UpdateItemRequest{
        Item:       &pb.Item{Completed: false},
        UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"completed"}},
    })
}
```

The result contains `completed` even though the value is false. Apply only
the selected paths, for example with [GORM updates](../aip/gormquery/README.md#explicit-updates).

| Mask | Effective paths |
| --- | --- |
| Omitted | Populated mutable fields, using protobuf presence |
| Present with no paths | Empty selection, skip the write |
| Single `*` | All declared mutable paths |
| Explicit paths | Sorted, deduplicated selection. Output-only paths are skipped. Unknown or disallowed mutable paths fail. |

Use `(validate.v1.delegated) = true` on a field only when a downstream RPC
owns its validation. See the [fixture](../internal/testpb/fixture.proto)
and [validation tests](validate_test.go) for full request definitions and cases.
