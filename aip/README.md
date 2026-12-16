# kit/aip

Parse a protobuf list request once at the service boundary. Pass the resulting
filter, ordering and cursor to a repository. The parser has no transport or
database dependency.

## Run the example

Parse a list request, cap the requested page size at 100 and reject an unsupported sort field.

From the repository root, run the [example](examples/list/main.go) with the following command.

```sh
go run ./aip/examples/list
```

## Declare a list policy

Import [aip/list.proto](list.proto) and annotate both string fields. Each
annotation names a registered protobuf message and the paths this endpoint
exposes. The two sets can differ. This excerpt assumes an existing
`kit.testing.v1.Item` with a string title and a boolean completed field.

```proto
import "aip/list.proto";

message ListItemsRequest {
  int32 page_size = 1;
  string page_token = 2;
  string filter = 3 [(aip.v1.filtering) = {
    resource: "kit.testing.v1.Item"
    fields: ["title", "completed"]
  }];
  string order_by = 4 [(aip.v1.ordering) = {
    resource: "kit.testing.v1.Item"
    fields: ["title"]
  }];
  string parent = 5;
}
```

## Parse a request

Import `github.com/lwbio/kit/aip` and alias your generated package as `pb`.
The [fixture](../internal/testpb/fixture.proto) supplies these types for
examples inside this repository. Applications generate their own bindings.

```go
func parseItems() (*aip.List, error) {
    return aip.Parse(&pb.ListItemsRequest{
        Parent:   "projects/demo",
        Filter:   `title = "pump"`,
        OrderBy:  "title desc",
        PageSize: 25,
    })
}
```

Invalid request arguments return `INVALID_LIST_ARGUMENT`. Invalid declarations
such as an unknown resource return `INVALID_LIST_RULES`. The parser checks the
public policy. A storage adapter can further restrict supported expressions.
Apply authorization and parent scope separately on every request.

Treat the result as read-only. Pass it directly or attach it with
`ctx = aip.NewContext(ctx, list)`. `aip.FromContext(ctx)` only retrieves a
previously attached result.

- [GORM queries](gormquery/README.md) execute the filter and return the next boundary.
- [In-memory filtering](filtering/README.md) matches records against a checked expression.
- [Pagination](pagination/README.md) explains how to encode the next token for a custom store.
