# kit/resourcename

Generate typed Go parsers and formatters for relative resource names using
`google.api.resource`, `google.api.resource_definition` and
`google.api.resource_reference`.

## Run the example

Format and parse a generated item name, then reject a path with an empty item segment.

From the repository root, run the [example](examples/items/main.go) with the following command.

```sh
go run ./resourcename/examples/items
```

## Declare a resource

Add these declarations to a proto file with a Go package and the Google API
annotations available to Buf.

```proto
import "google/api/resource.proto";

message Item {
  option (google.api.resource) = {
    type: "testing.kit.lwbio.com/Item"
    pattern: "projects/{project}/items/{item}"
    singular: "item"
    plural: "items"
  };
  string name = 1;
}

message GetItemRequest {
  string name = 1 [(google.api.resource_reference).type = "testing.kit.lwbio.com/Item"];
}
```

Use one pattern beginning with a literal. The resource kind must match the
message name. Give variables distinct lower snake case names without an
`_id` suffix. The generator rejects unsupported target definitions and
emits diagnostics for unsupported references.

## Generate bindings

In this checkout, run `make generate` from the root. Compare the
[fixture](../internal/testpb/fixture.proto) with its
[generated helpers](../internal/testpb/fixture_resource.pb.go).

In a consuming Go module that depends on kit, install the plugin at the
selected kit version and put the Go binary directory on PATH.

```sh
go install github.com/lwbio/kit/resourcename/cmd/protoc-gen-go-resourcename
```

Add this entry under `plugins` in your Buf v2 template alongside
`protoc-gen-go`. Match the Go plugin's output directory and path settings.
The [repository template](../buf.gen.resource.yaml) runs the plugin from source.

```yaml
  - local: protoc-gen-go-resourcename
    out: .
    strategy: all
    opt: paths=source_relative
```

## Parse and format

Alias the generated package as `pb`. For `projects/demo/items/pump`, this
function returns `demo` and `pump`.

```go
func itemKeys(req *pb.GetItemRequest) (string, string, error) {
    name, err := req.ParseNameResource()
    if err != nil {
        return "", "", err
    }
    return name.Project, name.Item, nil
}

func itemPath(project, item string) (string, error) {
    name := &pb.ItemName{Project: project, Item: item}
    if err := name.Validate(); err != nil {
        return "", err
    }
    return name.String(), nil
}
```

Use `pb.ParseItemName(value)` for a raw string. Parsing checks the path
structure. Check ID formats, existence and access separately. When building
a name from individual segments, call `Validate` before `String` because
formatting alone skips validation.
