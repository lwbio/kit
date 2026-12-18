# kit/aip

Resolve update masks and parse list requests at the service boundary.

The `filtering`, `ordering` and `fieldmask` annotations each require a resource
and a nonempty list of unique field paths. A nested path can only traverse
singular message fields. An update mask can select a whole repeated field or
map. Filtering and ordering exclude both types.

## Run the example

The [example](example/main.go) parses a list, resumes a cursor, matches items
in memory and validates a partial update. Run it from the repository root.

```sh
go run ./aip/example
```

To also exercise keyset pagination with duplicate titles, use the MySQL
service from [Compose](../compose.examples.yaml). The example uses a temporary
table on a single connection.

```sh
docker compose -f compose.examples.yaml up -d --wait mysql
go run ./aip/example -mysql
AIP_TEST_MYSQL_DSN='demo:demo@tcp(127.0.0.1:18306)/demo?parseTime=true' go test ./aip -run TestMySQLPageWalk -count=1
docker compose -f compose.examples.yaml stop mysql
```

## Compile request rules

Constructing [validate.Validator](../validate/README.md) checks the input
types of all RPCs in the global protobuf registry, including streaming RPCs
and services linked only as clients. An invalid declaration prevents startup.
To preflight a standalone request, call
`aip.CheckRules(req.ProtoReflect().Descriptor())` and handle its error.

Preflight follows nested messages, skips fields marked `IGNORE_ALWAYS` and
handles cycles. Each message descriptor gets one cached compilation result,
including errors. Standalone parsers populate the same cache on first use.
Handlers parse list values explicitly. The middleware resolves update masks
to select the fields that need validation.

## Declare a list policy

Import [aip/aip.proto](aip.proto) and annotate the string fields you expose. Each
annotation names a registered protobuf message and the paths this endpoint
exposes. The two sets can differ. This excerpt assumes an existing
`kit.testing.v1.Item` with a string title and a boolean completed field.

```proto
import "aip/aip.proto";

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

Omit `filter` or `order_by` when the endpoint does not support it. Both
annotations must name the same resource when used together. Once either
annotation is present, every active list field must have the expected name,
type and annotation. Declare the two pagination fields together or omit both.
An input without list annotations skips list preflight. Explicit list parsing
still rejects unannotated filter or order fields.

## Parse a request

Use `aip.NewPager[T]` for a paginated RPC. Choose the **domain result type**
as `T`. The service owns the page token. The repository receives an expression,
an order and an integer limit. The [example](example/main.go) uses the same
service with an in-memory repository and a [MySQL repository](example/mysql.go).

```go
type Item struct {
    ID        int64 `aip:"unique"`
    Title     string
    Completed bool
}

type Repository interface {
    List(context.Context, *expr.Expr, ordering.OrderBy, int) ([]*Item, error)
}

func listItems(ctx context.Context, repo Repository, req *pb.ListItemsRequest, projectID int64) ([]*Item, string, error) {
    pager, err := aip.NewPager[*Item](req)
    if err != nil {
        return nil, "", err
    }
    pager.Filter = filtering.And(
        pager.Filter,
        filtering.Eq("project_id", filtering.Int(projectID)),
    )
    items, err := repo.List(ctx, pager.Filter, pager.OrderBy, pager.Limit)
    if err != nil {
        return nil, "", err
    }
    return pager.Result(items)
}
```

Import `github.com/lwbio/kit/aip`, `github.com/lwbio/kit/aip/filtering`,
`go.einride.tech/aip/ordering` and alias
`google.golang.org/genproto/googleapis/api/expr/v1alpha1` as `expr`.
Here `pb` is your generated package. Derive `projectID` from an authorized
scope on every request.

For a non-paginated endpoint, use `aip.ParseFilter(req)` or
`aip.ParseOrderBy(req)` independently. Each checks its own input value.
The first returns a checked expression tree (`*expr.Expr`) or nil for an empty
filter. The second returns `ordering.OrderBy` without adding unique keys.
Explicitly requesting a missing or ignored capability is a configuration error.

## Pagination

Declare the fields that make the order unique, even for rows with identical
public sort values. Call `aip.CheckPager[*Item]()` at startup to check the
domain type and cache its metadata. This runs automatically on first use.
Request-specific sort fields are checked when creating the pager.

| Domain declaration | Meaning |
| --- | --- |
| `Title string` | Default snake_case name, here `title` |
| `aip:"unique"` | Append this field to the unique key |
| `aip:"id,unique"` | Map to `id` and include in the key |
| `aip:"create_time"` | Map a field such as `CreatedAt` to a query path |
| `aip:"-"` | Ignore this field |

Multiple unique fields form a composite key in declaration order. Generated
protobuf results use fields marked `(google.api.field_behavior) = IDENTIFIER`.
The application must ensure these values really are unique and sortable in
the repository. Include every sort value in the returned rows before calling
`Result`. Use non-null strings, signed or unsigned integers, booleans,
`time.Time`, `uuid.UUID` or protobuf timestamps. Use the same column names,
precision and comparison semantics throughout the query.

- The pager appends missing unique fields in the direction of the final
  requested field, defaulting to ascending. Internal keys need no public
  `ordering` annotation. With `title desc` and unique `id`, the effective
  order is `title DESC, id DESC`.
- The default page size is 20 and the maximum is 100. Negative sizes fail.
  The pager asks for one extra row. Pass `OrderBy` and `Limit` unchanged and
  supply all fetched rows to `Result` before mapping them to response messages.
- `Result` removes the lookahead row. If another page exists, it encodes the
  last visible row's sort values. An empty token ends pagination.
- Repeat the original query with the returned `page_token`. Only `page_size`
  and `page_token` may change. The fingerprint includes the request type,
  remaining request fields, effective order, sort value types and unique key.
  Filters added in service code are outside the fingerprint. Reapply the same
  conditions on every page with `filtering.And(pager.Filter, extra)`. Group
  alternatives inside `extra`. An outer OR can bypass the cursor and repeat
  earlier rows. Restart from page one when the business scope changes.

### Token policy

The [internal protocol](internal/token/token.proto) uses protobuf and URL-safe
Base64. Tokens are stateless. By default they are **unsigned, unencrypted and
non-expiring**. A client can read and modify sort values, including internal
identifiers. Keep sensitive data out of sort keys. Reapply authorization and
server-side filters on every page.

```go
pager, err := aip.NewPager[*Item](req,
    aip.WithSigningKey(sharedKey),
    aip.WithTokenTTL(24*time.Hour),
)
```

Use the same secret and policy across instances. With a signing key, the
pager verifies an HMAC-SHA256 signature before decoding the payload. Signing
leaves the values readable. Pair TTL with signing when expiry must resist
client changes. Each issued token gets its own lifetime. Encoding and decoding
both enforce a maximum of 64 sort values and 16,384 token characters.
Earlier JSON tokens are rejected. Restart pagination from the first page.

| Reason | HTTP | Meaning |
| --- | --- | --- |
| `INVALID_LIST_ARGUMENT` | 400 | Invalid client filter, order or page size |
| `INVALID_PAGE_TOKEN` | 400 | Malformed, changed, expired or mismatched token |
| `INVALID_LIST_RULES` | 500 | Invalid declarations, key mapping or options |
| `PAGE_TOKEN_ENCODING_FAILED` | 500 | Invalid boundary row or oversized token |

## In-memory filtering

Build server-side conditions with `filtering.Eq`, `Gt`, `Lt`, `And`, `Or` and
the other [expression helpers](filtering/expr.go). `And` and `Or` skip absent
expressions. Preserve the pager's complete expression when adding restrictions.

```go
predicate, err := filtering.Compile(pager.Filter, map[string]string{
    "project_id": "int", "id": "int", "title": "string", "completed": "bool",
})
```

Handle the error, then call `predicate.Matches` on each row in the requested
order. Return the actual domain values. The matcher widens signed and unsigned
integers to `int64` and `uint64`, supports named scalar types and compares
`uuid.UUID` values as canonical strings. The empty predicate matches all rows.
`filtering.RenameFields` copies an expression and maps its identifiers.

## GORM queries

The repository maps domain paths to database columns. In this example they
already match. The two scopes apply the supplied filter and order. The caller
owns the limit. Avoid an additional order, offset or limit in other scopes.

```go
type ItemRow struct {
    ID        int64 `gorm:"primaryKey"`
    ProjectID int64
    Title     string
    Completed bool
}

func (ItemRow) ReadOnlyFields() []string { return []string{"project_id"} }

func findRows(ctx context.Context, db *gorm.DB, filter *expr.Expr, order ordering.OrderBy, limit int) ([]ItemRow, error) {
    var rows []ItemRow
    err := db.WithContext(ctx).
        Scopes(gormquery.Filter[ItemRow](filter), gormquery.OrderBy[ItemRow](order)).
        Limit(limit).Find(&rows).Error
    return rows, err
}
```

Import `github.com/lwbio/kit/aip/gormquery` and `gorm.io/gorm`.
Call `gormquery.Validate[ItemRow](db)` to preflight the storage mapping.
Map rows to domain objects before returning from the repository.

## Resolve an update mask

Import the [update mask extension](aip.proto) alongside the standard field mask
and Protovalidate definitions. Set `resource` to the fully qualified message name
and list mutable paths in `fields`. The request must have exactly one singular,
non-ignored resource field of that type.

```proto
package kit.testing.v1;

import "aip/aip.proto";
import "buf/validate/validate.proto";
import "google/protobuf/field_mask.proto";

message Item {
  string title = 1 [(buf.validate.field).string.max_len = 20];
  bool completed = 2;
}

message UpdateItemRequest {
  Item item = 1;
  google.protobuf.FieldMask update_mask = 2 [(aip.v1.fieldmask) = {
    resource: "kit.testing.v1.Item"
    fields: ["title", "completed"]
  }];
}
```

Import `github.com/lwbio/kit/aip` and use `aip.UpdatePaths` in the handler to resolve the same paths used
during validation. Here `pb` is your generated package and `fieldmaskpb` is
`google.golang.org/protobuf/types/known/fieldmaskpb`.

```go
func selectedPaths() ([]string, error) {
    return aip.UpdatePaths(&pb.UpdateItemRequest{
        Item:       &pb.Item{Completed: false},
        UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"completed"}},
    })
}
```

The result contains `completed` even though the value is false. Apply only
the selected paths, for example with [GORM updates](#explicit-updates).

| Mask | Effective paths |
| --- | --- |
| Omitted | Populated mutable fields, using protobuf presence |
| Present with no paths | Empty selection, skip the write |
| Single `*` | All declared mutable paths |
| Explicit paths | Sorted, deduplicated selection. Output-only paths are skipped. Unknown or disallowed mutable paths fail. |

## Explicit updates

`Updates` builds a column map and retains selected zero values such as
`completed=false`. Primary keys and read-only fields cannot be updated.
Map [validated update paths](#resolve-an-update-mask) to trusted column names
before calling this function. Skip an empty selection.

```go
func clearCompleted(db *gorm.DB, projectID, id int64) error {
    row := ItemRow{Completed: false}
    values, err := gormquery.Updates(db, &row, []string{"completed"})
    if err != nil {
        return err
    }
    return db.Model(&ItemRow{}).Where("project_id = ? AND id = ?", projectID, id).
        Updates(values).Error
}
```
