# kit/aip/pagination

Use `pagination.Parse` for a protobuf request with `page_size` and `page_token`.
If you already use [aip.Parse](../README.md), use `list.Page` and
`list.NextPageToken` directly.

## Run the example

Follow query-bound tokens through three pages of IDs. The last page contains only `e`.

From the repository root, run the [example](examples/pages/main.go) with the following command.

```sh
go run ./aip/pagination/examples/pages
```

## Page through sorted IDs

Import `github.com/lwbio/kit/aip/pagination`, `fmt` and `sort`. The caller
provides authorized, unique IDs sorted in ascending string order. The example
uses one cursor value because the ID alone determines the order.

```go
func pageIDs(req pagination.Request, ids []string) ([]string, string, error) {
    parsed, err := pagination.Parse(req)
    if err != nil {
        return nil, "", err
    }
    page := parsed.Page
    start := 0
    if !page.Cursor.IsZero() {
        values := page.Cursor.Values()
        if len(values) != 1 {
            return nil, "", fmt.Errorf("expected one ID in cursor")
        }
        start = sort.Search(len(ids), func(i int) bool { return ids[i] > values[0] })
    }
    end := min(start+page.Size, len(ids))
    var next string
    if end < len(ids) {
        next = parsed.NextPageToken(pagination.NewCursor(ids[end-1]))
    }
    return ids[start:end], next, nil
}
```

For IDs `a, b, c` with size 2, return `a, b` and a token based on `b`.
The next request returns `c` and an empty token. For SQL, fetch one extra row
to determine whether another page exists. Include every sort value in the
cursor, ending with a unique tie-breaker.

- Zero page size selects 20. Sizes above 100 are capped. Negative sizes fail.
- Keep the original request fields unchanged except for `page_size` and
  `page_token`. Changing the filter, parent or order invalidates the token.
- The token contains encoded cursor values and a query digest. It provides
  neither confidentiality nor authentication. Validate cursor values and
  reapply access controls on each page.
