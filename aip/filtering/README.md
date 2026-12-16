# kit/aip/filtering

Use the same checked filter for a list query and an in-memory event consumer.
Import `github.com/lwbio/kit/aip` and `github.com/lwbio/kit/aip/filtering`.
In this example the consumer exposes only `title` and `completed`.

```go
func matchItem(list *aip.List, title string, completed bool) (bool, error) {
    predicate, err := filtering.Compile(list.Filter, map[string]string{
        "title": "string", "completed": "bool",
    })
    if err != nil {
        return false, err
    }
    return predicate.Matches(func(field string) any {
        switch field {
        case "title":
            return title
        case "completed":
            return completed
        }
        return nil
    }), nil
}
```

With the [list example](../README.md#parse-a-request), a title of `pump`
matches and `valve` does not. An empty filter matches every row. For a batch,
compile once and call `Matches` for each record. Supply values with the types
declared in the map and propagate compilation errors.

Use `RenameFields` for a trusted mapping between public and storage names.
`WithStringEquals` and `WithIntEquals` add equality constraints. For database
queries, see the [GORM adapter](../gormquery/README.md).

## Run the example

Match three items against a title and completion filter. Only the unfinished pump matches.

From the repository root, run the [example](examples/match/main.go) with the following command.

```sh
go run ./aip/filtering/examples/match
```
