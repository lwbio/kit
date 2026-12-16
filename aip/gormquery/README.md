# kit/aip/gormquery

Apply an [AIP list policy](../README.md) to a GORM query. Import
`context`, `gorm.io/gorm`, `github.com/lwbio/kit/aip` and
`github.com/lwbio/kit/aip/gormquery`.

## Run the example

Read two rows with identical titles on separate pages of a temporary MySQL table. The primary key breaks the tie.

From the repository root, run the [example](examples/items/main.go) using the local [MySQL service](../../compose.examples.yaml).

```sh
docker compose -f compose.examples.yaml up -d --wait mysql
go run ./aip/gormquery/examples/items
# Stop this dependency when you have finished using it.
docker compose -f compose.examples.yaml stop mysql
```

## Model and query

Use a struct with value receivers. Policy methods run on the zero value and
return database column names. Here the public paths match those names.
The application supplies an authorized parent independently of the filter.

```go
type ItemRow struct {
    ID        int64
    Parent    string
    Title     string
    Completed bool
}

func (ItemRow) SortableFields() []string { return []string{"title"} }
func (ItemRow) ReadOnlyFields() []string { return []string{"parent"} }

func listItems(ctx context.Context, db *gorm.DB, parent string, list *aip.List) ([]ItemRow, string, error) {
    query := db.WithContext(ctx).Where("parent = ?", parent)
    expr, err := gormquery.Filter[ItemRow](query, list.Filter)
    if err != nil {
        return nil, "", err
    }
    rows, cursor, err := gormquery.Find[ItemRow](query.Where(expr), list.OrderBy, list.Page)
    if err != nil {
        return nil, "", err
    }
    return rows, list.NextPageToken(cursor), nil
}
```

Call `gormquery.Validate[ItemRow](db)` at startup to check the model and warm
the schema cache. Leave ordering, offset and limit to the pager.
Use non-null sortable fields. The pager appends missing
primary keys for stable ordering, so two items with the same title can appear
on different pages. Use the returned token for the [next page](../pagination/README.md).

## Explicit updates

`Updates` builds a column map and retains selected zero values such as
`completed=false`. Primary keys and read-only fields cannot be updated.
Map [validated update paths](../../validate/README.md) to trusted column names
before calling this function. Skip an empty selection.

```go
func clearCompleted(db *gorm.DB, parent string, id int64) error {
    row := ItemRow{Completed: false}
    values, err := gormquery.Updates(db, &row, []string{"completed"})
    if err != nil {
        return err
    }
    return db.Model(&ItemRow{}).Where("parent = ? AND id = ?", parent, id).
        Updates(values).Error
}
```
