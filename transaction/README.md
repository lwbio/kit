# kit/transaction

Use the adapter for the application's existing pool. All three implement
`transaction.Manager` for MySQL 8 and PostgreSQL. The business interface
`transaction.Transaction` only requires `ExecTx`.

| Adapter import | Constructor | Repository access |
| --- | --- | --- |
| `github.com/lwbio/kit/transaction/gorm` | `gormtx.New(db)` | `tx.DB(ctx)` |
| `github.com/lwbio/kit/transaction/ent` | `enttx.New(pool, transaction.PostgreSQL, client, client.BeginTx)` | `tx.Client(ctx)` |
| `github.com/lwbio/kit/transaction/sql` | `sqltx.New(pool, transaction.MySQL)` | `tx.ExecContext(ctx, ...)` and `tx.QueryContext(ctx, ...)` |

Generate Ent with `--feature sql/execquery` and supply the pool backing the
client. Pass the callback context to each repository. Outbox accepts
`transaction.Database` and executes SQL inside that scope. Calling ExecContext
or QueryContext outside an active transaction returns `ErrTransactionRequired`.
`idem.Do(ctx, idem.SQL(manager), fn)` requires the outermost scope.
Commit and rollback errors preserve their causes and match `ErrCommitFailed`
or `ErrRollbackFailed` through `errors.Is`.
Nested `ExecTx` calls on one manager reuse the transaction. A nested error marks it for rollback even when
the caller ignores the error. A foreign or expired transaction is rejected.
`transaction.AfterCommit` runs callbacks after the outer commit. Use
`transaction.WithReadOnly()` and `transaction.WithIsolation(level)` on ExecTx.

See [request idempotency](../idem/README.md) for SQL replay and
[transactional publication](../pubsub/README.md#transactional-publication)
for an example that commits a business write and an event together.

## Run the example

Reserve three units in a temporary MySQL table. The first attempt rolls back and leaves 10 units. The second commits, leaves 7 units and runs the callback once.

From the repository root, run the [example](examples/stock/main.go) using the local [MySQL service](../compose.examples.yaml).

```sh
docker compose -f compose.examples.yaml up -d --wait mysql
go run ./transaction/examples/stock
# Stop this dependency when you have finished using it.
docker compose -f compose.examples.yaml stop mysql
```
