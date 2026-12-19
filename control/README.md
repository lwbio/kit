# MySQL control services

See [compiled wiring](example_test.go) for registration. Supply MySQL 8 with
parseTime=true and UTC, a migrated outbox, and an authenticated context.
Run migrations once before starting replicas. Keep task definitions and guard
settings identical on all workers. No Redis or broker is needed to execute
tasks. Use worker.Every with the existing Redis coordinator if desired.
Schedule deduplicates a UTC window, it does not delay a future invocation.

Authorize receives the full RPC name and must validate the caller, return a
stable owner and use sanitized errors. Reject unauthorized calls before any
data access. Task and operation reads are owner scoped. Grant task creation
only to callers allowed to start **all** definitions on that server. Outbox
access covers the **whole** bound route. Project/resource filters are metadata
from kit_project and kit_resource headers, never authorization. The relay must
use that same route. Retry accepts at most 100 IDs and returns per-item gRPC
codes. Schedule PurgeDead separately according to retention policy.

Use a stable request_id per manual request. Pause and cancellation fence
subsequent checkpoints and results immediately. Handlers must observe context
cancellation and make side effects idempotent by task ID. Mutex keys are
global. Automatic retries reuse the checkpoint. Manual retry of FAILED makes a
new task and operation, repeated retries of that same ID return the same new
task. Operations support Get and Cancel. HTTP GET /v1/operations/{id} returns
ProtoJSON. Register all Any payload types in each process.

Each guard name is one MySQL-backed budget. Use bounded names and apply
guards selectively. Admission and release each require a database transaction.
Shed selects work to reject early. Configure Failed to classify backend errors.
Do not stack multiple adapters on the same request.

Run with KIT_CONTROL_DSN pointing to a disposable database. Tests create
tables and retain test rows. Without that variable database tests skip.

    go test -race -count=1 ./control/... ./guard ./observability
