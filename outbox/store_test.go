package outbox

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"testing"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/google/uuid"
	"github.com/lwbio/kit/internal/sqlstore"
	"github.com/lwbio/kit/transaction"
	sqltx "github.com/lwbio/kit/transaction/sql"
)

func TestSQLStore(t *testing.T) {
	dsn := os.Getenv("PUBSUB_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("set PUBSUB_TEST_MYSQL_DSN to a disposable database")
	}
	testSQLStore(t, "mysql", dsn, transaction.MySQL)
}

func testSQLStore(t *testing.T, driver, dsn string, dialect transaction.Dialect) {
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	db, err := sql.Open(driver, dsn)
	check(err)
	defer db.Close()
	m, err := sqltx.New(db, dialect)
	check(err)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	check(Migrate(ctx, m))
	check(Migrate(ctx, m))
	route := Route{Transport: "test", Destination: uuid.NewString()}
	store, err := NewStore(m, route)
	check(err)
	messages := []Message{
		{ID: uuid.NewString(), Topic: "first", Body: []byte("one")},
		{ID: uuid.NewString(), Topic: "second", Body: []byte("two")},
	}
	wakes := 0
	appendBatch := func(ctx context.Context) error {
		return store.Append(ctx, messages, func() { wakes++ })
	}
	abort := errors.New("rollback")
	err = m.ExecTx(ctx, func(ctx context.Context) error {
		if err := appendBatch(ctx); err != nil {
			return err
		}
		return abort
	})
	if !errors.Is(err, abort) || wakes != 0 {
		t.Fatalf("rollback err=%v wakes=%d", err, wakes)
	}
	check(m.ExecTx(ctx, appendBatch))
	if wakes != 1 {
		t.Fatalf("wakes=%d", wakes)
	}
	claim := func(want int) []Record {
		t.Helper()
		result, err := store.Claim(ctx, ClaimRequest{WorkerID: "worker", LeaseDuration: time.Minute, Limit: 10})
		check(err)
		if len(result.Records) != want {
			t.Fatalf("claimed %d, want %d", len(result.Records), want)
		}
		return result.Records
	}
	rows := claim(2)
	claim(0)
	if rows[0].Message.ID != messages[0].ID || string(rows[1].Message.Body) != "two" {
		t.Fatal("batch binding mismatch")
	}
	complete := func(row Record, outcome Outcome) error {
		return store.Complete(ctx, CompleteRequest{RecordID: row.ID, LockToken: row.LockToken, Outcome: outcome})
	}
	check(complete(rows[0], OutcomeDelivered))
	if err := complete(rows[0], OutcomeRetry); !errors.Is(err, ErrLeaseLost) {
		t.Fatal(err)
	}
	check(complete(rows[1], OutcomeRetry))
	retry := claim(1)[0]
	if retry.Attempt != 2 || retry.LockToken == rows[1].LockToken {
		t.Fatal("stale lease")
	}
	check(complete(retry, OutcomeDead))
	purge := func(retention time.Duration, want int64) {
		t.Helper()
		n, err := store.(Cleaner).Purge(ctx, retention, 10)
		check(err)
		if n != want {
			t.Fatalf("purged %d, want %d", n, want)
		}
	}
	purge(time.Hour, 0)
	query := sqlstore.Bind(dialect, "UPDATE outbox_messages SET delivered_at=? WHERE message_id=?")
	_, err = db.ExecContext(ctx, query, time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC), messages[0].ID)
	check(err)
	purge(time.Hour, 1)
	purge(time.Hour, 0)
	requeue := store.(interface {
		Requeue(context.Context, string) error
	})
	if err := requeue.Requeue(ctx, messages[0].ID); !errors.Is(err, ErrNotFound) {
		t.Fatal(err)
	}
	check(requeue.Requeue(ctx, messages[1].ID))
	check(complete(claim(1)[0], OutcomeDelivered))
}

func TestScheduledDelivery(t *testing.T) {
	dsn := os.Getenv("PUBSUB_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("requires MySQL")
	}
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	tx, err := sqltx.New(db, transaction.MySQL)
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	if err = Migrate(ctx, tx); err != nil {
		t.Fatal(err)
	}
	box, err := New(tx, Route{"test", uuid.NewString()}, nil, WithWriteOnly())
	if err != nil {
		t.Fatal(err)
	}
	msg := Message{ID: uuid.NewString(), Topic: "test", AvailableAt: time.Now().Add(time.Hour)}
	if err = tx.ExecTx(ctx, func(c context.Context) error { return box.Append(c, msg) }); err != nil {
		t.Fatal(err)
	}
	records, err := box.List(ctx, 0, 10)
	if err != nil || len(records) != 1 {
		t.Fatal(records, err)
	}
	rec, err := box.Get(ctx, msg.ID)
	if err != nil || rec.Status != StatusPending || rec.NextRetryAt.Before(time.Now().Add(59*time.Minute)) {
		t.Fatal(rec, err)
	}
	result, err := box.store.Claim(ctx, ClaimRequest{"test", 10, time.Minute})
	if err != nil || len(result.Records) != 0 {
		t.Fatal(result, err)
	}
}
