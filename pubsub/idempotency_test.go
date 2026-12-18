package pubsub

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"testing"

	"github.com/google/uuid"
	"github.com/lwbio/kit/idem"
	v1 "github.com/lwbio/kit/internal/testpb"
	"github.com/lwbio/kit/transaction"
	sqltx "github.com/lwbio/kit/transaction/sql"
	"github.com/redis/go-redis/v9"
)

func TestIdempotencyConfiguration(t *testing.T) {
	if _, err := wrapHandler(func(context.Context, Message) error { return nil }, []Middleware{Idempotency(nil)}); err == nil {
		t.Fatal("accepted nil executor")
	}
}

func TestConsumerIdempotency(t *testing.T) {
	t.Run("Redis", func(t *testing.T) {
		addr := os.Getenv("TEST_REDIS_ADDR")
		if addr == "" {
			t.Skip("set TEST_REDIS_ADDR")
		}
		client := redis.NewClient(&redis.Options{Addr: addr})
		defer client.Close()
		testConsumerIdempotency(t, idem.Redis(client), false)
	})
	t.Run("SQL", func(t *testing.T) {
		dsn := os.Getenv("PUBSUB_TEST_MYSQL_DSN")
		if dsn == "" {
			t.Skip("set PUBSUB_TEST_MYSQL_DSN")
		}
		db, err := sql.Open("mysql", dsn)
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		manager, err := sqltx.New(db, transaction.MySQL)
		if err != nil {
			t.Fatal(err)
		}
		if err := idem.Migrate(t.Context(), manager); err != nil {
			t.Fatal(err)
		}
		testConsumerIdempotency(t, idem.SQL(manager), true)
	})
}

func testConsumerIdempotency(t *testing.T, executor idem.Executor, sqlMode bool) {
	r, err := New("amqp://localhost")
	if err != nil {
		t.Fatal(err)
	}
	s, err := NewSubscriber(r, WithSubscriberMiddleware(Idempotency(executor)))
	if err != nil {
		t.Fatal(err)
	}
	calls := 0
	var businessErr error
	handler := func(ctx context.Context, _ []byte) error {
		calls++
		if transaction.InTx(ctx) != sqlMode {
			t.Fatal("incorrect transaction context")
		}
		if _, ok := MessageFromContext(ctx); !ok {
			t.Fatal("missing message")
		}
		return businessErr
	}
	for _, group := range []string{"a", "b"} {
		if err := s.SubscribeRaw(handler, v1.Event_EVENT_ITEM_CREATED, WithSubscription(group)); err != nil {
			t.Fatal(err)
		}
	}
	m := Message{ID: "custom-" + uuid.NewString(), Operation: s.regs[0].Operation, Kind: Event, ContentType: protobufContentType, Body: []byte("one")}
	deliver := func(group int) error { return s.invokeHandler(t.Context(), s.regs[group], m) }
	transient := errors.New("transient")
	businessErr = Retryable(transient)
	if err := deliver(0); !errors.Is(err, transient) || !isRetryable(err) {
		t.Fatal(err)
	}
	businessErr = nil
	if err := deliver(0); err != nil {
		t.Fatal(err)
	}
	m.Redelivered = true
	m.Attempt++
	if err := deliver(0); err != nil || calls != 2 {
		t.Fatal(err, calls)
	}
	if err := deliver(1); err != nil || calls != 3 {
		t.Fatal(err, calls)
	}
	m.Body = []byte("two")
	var failure *Failure
	if err := deliver(0); !errors.As(err, &failure) || failure.Code != "MESSAGE_ID_CONFLICT" || calls != 3 {
		t.Fatal(err, calls)
	}
	m.ID = uuid.NewString()
	businessErr = Permanent("REJECT", "rejected")
	if err := deliver(0); !errors.As(err, &failure) || failure.Code != "REJECT" {
		t.Fatal(err)
	}
	if !sqlMode {
		businessErr = nil
		if err := deliver(0); !errors.Is(err, idem.ErrUnknown) || calls != 4 {
			t.Fatal(err, calls)
		}
	}
	m.ID = uuid.NewString()
	businessErr = transient
	if err := deliver(0); !errors.Is(err, transient) || isRetryable(err) {
		t.Fatal(err)
	}
	if !sqlMode {
		businessErr = nil
		if err := deliver(0); !errors.Is(err, idem.ErrUnknown) || isRetryable(err) || calls != 5 {
			t.Fatal(err, calls)
		}
	}

}
