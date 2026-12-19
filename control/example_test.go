package control_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/go-kratos/kratos/v3/transport/http"
	"github.com/lwbio/kit/control"
	"github.com/lwbio/kit/guard"
	"github.com/lwbio/kit/outbox"
	"github.com/lwbio/kit/worker"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
)

// register runs before serving traffic. Pass authenticated admin servers and
// a relay configured for the same route as the outbox reader.
func register(ctx context.Context, db *gorm.DB, auth control.Authorize, route outbox.Route, relay control.Requeuer, w *worker.Worker) (*grpc.Server, *http.Server, error) {
	gate, err := guard.New(db, guard.Config{Name: "admin", Rate: 20, Burst: 40, Parallel: 8, Lease: time.Minute})
	if err != nil {
		return nil, nil, err
	}
	if err = gate.Migrate(ctx); err != nil {
		return nil, nil, err
	}
	tasks, err := control.NewTasks(db, auth, time.Minute, control.Definition{
		Kind: "count", Parallel: 2, Timeout: time.Minute, Retries: 2,
		Metadata: &wrapperspb.Int64Value{}, Response: &wrapperspb.Int64Value{},
		Run: func(ctx context.Context, x *control.Execution) (proto.Message, error) {
			n := wrapperspb.Int64(1)
			return n, x.Progress(ctx, n)
		},
	})
	if err != nil {
		return nil, nil, err
	}
	if err = tasks.Migrate(ctx); err != nil {
		return nil, nil, err
	}
	g := grpc.NewServer(grpc.ChainUnaryInterceptor(gate.Unary()), grpc.ChainStreamInterceptor(gate.Stream()))
	h := http.NewServer(http.Middleware(gate.Middleware()))
	tasks.Register(g, h)
	messages := &control.Messages{DB: db, Route: route, Relay: relay, Authorize: auth}
	messages.Register(g, h)
	err = w.Register(worker.Continuous("execute", tasks.RunOne), worker.Every("schedule", time.Hour, func(ctx context.Context) error {
		_, err := tasks.Schedule(ctx, "scheduler", "count", time.Now(), time.Hour, nil)
		return err
	}))
	return g, h, err
}

func TestRegistration(t *testing.T) {
	dsn := os.Getenv("KIT_CONTROL_DSN")
	if dsn == "" {
		t.Skip("requires disposable MySQL")
	}
	db, err := gorm.Open(mysql.Open(dsn))
	if err != nil {
		t.Fatal(err)
	}
	pool, err := db.DB()
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	auth := func(context.Context, string) (string, error) { return "admin", nil }
	g, _, err := register(t.Context(), db, auth, outbox.Route{Transport: "amqp", Destination: "test"}, nil, worker.New())
	if err != nil {
		t.Fatal(err)
	}
	defer g.Stop()
	for _, name := range []string{"kit.control.v1.OutboxService", "kit.control.v1.TaskService", "google.longrunning.Operations"} {
		if _, ok := g.GetServiceInfo()[name]; !ok {
			t.Fatal(name)
		}
	}
}
