package control

import (
	"context"
	"errors"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	lro "cloud.google.com/go/longrunning/autogen/longrunningpb"
	"github.com/go-kratos/kratos/v3/transport/http"
	"github.com/google/uuid"
	v1 "github.com/lwbio/kit/control/v1"
	"github.com/lwbio/kit/outbox"
	txgorm "github.com/lwbio/kit/transaction/gorm"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/wrapperspb"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
)

func must(t *testing.T, e error) {
	t.Helper()
	if e != nil {
		t.Fatal(e)
	}
}

func testDB(t *testing.T) *gorm.DB {
	dsn := os.Getenv("KIT_CONTROL_DSN")
	if dsn == "" {
		t.Skip("requires disposable MySQL")
	}
	d, e := gorm.Open(mysql.Open(dsn))
	must(t, e)
	pool, e := d.DB()
	must(t, e)
	t.Cleanup(func() { pool.Close() })
	return d
}

func TestDenyByDefault(t *testing.T) {
	_, e := (&Messages{}).ListMessages(t.Context(), &v1.MessageFilter{})
	if status.Code(e) != codes.PermissionDenied {
		t.Fatal(e)
	}
}

func TestOutboxAPI(t *testing.T) {
	db := testDB(t)
	ctx := t.Context()
	manager, e := txgorm.New(db)
	must(t, e)
	must(t, outbox.Migrate(ctx, manager))
	route := outbox.Route{Transport: "amqp", Destination: uuid.NewString()}
	store, e := outbox.NewStore(manager, route)
	must(t, e)
	m := &Messages{DB: db, Route: route, Relay: store.(Requeuer), Authorize: func(context.Context, string) (string, error) { return "admin", nil }}
	h := http.NewServer()
	m.Register(grpc.NewServer(), h)
	id := uuid.NewString()
	for _, key := range []string{id, uuid.NewString()} {
		must(t, db.Exec(`INSERT INTO outbox_messages(message_id,transport,destination,topic,content_type,headers,body,status,last_error_code,last_error) VALUES (?,?,?,'uploaded','event',JSON_OBJECT('kit_project','p','kit_resource','f'),'private',3,'AMQP_DOWN','private')`, key, route.Transport, route.Destination).Error)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/v1/outboxMessages/"+id, nil))
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), id) || strings.Contains(rec.Body.String(), "private") {
		t.Fatal(rec.Code, rec.Body.String())
	}
	f := &v1.MessageFilter{Project: "p", Resource: "f", State: "DEAD", Topic: "uploaded", Limit: 1}
	a, e := m.ListMessages(ctx, f)
	must(t, e)
	if len(a.Messages) != 1 || a.Next == 0 || a.Messages[0].Id != id || strings.Contains(a.String(), "private") {
		t.Fatal(a)
	}
	f.After = a.Next
	b, e := m.ListMessages(ctx, f)
	must(t, e)
	if len(b.Messages) != 1 || b.Next != 0 || b.Messages[0].Id == id {
		t.Fatal(b)
	}
	back, e := m.GetBacklog(ctx, f)
	must(t, e)
	if back.Dead != 2 {
		t.Fatal(back)
	}
	batch, e := m.RetryMessages(ctx, &v1.Keys{Ids: []string{id, id, "invalid"}})
	must(t, e)
	if batch.Results[0].Code != 0 || batch.Results[1].Code != int32(codes.FailedPrecondition) || batch.Results[2].Code != int32(codes.NotFound) {
		t.Fatal(batch)
	}
	msg, e := m.GetMessage(ctx, &v1.Key{Id: id})
	must(t, e)
	if msg.State != "PENDING" || msg.Id != id {
		t.Fatal(msg)
	}
	m.Authorize = nil
	if _, e = m.RetryMessage(ctx, &v1.Key{Id: b.Messages[0].Id}); status.Code(e) != codes.PermissionDenied {
		t.Fatal(e)
	}
}

func TestPersistentTasks(t *testing.T) {
	db := testDB(t)
	owner := uuid.NewString()
	auth := func(context.Context, string) (string, error) { return owner, nil }
	id := trace.TraceID{2}
	ctx := trace.ContextWithSpanContext(t.Context(), trace.NewSpanContext(trace.SpanContextConfig{TraceID: id, SpanID: trace.SpanID{1}}))
	d := Definition{Kind: uuid.NewString(), Parallel: 1, Timeout: 5 * time.Second, Metadata: &wrapperspb.Int64Value{}, Response: &wrapperspb.StringValue{}}
	d.Run = func(c context.Context, x *Execution) (proto.Message, error) {
		if trace.SpanContextFromContext(c).TraceID() != id {
			return nil, errors.New("trace lost")
		}
		if x.Checkpoint == nil {
			return nil, errors.New("checkpoint lost")
		}
		return wrapperspb.String("ok"), nil
	}
	create := func() *Tasks { s, e := NewTasks(db, auth, time.Second, d); must(t, e); return s }
	a, b := create(), create()
	must(t, a.Migrate(ctx))
	at := time.Now()
	task, e := a.Schedule(ctx, owner, d.Kind, at, time.Hour, nil)
	must(t, e)
	again, e := b.Schedule(ctx, owner, d.Kind, at, time.Hour, nil)
	must(t, e)
	if task.Id != again.Id {
		t.Fatal("duplicate window")
	}
	contenders := make(chan *Execution, 2)
	for _, s := range []*Tasks{a, b} {
		go func() {
			x, _, e := s.claim(ctx)
			if e != nil {
				t.Error(e)
			}
			contenders <- x
		}()
	}
	x, y := <-contenders, <-contenders
	if x == nil {
		x, y = y, x
	}
	if x == nil || y != nil {
		t.Fatal("lease not exclusive")
	}
	must(t, x.Progress(ctx, wrapperspb.Int64(42)))
	must(t, db.Model(&job{}).Where("id=?", task.Id).UpdateColumn("lease", time.Now().Add(-time.Minute)).Error)
	must(t, b.RunOne(t.Context()))
	if x.finish(ctx, wrapperspb.String("stale"), nil) != conflict {
		t.Fatal("late result")
	}
	get := &lro.GetOperationRequest{Name: task.Operation}
	op, e := create().GetOperation(ctx, get)
	must(t, e)
	if !op.Done || op.GetResponse() == nil || op.GetError() != nil || op.Metadata == nil {
		t.Fatal(op)
	}
	var text wrapperspb.StringValue
	must(t, op.GetResponse().UnmarshalTo(&text))
	if text.Value != "ok" {
		t.Fatal("wrong result")
	}
	h, e := a.ListHistory(ctx, &v1.HistoryRequest{Id: task.Id})
	must(t, e)
	if len(h.Entries) != 5 {
		t.Fatal(h)
	}
	request := &v1.CreateRequest{Kind: d.Kind, RequestId: "manual"}
	second, e := a.CreateTask(ctx, request)
	must(t, e)
	for _, act := range []string{"pause", "resume"} {
		_, e = a.ControlTask(ctx, &v1.Action{Id: second.Id, Action: act})
		must(t, e)
	}
	current, _, e := a.claim(ctx)
	must(t, e)
	if current == nil {
		t.Fatal("no claim")
	}
	_, e = b.CancelOperation(ctx, &lro.CancelOperationRequest{Name: second.Operation})
	must(t, e)
	if current.finish(ctx, wrapperspb.String("no"), nil) != conflict {
		t.Fatal("cancel lost")
	}
	op, e = a.GetOperation(ctx, &lro.GetOperationRequest{Name: second.Operation})
	must(t, e)
	if op.GetError().GetCode() != int32(codes.Canceled) || op.GetResponse() != nil {
		t.Fatal(op)
	}
	srv := http.NewServer()
	g := grpc.NewServer()
	a.Register(g, srv)
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest("GET", "/v1/"+task.Operation, nil))
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), "ok") {
		t.Fatal(rec.Code, rec.Body.String())
	}
	owner = "other"
	if _, e = a.GetOperation(ctx, get); status.Code(e) != codes.NotFound {
		t.Fatal(e)
	}
}

func TestTaskRetryAndTimeout(t *testing.T) {
	ctx := t.Context()
	db := testDB(t)
	auth := func(context.Context, string) (string, error) { return "test", nil }
	d := Definition{Kind: uuid.NewString(), Parallel: 1, Retries: 1, Timeout: 50 * time.Millisecond, Response: &wrapperspb.StringValue{},
		Run: func(c context.Context, x *Execution) (proto.Message, error) {
			if x.Attempt == 1 {
				panic("private")
			}
			<-c.Done()
			return nil, c.Err()
		}}
	s, e := NewTasks(db, auth, 2*time.Second, d)
	must(t, e)
	must(t, s.Migrate(ctx))
	task, e := s.CreateTask(ctx, &v1.CreateRequest{Kind: d.Kind, RequestId: "test"})
	must(t, e)
	must(t, s.RunOne(ctx))
	key := &v1.Key{Id: task.Id}
	retry, e := s.GetTask(ctx, key)
	must(t, e)
	if retry.State != retrying || retry.FailureCode != "HANDLER_FAILED" || retry.Attempt != 1 {
		t.Fatal(retry)
	}
	must(t, db.Model(&job{}).Where("id=?", task.Id).UpdateColumn("due", gorm.Expr("UTC_TIMESTAMP(6)")).Error)
	must(t, s.RunOne(ctx))
	op, e := s.GetOperation(ctx, &lro.GetOperationRequest{Name: task.Operation})
	must(t, e)
	if !op.Done || op.GetError().GetCode() != int32(codes.DeadlineExceeded) || op.GetResponse() != nil {
		t.Fatal(op)
	}
	for range 2 {
		next, e := s.ControlTask(ctx, &v1.Action{Id: task.Id, Action: "retry"})
		must(t, e)
		if next.Operation == task.Operation || next.State != pending {
			t.Fatal(next)
		}
	}
	page, e := s.ListTasks(ctx, &v1.TaskFilter{Kind: d.Kind})
	must(t, e)
	if len(page.Tasks) != 2 {
		t.Fatal(page)
	}
}

func TestTaskLeaseAndMutex(t *testing.T) {
	db := testDB(t)
	owner := uuid.NewString()
	auth := func(context.Context, string) (string, error) { return owner, nil }
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	entered := make(chan string, 1)
	release := make(chan struct{})
	d := Definition{Kind: uuid.NewString(), Parallel: 2, Timeout: 6 * time.Second, Response: &wrapperspb.StringValue{},
		Mutex: func(owner string, _ *anypb.Any) (string, error) { return owner, nil },
		Run: func(c context.Context, x *Execution) (proto.Message, error) {
			entered <- x.ID
			select {
			case <-c.Done():
				return nil, c.Err()
			case <-release:
				return wrapperspb.String("done"), nil
			}
		}}
	high := d
	high.Kind = uuid.NewString()
	high.Priority = 10
	s, e := NewTasks(db, auth, time.Second, d, high)
	must(t, e)
	must(t, s.Migrate(ctx))
	first, e := s.CreateTask(ctx, &v1.CreateRequest{Kind: d.Kind, RequestId: "first"})
	must(t, e)
	second, e := s.CreateTask(ctx, &v1.CreateRequest{Kind: high.Kind, RequestId: "second"})
	must(t, e)
	done := make(chan error, 1)
	go func() { done <- s.RunOne(ctx) }()
	select {
	case id := <-entered:
		if id != second.Id {
			t.Fatal("priority ignored")
		}
	case e := <-done:
		t.Fatal("worker exited", e)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	time.Sleep(1250 * time.Millisecond)
	blocked, _, e := s.claim(ctx)
	must(t, e)
	if blocked != nil {
		t.Fatal("mutex or renewal failed")
	}
	close(release)
	must(t, <-done)
	x, _, e := s.claim(ctx)
	must(t, e)
	if x == nil || x.ID != first.Id {
		t.Fatal("mutex not released")
	}
	must(t, x.finish(ctx, wrapperspb.String("ok"), nil))
}
