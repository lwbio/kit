package grpcclient_test

import (
	"context"
	"errors"
	"io"
	"net"
	"os"
	"sync/atomic"
	"testing"
	"time"

	kerrors "github.com/go-kratos/kratos/v3/errors"
	kgrpc "github.com/go-kratos/kratos/v3/transport/grpc"
	"github.com/google/uuid"
	"github.com/lwbio/kit/grpcclient"
	"github.com/lwbio/kit/idem"
	pb "github.com/lwbio/kit/internal/testpb"
	"github.com/lwbio/kit/outbox"
	"github.com/lwbio/kit/transaction/gorm"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
)

type inventoryPolicy struct{}

func (inventoryPolicy) ValidateMethod(method string) error {
	if method != pb.InventoryService_ReserveStock_FullMethodName {
		return errors.New("unsupported outbox method")
	}
	return nil
}

type inventory struct {
	pb.UnimplementedInventoryServiceServer
	tx      *gormtx.Manager
	calls   atomic.Int32
	traceID trace.TraceID
}

func (s *inventory) ReserveStock(ctx context.Context, req *pb.ReserveStockRequest) (*emptypb.Empty, error) {
	switch req.SkuId {
	case "bad":
		return nil, kerrors.BadRequest("BAD_SKU", "bad sku")
	case "duplicate":
		return nil, status.Error(codes.AlreadyExists, "already processed")
	}
	md, _ := metadata.FromIncomingContext(ctx)
	if len(md.Get("authorization")) != 0 || len(md.Get("order-tag")) != 2 || md.Get("order-tag")[0] != "override" || len(md.Get("data-bin")) != 1 || md.Get("data-bin")[0] != "\xff\x00" || trace.SpanContextFromContext(ctx).TraceID() != s.traceID {
		return nil, status.Error(codes.InvalidArgument, "unexpected metadata or trace")
	}
	n := s.calls.Add(1)
	identity := idem.RequestFromContext(ctx)
	if identity.ID != req.RequestId {
		return nil, status.Error(codes.InvalidArgument, "missing identity")
	}
	_, replayed, err := idem.Do(ctx, idem.SQL(s.tx), func(ctx context.Context) (struct{}, error) {
		return struct{}{}, s.tx.DB(ctx).Exec("UPDATE grpc_inventory SET quantity=quantity-? WHERE id=?", req.Quantity, req.OrderId).Error
	})
	if replayed {
		return &emptypb.Empty{}, nil
	}
	if err != nil {
		return nil, err
	}
	if n == 1 {
		return nil, status.Error(codes.DeadlineExceeded, "reply lost after commit")
	}
	return &emptypb.Empty{}, nil
}

type items struct {
	pb.UnimplementedItemServiceServer
}

func (items) GetItem(_ context.Context, r *pb.GetItemRequest) (*pb.Item, error) {
	return &pb.Item{Name: r.Name}, nil
}
func (items) WatchItems(_ *pb.WatchItemsRequest, s grpc.ServerStreamingServer[pb.Item]) error {
	return s.Send(&pb.Item{Name: "stream"})
}

func TestTransactionalRPC(t *testing.T) {
	dsn := os.Getenv("PUBSUB_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("requires a disposable MySQL database")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	db, err := gorm.Open(mysql.Open(dsn))
	check(err)
	pool, err := db.DB()
	check(err)
	defer pool.Close()
	tx, err := gormtx.New(db)
	check(err)
	check(outbox.Migrate(ctx, tx))
	check(idem.Migrate(ctx, tx))
	check(db.Exec("CREATE TABLE IF NOT EXISTS grpc_inventory (id VARCHAR(64) PRIMARY KEY,quantity INT NOT NULL) ENGINE=InnoDB").Error)
	id := uuid.NewString()
	check(db.Exec("INSERT INTO grpc_inventory VALUES (?,10)", id).Error)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	check(err)
	defer listener.Close()
	sc := trace.NewSpanContext(trace.SpanContextConfig{TraceID: trace.TraceID{42}, SpanID: trace.SpanID{1}, TraceFlags: trace.FlagsSampled})
	ctx = trace.ContextWithSpanContext(ctx, sc)
	ctx = metadata.NewIncomingContext(ctx, metadata.Pairs("authorization", "secret", "order-tag", "original", "data-bin", "\xff\x00"))
	writer, err := grpcclient.New(grpcclient.WithDestinationName(id), grpcclient.WithOutboxPolicy(inventoryPolicy{}), grpcclient.WithOutbox(tx, outbox.WithWriteOnly()), grpcclient.WithForwardMetadata("order-tag", "data-bin"))
	check(err)
	defer writer.Stop(ctx)
	generated := pb.NewInventoryServiceOutboxClient(writer)
	req := &pb.ReserveStockRequest{OrderId: id, SkuId: "ok", Quantity: 2}
	appendRPC := func(ctx context.Context) (string, error) {
		return generated.ReserveStock(ctx, req, grpcclient.WithMetadata(metadata.MD{"order-tag": {"override", "second"}}))
	}
	if _, err := writer.Append(ctx, pb.ItemService_GetItem_FullMethodName, &pb.GetItemRequest{}); err == nil {
		t.Fatal("unannotated method accepted")
	}
	if _, err := generated.ReserveStock(ctx, req, grpcclient.WithMetadata(metadata.Pairs("authorization", "x"))); err == nil {
		t.Fatal("authorization accepted")
	}
	var ids []string
	check(tx.ExecTx(ctx, func(ctx context.Context) error {
		for _, sku := range []string{"ok", "bad", "duplicate"} {
			req.SkuId = sku
			mid, err := appendRPC(ctx)
			if err != nil {
				return err
			}
			if uuid.MustParse(mid).Version() != 7 {
				t.Fatal("expected UUIDv7")
			}
			if req.RequestId != "" {
				t.Fatal("input mutated")
			}
			ids = append(ids, mid)
		}
		return nil
	}))
	client, err := grpcclient.New(grpcclient.WithServiceName(id), grpcclient.WithEndpoint(listener.Addr().String()), grpcclient.WithInsecure(),
		grpcclient.WithErrorClassifier(func(_ context.Context, _ string, e error) grpcclient.DeliveryDecision {
			if status.Code(e) == codes.AlreadyExists {
				return grpcclient.DeliverySuccess
			}
			return grpcclient.DeliveryDefault
		}),
		grpcclient.WithOutboxPolicy(inventoryPolicy{}), grpcclient.WithOutbox(tx, outbox.WithRelayOnly(), outbox.WithFallbackInterval(50*time.Millisecond),
			outbox.WithRetry(outbox.RetryConfig{MaxFailures: 3, InitialInterval: 100 * time.Millisecond, MaxInterval: time.Second, Multiplier: 2})))
	check(err)
	check(client.Start(ctx))
	defer client.Stop(context.Background())
	var attempts int
	time.Sleep(150 * time.Millisecond)
	check(pool.QueryRowContext(ctx, "SELECT SUM(attempt_count) FROM outbox_messages WHERE destination=?", id).Scan(&attempts))
	if attempts != 0 {
		t.Fatal("claimed offline")
	}
	server := kgrpc.NewServer(kgrpc.Listener(listener), kgrpc.Middleware(idem.Server()),
		kgrpc.Options(grpc.StatsHandler(otelgrpc.NewServerHandler(otelgrpc.WithPropagators(propagation.TraceContext{})))))
	impl := &inventory{tx: tx, traceID: sc.TraceID()}
	pb.RegisterInventoryServiceServer(server, impl)
	pb.RegisterItemServiceServer(server, items{})
	go server.Start(context.Background())
	defer server.Stop(context.Background())
	direct := pb.NewItemServiceClient(client)
	item, err := direct.GetItem(ctx, &pb.GetItemRequest{Name: "direct"}, grpc.WaitForReady(true))
	check(err)
	if item.Name != "direct" {
		t.Fatal(item)
	}
	stream, err := direct.WatchItems(ctx, &pb.WatchItemsRequest{})
	check(err)
	first, err := stream.Recv()
	check(err)
	if first.Name != "stream" {
		t.Fatal(first)
	}
	if _, err = stream.Recv(); err != io.EOF {
		t.Fatal(err)
	}
	for i, mid := range ids {
		var state outbox.Status
		var reason string
		for {
			check(pool.QueryRowContext(ctx, "SELECT status,attempt_count,COALESCE(last_error_code,'') FROM outbox_messages WHERE message_id=?", mid).Scan(&state, &attempts, &reason))
			if state == outbox.StatusDelivered || state == outbox.StatusDead {
				break
			}
			time.Sleep(25 * time.Millisecond)
		}
		if i == 1 {
			if state != outbox.StatusDead || reason != "BAD_SKU" {
				t.Fatal(state, reason)
			}
		} else if state != outbox.StatusDelivered {
			t.Fatal(i, state, reason)
		}
		if i == 0 && attempts != 2 {
			t.Fatal(attempts)
		}
	}
	var stock int
	check(pool.QueryRowContext(ctx, "SELECT quantity FROM grpc_inventory WHERE id=?", id).Scan(&stock))
	if stock != 8 || impl.calls.Load() != 2 {
		t.Fatal(stock, impl.calls.Load())
	}
}

func TestOptionalServiceName(t *testing.T) {
	client, err := grpcclient.New(grpcclient.WithServiceName(""), grpcclient.WithEndpoint("127.0.0.1:1"))
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Stop(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestBorrowedConnection(t *testing.T) {
	ctx := context.Background()
	conn, err := grpc.NewClient("passthrough:///unused", grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := grpcclient.New(grpcclient.WithConn(conn), grpcclient.WithEndpoint("localhost")); err == nil {
		t.Fatal("ambiguous endpoint")
	}
	client, err := grpcclient.New(grpcclient.WithConn(conn))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pb.NewInventoryServiceOutboxClient(client).ReserveStock(ctx, &pb.ReserveStockRequest{}); !errors.Is(err, grpcclient.ErrOutboxDisabled) {
		t.Fatal(err)
	}
	if err := client.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	if conn.GetState() == connectivity.Shutdown {
		t.Fatal("closed borrowed connection")
	}
	if _, err := pb.NewItemServiceClient(client).GetItem(ctx, &pb.GetItemRequest{}); !errors.Is(err, grpcclient.ErrClosed) {
		t.Fatal(err)
	}
}
