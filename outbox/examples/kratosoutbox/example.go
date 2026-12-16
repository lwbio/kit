// Command kratosoutbox shows how to wire an existing Kratos API to GORM and AMQP.
// Replace the fixture protobuf import with your application's event definitions.
package main

import (
	"context"
	"errors"
	"log/slog"

	"github.com/go-kratos/kratos/v3"
	kerrors "github.com/go-kratos/kratos/v3/errors"
	"github.com/go-kratos/kratos/v3/middleware"
	"github.com/go-kratos/kratos/v3/transport"
	kgrpc "github.com/go-kratos/kratos/v3/transport/grpc"
	"github.com/lwbio/kit/auth"
	"github.com/lwbio/kit/grpcclient"
	"github.com/lwbio/kit/idem"
	pb "github.com/lwbio/kit/internal/testpb"
	"github.com/lwbio/kit/pubsub"
	gormtx "github.com/lwbio/kit/transaction/gorm"
	"google.golang.org/protobuf/types/known/emptypb"
	"gorm.io/gorm"
)

// Data adapts the application's existing idempotency-aware transaction interface.
type Data struct{ *gormtx.Manager }

func (d *Data) ExecTx(ctx context.Context, fn func(context.Context) error, opts ...idem.TxOption) error {
	return idem.ExecTransaction(ctx, d.Manager, fn, opts...)
}

type itemRepo struct {
	data      *Data
	publisher *pubsub.Publisher
}

func (r *itemRepo) Create(ctx context.Context, id string) error {
	return r.data.DB(ctx).Exec("INSERT INTO items (id) VALUES (?)", id).Error
}

func (r *itemRepo) Created(ctx context.Context, id string) error {
	_, err := r.publisher.Append(ctx, pb.Event_EVENT_ITEM_CREATED, &pb.ItemCreatedEvent{Id: id},
		pubsub.WithRoutingKey("items.created"), pubsub.WithErrorOnUnroutable())
	return err
}

type Items struct {
	tx interface {
		ExecTx(context.Context, func(context.Context) error, ...idem.TxOption) error
	}
	repo *itemRepo
}

// Create receives the request identity from the Kratos idempotency middleware.
func (s *Items) Create(ctx context.Context, id string) error {
	err := s.tx.ExecTx(ctx, func(ctx context.Context) error {
		if err := s.repo.Create(ctx, id); err != nil {
			return err
		}
		return s.repo.Created(ctx, id)
	})
	if errors.Is(err, idem.ErrIdempotencyReplayed) {
		return nil
	}
	return err
}

// Run takes the application's open GORM pool and its HTTP or gRPC server factory.
// Apply outbox.Migrate, idem.Migrate and the items migration (id VARCHAR(64)
// PRIMARY KEY, ENGINE=InnoDB) before startup.
func Run(ctx context.Context, db *gorm.DB, rabbitURL string, api func(*Items) transport.Server) error {
	runtime, err := pubsub.New(rabbitURL)
	if err != nil {
		return err
	}
	tx, err := gormtx.New(db)
	if err != nil {
		return err
	}
	data := &Data{Manager: tx}
	publisher, err := pubsub.NewPublisher(runtime, pubsub.WithNamespace("production"),
		pubsub.WithEvents(pb.Event_EVENT_ITEM_CREATED), pubsub.WithOutbox(data.Manager))
	if err != nil {
		return err
	}
	items := &Items{tx: data, repo: &itemRepo{data: data, publisher: publisher}}
	return kratos.New(kratos.Name("items"), kratos.Context(ctx), kratos.Server(api(items), publisher)).Run()
}

// Each service owns its database. Only the orders service needs the outbox table.
type orders struct {
	pb.UnimplementedOrderServiceServer
	data   *Data
	events *pubsub.Publisher
	stock  pb.InventoryServiceOutboxClient
}

type inventory struct {
	pb.UnimplementedInventoryServiceServer
	data *Data
}

// Both commands return an empty response, including on a successful replay.
func (d *Data) command(ctx context.Context, fn func(context.Context) error) (*emptypb.Empty, error) {
	identity := idem.RequestFromContext(ctx)
	if identity.ID == "" {
		return nil, kerrors.BadRequest("REQUEST_ID_REQUIRED", "missing request_id")
	}
	err := d.ExecTx(ctx, fn)
	if err != nil && !errors.Is(err, idem.ErrIdempotencyReplayed) {
		return nil, err
	}
	return &emptypb.Empty{}, nil
}

func (s *orders) CreateOrder(ctx context.Context, r *pb.CreateOrderRequest) (*emptypb.Empty, error) {
	return s.data.command(ctx, func(ctx context.Context) error {
		if err := s.data.DB(ctx).Exec("INSERT INTO orders (id, sku_id, quantity) VALUES (?, ?, ?)", r.OrderId, r.SkuId, r.Quantity).Error; err != nil {
			return err
		}
		event := &pb.OrderCreatedEvent{OrderId: r.OrderId, SkuId: r.SkuId, Quantity: r.Quantity}
		// Keep the transaction context so auth.Publisher can snapshot the actor.
		if _, err := s.events.Append(ctx, pb.Event_EVENT_ORDER_CREATED, event, pubsub.WithRoutingKey("orders.created"), pubsub.WithErrorOnUnroutable()); err != nil {
			return err
		}
		// Give each downstream call its own ID, even within one order.
		_, err := s.stock.ReserveStock(ctx, &pb.ReserveStockRequest{OrderId: r.OrderId, SkuId: r.SkuId, Quantity: r.Quantity})
		return err
	})
}

func (s *inventory) ReserveStock(ctx context.Context, r *pb.ReserveStockRequest) (*emptypb.Empty, error) {
	if r.Quantity <= 0 || r.SkuId == "" || r.OrderId == "" {
		return nil, kerrors.BadRequest("INVALID_RESERVATION", "invalid order, SKU or quantity")
	}
	return s.data.command(ctx, func(ctx context.Context) error {
		result := s.data.DB(ctx).Exec("UPDATE inventory SET quantity=quantity-? WHERE sku_id=? AND quantity>=?", r.Quantity, r.SkuId, r.Quantity)
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected == 0 {
			return kerrors.BadRequest("INSUFFICIENT_STOCK", "insufficient stock")
		}
		return nil
	})
}

func commandServer(addr string, before ...middleware.Middleware) *kgrpc.Server {
	chain := append(before, idem.Server(nil))
	return kgrpc.NewServer(kgrpc.Address(addr), kgrpc.Middleware(chain...))
}

// RunOrders uses a plaintext inventory endpoint for local development.
func RunOrders(ctx context.Context, db *gorm.DB, addr, rabbitURL, inventoryAddr string) error {
	return runOrders(ctx, db, addr, rabbitURL, inventoryAddr, nil)
}

// RunAuthenticatedOrders verifies the caller before idempotency processing.
// Use a local endpoint or terminate TLS at a trusted proxy for this example.
func RunAuthenticatedOrders(ctx context.Context, db *gorm.DB, addr, rabbitURL, inventoryAddr string, opts ...auth.Option) error {
	security, err := auth.New(ctx, opts...)
	if err != nil {
		return err
	}
	defer security.Close()
	return runOrders(ctx, db, addr, rabbitURL, inventoryAddr, security)
}

func runOrders(ctx context.Context, db *gorm.DB, addr, rabbitURL, inventoryAddr string, security *auth.Auth) error {
	tx, err := gormtx.New(db)
	if err != nil {
		return err
	}
	runtime, err := pubsub.New(rabbitURL)
	if err != nil {
		return err
	}
	events, err := pubsub.NewPublisher(
		runtime,
		pubsub.WithEvents(pb.Event_EVENT_ORDER_CREATED),
		pubsub.WithPublisherMiddleware(auth.Publisher()),
		pubsub.WithOutbox(tx))
	if err != nil {
		return err
	}
	var before []middleware.Middleware
	options := []grpcclient.Option{grpcclient.WithEndpoint(inventoryAddr), grpcclient.WithOutbox(tx)}
	if security == nil {
		options = append(options, grpcclient.WithInsecure())
	} else {
		before = append(before, security.User())
		options = append(options, grpcclient.WithServiceName("inventory-service"), grpcclient.WithAuth(security))
	}
	client, err := grpcclient.New(options...)
	if err != nil {
		return err
	}
	api := commandServer(addr, before...)
	pb.RegisterOrderServiceServer(api, &orders{data: &Data{tx}, events: events, stock: pb.NewInventoryServiceOutboxClient(client)})
	return kratos.New(kratos.Name("orders"), kratos.Context(ctx), kratos.Server(api, events, client)).Run()
}

// RunOrderAudit consumes the orders.created routing key in a separate process.
func RunOrderAudit(ctx context.Context, rabbitURL string) error {
	runtime, err := pubsub.New(rabbitURL)
	if err != nil {
		return err
	}
	sub, err := pubsub.NewSubscriber(runtime, pubsub.WithSubscriberMiddleware(auth.Subscriber()))
	if err != nil {
		return err
	}
	if err := sub.Subscribe(auditOrder, pb.Event_EVENT_ORDER_CREATED,
		pubsub.WithSubscription("order-audit"), pubsub.WithBindingKeys("orders.created")); err != nil {
		return err
	}
	return kratos.New(kratos.Name("order-audit"), kratos.Context(ctx), kratos.Server(sub)).Run()
}

func auditOrder(ctx context.Context, event *pb.OrderCreatedEvent) error {
	// The actor is unverified audit metadata. Never authorize an action with it.
	logger := slog.With("order_id", event.OrderId)
	if actor, ok := auth.ActorFromContext(ctx); ok {
		logger = logger.With("actor_type", actor.Type, "actor_id", actor.ID,
			"actor_name", actor.Name, "tenant_id", actor.TenantID, "app_id", actor.AppID)
	}
	logger.InfoContext(ctx, "order created")
	return nil
}

func RunInventory(ctx context.Context, db *gorm.DB, addr string) error {
	return runInventory(ctx, db, addr)
}

// RunAuthenticatedInventory accepts traffic behind a trusted TLS proxy.
// Restrict the plaintext listener to the proxy.
func RunAuthenticatedInventory(ctx context.Context, db *gorm.DB, addr string, opts ...auth.Option) error {
	security, err := auth.New(ctx, opts...)
	if err != nil {
		return err
	}
	defer security.Close()
	return runInventory(ctx, db, addr, security.Service())
}

func runInventory(ctx context.Context, db *gorm.DB, addr string, before ...middleware.Middleware) error {
	tx, err := gormtx.New(db)
	if err != nil {
		return err
	}
	api := commandServer(addr, before...)
	pb.RegisterInventoryServiceServer(api, &inventory{data: &Data{tx}})
	return kratos.New(kratos.Name("inventory"), kratos.Context(ctx), kratos.Server(api)).Run()
}
