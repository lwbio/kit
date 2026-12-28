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
	authmq "github.com/lwbio/kit/auth/pubsub"
	"github.com/lwbio/kit/authz"
	"github.com/lwbio/kit/grpcclient"
	"github.com/lwbio/kit/idem"
	pb "github.com/lwbio/kit/internal/testpb"
	"github.com/lwbio/kit/pubsub"
	gormtx "github.com/lwbio/kit/transaction/gorm"
	"google.golang.org/protobuf/types/known/emptypb"
	"gorm.io/gorm"
)

type inventoryPolicy struct{}

func (inventoryPolicy) ValidateMethod(method string) error {
	if method != pb.InventoryService_ReserveStock_FullMethodName {
		return errors.New("unsupported outbox method")
	}
	return nil
}

type Data struct {
	*gormtx.Manager
	commands idem.Executor
}

func newData(tx *gormtx.Manager) *Data { return &Data{Manager: tx, commands: idem.SQL(tx)} }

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

type Items struct{ repo *itemRepo }

func (s *Items) Create(ctx context.Context, id string) error {
	_, _, err := idem.Do(ctx, s.repo.data.commands, func(ctx context.Context) (struct{}, error) {
		if err := s.repo.Create(ctx, id); err != nil {
			return struct{}{}, err
		}
		return struct{}{}, s.repo.Created(ctx, id)
	})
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
	data := newData(tx)
	publisher, err := pubsub.NewPublisher(runtime, pubsub.WithNamespace("production"),
		pubsub.WithEvents(pb.Event_EVENT_ITEM_CREATED), pubsub.WithOutbox(data.Manager))
	if err != nil {
		return err
	}
	items := &Items{repo: &itemRepo{data: data, publisher: publisher}}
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
	reply, _, err := idem.Do(ctx, d.commands, func(ctx context.Context) (*emptypb.Empty, error) {
		return &emptypb.Empty{}, fn(ctx)
	})
	return reply, err
}

func (s *orders) CreateOrder(ctx context.Context, r *pb.CreateOrderRequest) (*emptypb.Empty, error) {
	return s.data.command(ctx, func(ctx context.Context) error {
		if err := s.data.DB(ctx).Exec("INSERT INTO orders (id, sku_id, quantity) VALUES (?, ?, ?)", r.OrderId, r.SkuId, r.Quantity).Error; err != nil {
			return err
		}
		event := &pb.OrderCreatedEvent{OrderId: r.OrderId, SkuId: r.SkuId, Quantity: r.Quantity}
		// Keep the transaction context so authmq.Publisher can snapshot the actor.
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
	chain := append(before, idem.Server())
	return kgrpc.NewServer(kgrpc.Address(addr), kgrpc.Middleware(chain...))
}

// RunOrders uses a plaintext inventory endpoint for local development.
func RunOrders(ctx context.Context, db *gorm.DB, addr, rabbitURL, inventoryAddr string) error {
	return runOrders(ctx, db, addr, rabbitURL, inventoryAddr, nil, nil)
}

// RunAuthenticatedOrders verifies the caller before idempotency processing.
// Use a local endpoint or terminate TLS at a trusted proxy for this example.
func RunAuthenticatedOrders(ctx context.Context, db *gorm.DB, addr, rabbitURL, inventoryAddr string, verifier auth.TokenVerifier, policy *authz.Policy, source auth.ServiceTokenSource) error {
	return runOrders(ctx, db, addr, rabbitURL, inventoryAddr, auth.Client(source), []middleware.Middleware{auth.Server(auth.WithBearer(verifier)), authz.Server(policy)})
}

func runOrders(ctx context.Context, db *gorm.DB, addr, rabbitURL, inventoryAddr string, security *auth.ClientAuth, before []middleware.Middleware) error {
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
		pubsub.WithPublisherMiddleware(authmq.Publisher()),
		pubsub.WithOutbox(tx))
	if err != nil {
		return err
	}

	options := []grpcclient.Option{grpcclient.WithEndpoint(inventoryAddr), grpcclient.WithOutboxPolicy(inventoryPolicy{}), grpcclient.WithOutbox(tx)}
	if security == nil {
		options = append(options, grpcclient.WithInsecure())
	} else {

		options = append(options, grpcclient.WithServiceName("inventory-service"), grpcclient.WithAuth(security))
	}
	client, err := grpcclient.New(options...)
	if err != nil {
		return err
	}
	api := commandServer(addr, before...)
	pb.RegisterOrderServiceServer(api, &orders{data: newData(tx), events: events, stock: pb.NewInventoryServiceOutboxClient(client)})
	return kratos.New(kratos.Name("orders"), kratos.Context(ctx), kratos.Server(api, events, client)).Run()
}

// RunOrderAudit consumes the orders.created routing key in a separate process.
func RunOrderAudit(ctx context.Context, rabbitURL string) error {
	runtime, err := pubsub.New(rabbitURL)
	if err != nil {
		return err
	}
	sub, err := pubsub.NewSubscriber(runtime, pubsub.WithSubscriberMiddleware(authmq.Subscriber()))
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
func RunAuthenticatedInventory(ctx context.Context, db *gorm.DB, addr string, verifier auth.ServiceTokenVerifier, policy *authz.Policy) error {
	return runInventory(ctx, db, addr, auth.Server(auth.WithService(verifier)), authz.Server(policy))
}

func runInventory(ctx context.Context, db *gorm.DB, addr string, before ...middleware.Middleware) error {
	tx, err := gormtx.New(db)
	if err != nil {
		return err
	}
	api := commandServer(addr, before...)
	pb.RegisterInventoryServiceServer(api, &inventory{data: newData(tx)})
	return kratos.New(kratos.Name("inventory"), kratos.Context(ctx), kratos.Server(api)).Run()
}
