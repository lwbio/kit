package main

import (
	"context"
	"database/sql"
	"fmt"
	"log"
	"time"

	kgrpc "github.com/go-kratos/kratos/v3/transport/grpc"
	"github.com/google/uuid"
	actormq "github.com/lwbio/kit/actor/pubsub"
	"github.com/lwbio/kit/grpcclient"
	"github.com/lwbio/kit/idem"
	pb "github.com/lwbio/kit/internal/testpb"
	"github.com/lwbio/kit/outbox"
	"github.com/lwbio/kit/pubsub"
	gormtx "github.com/lwbio/kit/transaction/gorm"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
)

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := run(ctx); err != nil {
		log.Fatal(err)
	}
}

// The local demo shares a schema. Each RPC still starts its own SQL transaction.
func prepare(ctx context.Context, tx *gormtx.Manager, sku string) error {
	if err := idem.Migrate(ctx, tx); err != nil {
		return err
	}
	if err := outbox.Migrate(ctx, tx); err != nil {
		return err
	}
	db := tx.DB(ctx)
	if err := db.Exec("CREATE TABLE IF NOT EXISTS orders (id VARCHAR(64) PRIMARY KEY, sku_id VARCHAR(64), quantity INT) ENGINE=InnoDB").Error; err != nil {
		return err
	}
	if err := db.Exec("CREATE TABLE IF NOT EXISTS inventory (sku_id VARCHAR(64) PRIMARY KEY, quantity INT) ENGINE=InnoDB").Error; err != nil {
		return err
	}
	return db.Exec("INSERT INTO inventory (sku_id,quantity) VALUES (?,10)", sku).Error
}

func serve(ctx context.Context, server *kgrpc.Server) (string, error) {
	endpoint, err := server.Endpoint()
	if err != nil {
		return "", err
	}
	go func() {
		if err := server.Start(ctx); err != nil {
			log.Printf("serve %s: %v", endpoint, err)
		}
	}()
	return endpoint.Host, nil
}

func run(ctx context.Context) error {
	db, err := gorm.Open(mysql.Open("demo:demo@tcp(127.0.0.1:18306)/demo?parseTime=true&timeout=3s"))
	if err != nil {
		return err
	}
	pool, err := db.DB()
	if err != nil {
		return err
	}
	defer pool.Close()
	tx, err := gormtx.New(db)
	if err != nil {
		return err
	}
	// Keep prior demo runs separate, including their pending deliveries.
	id := uuid.NewString()
	req := &pb.CreateOrderRequest{OrderId: id, SkuId: "sku-" + id, Quantity: 3, RequestId: idem.NewRequestID()}
	if err := prepare(ctx, tx, req.SkuId); err != nil {
		return err
	}

	stockAPI := commandServer("127.0.0.1:0")
	pb.RegisterInventoryServiceServer(stockAPI, &inventory{data: newData(tx)})
	addr, err := serve(ctx, stockAPI)
	if err != nil {
		return err
	}
	defer stockAPI.Stop(ctx)
	stock, err := grpcclient.New(grpcclient.WithEndpoint(addr), grpcclient.WithInsecure(), grpcclient.WithDestinationName(id), grpcclient.WithOutboxPolicy(inventoryPolicy{}), grpcclient.WithOutbox(tx))
	if err != nil {
		return err
	}
	defer stock.Stop(context.Background())
	if err := stock.Start(ctx); err != nil {
		return err
	}

	broker, err := pubsub.New("amqp://demo:demo@127.0.0.1:18672/")
	if err != nil {
		return err
	}
	publisher, err := pubsub.NewPublisher(broker, pubsub.WithEvents(pb.Event_EVENT_ORDER_CREATED),
		pubsub.WithPublisherMiddleware(actormq.Publisher()), pubsub.WithDestinationName(id), pubsub.WithOutbox(tx))
	if err != nil {
		return err
	}
	if err := publisher.Start(ctx); err != nil {
		return err
	}
	defer publisher.Stop(context.Background())
	// Outbox publishers declare exchanges asynchronously. Bind before ordering.
	for publisher.State() != pubsub.Ready {
		select {
		case <-ctx.Done():
			return fmt.Errorf("waiting for exchange: %w (publisher: %v)", ctx.Err(), publisher.LastError())
		case <-time.After(50 * time.Millisecond):
		}
	}
	sub, err := pubsub.NewSubscriber(broker, pubsub.WithSubscriberMiddleware(actormq.Subscriber()))
	if err != nil {
		return err
	}
	audited := make(chan struct{}, 1)
	handle := func(ctx context.Context, event *pb.OrderCreatedEvent) error {
		if event.OrderId != id {
			return nil
		}
		if err := auditOrder(ctx, event); err != nil {
			return err
		}
		select {
		case audited <- struct{}{}:
		default:
		}
		return nil
	}
	if err := sub.Subscribe(handle, pb.Event_EVENT_ORDER_CREATED, pubsub.WithSubscription("demo-audit"), pubsub.WithBindingKeys("orders.created")); err != nil {
		return err
	}
	if err := sub.Start(ctx); err != nil {
		return err
	}
	defer sub.Stop(context.Background())

	api := commandServer("127.0.0.1:0")
	pb.RegisterOrderServiceServer(api, &orders{data: newData(tx), events: publisher, stock: pb.NewInventoryServiceOutboxClient(stock)})
	endpoint, err := serve(ctx, api)
	if err != nil {
		return err
	}
	defer api.Stop(ctx)
	conn, err := grpc.NewClient(endpoint, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	client := pb.NewOrderServiceClient(conn)
	for range 2 {
		if _, err := client.CreateOrder(ctx, req); err != nil {
			return fmt.Errorf("create order: %w", err)
		}
	}
	select {
	case <-audited:
	case <-ctx.Done():
		return fmt.Errorf("waiting for audit: %w", ctx.Err())
	}
	return verify(ctx, pool, req)
}

func verify(ctx context.Context, db *sql.DB, req *pb.CreateOrderRequest) error {
	// Broker confirmation, audit processing and inventory commit can race.
	for {
		var tasks, delivered int
		if err := db.QueryRowContext(ctx, "SELECT COUNT(*), COUNT(delivered_at) FROM outbox_messages WHERE destination=?", req.OrderId).Scan(&tasks, &delivered); err != nil {
			return err
		}
		if tasks != 2 {
			return fmt.Errorf("expected two outbox messages, got %d", tasks)
		}
		if delivered == 2 {
			break
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("delivered %d of 2 tasks: %w", delivered, ctx.Err())
		case <-time.After(50 * time.Millisecond):
		}
	}
	var remaining int
	if err := db.QueryRowContext(ctx, "SELECT i.quantity FROM orders o JOIN inventory i ON i.sku_id=o.sku_id WHERE o.id=?", req.OrderId).Scan(&remaining); err != nil {
		return err
	}
	if remaining != 7 {
		return fmt.Errorf("expected 7 units remaining, got %d", remaining)
	}
	fmt.Println("CreateOrder calls=2 orders=1 delivered=2 audited=true remaining=7")
	return nil
}
