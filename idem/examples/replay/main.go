// Retry a real unary RPC with one request ID and a Redis response store.
package main

import (
	"context"
	"fmt"
	"log"
	"net"
	"sync/atomic"
	"time"

	kgrpc "github.com/go-kratos/kratos/v3/transport/grpc"
	"github.com/google/uuid"
	"github.com/lwbio/kit/idem"
	pb "github.com/lwbio/kit/internal/testpb"
	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

type items struct {
	pb.UnimplementedItemServiceServer
	calls    atomic.Int32
	executor idem.Executor
}

func (s *items) CreateItem(ctx context.Context, req *pb.CreateItemRequest) (*pb.Item, error) {
	item, _, err := idem.Do(ctx, s.executor, func(context.Context) (*pb.Item, error) {
		s.calls.Add(1)
		return &pb.Item{Name: req.Parent + "/items/" + uuid.NewString(), Title: req.Item.Title}, nil
	})
	return item, err
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cache := redis.NewClient(&redis.Options{Addr: "127.0.0.1:18379"})
	defer cache.Close()
	if err := cache.Ping(ctx).Err(); err != nil {
		return err
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	defer listener.Close()
	server := kgrpc.NewServer(kgrpc.Listener(listener), kgrpc.Middleware(idem.Server()))
	svc := &items{executor: idem.Redis(cache)}
	pb.RegisterItemServiceServer(server, svc)
	go func() {
		if err := server.Start(ctx); err != nil {
			log.Print(err)
			cancel()
		}
	}()
	defer server.Stop(ctx)

	conn, err := grpc.NewClient(listener.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return err
	}
	defer conn.Close()
	client := pb.NewItemServiceClient(conn)
	req := &pb.CreateItemRequest{Parent: "projects/demo", RequestId: idem.NewRequestID(), Item: &pb.Item{Title: "pump"}}
	first, err := client.CreateItem(ctx, req)
	if err != nil {
		return err
	}
	retry, err := client.CreateItem(ctx, req)
	if err != nil {
		return err
	}
	if first.Name != retry.Name || svc.calls.Load() != 1 {
		return fmt.Errorf("retry did not replay the original response")
	}
	fmt.Printf("calls=2 executions=1 replayed=%s\n", retry.Name)
	req.Item.Title = "valve"
	_, err = client.CreateItem(ctx, req)
	if status.Code(err) != codes.InvalidArgument || svc.calls.Load() != 1 {
		return fmt.Errorf("expected a request ID conflict, got %v", err)
	}
	fmt.Println("same ID with changed payload rejected")
	return nil
}
