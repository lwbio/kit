// Two replicas share a versioned initialization task.
package main

import (
	"context"
	"fmt"
	"log"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/lwbio/kit/worker"
	workerredis "github.com/lwbio/kit/worker/redis"
	"github.com/redis/go-redis/v9"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	client := redis.NewClient(&redis.Options{Addr: "127.0.0.1:18379", ContextTimeoutEnabled: true})
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := client.Ping(ctx).Err(); err != nil {
		return err
	}
	// Use a fresh namespace per demo. Production replicas share a stable namespace.
	c, err := workerredis.New(client, "example:"+uuid.NewString())
	if err != nil {
		return err
	}
	var runs atomic.Int32
	for replica := 1; replica <= 2; replica++ {
		w := worker.New(worker.WithCoordinator(c))
		err := w.Register(worker.Once("init", func(context.Context) error {
			runs.Add(1)
			fmt.Printf("replica %d initialized data\n", replica)
			return nil
		}, worker.WithDistributed("v2")))
		if err != nil {
			return err
		}
		if err := w.Start(ctx); err != nil {
			return err
		}
		defer w.Stop(context.Background())
	}
	<-ctx.Done()
	if runs.Load() != 1 {
		return fmt.Errorf("expected one execution, got %d", runs.Load())
	}
	fmt.Println("replicas=2 executions=1")
	return nil
}
