// Two replicas compete for the same Redis-backed task interval.
package main

import (
	"context"
	"fmt"
	"log"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/lwbio/kit/scheduler"
	"github.com/redis/go-redis/v9"
)

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	client := redis.NewClient(&redis.Options{Addr: "127.0.0.1:18379"})
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := client.Ping(ctx).Err(); err != nil {
		return err
	}
	// Use a fresh namespace per demo. Production replicas share a stable prefix.
	prefix := "example:" + uuid.NewString()
	var runs atomic.Int32
	var group sync.WaitGroup
	for replica := 1; replica <= 2; replica++ {
		jobs, err := scheduler.New(client, prefix, nil, scheduler.Task{
			Name: "reconcile", Interval: time.Hour, Timeout: time.Second,
			Run: func(context.Context) error {
				runs.Add(1)
				fmt.Printf("replica %d reconciled stock\n", replica)
				return nil
			},
		})
		if err != nil {
			return err
		}
		group.Go(func() { jobs.Run(ctx) })
	}
	// End the example before the next five-second poll.
	group.Wait()
	if runs.Load() != 1 {
		return fmt.Errorf("expected one execution, got %d", runs.Load())
	}
	fmt.Println("replicas=2 executions=1")
	return nil
}
