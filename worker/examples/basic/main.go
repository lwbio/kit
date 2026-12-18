// Run an immediate tick and one more interval before stopping.
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/lwbio/kit/worker"
)

func main() {
	w := worker.New()
	ticks := make(chan struct{}, 2)
	err := w.Register(worker.Every("refresh", 100*time.Millisecond, func(ctx context.Context) error {
		info, _ := worker.FromContext(ctx)
		fmt.Println(info.Name, info.ScheduledAt.Format(time.RFC3339Nano))
		select {
		case ticks <- struct{}{}:
		case <-ctx.Done():
		}
		return nil
	}))
	if err != nil {
		log.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := w.Start(ctx); err != nil {
		log.Fatal(err)
	}
	for range 2 {
		select {
		case <-ticks:
		case <-ctx.Done():
			log.Fatal(ctx.Err())
		}
	}
	if err := w.Stop(ctx); err != nil {
		log.Fatal(err)
	}
}
