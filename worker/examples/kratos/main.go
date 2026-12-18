// Kratos starts the worker and cancels its listener on application shutdown.
package main

import (
	"context"
	"fmt"
	"log"
	"time"

	"github.com/go-kratos/kratos/v3"
	"github.com/lwbio/kit/worker"
)

func main() {
	w := worker.New()
	started := make(chan struct{})
	err := w.Register(worker.Continuous("listener", func(ctx context.Context) error {
		fmt.Println("listener started")
		close(started)
		<-ctx.Done()
		fmt.Println("listener stopped")
		return ctx.Err()
	}))
	if err != nil {
		log.Fatal(err)
	}
	app := kratos.New(kratos.Name("worker-example"), kratos.Server(w), kratos.StopTimeout(3*time.Second))
	go func() {
		<-started
		if err := app.Stop(); err != nil {
			log.Fatal(err)
		}
	}()
	if err := app.Run(); err != nil {
		log.Fatal(err)
	}
}
