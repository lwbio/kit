// Transfer bytes through a local chunk channel using the stream adapters.
package main

import (
	"context"
	"fmt"
	"io"
	"log"
	"strings"

	"github.com/lwbio/kit/stream"
)

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	chunks := make(chan []byte)
	done := make(chan error, 1)
	const input = "inventory report"
	go func() {
		defer close(chunks)
		done <- stream.SendChunks(ctx, strings.NewReader(input), 5, func(chunk []byte) error {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case chunks <- chunk:
				return nil
			}
		})
	}()
	reader, err := stream.NewReader(ctx, cancel, func() ([]byte, error) {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case chunk, ok := <-chunks:
			if !ok {
				if err := <-done; err != nil {
					return nil, err
				}
				return nil, io.EOF
			}
			fmt.Printf("chunk %q\n", chunk)
			return chunk, nil
		}
	})
	if err != nil {
		log.Fatal(err)
	}
	defer reader.Close()
	data, err := io.ReadAll(reader)
	if err != nil {
		log.Fatal(err)
	}
	if string(data) != input {
		log.Fatal("content changed in transit")
	}
	fmt.Println("received:", string(data))
}
