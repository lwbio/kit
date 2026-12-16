# kit/stream

Use a sender for server-side events and chunk helpers for file transfers.
Import `github.com/lwbio/kit/stream` and the standard packages `time`,
`context` and `io` used below.

## Run the example

Send five-byte chunks over a local channel and read them back through an `io.ReadCloser`. The example checks the reconstructed content.

From the repository root, run the [example](examples/chunks/main.go) with the following command.

```sh
go run ./stream/examples/chunks
```

## Forward server events

This generic handler accepts a generated gRPC or Kratos HTTP server stream.
Validate the request and finish any initial reads before calling `Open` so
HTTP failures can still use an error response.

```go
func forward[T any](server stream.Server[T], events <-chan T) error {
    sender := stream.New[T](server, 5*time.Second)
    if err := sender.Open(); err != nil {
        return err
    }
    ctx := sender.Context()
    for {
        select {
        case <-ctx.Done():
            return ctx.Err()
        case event, ok := <-events:
            if !ok {
                return nil
            }
            if err := sender.Send(ctx, event); err != nil {
                return err
            }
        }
    }
}
```

Use a positive HTTP write timeout. Call `Open` and `Send` sequentially.
`Open` flushes SSE headers even when no events are ready. It does nothing
for gRPC. The sender restores HTTP disconnect cancellation and also accepts
a producer's cancellation signal as the first argument to `Send`. Return
immediately on a send error so gRPC can cancel any blocked write.

## Transfer chunks

```go
func upload(ctx context.Context, src io.Reader, send func([]byte) error) error {
    return stream.SendChunks(ctx, src, 256<<10, send)
}

func download(ctx context.Context, dst io.Writer, recv func(context.Context) ([]byte, error)) error {
    ctx, cancel := context.WithCancel(ctx)
    reader, err := stream.NewReader(ctx, cancel, func() ([]byte, error) {
        return recv(ctx)
    })
    if err != nil {
        return err
    }
    defer reader.Close()
    _, err = io.Copy(dst, reader)
    return err
}
```

`SendChunks` gives each send its own bytes and leaves the source open.
A blocked source read needs its own cancellation mechanism. `NewReader`
receives the first chunk before returning. The receiver must honor the
child context and return `io.EOF` at the end. The reader calls `cancel`
on EOF, failure or close.

See the [storage client](../grpcclient/examples/storage/example.go) for
metadata frames, opening the RPC with a cancellable context and obtaining
the final upload status.
