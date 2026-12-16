package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log"
	"net"
	"sync"
	"time"

	"github.com/lwbio/kit/grpcclient"
	pb "github.com/lwbio/kit/grpcclient/examples/storage/v1"
	"github.com/lwbio/kit/stream"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type storage struct {
	pb.UnimplementedStorageServiceServer
	mu      sync.Mutex
	objects map[string][]byte
}

func (s *storage) CreateObject(upload pb.StorageService_CreateObjectServer) error {
	first, err := upload.Recv()
	if err != nil {
		return err
	}
	meta := first.GetMetadata()
	if meta.GetParent() == "" || meta.GetFilename() == "" {
		return status.Error(codes.InvalidArgument, "expected upload metadata")
	}
	name := meta.Parent + "/" + meta.Filename
	var data []byte
	for {
		frame, err := upload.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		chunk, ok := frame.Payload.(*pb.CreateObjectRequest_Content)
		if !ok || len(chunk.Content) > 256<<10 {
			return status.Error(codes.InvalidArgument, "invalid chunk")
		}
		data = append(data, chunk.Content...)
	}
	// Only publish the object once the whole upload has arrived.
	s.mu.Lock()
	s.objects[name] = data
	s.mu.Unlock()
	return upload.SendAndClose(&pb.Object{Name: name})
}

func (s *storage) GetObject(req *pb.GetObjectRequest, download pb.StorageService_GetObjectServer) error {
	s.mu.Lock()
	data, ok := s.objects[req.Name]
	s.mu.Unlock()
	if !ok {
		return status.Error(codes.NotFound, "object missing")
	}
	return stream.SendChunks(download.Context(), bytes.NewReader(data), 256<<10, func(chunk []byte) error {
		return download.Send(&pb.GetObjectResponse{Content: chunk})
	})
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	server := grpc.NewServer()
	pb.RegisterStorageServiceServer(server, &storage{objects: make(map[string][]byte)})
	go func() {
		if err := server.Serve(lis); err != nil {
			log.Print(err)
			cancel()
		}
	}()
	defer server.Stop()

	client, err := grpcclient.New(grpcclient.WithEndpoint(lis.Addr().String()), grpcclient.WithInsecure())
	if err != nil {
		return err
	}
	defer client.Stop(context.Background())
	if err := client.Start(ctx); err != nil {
		return err
	}
	for _, file := range []struct {
		name string
		data []byte
	}{
		{"report.txt", bytes.Repeat([]byte("inventory\n"), 60000)},
		{"empty.txt", nil},
	} {
		object, err := Upload(ctx, client, "projects/demo", file.name, bytes.NewReader(file.data))
		if err != nil {
			return err
		}
		reader, err := Download(ctx, client, object.Name)
		if err != nil {
			return err
		}
		received, err := io.ReadAll(reader)
		reader.Close()
		if err != nil {
			return err
		}
		if !bytes.Equal(received, file.data) {
			return fmt.Errorf("%s: contents changed", object.Name)
		}
		fmt.Printf("%s: verified %d bytes\n", object.Name, len(received))
	}
	return nil
}
