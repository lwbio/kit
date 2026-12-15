// Package storage demonstrates streaming file transfers over a shared gRPC client.
package storage

import (
	"context"
	"io"

	"github.com/lwbio/kit/grpcclient"
	pb "github.com/lwbio/kit/grpcclient/examples/storage/v1"
	"github.com/lwbio/kit/stream"
)

// Upload sends metadata first, even when src is empty. The caller owns src.
func Upload(ctx context.Context, client *grpcclient.Client, parent, filename string, src io.Reader) (*pb.Object, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	upload, err := pb.NewStorageServiceClient(client).CreateObject(ctx)
	if err != nil {
		return nil, err
	}
	err = upload.Send(&pb.CreateObjectRequest{
		Payload: &pb.CreateObjectRequest_Metadata{
			Metadata: &pb.UploadMetadata{Parent: parent, Filename: filename},
		},
	})
	if err == nil {
		err = stream.SendChunks(ctx, src, 256<<10, func(chunk []byte) error {
			return upload.Send(&pb.CreateObjectRequest{
				Payload: &pb.CreateObjectRequest_Content{Content: chunk},
			})
		})
	}
	if err != nil && err != io.EOF {
		return nil, err
	}
	// When Send returns EOF, receive the final RPC status from the server.
	return upload.CloseAndRecv()
}

// Download opens a reader for the named object. Close it to stop reading early.
func Download(ctx context.Context, client *grpcclient.Client, name string) (io.ReadCloser, error) {
	ctx, cancel := context.WithCancel(ctx)
	download, err := pb.NewStorageServiceClient(client).GetObject(ctx, &pb.GetObjectRequest{Name: name})
	if err != nil {
		cancel()
		return nil, err
	}
	return stream.NewReader(ctx, cancel, func() ([]byte, error) {
		frame, err := download.Recv()
		if err != nil {
			return nil, err
		}
		return frame.Content, nil
	})
}
