package aip_test

import (
	"slices"
	"strings"
	"testing"

	"github.com/lwbio/kit/aip"
	pb "github.com/lwbio/kit/internal/testpb"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
)

func TestUpdatePaths(t *testing.T) {
	for _, tc := range []struct {
		name string
		mask *fieldmaskpb.FieldMask
		want []string
	}{
		{"implicit", nil, []string{"title"}},
		{"empty", &fieldmaskpb.FieldMask{}, []string{}},
		{"all", &fieldmaskpb.FieldMask{Paths: []string{"*"}}, []string{"title", "content", "completed"}},
		{"explicit", &fieldmaskpb.FieldMask{Paths: []string{"title", "completed", "create_time", "title"}}, []string{"completed", "title"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := &pb.UpdateItemRequest{Item: &pb.Item{Title: "test"}, UpdateMask: tc.mask}
			before := proto.Clone(req)
			got, err := aip.UpdatePaths(req)
			if err != nil || got == nil || !slices.Equal(got, tc.want) {
				t.Fatalf("UpdatePaths() = %#v, %v, want %#v", got, err, tc.want)
			}
			if !proto.Equal(req, before) {
				t.Fatal("UpdatePaths modified the request")
			}
		})
	}
}

func TestUpdatePathsRequiresPolicy(t *testing.T) {
	req := &pb.SyncItemsRequest{Item: &pb.Item{}}
	target, paths, err := aip.ResolveUpdateMask(req)
	if err != nil || target != nil || paths != nil {
		t.Fatalf("ignored update mask resolved to %v, %v, %v", target, paths, err)
	}
	if _, err := aip.UpdatePaths(req); err == nil {
		t.Fatal("accepted ignored update mask")
	}
}

func TestMaskRejectsAmbiguousResource(t *testing.T) {
	request := protodesc.ToDescriptorProto((&pb.UpdateItemRequest{}).ProtoReflect().Descriptor())
	request.Field = append(request.Field, &descriptorpb.FieldDescriptorProto{
		Name: proto.String("other_item"), Number: proto.Int32(4),
		Type: descriptorpb.FieldDescriptorProto_TYPE_MESSAGE.Enum(), TypeName: proto.String(".kit.testing.v1.Item"),
	})
	file, err := protodesc.NewFile(&descriptorpb.FileDescriptorProto{
		Name: proto.String("ambiguous.proto"), Package: proto.String("masktest"), Syntax: proto.String("proto3"),
		Dependency:  []string{"internal/testpb/fixture.proto", "google/protobuf/field_mask.proto"},
		MessageType: []*descriptorpb.DescriptorProto{request},
	}, protoregistry.GlobalFiles)
	if err != nil {
		t.Fatal(err)
	}
	err = aip.CheckRules(file.Messages().Get(0))
	if err == nil || !strings.Contains(err.Error(), "ambiguous fieldmask resource") {
		t.Fatalf("expected ambiguous resource error, got %v", err)
	}
}
