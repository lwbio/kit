package aip

import (
	"strings"
	"sync"
	"testing"

	validate "buf.build/gen/go/bufbuild/protovalidate/protocolbuffers/go/buf/validate"
	"github.com/lwbio/kit/aip/aippb"
	pb "github.com/lwbio/kit/internal/testpb"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
)

func requestDescriptor(t *testing.T, fields ...*descriptorpb.FieldDescriptorProto) protoreflect.MessageDescriptor {
	t.Helper()
	file, err := protodesc.NewFile(&descriptorpb.FileDescriptorProto{
		Name: proto.String("test.proto"), Package: proto.String("test"), Syntax: proto.String("proto3"),
		MessageType: []*descriptorpb.DescriptorProto{{Name: proto.String("Request"), Field: fields}},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	return file.Messages().Get(0)
}

func listField(name protoreflect.Name) *descriptorpb.FieldDescriptorProto {
	fd := (&pb.ListItemsRequest{}).ProtoReflect().Descriptor().Fields().ByName(name)
	return protodesc.ToFieldDescriptorProto(fd)
}

func ignored(fd *descriptorpb.FieldDescriptorProto) *descriptorpb.FieldDescriptorProto {
	fd.Options = &descriptorpb.FieldOptions{}
	proto.SetExtension(fd.Options, validate.E_Field, &validate.FieldRules{Ignore: validate.Ignore_IGNORE_ALWAYS.Enum()})
	return fd
}

func TestRuleBindings(t *testing.T) {
	for _, name := range []protoreflect.Name{"filter", "order_by"} {
		t.Run(string(name), func(t *testing.T) {
			wrongName := listField(name)
			wrongName.Name = proto.String("keyword")
			wrongType := listField(name)
			wrongType.Type = descriptorpb.FieldDescriptorProto_TYPE_INT32.Enum()
			repeated := listField(name)
			repeated.Label = descriptorpb.FieldDescriptorProto_LABEL_REPEATED.Enum()
			for _, fd := range []*descriptorpb.FieldDescriptorProto{wrongName, wrongType, repeated} {
				if err := CheckRules(requestDescriptor(t, fd)); err == nil {
					t.Fatalf("accepted %v", fd)
				}
			}
		})
	}
	for _, name := range []string{"keyword", "update_mask"} {
		fd := listField("filter")
		fd.Name = proto.String(name)
		fd.Options = &descriptorpb.FieldOptions{}
		proto.SetExtension(fd.Options, aippb.E_Fieldmask, &aippb.FieldsRule{Resource: "kit.testing.v1.Item", Fields: []string{"title"}})
		err := CheckRules(requestDescriptor(t, fd))
		if err == nil || (!strings.Contains(err.Error(), "must annotate") && !strings.Contains(err.Error(), "expected google.protobuf.FieldMask")) {
			t.Fatalf("mask binding %s: %v", name, err)
		}
	}
	order := listField("order_by")
	proto.SetExtension(order.Options, aippb.E_Ordering, &aippb.FieldsRule{Resource: "kit.testing.v1.ListItemsRequest", Fields: []string{"parent"}})
	if err := CheckRules(requestDescriptor(t, listField("filter"), order)); err == nil || !strings.Contains(err.Error(), "same resource") {
		t.Fatalf("inconsistent resources: %v", err)
	}
}

func TestListPreflight(t *testing.T) {
	unannotated := listField("filter")
	unannotated.Options = nil
	badSize := listField("page_size")
	badSize.Type = descriptorpb.FieldDescriptorProto_TYPE_STRING.Enum()
	for _, fields := range [][]*descriptorpb.FieldDescriptorProto{
		{unannotated, listField("order_by")},
		{listField("filter"), listField("page_size")},
		{listField("order_by"), listField("page_token")},
		{listField("filter"), badSize, listField("page_token")},
	} {
		if err := CheckRules(requestDescriptor(t, fields...)); err == nil {
			t.Fatalf("accepted %v", fields)
		}
	}
	if err := CheckRules(requestDescriptor(t, unannotated, badSize)); err != nil {
		t.Fatalf("unannotated input: %v", err)
	}
}

func TestRecursiveRules(t *testing.T) {
	for _, skip := range []bool{false, true} {
		child := &descriptorpb.FieldDescriptorProto{Name: proto.String("child"), Number: proto.Int32(1), Type: descriptorpb.FieldDescriptorProto_TYPE_MESSAGE.Enum(), TypeName: proto.String(".test.Child")}
		if skip {
			child = ignored(child)
		}
		self := &descriptorpb.FieldDescriptorProto{Name: proto.String("self"), Number: proto.Int32(2), Type: descriptorpb.FieldDescriptorProto_TYPE_MESSAGE.Enum(), TypeName: proto.String(".test.Request")}
		file, err := protodesc.NewFile(&descriptorpb.FileDescriptorProto{
			Name: proto.String("recursive.proto"), Package: proto.String("test"), Syntax: proto.String("proto3"),
			MessageType: []*descriptorpb.DescriptorProto{
				{Name: proto.String("Request"), Field: []*descriptorpb.FieldDescriptorProto{self, child}},
				{Name: proto.String("Child"), Field: []*descriptorpb.FieldDescriptorProto{listField("filter"), listField("page_size")}},
			},
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		err = CheckRules(file.Messages().Get(0))
		if (err == nil) != skip {
			t.Fatalf("ignored=%t, err=%v", skip, err)
		}
	}
}

func TestRuleCache(t *testing.T) {
	good := requestDescriptor(t, listField("filter"))
	bad := requestDescriptor(t, listField("filter"), listField("page_token"))
	var wg sync.WaitGroup
	for range 24 {
		wg.Go(func() {
			r, err := rulesFor(good)
			if err != nil || r.filter == nil {
				t.Errorf("valid descriptor: %v", err)
				return
			}
			if again, _ := rulesFor(good); again != r {
				t.Error("cache returned different compiled rules")
			}
			_, first := rulesFor(bad)
			if _, second := rulesFor(bad); first == nil || first != second {
				t.Errorf("error not cached: %v, %v", first, second)
			}
		})
	}
	wg.Wait()
}
