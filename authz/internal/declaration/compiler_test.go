package declaration

import (
	"github.com/lwbio/kit/authz/authzpb"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"testing"
)

func TestCompile(t *testing.T) {
	public := &descriptorpb.MethodOptions{}
	proto.SetExtension(public, authzpb.E_Permission, &authzpb.Permission{Permissions: []string{"order.read"}})
	bad := proto.Clone(public).(*descriptorpb.MethodOptions)
	proto.SetExtension(bad, authzpb.E_RequireUser, false)
	delegated := &descriptorpb.MethodOptions{}
	proto.SetExtension(delegated, authzpb.E_RequireUser, true)
	malformed := &descriptorpb.MethodOptions{}
	proto.SetExtension(malformed, authzpb.E_Permission, &authzpb.Permission{Permissions: []string{"invalid"}})
	for _, tc := range []struct {
		name          string
		first, second *descriptorpb.MethodOptions
		valid         bool
	}{
		{"missing", public, nil, true}, {"public", public, public, true}, {"conflict", public, bad, false}, {"invalid code", malformed, public, false}, {"ordinary and delegated", nil, delegated, true}, {"mixed", public, delegated, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			method := func(name string, opts *descriptorpb.MethodOptions) *descriptorpb.MethodDescriptorProto {
				return &descriptorpb.MethodDescriptorProto{Name: proto.String(name), InputType: proto.String(".example.Input"), OutputType: proto.String(".example.Input"), Options: opts}
			}
			file, err := protodesc.NewFile(&descriptorpb.FileDescriptorProto{
				Name: proto.String("check.proto"), Package: proto.String("example"), Syntax: proto.String("proto3"),
				MessageType: []*descriptorpb.DescriptorProto{{Name: proto.String("Input")}},
				Service:     []*descriptorpb.ServiceDescriptorProto{{Name: proto.String("Orders"), Method: []*descriptorpb.MethodDescriptorProto{method("Read", tc.first), method("Update", tc.second)}}},
			}, nil)
			if err != nil {
				t.Fatal(err)
			}
			files := new(protoregistry.Files)
			if err := files.RegisterFile(file); err != nil {
				t.Fatal(err)
			}
			if _, err := Compile(files); (err == nil) != tc.valid {
				t.Fatalf("valid=%t err=%v", tc.valid, err)
			}
		})
	}
}
