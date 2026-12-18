package aip

import (
	"strings"
	"testing"

	"github.com/lwbio/kit/aip/aippb"
	pb "github.com/lwbio/kit/internal/testpb"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/typepb"
)

// Compile a fresh request descriptor so each case exercises the actual annotation
// without mutating options shared by generated messages.
func compileTestRule(t *testing.T, ext protoreflect.ExtensionType, resource protoreflect.MessageDescriptor, rule *aippb.FieldsRule) error {
	t.Helper()
	var request proto.Message = &pb.ListItemsRequest{}
	field := "filter"
	switch ext {
	case aippb.E_Ordering:
		field = "order_by"
	case aippb.E_Fieldmask:
		request, field = &pb.UpdateItemRequest{}, "update_mask"
	}
	msg := protodesc.ToDescriptorProto(request.ProtoReflect().Descriptor())
	var fields []*descriptorpb.FieldDescriptorProto
	for _, f := range msg.Field {
		if (f.GetName() == "filter" || f.GetName() == "order_by") && f.GetName() != field {
			continue
		}
		fields = append(fields, f)
		if f.GetName() == "item" {
			f.TypeName = proto.String("." + string(resource.FullName()))
		}
		if f.GetName() == field {
			f.Options = &descriptorpb.FieldOptions{}
			if rule != nil {
				proto.SetExtension(f.Options, ext, rule)
			}
		}
	}
	msg.Field = fields
	file, err := protodesc.NewFile(&descriptorpb.FileDescriptorProto{
		Name: proto.String("rules_test.proto"), Package: proto.String("rulestest"), Syntax: proto.String("proto3"),
		Dependency:  []string{resource.ParentFile().Path(), "google/protobuf/field_mask.proto"},
		MessageType: []*descriptorpb.DescriptorProto{msg},
	}, protoregistry.GlobalFiles)
	if err != nil {
		t.Fatal(err)
	}
	md := file.Messages().Get(0)
	return CheckRules(md)
}

func TestFieldsRuleValidation(t *testing.T) {
	typ := (&typepb.Type{}).ProtoReflect().Descriptor()
	mapping := (&structpb.Struct{}).ProtoReflect().Descriptor()
	item := (&pb.Item{}).ProtoReflect().Descriptor()
	for _, ext := range []protoreflect.ExtensionType{aippb.E_Filtering, aippb.E_Ordering, aippb.E_Fieldmask} {
		t.Run(string(ext.TypeDescriptor().Name()), func(t *testing.T) {
			for _, tc := range []struct {
				name             string
				resource         protoreflect.MessageDescriptor
				paths            []string
				listErr, maskErr string
			}{
				{"nested", typ, []string{"source_context.file_name", "name"}, "", ""},
				{"empty_fields", typ, nil, "resource and fields", "resource and fields"},
				{"duplicate", typ, []string{"name", "name"}, "duplicate path", "duplicate path"},
				{"unknown", typ, []string{"missing"}, "unknown path", "unknown path"},
				{"empty_path", typ, []string{""}, "unknown path", "unknown path"},
				{"scalar_child", typ, []string{"name.child"}, "invalid path", "invalid path"},
				{"list_child", typ, []string{"fields.name"}, "invalid path", "invalid path"},
				{"map_child", mapping, []string{"fields.value"}, "invalid path", "invalid path"},
				{"list_leaf", typ, []string{"fields"}, "unsupported field", ""},
				{"map_leaf", mapping, []string{"fields"}, "unsupported field", ""},
				{"message_leaf", typ, []string{"source_context"}, "unsupported field", ""},
				{"identifier", item, []string{"name"}, "", "invalid mutable path"},
				{"output_only", item, []string{"create_time"}, "", "invalid mutable path"},
				{"output_only_parent", item, []string{"create_time.seconds"}, "", "invalid mutable path"},
			} {
				t.Run(tc.name, func(t *testing.T) {
					rule := &aippb.FieldsRule{Resource: string(tc.resource.FullName()), Fields: tc.paths}
					err := compileTestRule(t, ext, tc.resource, rule)
					want := tc.listErr
					if ext == aippb.E_Fieldmask {
						want = tc.maskErr
					}
					if (want == "" && err != nil) || (want != "" && (err == nil || !strings.Contains(err.Error(), want))) {
						t.Fatalf("compile error = %v, want %q", err, want)
					}
				})
			}
			if ext == aippb.E_Fieldmask && compileTestRule(t, ext, typ, nil) == nil {
				t.Fatal("accepted missing mask policy")
			}
			for name, rule := range map[string]*aippb.FieldsRule{

				"empty_resource":   {Fields: []string{"name"}},
				"unknown_resource": {Resource: "test.Unknown", Fields: []string{"name"}},
			} {
				t.Run(name, func(t *testing.T) {
					if err := compileTestRule(t, ext, typ, rule); err == nil {
						t.Fatal("accepted invalid rule")
					}
				})
			}
		})
	}
}
