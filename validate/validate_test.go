package validate

import (
	"context"
	"strings"
	"testing"

	rules "buf.build/gen/go/bufbuild/protovalidate/protocolbuffers/go/buf/validate"
	kerrors "github.com/go-kratos/kratos/v3/errors"
	"github.com/google/uuid"
	v1 "github.com/lwbio/kit/internal/testpb"
	annotations "github.com/lwbio/kit/validate/validatepb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestValidatorRequests(t *testing.T) {
	const requestID = "f47ac10b-58cc-7372-a567-0e02b2c3d479"
	id := "projects/default/items/" + uuid.NewString()
	create := func(title, content string) proto.Message {
		return &v1.CreateItemRequest{RequestId: requestID, Parent: "projects/default", Item: &v1.Item{Title: title, Content: content}}
	}
	update := func(paths []string, title, content string) proto.Message {
		return &v1.UpdateItemRequest{RequestId: requestID,
			Item: &v1.Item{Name: id, Title: title, Content: content}, UpdateMask: &fieldmaskpb.FieldMask{Paths: paths},
		}
	}
	tests := []struct {
		name  string
		req   proto.Message
		field string
	}{
		{"create_name_without_field_rules", &v1.CreateItemRequest{RequestId: requestID, Parent: "projects/default", Item: &v1.Item{Name: "bad", Title: "ok"}}, ""},
		{"update_name_checked_by_service", &v1.UpdateItemRequest{RequestId: requestID, Item: &v1.Item{Completed: true}, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"completed"}}}, ""},
		{"implicit_selected_title", &v1.UpdateItemRequest{RequestId: requestID, Item: &v1.Item{Name: id, Title: " "}}, ""},
		{"implicit_completed_only", &v1.UpdateItemRequest{RequestId: requestID, Item: &v1.Item{Name: id, Completed: true}}, ""},
		{"empty_mask_ignores_bad_title", update(nil, strings.Repeat("x", 21), ""), ""},
		{"sync_delegated_resource", &v1.SyncItemsRequest{RequestId: requestID, Parent: "projects/default", Action: "update", Item: &v1.Item{Completed: true}, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"completed"}}}, ""},
		{"sync_outer_request_id", &v1.SyncItemsRequest{Parent: "projects/default", Action: "create", RequestId: "bad"}, "request_id"},
		{"unicode_limits", create(strings.Repeat("界", 20), strings.Repeat("文", 200)), ""},
		{"title_over", create(strings.Repeat("界", 21), ""), "item.title"},
		{"content_over", create("ok", strings.Repeat("文", 201)), "item.content"},
		{"blank", create(" \t\n\u0085\u00a0\u3000", ""), ""},
		{"required", &v1.CreateItemRequest{RequestId: requestID, Parent: "projects/default"}, "item"},
		{"ignored_output_field", &v1.CreateItemRequest{RequestId: requestID, Parent: "projects/default", Item: &v1.Item{Title: "ok", CreateTime: &timestamppb.Timestamp{Seconds: 253402300800}}}, ""},
		{"unselected_timestamp", &v1.UpdateItemRequest{RequestId: requestID, Item: &v1.Item{Name: id, CreateTime: &timestamppb.Timestamp{Seconds: 253402300800}}, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"completed"}}}, ""},
		{"get_uuid", &v1.GetItemRequest{Name: id}, ""},
		{"get_bad", &v1.GetItemRequest{Name: "bad"}, ""},
		{"delete_zero", &v1.DeleteItemRequest{RequestId: requestID, Name: "projects/default/items/" + uuid.Nil.String()}, ""},
		{"request_id_uppercase", &v1.CreateItemRequest{Parent: "projects/default", Item: &v1.Item{Title: "ok"}, RequestId: strings.ToUpper(requestID)}, ""},
		{"request_id_v7", &v1.CreateItemRequest{Parent: "projects/default", Item: &v1.Item{Title: "ok"}, RequestId: "00000000-0000-7000-8000-000000000001"}, ""},
		{"request_id_zero", &v1.CreateItemRequest{Parent: "projects/default", Item: &v1.Item{Title: "ok"}, RequestId: uuid.Nil.String()}, "request_id"},
		{"request_id_invalid", &v1.CreateItemRequest{Parent: "projects/default", Item: &v1.Item{Title: "ok"}, RequestId: "bad"}, "request_id"},
		{"unselected_ignored", update([]string{"completed"}, strings.Repeat("x", 21), strings.Repeat("x", 201)), ""},
		{"selected_title", update([]string{"title"}, "", ""), ""},
		{"selected_content", update([]string{"content"}, "", strings.Repeat("x", 201)), "item.content"},
		{"wildcard", update([]string{"*"}, "ok", ""), ""},
		{"wildcard_blank", update([]string{"*"}, "", ""), ""},
		{"mixed_wildcard", update([]string{"*", "title"}, "ok", ""), "update_mask.paths"},
		{"empty_mask", update(nil, "ok", ""), ""},
		{"readonly_mask", update([]string{"create_time"}, "ok", ""), ""},
		{"list_all_projects", &v1.ListItemsRequest{Parent: "projects/-"}, ""},
		{"list_zero", &v1.ListItemsRequest{Parent: "projects/default", PageSize: 0}, ""},
		{"list_max", &v1.ListItemsRequest{Parent: "projects/default", PageSize: 100}, ""},
		{"list_negative", &v1.ListItemsRequest{Parent: "projects/default", PageSize: -1}, "page_size"},
		{"watch_over", &v1.WatchItemsRequest{Parent: "projects/default", PageSize: 101}, ""},
	}
	check := Validator()
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			before := proto.Clone(tt.req)
			called := false
			_, err := check(func(context.Context, any) (any, error) { called = true; return nil, nil })(context.Background(), tt.req)
			if tt.field == "" {
				if err != nil || !called {
					t.Fatalf("valid request rejected: %v", err)
				}
			} else if err == nil || called || kerrors.Code(err) != 400 || kerrors.Reason(err) != "VALIDATOR" || !strings.Contains(err.Error(), tt.field) {
				t.Fatalf("expected field %s, called=%v err=%v", tt.field, called, err)
			}
			if !proto.Equal(before, tt.req) {
				t.Fatal("validation modified request")
			}
		})
	}
}

func TestInvalidSchemaFailsPreflight(t *testing.T) {
	options := &descriptorpb.MessageOptions{}
	proto.SetExtension(options, rules.E_Message, &rules.MessageRules{Cel: []*rules.Rule{{Id: proto.String("broken"), Expression: proto.String("this.missing == 1")}}})
	file, err := protodesc.NewFile(&descriptorpb.FileDescriptorProto{
		Name: proto.String("invalid_validation.proto"), Syntax: proto.String("proto3"), Package: proto.String("validationtest"),
		MessageType: []*descriptorpb.DescriptorProto{{Name: proto.String("Invalid"), Options: options}},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := compile([]protoreflect.MessageDescriptor{file.Messages().Get(0)}); err == nil {
		t.Fatal("invalid rule did not fail startup")
	}
}

type incomingStream struct {
	grpc.ServerStream
	request proto.Message
}

func (s incomingStream) Context() context.Context { return context.Background() }
func (s incomingStream) RecvMsg(msg any) error {
	proto.Merge(msg.(proto.Message), s.request)
	return nil
}

func TestStreamValidationAfterReceive(t *testing.T) {
	for _, size := range []int32{20, -1} {
		err := StreamInterceptor()(nil, incomingStream{request: &v1.WatchItemsRequest{Parent: "projects/default", PageSize: size}}, &grpc.StreamServerInfo{}, func(_ any, stream grpc.ServerStream) error {
			req := &v1.WatchItemsRequest{Parent: "projects/default"}
			return stream.RecvMsg(req)
		})
		if size == 20 && err != nil {
			t.Fatal(err)
		}
		if size == -1 && status.Code(err) != codes.InvalidArgument {
			t.Fatalf("unvalidated stream request: %v", err)
		}
	}
}

func TestMaskSchemaPreflight(t *testing.T) {
	for _, tc := range []struct {
		name string
		rule *annotations.FieldMaskRule
	}{
		{"missing", nil}, {"object", &annotations.FieldMaskRule{Object: "absent", Rules: []string{"title"}}},
		{"path", &annotations.FieldMaskRule{Object: "item", Rules: []string{"absent"}}},
		{"readonly", &annotations.FieldMaskRule{Object: "item", Rules: []string{"create_time"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			options := &descriptorpb.FieldOptions{}
			if tc.rule != nil {
				proto.SetExtension(options, annotations.E_Fieldmask, tc.rule)
			}
			file, err := protodesc.NewFile(&descriptorpb.FileDescriptorProto{
				Name: proto.String("mask_schema_" + tc.name + ".proto"), Package: proto.String("masktest"), Syntax: proto.String("proto3"),
				Dependency: []string{"internal/testpb/fixture.proto", "google/protobuf/field_mask.proto"},
				MessageType: []*descriptorpb.DescriptorProto{{Name: proto.String("UpdateRequest"), Field: []*descriptorpb.FieldDescriptorProto{
					{Name: proto.String("item"), Number: proto.Int32(1), Type: descriptorpb.FieldDescriptorProto_TYPE_MESSAGE.Enum(), TypeName: proto.String(".kit.testing.v1.Item")},
					{Name: proto.String("update_mask"), Number: proto.Int32(2), Type: descriptorpb.FieldDescriptorProto_TYPE_MESSAGE.Enum(), TypeName: proto.String(".google.protobuf.FieldMask"), Options: options},
				}}},
			}, protoregistry.GlobalFiles)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := compile([]protoreflect.MessageDescriptor{file.Messages().Get(0)}); err == nil {
				t.Fatal("invalid mask policy passed startup")
			}
		})
	}
}
