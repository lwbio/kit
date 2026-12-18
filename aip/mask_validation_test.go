package aip_test

import (
	"context"
	"strings"
	"testing"

	kerrors "github.com/go-kratos/kratos/v3/errors"
	pb "github.com/lwbio/kit/internal/testpb"
	"github.com/lwbio/kit/validate"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestUpdateMaskValidation(t *testing.T) {
	const requestID = "f47ac10b-58cc-7372-a567-0e02b2c3d479"
	const id = "projects/default/items/" + requestID
	update := func(paths []string, title, content string) proto.Message {
		return &pb.UpdateItemRequest{RequestId: requestID,
			Item: &pb.Item{Name: id, Title: title, Content: content}, UpdateMask: &fieldmaskpb.FieldMask{Paths: paths},
		}
	}
	tests := []struct {
		name  string
		req   proto.Message
		field string
	}{
		{"ignored_mask", &pb.SyncItemsRequest{RequestId: requestID, Action: "update", Item: &pb.Item{Completed: true}, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"unknown"}}}, ""},
		{"update_name_checked_by_service", &pb.UpdateItemRequest{RequestId: requestID, Item: &pb.Item{Completed: true}, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"completed"}}}, ""},
		{"implicit_selected_title", &pb.UpdateItemRequest{RequestId: requestID, Item: &pb.Item{Name: id, Title: " "}}, ""},
		{"implicit_completed_only", &pb.UpdateItemRequest{RequestId: requestID, Item: &pb.Item{Name: id, Completed: true}}, ""},
		{"empty_mask_ignores_bad_title", update(nil, strings.Repeat("x", 21), ""), ""},
		{"unselected_timestamp", &pb.UpdateItemRequest{RequestId: requestID, Item: &pb.Item{Name: id, CreateTime: &timestamppb.Timestamp{Seconds: 253402300800}}, UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"completed"}}}, ""},
		{"unselected_ignored", update([]string{"completed"}, strings.Repeat("x", 21), strings.Repeat("x", 201)), ""},
		{"selected_title", update([]string{"title"}, "", ""), ""},
		{"selected_content", update([]string{"content"}, "", strings.Repeat("x", 201)), "item.content"},
		{"wildcard", update([]string{"*"}, "ok", ""), ""},
		{"wildcard_blank", update([]string{"*"}, "", ""), ""},
		{"mixed_wildcard", update([]string{"*", "title"}, "ok", ""), "update_mask.paths"},
		{"empty_mask", update(nil, "ok", ""), ""},
		{"readonly_mask", update([]string{"create_time"}, "ok", ""), ""},
	}
	check := validate.Validator()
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
