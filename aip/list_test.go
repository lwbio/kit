package aip

import (
	"testing"

	kerrors "github.com/go-kratos/kratos/v3/errors"
	pb "github.com/lwbio/kit/internal/testpb"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"
)

func checkListError(t *testing.T, err error, code int) {
	t.Helper()
	reason := map[int]string{400: "INVALID_LIST_ARGUMENT", 500: "INVALID_LIST_RULES"}[code]
	if err == nil || kerrors.Code(err) != code || kerrors.Reason(err) != reason {
		t.Fatalf("want %d %s, got %v", code, reason, err)
	}
}

func TestListCombinations(t *testing.T) {
	for _, tc := range []struct {
		name                string
		filter, order, page bool
	}{
		{"page", false, false, true}, {"filter", true, false, false}, {"order", false, true, false},
		{"page_filter", true, false, true}, {"page_order", false, true, true}, {"all", true, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var fields []*descriptorpb.FieldDescriptorProto
			if tc.page {
				fields = append(fields, listField("page_size"), listField("page_token"))
			}
			if tc.filter {
				fields = append(fields, listField("filter"))
			}
			if tc.order {
				fields = append(fields, listField("order_by"))
			}
			md := requestDescriptor(t, fields...)
			req := dynamicpb.NewMessage(md)
			if tc.filter {
				req.Set(md.Fields().ByName("filter"), protoreflect.ValueOfString(`title = "ok"`))
			}
			if tc.order {
				req.Set(md.Fields().ByName("order_by"), protoreflect.ValueOfString("title desc"))
			}
			before := proto.Clone(req)
			filter, err := ParseFilter(req)
			if !tc.filter {
				checkListError(t, err, 500)
			} else if err != nil || filter == nil {
				t.Fatalf("filter: %v", err)
			}
			order, err := ParseOrderBy(req)
			if !tc.order {
				checkListError(t, err, 500)
			} else if err != nil || len(order.Fields) != 1 || !order.Fields[0].Desc {
				t.Fatalf("order: %v %v", order, err)
			}
			got, err := NewPager[testItem](req)
			if !tc.page {
				checkListError(t, err, 500)
			} else if err != nil || got.Limit != DefaultPageSize+1 || (got.Filter != nil) != tc.filter || (len(got.OrderBy.Fields) > 1) != tc.order {
				t.Fatalf("list: %+v, %v", got, err)
			}
			if !proto.Equal(before, req) {
				t.Fatal("request modified")
			}
		})
	}
}

func TestListIgnoredAndUnannotated(t *testing.T) {
	for _, skip := range []bool{false, true} {
		fd := listField("filter")
		fd.Options = nil
		if skip {
			fd = ignored(fd)
		}
		md := requestDescriptor(t, fd, listField("page_size"), listField("page_token"))
		req := dynamicpb.NewMessage(md)
		req.Set(md.Fields().ByName("filter"), protoreflect.ValueOfString("invalid !"))
		_, err := ParseFilter(req)
		checkListError(t, err, 500)
		list, err := NewPager[testItem](req)
		if !skip {
			checkListError(t, err, 500)
		} else if err != nil || list.Filter != nil {
			t.Fatalf("ignored filter: %+v %v", list, err)
		}
	}
}

func TestIndependentParsing(t *testing.T) {
	req := &pb.ListItemsRequest{PageSize: -1, Filter: "title =", OrderBy: "completed"}
	_, err := NewPager[testItem](req)
	checkListError(t, err, 400)
	_, err = ParseFilter(req)
	checkListError(t, err, 400)
	_, err = ParseOrderBy(req)
	checkListError(t, err, 400)
	req.Filter = `title = "pump"`
	if _, err := ParseFilter(req); err != nil {
		t.Fatal(err)
	}
}

type testItem struct {
	ID    int64 `aip:"unique"`
	Title string
}
