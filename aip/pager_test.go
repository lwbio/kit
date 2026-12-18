package aip

import (
	"math"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	kerrors "github.com/go-kratos/kratos/v3/errors"
	"github.com/google/uuid"
	"github.com/lwbio/kit/aip/filtering"
	pb "github.com/lwbio/kit/internal/testpb"
	"go.einride.tech/aip/ordering"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func requireTokenError(t *testing.T, err error) {
	t.Helper()
	if err == nil || kerrors.Code(err) != 400 || kerrors.Reason(err) != "INVALID_PAGE_TOKEN" {
		t.Fatalf("expected INVALID_PAGE_TOKEN, got %v", err)
	}
}

func TestPagerBinding(t *testing.T) {
	req := &pb.ListItemsRequest{PageSize: 1, Parent: "projects/demo", Filter: `title = "pump"`, OrderBy: "title"}
	key := WithSigningKey([]byte("test-signing-key"))
	p, err := NewPager[*testItem](req, key)
	if err != nil {
		t.Fatal(err)
	}
	if p.Limit != 2 || !slices.Equal(p.OrderBy.Fields, []ordering.Field{{Path: "title"}, {Path: "id"}}) {
		t.Fatalf("unexpected query %+v", p)
	}
	rows, next, err := p.Result([]*testItem{{42, "pump"}, {43, "pump"}})
	if err != nil || len(rows) != 1 || next == "" {
		t.Fatalf("%v, %q, %v", rows, next, err)
	}
	req.PageToken = next
	req.PageSize = 500
	again, err := NewPager[*testItem](req, key)
	if err != nil || again.Limit != MaxPageSize+1 {
		t.Fatalf("size change: %v", err)
	}
	if _, end, err := again.Result(rows); err != nil || end != "" {
		t.Fatalf("unexpected final token %q: %v", end, err)
	}
	for _, change := range []func(*pb.ListItemsRequest){
		func(q *pb.ListItemsRequest) { q.Parent = "projects/other" },
		func(q *pb.ListItemsRequest) { q.Filter = "" },
		func(q *pb.ListItemsRequest) { q.OrderBy = "title desc" },
		func(q *pb.ListItemsRequest) { q.PageToken += "x" },
	} {
		q := proto.CloneOf(req)
		change(q)
		_, err := NewPager[*testItem](q, key)
		requireTokenError(t, err)
	}
	_, err = NewPager[*testItem](&pb.WatchItemsRequest{Filter: req.Filter, Parent: req.Parent, PageToken: next, OrderBy: req.OrderBy}, key)
	requireTokenError(t, err)
	type alternate struct {
		Title   string
		OtherID int64 `aip:"unique"`
	}
	_, err = NewPager[alternate](req, key)
	requireTokenError(t, err)
	_, err = NewPager[*testItem](req)
	requireTokenError(t, err)
}

func TestMixedOrderCompositeSeek(t *testing.T) {
	type row struct {
		ProjectID int64 `aip:"unique"`
		LocalID   int64 `aip:"id,unique"`
		Title     string
		Created   time.Time `aip:"create_time"`
		Ignored   string    `aip:"-"`
	}
	stamp := time.Unix(12345, 123456789)
	req := &pb.ListItemsRequest{PageSize: 1, OrderBy: "title, create_time desc", Filter: `title = "a" OR title = "b"`}
	p, err := NewPager[row](req)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(p.OrderBy.Fields, []ordering.Field{{Path: "title"}, {Path: "create_time", Desc: true}, {Path: "project_id", Desc: true}, {Path: "id", Desc: true}}) {
		t.Fatalf("order: %v", p.OrderBy)
	}
	boundary := row{2, 5, "a", stamp, ""}
	_, req.PageToken, err = p.Result([]row{boundary, {2, 4, "a", stamp, ""}})
	if err != nil {
		t.Fatal(err)
	}
	p, err = NewPager[row](req)
	if err != nil {
		t.Fatal(err)
	}
	pred, err := filtering.Compile(filtering.And(p.Filter, filtering.Eq("active", filtering.Bool(true))), map[string]string{"title": "string", "create_time": "time", "project_id": "int", "id": "int", "active": "bool"})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		row          row
		active, want bool
	}{
		{boundary, true, false},
		{row{2, 6, "a", stamp, ""}, true, false},
		{row{2, 4, "a", stamp, ""}, true, true},
		{row{1, 6, "a", stamp, ""}, true, true},
		{row{3, 1, "a", stamp, ""}, true, false},
		{row{3, 7, "a", stamp.Add(-time.Nanosecond), ""}, true, true},
		{row{1, 1, "a", stamp.Add(time.Nanosecond), ""}, true, false},
		{row{3, 6, "b", stamp, ""}, true, true},
		{row{3, 6, "b", stamp, ""}, false, false},
		{row{1, 1, "c", stamp, ""}, true, false},
	} {
		r := tc.row
		values := map[string]any{"title": r.Title, "id": r.LocalID, "project_id": r.ProjectID, "create_time": r.Created, "active": tc.active}
		if got := pred.Matches(func(name string) any { return values[name] }); got != tc.want {
			t.Errorf("row %+v, got %v", tc, got)
		}
	}
}

func TestProtoPager(t *testing.T) {
	if err := CheckPager[*pb.Item](); err != nil {
		t.Fatal(err)
	}
	req := &pb.ListItemsRequest{PageSize: 1, OrderBy: "create_time"}
	p, err := NewPager[*pb.Item](req)
	if err != nil {
		t.Fatal(err)
	}
	if p.OrderBy.Fields[1].Path != "name" {
		t.Fatal(p.OrderBy)
	}
	_, req.PageToken, err = p.Result([]*pb.Item{{Name: "items/a", CreateTime: timestamppb.Now()}, {Name: "items/b"}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := NewPager[*pb.Item](req); err != nil {
		t.Fatal(err)
	}
}

func TestPagerInvalidConfiguration(t *testing.T) {
	type missing struct{ ID int64 }
	type unsupported struct {
		Value []byte `aip:"unique"`
	}
	type duplicate struct {
		ID  int64  `aip:"unique"`
		Key string `aip:"id"`
	}
	for _, err := range []error{CheckPager[missing](), CheckPager[unsupported](), CheckPager[duplicate](), CheckPager[int]()} {
		if err == nil {
			t.Fatal("accepted invalid metadata")
		}
	}
	for _, opt := range []PagerOption{WithSigningKey(nil), WithTokenTTL(-1)} {
		_, err := NewPager[testItem](&pb.ListItemsRequest{}, opt)
		checkListError(t, err, 500)
	}
	_, err := NewPager[testItem](&pb.ListItemsRequest{OrderBy: "title,title"})
	checkListError(t, err, 400)
	_, err = NewPager[testItem](&pb.ListItemsRequest{OrderBy: "create_time"})
	checkListError(t, err, 500)
	p, err := NewPager[*testItem](&pb.ListItemsRequest{OrderBy: "title", PageSize: 1})
	if err != nil {
		t.Fatal(err)
	}
	for _, rows := range [][]*testItem{{nil, nil}, {{Title: strings.Repeat("a", 18000)}, nil}} {
		if _, _, err := p.Result(rows); err == nil || kerrors.Reason(err) != "PAGE_TOKEN_ENCODING_FAILED" {
			t.Fatalf("result error: %v", err)
		}
	}
}

func checkCodec[T any](t *testing.T, input T, want any) {
	t.Helper()
	col := sortColumn{typ: reflect.TypeFor[T]()}
	raw, err := col.encode(reflect.ValueOf(struct{ Value T }{input}))
	if err != nil {
		t.Fatal(err)
	}
	value, err := col.decode(raw)
	if err != nil {
		t.Fatal(err)
	}
	literal := value.GetConstExpr()
	var got any
	switch want.(type) {
	case int64:
		got = literal.GetInt64Value()
	case uint64:
		got = literal.GetUint64Value()
	case bool:
		got = literal.GetBoolValue()
	case string:
		got = literal.GetStringValue()
	case time.Time:
		got = literal.GetTimestampValue().AsTime()
	}
	if got != want {
		t.Errorf("decoded %T: got %v, want %v", input, got, want)
	}
}

func TestSortCodecs(t *testing.T) {
	checkCodec(t, int64(math.MinInt64), int64(math.MinInt64))
	checkCodec(t, uint64(math.MaxUint64), uint64(math.MaxUint64))
	checkCodec(t, true, true)
	checkCodec(t, "", "")
	stamp := time.Unix(100, 456).UTC()
	checkCodec(t, stamp, stamp)
	id := uuid.New()
	checkCodec(t, id, id.String())
	for _, bad := range []struct {
		typ  reflect.Type
		data []byte
	}{
		{reflect.TypeFor[int8](), []byte{0xff, 3}},
		{reflect.TypeFor[uint8](), []byte{0x80, 2}},
		{reflect.TypeFor[int64](), []byte{1, 2}},
		{reflect.TypeFor[bool](), []byte{3}},
		{reflect.TypeFor[time.Time](), []byte{3}},
		{reflect.TypeFor[uuid.UUID](), []byte{1}},
		{reflect.TypeFor[string](), []byte{0xff}},
	} {
		if _, err := (sortColumn{typ: bad.typ}).decode(bad.data); err == nil {
			t.Fatalf("accepted %v", bad)
		}
	}
}
