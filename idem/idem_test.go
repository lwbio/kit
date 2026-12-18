package idem

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/go-kratos/kratos/v3/transport"
	"github.com/google/uuid"
	pb "github.com/lwbio/kit/internal/testpb"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
)

type operationTransport struct{ transport.Transporter }

func (operationTransport) Operation() string { return pb.ItemService_CreateItem_FullMethodName }

func request() Request { return Request{ID: NewRequestID(), Operation: "create", Fingerprint: "abc"} }

type direct struct{}

func (direct) execute(ctx context.Context, _ Request, fn callback) ([]byte, error) {
	_, err := fn(ctx)
	return nil, err
}

func TestServer(t *testing.T) {
	ctx := transport.NewServerContext(t.Context(), operationTransport{})
	req := &pb.CreateItemRequest{Parent: "first"}
	id := NewRequestID()
	var calls int
	handler := Server()(func(ctx context.Context, _ any) (any, error) {
		calls++
		r := RequestFromContext(ctx)
		if r.ID != id || r.Operation != pb.ItemService_CreateItem_FullMethodName {
			t.Fatal(r)
		}
		original := proto.Clone(req).(*pb.CreateItemRequest)
		original.RequestId = id
		fp, _ := Fingerprint(original)
		if fp != r.Fingerprint {
			t.Fatal("UUID case changed fingerprint")
		}
		original.Parent = "second"
		if changed, _ := Fingerprint(original); changed == fp {
			t.Fatal("missing payload in fingerprint")
		}
		_, err := Server()(func(nested context.Context, _ any) (any, error) {
			if RequestFromContext(nested) != (Request{}) {
				t.Fatal("identity leaked")
			}
			return nil, nil
		})(ctx, &pb.GetItemRequest{})
		if err != nil {
			t.Fatal(err)
		}
		return "ok", nil
	})
	for _, bad := range []string{"", uuid.NewString(), uuid.Nil.String(), "invalid", strings.ReplaceAll(id, "-", ""), "urn:uuid:" + id, id[:19] + "0" + id[20:]} {
		req.RequestId = bad
		if _, err := handler(ctx, req); !errors.Is(err, ErrInvalidRequestID) {
			t.Fatalf("%q: %v", bad, err)
		}
	}
	req.RequestId = strings.ToUpper(id)
	if _, err := handler(t.Context(), req); !errors.Is(err, ErrUnavailable) {
		t.Fatal(err)
	}
	original := proto.Clone(req)
	if reply, err := handler(ctx, req); reply != "ok" || err != nil || calls != 1 || !proto.Equal(original, req) {
		t.Fatal(reply, err, calls)
	}
}

func TestFingerprintPreservesMaskOrder(t *testing.T) {
	m := &pb.UpdateItemRequest{RequestId: NewRequestID(), UpdateMask: &fieldmaskpb.FieldMask{Paths: []string{"title", "content"}}}
	a, _ := Fingerprint(m)
	m.UpdateMask.Paths = []string{"content", "title"}
	if b, _ := Fingerprint(m); a == b {
		t.Fatal("mask reordered")
	}
}

func TestExecutionBoundary(t *testing.T) {
	fn := func(context.Context) (int, error) { return 42, nil }
	for _, tc := range []struct {
		ctx  context.Context
		want error
	}{
		{t.Context(), ErrMissingRequest},
		{WithRequest(t.Context(), Request{ID: uuid.NewString()}), ErrInvalidRequestID},
		{WithRequest(t.Context(), Request{ID: NewRequestID()}), ErrMissingRequest},
	} {
		if _, replay, err := Do(tc.ctx, direct{}, fn); replay || !errors.Is(err, tc.want) {
			t.Fatal(err)
		}
	}
	ctx := WithRequest(t.Context(), request())
	var calls atomic.Int32
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			_, _, err := Do(ctx, direct{}, func(ctx context.Context) (int, error) {
				calls.Add(1)
				if _, _, err := Do(WithRequest(ctx, request()), direct{}, fn); !errors.Is(err, ErrAlreadyExecuted) {
					t.Error(err)
				}
				return 42, nil
			})
			if err != nil && !errors.Is(err, ErrAlreadyExecuted) {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if calls.Load() != 1 {
		t.Fatal(calls.Load())
	}
}

func roundTrip[T any](t *testing.T, want T) {
	t.Helper()
	data, err := encode(want)
	if err != nil {
		t.Fatal(err)
	}
	got, err := decode[T](data)
	if err != nil {
		t.Fatal(err, string(data))
	}
	if msg, ok := any(want).(proto.Message); ok {
		if !proto.Equal(msg, any(got).(proto.Message)) {
			t.Fatal(got)
		}
	} else if !reflect.DeepEqual(got, want) {
		t.Fatal(got)
	}
}
func TestCodec(t *testing.T) {
	roundTrip(t, &pb.Item{Title: "test"})
	roundTrip(t, &emptypb.Empty{})
	roundTrip(t, struct{}{})
	roundTrip(t, map[string][]int{"values": {1, 2}})
	roundTrip(t, 123)
	data, _ := encode(&pb.Item{})
	if _, err := decode[*emptypb.Empty](data); !errors.Is(err, ErrUnavailable) {
		t.Fatal(err)
	}
	if _, err := decode[int]([]byte("invalid")); !errors.Is(err, ErrUnavailable) {
		t.Fatal(err)
	}
	if _, err := encode((*pb.Item)(nil)); !errors.Is(err, ErrUnavailable) {
		t.Fatal(err)
	}
}

func TestInvalidConfiguration(t *testing.T) {
	for _, fn := range []func(){func() { Redis(nil) }, func() { SQL(nil) }, func() { configure(false, []Option{WithPrefix("")}) }, func() { configure(true, []Option{WithRetention(0)}) }} {
		func() {
			defer func() {
				if recover() == nil {
					t.Error("expected panic")
				}
			}()
			fn()
		}()
	}
}

// A protobuf wrapper can expose the descriptor without the generated getter.
type withoutGetter struct{ proto.Message }

func TestServerGetter(t *testing.T) {
	ctx := transport.NewServerContext(t.Context(), operationTransport{})
	h := Server()(func(ctx context.Context, _ any) (any, error) {
		if RequestFromContext(ctx) != (Request{}) {
			t.Fatal("unexpected identity")
		}
		return nil, nil
	})
	if _, err := h(ctx, withoutGetter{&pb.CreateItemRequest{}}); err != nil {
		t.Fatal(err)
	}
}

func TestServerClonedRequest(t *testing.T) {
	ctx := transport.NewServerContext(t.Context(), operationTransport{})
	req := &pb.CreateItemRequest{RequestId: NewRequestID()}
	fn := func(context.Context) (int, error) { return 1, nil }
	h := Server()(func(ctx context.Context, _ any) (any, error) {
		if _, _, err := Do(ctx, direct{}, fn); err != nil {
			t.Fatal(err)
		}
		return Server()(func(ctx context.Context, _ any) (any, error) {
			_, _, err := Do(ctx, direct{}, fn)
			return nil, err
		})(ctx, proto.Clone(req))
	})
	if _, err := h(ctx, req); !errors.Is(err, ErrAlreadyExecuted) {
		t.Fatalf("duplicate execution: %v", err)
	}
}
