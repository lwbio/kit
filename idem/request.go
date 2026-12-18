package idem

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sync/atomic"

	"github.com/lwbio/kit/internal/requestid"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

type Request struct{ ID, Operation, Fingerprint string }
type requestKey struct{}
type scope struct {
	request Request
	scoped  bool
	called  *atomic.Bool
}

func NewRequestID() string { return requestid.New() }

func current(ctx context.Context) *scope {
	s, _ := ctx.Value(requestKey{}).(*scope)
	return s
}

// WithRequest starts a non-RPC attempt. Do validates the supplied identity.
func WithRequest(ctx context.Context, r Request) context.Context {
	if id, ok := requestid.Normalize(r.ID); ok {
		r.ID = id
	}
	return withRequest(ctx, r, false)
}

// WithScopedRequest accepts opaque non-RPC IDs. The storage key is stable
// within namespace and disjoint from UUID request IDs.
func WithScopedRequest(ctx context.Context, namespace string, r Request) context.Context {
	if namespace == "" || r.ID == "" {
		r.ID = ""
		return withRequest(ctx, r, false)
	}
	sum := sha256.Sum256([]byte(fmt.Sprintf("%d:%s%s", len(namespace), namespace, r.ID)))
	r.ID = "scoped:" + hex.EncodeToString(sum[:])
	return withRequest(ctx, r, true)
}

func withRequest(ctx context.Context, r Request, scoped bool) context.Context {
	called := new(atomic.Bool)
	if parent := current(ctx); parent != nil {
		called = parent.called
	}
	return context.WithValue(ctx, requestKey{}, &scope{request: r, called: called, scoped: scoped})
}

func RequestFromContext(ctx context.Context) Request {
	if s := current(ctx); s != nil {
		return s.request
	}
	return Request{}
}

// Fingerprint normalizes request_id without mutating the caller's message.
func Fingerprint(msg proto.Message) (string, error) {
	if msg == nil || !msg.ProtoReflect().IsValid() {
		return "", ErrInvalidArgument
	}
	if keyed, ok := msg.(requestIDGetter); ok {
		raw := keyed.GetRequestId()
		if id, ok := requestid.Normalize(raw); ok && raw != id {
			// Reflection is only needed to write a canonical UUID into the copy.
			f := msg.ProtoReflect().Descriptor().Fields().ByName("request_id")
			if f == nil || f.Kind() != protoreflect.StringKind || f.IsList() {
				return "", ErrInvalidArgument
			}
			msg = proto.Clone(msg)
			msg.ProtoReflect().Set(f, protoreflect.ValueOfString(id))
		}
	}
	data, err := (proto.MarshalOptions{Deterministic: true}).Marshal(msg)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:]), nil
}
