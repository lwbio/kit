// Package idem implements request-id idempotency for unary protobuf RPCs.
package idem

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	stderrors "errors"
	"log/slog"
	"strings"
	"time"

	kerrors "github.com/go-kratos/kratos/v3/errors"
	"github.com/go-kratos/kratos/v3/middleware"
	"github.com/go-kratos/kratos/v3/transport"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

// Record contains serialized results, never application DTOs.
type Record struct {
	RequestID, Operation, Fingerprint, Owner, State string
	Response                                        []byte
}

// Store atomically claims IDs and finalizes only their current execution owner.
type Store interface {
	Claim(context.Context, *Record) (*Record, bool, error)
	Finish(context.Context, *Record) error
}

var (
	ErrConflict    = kerrors.BadRequest("REQUEST_ID_CONFLICT", "request_id reused with different operation or arguments")
	ErrProcessing  = kerrors.New(409, "REQUEST_PROCESSING", "request is processing")
	ErrUnknown     = kerrors.New(409, "REQUEST_UNKNOWN", "request outcome is unknown")
	ErrUnavailable = kerrors.ServiceUnavailable("IDEMPOTENCY_UNAVAILABLE", "idempotency storage unavailable")
)

type options struct {
	store           Store
	prefix          string
	finalizeTimeout time.Duration
	redisRetention  time.Duration
}
type Option func(*options)

// Request is transport-independent identity assembled from the complete request.
type Request struct{ ID, Operation, Fingerprint string }

type requestContextKey struct{}
type requestContext struct {
	Request
	message       proto.Message
	transactional bool
}

func requestContextFrom(ctx context.Context) requestContext {
	rc, _ := ctx.Value(requestContextKey{}).(requestContext)
	return rc
}

// RequestFromContext returns the current request identity in either storage mode.
func RequestFromContext(ctx context.Context) Request {
	return requestContextFrom(ctx).Request
}

func WithFinalizeTimeout(timeout time.Duration) Option {
	return func(o *options) { o.finalizeTimeout = timeout }
}

type server struct{ options }

// Server handles all unary protobuf requests with a nonempty GetRequestId.
// With a Redis client or custom store it claims and replays responses directly.
// Without either, it supplies request identity to ExecTransaction.
func Server(cache *redis.Client, opts ...Option) middleware.Middleware {
	o := newOptions(opts...)
	if o.store == nil && cache != nil {
		o.store = NewRequestStore(cache, WithPrefix(o.prefix), WithRedisRetention(o.redisRetention))
	}
	p := &server{options: o}
	return p.middleware()
}

func newOptions(opts ...Option) options {
	o := options{prefix: "idem:requests:", redisRetention: requestRetention, finalizeTimeout: 2 * time.Second}
	for _, opt := range opts {
		opt(&o)
	}
	if o.finalizeTimeout <= 0 {
		panic("idem: finalization timeout must be positive")
	}
	return o
}

func (p *server) middleware() middleware.Middleware {
	return func(next middleware.Handler) middleware.Handler {
		return func(ctx context.Context, req any) (any, error) { return p.handle(ctx, req, next) }
	}
}

func (p *server) handle(ctx context.Context, req any, next middleware.Handler) (any, error) {
	current := requestContextFrom(ctx)
	keyed, ok := req.(interface{ GetRequestId() string })
	if !ok || keyed.GetRequestId() == "" {
		// An unkeyed nested call must not inherit its parent's identity.
		if current.message != nil {
			ctx = context.WithValue(ctx, requestContextKey{}, requestContext{})
		}
		return next(ctx, req)
	}
	tr, ok := transport.FromServerContext(ctx)
	if !ok || tr.Operation() == "" {
		return nil, ErrUnavailable
	}
	op := tr.Operation()
	msg, ok := req.(proto.Message)
	if !ok || msg == nil || !msg.ProtoReflect().IsValid() {
		return nil, ErrUnavailable
	}
	if current.Operation == op && current.message == msg {
		return next(ctx, req)
	}
	record, response, err := p.identify(op, keyed.GetRequestId(), msg)
	if err != nil {
		return nil, err
	}
	rc := requestContext{
		Request:       Request{ID: record.RequestID, Operation: record.Operation, Fingerprint: record.Fingerprint},
		message:       msg,
		transactional: p.store == nil,
	}
	ctx = context.WithValue(ctx, requestContextKey{}, rc)
	if rc.transactional {
		return next(ctx, req)
	}
	stored, fresh, err := p.claim(ctx, record)
	if err != nil {
		return nil, err
	}
	if !fresh {
		return p.replay(record, stored, response)
	}
	return p.execute(ctx, msg, record, next)
}

func (p *server) identify(operation, requestID string, msg proto.Message) (*Record, proto.Message, error) {
	parsed, err := uuid.Parse(requestID)
	if err != nil || len(requestID) != 36 || parsed.Version() != 4 || parsed.Variant() != uuid.RFC4122 {
		return nil, nil, kerrors.BadRequest("INVALID_REQUEST_ID", "request_id must be a hyphenated UUIDv4")
	}
	_, response := resolveMethod(operation, msg)
	if response == nil {
		return nil, nil, ErrUnavailable
	}
	fingerprint, err := Fingerprint(msg)
	if err != nil {
		return nil, nil, ErrUnavailable
	}
	return &Record{RequestID: parsed.String(), Operation: operation, Fingerprint: fingerprint, Owner: uuid.NewString(), State: "PROCESSING"}, response, nil
}
func (p *server) claim(ctx context.Context, record *Record) (*Record, bool, error) {
	stored, fresh, err := p.store.Claim(ctx, record)
	if err != nil || (!fresh && stored == nil) {
		return nil, false, ErrUnavailable
	}
	return stored, fresh, nil
}
func (p *server) replay(record, stored *Record, response proto.Message) (any, error) {
	if stored.Operation != record.Operation || stored.Fingerprint != record.Fingerprint {
		return nil, ErrConflict
	}
	switch stored.State {
	case "SUCCEEDED":
		if err := proto.Unmarshal(stored.Response, response); err != nil {
			return nil, ErrUnknown
		}
		return response, nil
	case "PROCESSING":
		return nil, ErrProcessing
	default:
		return nil, ErrUnknown
	}
}
func (p *server) execute(ctx context.Context, req proto.Message, record *Record, next middleware.Handler) (any, error) {
	outcome := "UNKNOWN"
	// Finalization survives caller cancellation, but is bounded. Panics still
	// propagate to recovery after the record is marked UNKNOWN.
	defer func() {
		count, _ := otel.Meter("github.com/lwbio/kit/idem").Int64Counter("idempotency.executions")
		count.Add(ctx, 1, metric.WithAttributes(attribute.String("operation", record.Operation), attribute.String("outcome", outcome)))
	}()
	finalized := false
	defer func() {
		if !finalized {
			record.State = "UNKNOWN"
			_ = p.finish(ctx, record)
		}
	}()
	reply, callErr := next(ctx, req)
	if callErr != nil {
		slog.ErrorContext(ctx, "idempotent request outcome unknown", "request_id", record.RequestID, "operation", record.Operation, "err", callErr)
		record.State = "UNKNOWN"
		_ = p.finish(ctx, record)
		finalized = true
		return nil, ErrUnknown
	}
	if !p.saveResult(ctx, record, reply) {
		// A failed finish may already have persisted SUCCEEDED; never overwrite it.
		finalized = record.State == "SUCCEEDED"
		return nil, ErrUnknown
	}
	finalized = true
	outcome = "SUCCEEDED"
	return reply, nil
}

func (p *server) saveResult(ctx context.Context, record *Record, reply any) bool {
	msg, ok := reply.(proto.Message)
	if !ok || msg == nil || !msg.ProtoReflect().IsValid() {
		return false
	}
	encoded, err := proto.Marshal(msg)
	if err != nil {
		return false
	}
	record.State, record.Response = "SUCCEEDED", encoded
	return p.finish(ctx, record) == nil
}

func (p *server) finish(ctx context.Context, record *Record) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), p.finalizeTimeout)
	defer cancel()
	err := p.store.Finish(ctx, record)
	if err != nil {
		slog.ErrorContext(ctx, "idempotency finalization failed", "request_id", record.RequestID, "operation", record.Operation, "err", err)
	}
	return err
}

// Fingerprint hashes deterministic protobuf bytes, comparing request UUIDs case-insensitively.
// All other fields retain their original encoding; the caller's message is unchanged.
func Fingerprint(msg proto.Message) (string, error) {
	if msg != nil && msg.ProtoReflect().IsValid() {
		field := msg.ProtoReflect().Descriptor().Fields().ByName("request_id")
		if field != nil && field.Kind() == protoreflect.StringKind && !field.IsList() {
			if id, err := uuid.Parse(msg.ProtoReflect().Get(field).String()); err == nil {
				msg = proto.Clone(msg)
				msg.ProtoReflect().Set(field, protoreflect.ValueOfString(id.String()))
			}
		}
	}
	encoded, err := (proto.MarshalOptions{Deterministic: true}).Marshal(msg)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(encoded)
	return hex.EncodeToString(sum[:]), nil
}
func resolveMethod(operation string, req any) (string, proto.Message) {
	msg, ok := req.(proto.Message)
	if !ok || msg == nil || !msg.ProtoReflect().IsValid() {
		return "", nil
	}
	if msg.ProtoReflect().Descriptor().Fields().ByName("request_id") == nil {
		return "", nil
	}
	name := strings.ReplaceAll(strings.TrimPrefix(operation, "/"), "/", ".")
	desc, err := protoregistry.GlobalFiles.FindDescriptorByName(protoreflect.FullName(name))
	if err != nil {
		return "", nil
	}
	method, ok := desc.(protoreflect.MethodDescriptor)
	if !ok || method.IsStreamingClient() || method.IsStreamingServer() || method.Input().FullName() != msg.ProtoReflect().Descriptor().FullName() {
		return "", nil
	}
	typ, err := protoregistry.GlobalTypes.FindMessageByName(method.Output().FullName())
	if err != nil {
		return "", nil
	}
	return operation, typ.New().Interface()
}

// WriteOptions carries explicit identity for non-transport callers.
type WriteOptions struct{ Request Request }
type WriteOption func(*WriteOptions)

func WithRequest(request Request) WriteOption {
	return func(o *WriteOptions) { o.Request = request }
}
func ResolveRequest(ctx context.Context, opts ...WriteOption) Request {
	options := WriteOptions{Request: RequestFromContext(ctx)}
	for _, opt := range opts {
		if opt != nil {
			opt(&options)
		}
	}
	return options.Request
}

var ErrIdempotencyReplayed = stderrors.New("idempotency result replayed")
var ErrInvalidArgument = kerrors.BadRequest("IDEMPOTENCY_INVALID_ARGUMENT", "invalid idempotency transaction options")

type TxOptions struct {
	Retention time.Duration
	Request   Request
	Result    any
}
type TxOption func(*TxOptions)

// WithRetention sets the SQL replay window for one transaction.
func WithRetention(d time.Duration) TxOption { return func(o *TxOptions) { o.Retention = d } }

// WithIdempotency enables SQL replay. Result is a non-nil pointer or nil for
// success-only operations; inspect it only after success or a successful replay.
func WithIdempotency(request Request, result any) TxOption {
	return func(o *TxOptions) { o.Request, o.Result = request, result }
}

// WithStore supplies a custom response store in place of Redis.
func WithStore(store Store) Option { return func(o *options) { o.store = store } }
