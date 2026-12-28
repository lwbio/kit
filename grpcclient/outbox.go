package grpcclient

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"

	"buf.build/go/protovalidate"
	kerrors "github.com/go-kratos/kratos/v3/errors"
	"github.com/go-kratos/kratos/v3/transport"
	"github.com/lwbio/kit/grpcclient/grpcclientpb"
	"github.com/lwbio/kit/internal/actorheader"
	"github.com/lwbio/kit/internal/requestid"
	"github.com/lwbio/kit/internal/rpcidentity"
	"github.com/lwbio/kit/outbox"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// Appender is the only dependency of generated outbox clients.
type Appender interface {
	Append(context.Context, string, proto.Message, ...AppendOption) (string, error)
}
type AppendOption func(metadata.MD) error

var keyPattern = regexp.MustCompile("^[a-z0-9_.-]+$")

func checkKey(k string) error {
	switch k {
	case rpcidentity.Header, "authorization", "proxy-authorization", "cookie", "traceparent", "tracestate", "baggage", "content-type", "user-agent", "te":
		return fmt.Errorf("grpcclient: reserved metadata %q", k)
	}
	if !keyPattern.MatchString(k) || strings.HasPrefix(k, "grpc-") {
		return fmt.Errorf("grpcclient: invalid metadata %q", k)
	}
	return nil
}

// WithMetadata replaces forwarded values for the supplied keys.
func WithMetadata(md metadata.MD) AppendOption {
	snapshot := md.Copy()
	return func(dst metadata.MD) error {
		for k, values := range snapshot {
			key := strings.ToLower(k)
			if err := checkKey(key); err != nil {
				return err
			}
			dst[key] = values
		}
		return nil
	}
}

func (c *Client) encodeMetadata(ctx context.Context, opts []AppendOption) (string, error) {
	md := metadata.MD{}
	incoming, _ := metadata.FromIncomingContext(ctx)
	outgoing, _ := metadata.FromOutgoingContext(ctx)
	tr, hasTransport := transport.FromServerContext(ctx)
	for _, key := range c.cfg.forward {
		values := outgoing.Get(key)
		if len(values) == 0 {
			values = incoming.Get(key)
		}
		if len(values) == 0 && hasTransport {
			values = tr.RequestHeader().Values(key)
		}
		if len(values) > 0 {
			md[key] = values
		}
	}
	for _, opt := range opts {
		if opt == nil {
			return "", errors.New("grpcclient: nil append option")
		}
		if err := opt(md); err != nil {
			return "", err
		}
	}
	if c.cfg.auth != nil {
		md.Delete(actorheader.Name)
		if actor := c.cfg.auth.ActorMetadata(ctx); actor != "" {
			md.Set(actorheader.Name, actor)
		}
	}
	// JSON encodes byte slices as base64, including non-UTF8 -bin values.
	encoded := make(map[string][][]byte, len(md))
	for key, values := range md {
		if err := checkKey(key); err != nil {
			return "", err
		}
		for _, v := range values {
			if !strings.HasSuffix(key, "-bin") && strings.IndexFunc(v, func(r rune) bool { return r < 32 || r > 126 }) >= 0 {
				return "", fmt.Errorf("grpcclient: non-ASCII metadata %q", key)
			}
			encoded[key] = append(encoded[key], []byte(v))
		}
	}
	data, err := json.Marshal(encoded)
	return string(data), err
}

func decodeMetadata(data string) (metadata.MD, error) {
	var encoded map[string][][]byte
	if err := json.Unmarshal([]byte(data), &encoded); err != nil {
		return nil, err
	}
	md := metadata.MD{}
	for key, values := range encoded {
		if err := checkKey(key); err != nil {
			return nil, err
		}
		for _, v := range values {
			md.Append(key, string(v))
		}
	}
	return md, nil
}

func methodNames(method string) (protoreflect.FullName, protoreflect.Name, error) {
	service, name, ok := strings.Cut(strings.TrimPrefix(method, "/"), "/")
	if !ok || !strings.HasPrefix(method, "/") || !protoreflect.FullName(service).IsValid() || !protoreflect.Name(name).IsValid() {
		return "", "", fmt.Errorf("grpcclient: invalid method %q", method)
	}
	return protoreflect.FullName(service), protoreflect.Name(name), nil
}

func prepareRequest(method string, req proto.Message, canDelegate bool) (proto.Message, string, error) {
	info, ok := rpcidentity.Lookup(method)
	if !ok {
		return nil, "", fmt.Errorf("grpcclient: unknown method %q", method)
	}
	m := info.Method
	if m == nil || req == nil || !req.ProtoReflect().IsValid() || req.ProtoReflect().Descriptor() != m.Input() {
		return nil, "", fmt.Errorf("grpcclient: invalid method or request type for %s", method)
	}
	if info.RequireUser && !canDelegate {
		return nil, "", errors.New("grpcclient: delegated RPCs cannot be queued")
	}
	field, err := grpcclientpb.OutboxMethod(m)
	if err != nil {
		return nil, "", err
	}
	if field == nil {
		return nil, "", fmt.Errorf("grpcclient: outbox not enabled for %s", method)
	}
	cloned := proto.Clone(req)
	msg := cloned.ProtoReflect()
	id := msg.Get(field).String()
	if id == "" {
		id = requestid.New()
	} else {
		normalized, ok := requestid.Normalize(id)
		if !ok {
			return nil, "", errors.New("grpcclient: request_id must be a hyphenated UUIDv7")
		}
		id = normalized
	}
	msg.Set(field, protoreflect.ValueOfString(id))
	if err := protovalidate.Validate(cloned); err != nil {
		return nil, id, err
	}
	return cloned, id, nil
}

// Append stores a validated copy. The ID identifies the task even on a write error.
func (c *Client) Append(ctx context.Context, method string, req proto.Message, opts ...AppendOption) (string, error) {
	if c.box == nil {
		return "", ErrOutboxDisabled
	}
	if c.cfg.outbox.RelayOnly {
		return "", outbox.ErrWriteDisabled
	}
	if err := c.validateOutbox(method); err != nil {
		return "", err
	}
	cloned, id, err := prepareRequest(method, req, c.cfg.tasks != nil)
	if err != nil {
		return id, err
	}
	md, err := c.encodeMetadata(ctx, opts)
	if err != nil {
		return id, err
	}
	body, err := (proto.MarshalOptions{Deterministic: true}).Marshal(cloned)
	if err != nil {
		return id, err
	}
	headers := map[string]string{"grpc-metadata": md}
	if info, ok := rpcidentity.Lookup(method); !ok {
		return id, errors.New("grpcclient: unknown method")
	} else if info.RequireUser {
		headers["grpc-task"] = "user"
		if err = c.cfg.tasks.Register(ctx, id, method, sha256.Sum256(body)); err != nil {
			return id, err
		}
	}
	return id, c.box.Append(ctx, outbox.Message{
		ID: id, Topic: method, ContentType: "application/proto", Body: body,
		Headers: headers,
	})
}

// rawCodec is scoped to a single invocation and needs no application descriptors.
type rawCodec struct{}

func (rawCodec) Name() string { return "proto" }
func (rawCodec) Marshal(v any) ([]byte, error) {
	b, ok := v.([]byte)
	if !ok {
		return nil, fmt.Errorf("grpcclient: expected protobuf bytes, got %T", v)
	}
	return b, nil
}
func (rawCodec) Unmarshal([]byte, any) error { return nil }

func (d delivery) Deliver(ctx context.Context, msg outbox.Message) error {
	c := d.client
	if _, _, err := methodNames(msg.Topic); err != nil {
		return &outbox.DeliveryError{Kind: outbox.DeliveryErrorPermanent, Code: "INVALID_METHOD", Err: err}
	}
	info, ok := rpcidentity.Lookup(msg.Topic)
	if !ok {
		return &outbox.DeliveryError{Kind: outbox.DeliveryErrorInfrastructure, Code: "MISSING_DESCRIPTOR", Err: fmt.Errorf("grpcclient: link descriptor for %s", msg.Topic)}
	}
	// 已登记的用户任务不能因服务升级而变成纯机器调用。标记仅用于拒绝降级，不能证明授权。
	if mode := msg.Headers["grpc-task"]; mode != "" && (mode != "user" || !info.RequireUser) {
		return &outbox.DeliveryError{Kind: outbox.DeliveryErrorPermanent, Code: "TASK_POLICY_CHANGED", Err: errors.New("grpcclient: task delegation policy changed")}
	}
	if info.RequireUser && (msg.Headers["grpc-task"] != "user" || c == nil || c.cfg.tasks == nil || msg.ID == "") {
		return &outbox.DeliveryError{Kind: outbox.DeliveryErrorPermanent, Code: "DELEGATION_REQUIRED", Err: errors.New("grpcclient: missing task authorization for delegated RPC")}
	}
	if err := c.validateOutbox(msg.Topic); err != nil {
		return &outbox.DeliveryError{Kind: outbox.DeliveryErrorPermanent, Code: "OUTBOX_POLICY_DENIED", Err: err}
	}
	field, err := grpcclientpb.OutboxMethod(info.Method)
	if err != nil || field == nil {
		return &outbox.DeliveryError{Kind: outbox.DeliveryErrorPermanent, Code: "OUTBOX_DISABLED", Err: errors.New("grpcclient: method no longer supports outbox")}
	}
	md, err := decodeMetadata(msg.Headers["grpc-metadata"])
	if err != nil {
		return &outbox.DeliveryError{Kind: outbox.DeliveryErrorPermanent, Code: "INVALID_METADATA", Err: err}
	}
	ctx = metadata.NewOutgoingContext(ctx, md)
	if info.RequireUser {
		ctx, err = c.cfg.tasks.Authorize(ctx, msg.ID, msg.Topic, sha256.Sum256(msg.Body))
		if err != nil {
			kind := outbox.DeliveryErrorPermanent
			if status.Code(err) == codes.Unavailable || status.Code(err) == codes.DeadlineExceeded {
				kind = outbox.DeliveryErrorInfrastructure
			}
			return &outbox.DeliveryError{Kind: kind, Code: "TASK_AUTHORIZATION", Err: err}
		}
		if ctx == nil {
			return &outbox.DeliveryError{Kind: outbox.DeliveryErrorPermanent, Code: "TASK_AUTHORIZATION", Err: errors.New("missing task context")}
		}
	}
	var reply []byte
	err = c.invoke(ctx, msg.Topic, msg.Body, &reply, c.cfg.delivery, grpc.ForceCodec(rawCodec{}), grpc.MaxCallSendMsgSize(c.cfg.outbox.MaxBodyBytes))
	if err == nil {
		return nil
	}
	decision := DeliveryDefault
	if c.cfg.classify != nil {
		decision = c.cfg.classify(ctx, msg.Topic, err)
	}
	if decision == DeliveryDefault {
		decision = DefaultErrorClassifier(ctx, msg.Topic, err)
	}
	kind := outbox.DeliveryErrorRetryable
	switch decision {
	case DeliverySuccess:
		return nil
	case DeliveryPermanent:
		kind = outbox.DeliveryErrorPermanent
	case DeliveryInfrastructure:
		kind = outbox.DeliveryErrorInfrastructure
	}
	reason := kerrors.Reason(err)
	if reason == "" || reason == kerrors.UnknownReason {
		reason = status.Code(err).String()
	}
	return &outbox.DeliveryError{Kind: kind, Code: reason, Err: err}
}

type DeliveryDecision uint8

const (
	DeliveryDefault DeliveryDecision = iota
	DeliverySuccess
	DeliveryRetry
	DeliveryPermanent
	DeliveryInfrastructure
)

type ErrorClassifier func(context.Context, string, error) DeliveryDecision

func DefaultErrorClassifier(ctx context.Context, _ string, err error) DeliveryDecision {
	switch status.Code(err) {
	case codes.OK:
		return DeliverySuccess
	case codes.InvalidArgument, codes.PermissionDenied, codes.NotFound, codes.AlreadyExists, codes.FailedPrecondition, codes.OutOfRange, codes.Unimplemented, codes.DataLoss:
		return DeliveryPermanent
	case codes.Unavailable:
		return DeliveryInfrastructure
	case codes.Canceled:
		if errors.Is(ctx.Err(), context.Canceled) {
			return DeliveryInfrastructure
		}
	}
	return DeliveryRetry
}
