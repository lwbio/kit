package workload

import (
	"context"
	"slices"
	"time"

	"github.com/lwbio/kit/actor"
	"github.com/lwbio/kit/internal/rpcmeta"

	"github.com/lwbio/kit/authz"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

// UserVerifier receives only the authenticated peer and sanitized request context.
// SameUser compares the original and refreshed subjects for a running stream.
type UserVerifier interface {
	VerifyUser(context.Context, authz.Method, any, Credential) (context.Context, time.Time, error)
	SameUser(context.Context, context.Context) bool
}

type Server struct {
	Users     UserVerifier
	Contract  *authz.Contract
	ACL       *ACL
	Workloads *Workloads
}

type callerKey struct{}
type identity struct {
	caller Service
	expiry time.Time
	method authz.Method
}

// FromContext returns the direct mTLS peer, never an identity supplied by the request.
func FromContext(ctx context.Context) (Service, bool) {
	id, ok := ctx.Value(callerKey{}).(identity)
	return id.caller, ok && time.Now().Before(id.expiry)
}

// MethodFromContext returns a copy of the authenticated receiver contract.
// Peer verification alone does not establish an invocation. Permissions describe
// requirements, never a list of grants for other resources or methods.
func MethodFromContext(ctx context.Context) (authz.Method, bool) {
	id, ok := ctx.Value(callerKey{}).(identity)
	if !ok || id.method.FullName == "" || !time.Now().Before(id.expiry) {
		return authz.Method{}, false
	}
	m := id.method
	m.Permissions = slices.Clone(m.Permissions)
	return m, true
}

// VerifyPeer is shared with receivers that add their own user checks.
func VerifyPeer(ctx context.Context, w *Workloads, acl *ACL, method string) (Service, time.Time, error) {
	var none Service
	var zero time.Time
	if w == nil || acl == nil {
		return none, zero, status.Error(codes.Unavailable, "missing workload policy")
	}
	p, ok := peer.FromContext(ctx)
	if !ok || p == nil || p.AuthInfo == nil || credentials.CheckSecurityLevel(p.AuthInfo, credentials.PrivacyAndIntegrity) != nil {
		return none, zero, status.Error(codes.Unauthenticated, "secure channel required")
	}
	info, ok := p.AuthInfo.(credentials.TLSInfo)
	if !ok {
		return none, zero, status.Error(codes.Unauthenticated, "verified peer required")
	}
	caller, end, err := w.Verify(info.State)
	if err != nil {
		return none, zero, status.Error(codes.Unauthenticated, "unknown workload")
	}
	allowed, _, err := acl.Check(caller.ID, method)
	if err != nil {
		return none, zero, status.Error(codes.Unavailable, "ACL unavailable")
	}
	if !allowed {
		return none, zero, status.Error(codes.PermissionDenied, "service denied")
	}
	return caller, end, nil
}

// NewServer refuses to expose user methods without an online verifier.
func NewServer(c *authz.Contract, acl *ACL, w *Workloads, users UserVerifier) (*Server, error) {
	if c == nil || acl == nil || w == nil {
		return nil, ErrInvalid
	}
	if users == nil {
		for _, m := range c.Methods() {
			if m.RequireUser {
				return nil, status.Error(codes.FailedPrecondition, "user verifier required")
			}
		}
	}
	return &Server{Contract: c, ACL: acl, Workloads: w, Users: users}, nil
}

func (s Server) authenticate(ctx context.Context, method string, req any) (context.Context, time.Time, error) {
	var zero time.Time
	m, err := s.Contract.Lookup(method)
	if err != nil || m.RequireUser && s.Users == nil {
		return nil, zero, status.Error(codes.PermissionDenied, "method unavailable")
	}
	md, _ := metadata.FromIncomingContext(ctx)
	evidence, err := readCredential(md, m.RequireUser)
	if err != nil {
		return nil, zero, err
	}
	md.Delete(rpcmeta.User)
	md.Delete(rpcmeta.Binding)
	ctx, caller, end, err := AuthenticatePeer(metadata.NewIncomingContext(ctx, md), s.Workloads, s.ACL, method)
	if err != nil {
		return nil, zero, err
	}
	if !m.RequireUser {
		ctx = actor.With(ctx, actor.ServiceActor(caller.ID))
		return context.WithValue(ctx, callerKey{}, identity{caller: caller, expiry: end, method: m}), end, nil
	}
	check := m
	check.Permissions = slices.Clone(m.Permissions)
	verified, expiry, err := s.Users.VerifyUser(ctx, check, req, evidence)
	if err != nil {
		return nil, zero, err
	}
	if expiry.Before(end) {
		end = expiry
	}
	if verified == nil || !time.Now().Before(end) {
		return nil, zero, status.Error(codes.Unauthenticated, "user credential expired")
	}
	return context.WithValue(verified, callerKey{}, identity{caller: caller, expiry: end, method: m}), end, nil
}

// AuthenticatePeer verifies the direct caller and attaches its identity before user checks.
func AuthenticatePeer(ctx context.Context, w *Workloads, acl *ACL, method string) (context.Context, Service, time.Time, error) {
	id, end, e := VerifyPeer(ctx, w, acl, method)
	if e != nil {
		return nil, id, end, e
	}
	return context.WithValue(ctx, callerKey{}, identity{caller: id, expiry: end}), id, end, nil
}

func (s Server) Unary(ctx context.Context, req any, i *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
	ctx, _, e := s.authenticate(ctx, i.FullMethod, req)
	if e != nil {
		return nil, e
	}
	return h(ctx, req)
}

// New binds the receiver policy and starts its reload loop. Pass nil for a machine-only service.
func New(ctx context.Context, id, path string, c *authz.Contract, users UserVerifier) (*Runtime, func(), error) {
	r, e := Outbound(id, path)
	if e != nil {
		return nil, nil, e
	}
	stop, e := r.Bind(ctx, c, users)
	if e != nil {
		return nil, nil, e
	}
	return r, stop, nil
}

// Bind adds one receiver to an outbound runtime after its user verifier has
// been constructed. All connections continue to use the same policy snapshot.
func (r *Runtime) Bind(ctx context.Context, c *authz.Contract, users UserVerifier) (func(), error) {
	if r == nil || c == nil || r.workloads == nil {
		return nil, ErrInvalid
	}
	r.refreshMu.Lock()
	defer r.refreshMu.Unlock()
	if r.Server.Workloads != nil {
		return nil, ErrInvalid
	}
	acl, v, e := LoadACL(c, r.aclPath)
	if e != nil {
		return nil, e
	}
	gate, err := NewServer(c, acl, r.workloads, users)
	if err != nil {
		return nil, err
	}
	lifetime, cancel := context.WithCancel(ctx)
	r.Server = *gate
	r.watching = true
	go func() {
		defer func() { r.refreshMu.Lock(); r.watching = false; r.refreshMu.Unlock() }()
		WatchACL(lifetime, r.aclPath, acl, v, r.workloads, r.bindings)
	}()
	return cancel, nil
}

// MustFromContext is for handlers behind the workload interceptor.
func MustFromContext(ctx context.Context) Service {
	caller, ok := FromContext(ctx)
	if !ok {
		panic("workload: verified caller required")
	}
	return caller
}
