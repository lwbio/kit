package auth

import (
	"context"
	"errors"
	"strings"

	"github.com/lwbio/kit/internal/rpcidentity"
	"google.golang.org/grpc/credentials"
)

type ServiceTokenSource interface {
	Token(context.Context, string) (string, error)
}

// Delegator issues a target-scoped user credential for a synchronous RPC.
type Delegator interface {
	Delegate(ctx context.Context, service, subjectToken, machineToken string) (string, error)
}

type ClientAuth struct {
	outbound  ServiceTokenSource
	delegator Delegator
}

type ClientOption func(*ClientAuth)

func WithDelegator(d Delegator) ClientOption {
	return func(c *ClientAuth) {
		if d == nil || c.delegator != nil {
			panic("auth: invalid delegator")
		}
		c.delegator = d
	}
}

// Client binds the outgoing machine credential source to grpcclient.WithAuth.
func Client(source ServiceTokenSource, opts ...ClientOption) *ClientAuth {
	if source == nil {
		panic("auth: missing token source")
	}
	c := &ClientAuth{outbound: source}
	for _, o := range opts {
		o(c)
	}
	return c
}

type serviceCredentials struct {
	a        *ClientAuth
	audience string
}

func (c serviceCredentials) RequireTransportSecurity() bool { return true }
func (c serviceCredentials) GetRequestMetadata(ctx context.Context, _ ...string) (map[string]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	token, err := c.a.outbound.Token(ctx, c.audience)
	if err != nil || token == "" || strings.ContainsAny(token, " \t\n\r") {
		return nil, errors.New("auth: service credentials unavailable")
	}
	h := map[string]string{"authorization": "Bearer " + token}
	if err := c.attachUser(ctx, token, h); err != nil {
		return nil, err
	}
	return h, nil
}

// Credentials acquires a fresh service credential when the RPC is sent.
func (a *ClientAuth) Credentials(audience string) (credentials.PerRPCCredentials, error) {
	if a == nil || a.outbound == nil || strings.TrimSpace(audience) == "" {
		return nil, errors.New("auth: outbound token source and service audience required")
	}
	return serviceCredentials{a, audience}, nil
}

func (a *ClientAuth) ActorMetadata(ctx context.Context) string {
	actor, _ := ActorFromContext(ctx)
	return actor.Encode()
}

func (c serviceCredentials) attachUser(ctx context.Context, machine string, h map[string]string) error {
	info, ok := credentials.RequestInfoFromContext(ctx)
	if !ok {
		return nil
	}
	method, known := rpcidentity.Lookup(info.Method)
	if !known {
		return unauthorized()
	}
	if !method.RequireUser {
		return nil
	}
	p := current(ctx)
	if c.a.delegator == nil || p.user.UserID == "" || p.raw == "" {
		return unauthorized()
	}
	t, err := c.a.delegator.Delegate(ctx, c.audience, p.raw, machine)
	if err != nil || t == "" || strings.ContainsAny(t, " \t\r\n") {
		return authFailure()
	}
	h[rpcidentity.Header] = "Bearer " + t
	return nil
}
