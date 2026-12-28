package delegation

import (
	"context"
	"errors"

	"github.com/lwbio/kit/auth"
	v1 "github.com/lwbio/kit/auth/api/v1"
	"github.com/lwbio/kit/auth/provider"
)

type verifier struct{ tokens auth.TokenVerifier }

func WithVerifier(v auth.TokenVerifier) auth.Option {
	if v == nil {
		panic("delegation: missing verifier")
	}
	return auth.WithDelegatedVerifier(verifier{v})
}

func (v verifier) VerifyDelegated(ctx context.Context, raw string, svc auth.Service) (*auth.Principal, error) {
	if svc.ClientID == "" {
		return nil, v1.ErrorUnauthenticated("missing machine client")
	}
	p, err := v.tokens.Verify(ctx, raw)
	if errors.Is(err, provider.ErrInvalid) || err == nil && p == nil {
		return nil, v1.ErrorUnauthenticated("invalid delegated identity")
	}
	if err != nil {
		return nil, v1.ErrorAuthUnavailable("delegation unavailable")
	}
	actor, _ := p.Claims["act"].(map[string]any)
	if p.Organization == "" || p.Claims["tokenType"] != "access-token" || p.Claims["type"] == "application" || actor["client_id"] != svc.ClientID {
		return nil, v1.ErrorAccessDenied("invalid delegation binding")
	}
	return p, nil
}
