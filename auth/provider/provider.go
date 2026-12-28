// Package provider defines capabilities shared by authentication adapters.
package provider

import (
	"context"

	"github.com/lwbio/kit/auth/identity"
)

var ErrInvalid = identity.ErrInvalid
var ErrUnavailable = identity.ErrUnavailable

type Subject = identity.Subject
type Principal = identity.Principal
type Identity = identity.Identity
type IdentityMapper = identity.IdentityMapper

func DefaultIdentity(ctx context.Context, p Principal) (Identity, error) {
	return identity.DefaultIdentity(ctx, p)
}

type AuthorizationRequest struct {
	RedirectURI, State, Nonce, CodeChallenge string
	Reauth                                   bool
}

type AuthenticationRequest struct{ RedirectURI, Code, Nonce, CodeVerifier string }
type Authenticator interface {
	// Issuer and ClientID isolate login state even when several apps share Redis.
	Issuer() string
	ClientID() string
	Authorize(context.Context, AuthorizationRequest) (string, error)
	Authenticate(context.Context, AuthenticationRequest) (*Principal, error)
}

type UserStatus = identity.UserStatus

const (
	StatusUnknown  = identity.StatusUnknown
	StatusActive   = identity.StatusActive
	StatusDisabled = identity.StatusDisabled
	StatusDeleted  = identity.StatusDeleted
)

type UserStatusProvider = identity.UserStatusProvider

type LogoutRequest struct {
	RedirectURI, SessionID string
	All                    bool
}

type LogoutProvider interface {
	LogoutURL(context.Context, LogoutRequest) (string, error)
}

type LogoutEvent = identity.LogoutEvent
type LogoutTokenVerifier interface {
	VerifyLogoutToken(context.Context, string) (*LogoutEvent, error)
}

type TokenVerifier interface {
	Verify(context.Context, string) (*Principal, error)
}
