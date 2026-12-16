// Package provider defines capabilities shared by authentication adapters.
package provider

import (
	"context"
	"errors"
)

var ErrInvalid = errors.New("provider: invalid credential")
var ErrUnavailable = errors.New("provider: unavailable")

type Subject struct{ Issuer, ID, Organization string }
type Principal struct {
	Issuer, Subject, SessionID, Organization string
	Claims                                   map[string]any
}

func (p Principal) Key() Subject {
	return Subject{Issuer: p.Issuer, ID: p.Subject, Organization: p.Organization}
}

type Identity struct{ UserID, Username, DisplayName, Avatar string }
type IdentityMapper func(context.Context, Principal) (Identity, error)

func DefaultIdentity(_ context.Context, p Principal) (Identity, error) {
	field := func(keys ...string) string {
		for _, k := range keys {
			if s, _ := p.Claims[k].(string); s != "" {
				return s
			}
		}
		return ""
	}
	return Identity{UserID: p.Subject, Username: field("preferred_username", "name"), DisplayName: field("displayName", "name"), Avatar: field("picture", "avatar")}, nil
}

type AuthorizationRequest struct {
	RedirectURI, State, Nonce, CodeChallenge string
	Reauth                                   bool
}

type AuthenticationRequest struct{ RedirectURI, Code, Nonce, CodeVerifier string }
type Authenticator interface {
	// Issuer and ClientID isolate session stores even when several apps share Redis.
	Issuer() string
	ClientID() string
	Authorize(context.Context, AuthorizationRequest) (string, error)
	Authenticate(context.Context, AuthenticationRequest) (*Principal, error)
}

type UserStatus uint8

const (
	StatusUnknown UserStatus = iota
	StatusActive
	StatusDisabled
	StatusDeleted
)

type UserStatusProvider interface {
	UserStatus(context.Context, Subject) (UserStatus, error)
}

type LogoutRequest struct {
	RedirectURI, SessionID string
	All                    bool
}

type LogoutProvider interface {
	LogoutURL(context.Context, LogoutRequest) (string, error)
}

type LogoutEvent struct{ Issuer, Subject, SessionID, TokenID string }
type LogoutTokenVerifier interface {
	VerifyLogoutToken(context.Context, string) (*LogoutEvent, error)
}

type TokenVerifier interface {
	Verify(context.Context, string) (*Principal, error)
}

type DecisionRequest struct{ Subject, Object, Action string }
