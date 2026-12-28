package identity

import (
	"context"
	"strings"
	"unicode"
	"unicode/utf8"
)

type Subject struct{ Issuer, ID, Organization string }
type Principal struct {
	Issuer, Subject, SessionID, Organization string
	Claims                                   map[string]any
}

func (p Principal) Key() Subject {
	return Subject{Issuer: p.Issuer, ID: p.Subject, Organization: p.Organization}
}

type Identity struct{ UserID, Username, DisplayName, Avatar, TenantID string }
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
	return Identity{UserID: p.Subject, TenantID: p.Organization, Username: field("preferred_username", "name"), DisplayName: field("displayName", "name"), Avatar: field("picture", "avatar")}, nil
}

type Service struct {
	ID       string
	ClientID string
}

// ValidActorID checks the common ID format of service, user and system actors.
func ValidActorID(id string) bool {
	return id != "" && len(id) <= 512 && strings.TrimSpace(id) == id && utf8.ValidString(id) && strings.IndexFunc(id, unicode.IsControl) < 0
}
