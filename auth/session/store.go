package session

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"time"

	"github.com/lwbio/kit/auth/identity"
)

// Store opens an isolated application namespace. A backend owns its maintenance
// tasks, never the application's Redis client.
type Store interface {
	Open(context.Context, string) (Backend, error)
}

type Backend interface {
	SessionStore
	StatusStore
	Close()
}

type SessionStore interface {
	// Create replaces the previous browser session and applies the device limit atomically.
	Create(ctx context.Context, key, previous string, s Record, limits Limits) error
	Restore(context.Context, string, Limits) (*Record, error)
	Revoke(context.Context, string) error
	RevokeUser(context.Context, string, time.Duration) error
	// Logout deduplicates the event and revokes by subject and/or provider SID.
	Logout(context.Context, identity.LogoutEvent, time.Duration) error
}

type StatusStore interface {
	ActiveSince(context.Context, string) (time.Time, error)
	MarkActive(context.Context, string, time.Duration) error
}

type Limits struct {
	Idle, Absolute, Renewal time.Duration
	MaxSessions             int
}

type Record struct {
	Identity    identity.Identity
	Subject     identity.Subject
	ProviderSID string
	Created     time.Time
}

// Hash keeps random credentials and identifiers out of storage keys.
func Hash(v string) string {
	b := sha256.Sum256([]byte(v))
	return base64.RawURLEncoding.EncodeToString(b[:])
}

// Index isolates provider identifiers that are unique only within an issuer.
func Index(issuer, id string) string { return Hash(Hash(issuer) + id) }
