package login

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"time"
)

type Store interface {
	OpenLogin(context.Context, string) (Backend, error)
}

type Backend interface {
	LoginStore
	Close()
}

type LoginStore interface {
	SaveLogin(context.Context, string, string, LoginState) error
	ConsumeLogin(context.Context, string, string) (*LoginState, error)
}

type LoginState struct {
	Nonce, Verifier, Origin, ReturnTo string
}

const LoginTTL = 5 * time.Minute
const MaxLogins = 8

// Hash keeps random credentials and identifiers out of storage keys.
func Hash(v string) string {
	b := sha256.Sum256([]byte(v))
	return base64.RawURLEncoding.EncodeToString(b[:])
}
