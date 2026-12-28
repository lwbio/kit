package identity

import (
	"context"
	"errors"
)

var ErrDisabled = errors.New("session: account disabled")
var ErrInvalid = errors.New("provider: invalid credential")
var ErrUnavailable = errors.New("provider: unavailable")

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

type LogoutEvent struct{ Issuer, Subject, SessionID, TokenID string }
