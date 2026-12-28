// Package failure sanitizes errors at authentication adapter boundaries.
package failure

import (
	"errors"

	v1 "github.com/lwbio/kit/auth/api/v1"
	"github.com/lwbio/kit/auth/identity"
)

// Public preserves known authentication reasons without exposing adapter details.
func Public(err error) error {
	switch {
	case errors.Is(err, identity.ErrInvalid), v1.IsUnauthenticated(err):
		return v1.ErrorUnauthenticated("valid credentials required")
	case errors.Is(err, identity.ErrDisabled), v1.IsAccountDisabled(err):
		return v1.ErrorAccountDisabled("account disabled")
	case v1.IsInvalidOrigin(err):
		return v1.ErrorInvalidOrigin("invalid request origin")
	case v1.IsAccessDenied(err):
		return v1.ErrorAccessDenied("access denied")
	case v1.IsInvalidCredentials(err):
		return v1.ErrorInvalidCredentials("invalid credentials")
	case v1.IsAmbiguousCredentials(err):
		return v1.ErrorAmbiguousCredentials("choose one user credential")
	default:
		return v1.ErrorAuthUnavailable("authentication unavailable")
	}
}
