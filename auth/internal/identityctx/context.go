// Package identityctx shares the private principal key with auth adapters.
package identityctx

import "context"

type Key struct{}

// Clear shadows the entire ambient principal while retaining cancellation,
// tracing and delivery metadata. Only auth can construct a valid principal.
func Clear(ctx context.Context) context.Context {
	return context.WithValue(ctx, Key{}, struct{}{})
}
