package actor

import "context"

type key struct{}

// With attaches a snapshot to a local task. A zero value clears inherited audit metadata.
func With(ctx context.Context, a Actor) context.Context {
	return context.WithValue(ctx, key{}, a)
}
func FromContext(ctx context.Context) (Actor, bool) {
	a, ok := ctx.Value(key{}).(Actor)
	return a, ok && a.Valid()
}
