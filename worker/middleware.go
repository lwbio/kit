package worker

import (
	"context"
	"time"
)

type Middleware func(Handler) Handler

// TaskInfo describes a single handler invocation. Attempt starts at one.
type TaskInfo struct {
	Name        string
	Kind        Kind
	Attempt     int
	Distributed bool
	ScheduledAt time.Time
	StartedAt   time.Time
}
type infoKey struct{}

func FromContext(ctx context.Context) (TaskInfo, bool) {
	info, ok := ctx.Value(infoKey{}).(TaskInfo)
	return info, ok
}
