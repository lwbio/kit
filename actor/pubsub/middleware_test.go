package actormq

import (
	"context"
	"testing"

	audit "github.com/lwbio/kit/actor"
	"github.com/lwbio/kit/pubsub"
)

func TestPropagation(t *testing.T) {
	actor := audit.UserActor("alice", audit.WithActorTenantID("t"), audit.WithActorAppID("app"), audit.WithActorName("Alice"))
	for _, withActor := range []bool{true, false} {
		ctx := t.Context()
		if withActor {
			ctx = audit.With(ctx, actor)
		}
		called := false
		consume := Subscriber()(func(ctx context.Context, _ pubsub.Message) error {
			called = true
			a, ok := audit.FromContext(ctx)
			if ok != withActor || (ok && a != actor) {
				t.Fatalf("actor=%+v ok=%v", a, ok)
			}
			return nil
		})
		publish := Publisher()(func(ctx context.Context, p pubsub.Publication) error {
			ambient := audit.With(t.Context(), audit.SystemActor("worker"))
			return consume(ambient, pubsub.Message{Headers: p.Headers})
		})
		if err := publish(ctx, pubsub.Publication{Headers: map[string]any{pubsub.ActorHeader: "stale"}}); err != nil || !called {
			t.Fatal(err, called)
		}
	}
}

func TestInvalidActor(t *testing.T) {
	consume := Subscriber()(func(context.Context, pubsub.Message) error { t.Fatal("accepted invalid actor"); return nil })
	for _, v := range []any{"bad", 123, ""} {
		if err := consume(t.Context(), pubsub.Message{Headers: map[string]any{pubsub.ActorHeader: v}}); err == nil {
			t.Fatal(v)
		}
	}
}
