package actor_test

import (
	"testing"

	"github.com/lwbio/kit/actor"
	"github.com/lwbio/kit/workload"
)

func TestAuditOnly(t *testing.T) {
	a := actor.UserActor("alice")
	// Existing outbox rows encode the v1 type and ID using field numbers 1 and 2.
	const encoded = "CgR1c2VyEgVhbGljZQ"
	if got, ok := actor.ParseActor(encoded); !ok || got != a || a.Encode() != encoded {
		t.Fatal("actor wire format changed")
	}
	if _, ok := workload.FromContext(actor.With(t.Context(), actor.ServiceActor("trusted"))); ok {
		t.Fatal("audit metadata created a caller")
	}
	for _, id := range []string{"", " actor", "a\nb"} {
		if actor.UserActor(id).Encode() != "" {
			t.Fatal("invalid actor ID")
		}
	}
}
