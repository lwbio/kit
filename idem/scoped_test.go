package idem

import (
	"context"
	"errors"
	"testing"
)

func TestScopedRequest(t *testing.T) {
	scoped := func(namespace, id string) context.Context {
		return WithScopedRequest(t.Context(), namespace, Request{ID: id, Operation: "event", Fingerprint: "fp"})
	}
	ctx := scoped("a", "bc")
	r := RequestFromContext(ctx)
	if r.ID == "bc" || r != RequestFromContext(scoped("a", "bc")) || r.ID == RequestFromContext(scoped("ab", "c")).ID {
		t.Fatal("unstable or ambiguous scoped ID", r)
	}
	run := func(ctx context.Context) error {
		_, _, err := Do(ctx, direct{}, func(context.Context) (struct{}, error) { return struct{}{}, nil })
		return err
	}
	if err := run(ctx); err != nil {
		t.Fatal(err)
	}
	if err := run(WithScopedRequest(ctx, "another", r)); !errors.Is(err, ErrAlreadyExecuted) {
		t.Fatal(err)
	}
	for _, invalid := range []context.Context{WithRequest(t.Context(), r), scoped("", "id"), scoped("ns", "")} {
		if err := run(invalid); !errors.Is(err, ErrInvalidRequestID) {
			t.Fatal(err)
		}
	}
}
