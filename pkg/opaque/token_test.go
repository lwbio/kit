package opaque

import "testing"

func TestToken(t *testing.T) {
	a, b := New(), New()
	digest := Digest(a)
	if len(a) != EncodedLength || a == b || !Matches(digest[:], a) || Matches(digest[:], b) || Matches(nil, a) {
		t.Fatal("opaque token mismatch")
	}
}
