package protoutil

import (
	"testing"

	"google.golang.org/protobuf/types/known/fieldmaskpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestConventions(t *testing.T) {
	if Timestamp(0) != nil || !ValidSeconds(nil) || !ValidSeconds(Timestamp(5)) || ValidSeconds(&timestamppb.Timestamp{Seconds: 1, Nanos: 1}) {
		t.Fatal("timestamp precision")
	}
	for _, paths := range [][]string{{"id"}, {"name", "name"}, {"name.x"}} {
		if AllowedPaths(&fieldmaskpb.FieldMask{Paths: paths}, "name") {
			t.Fatal(paths)
		}
	}
	if _, e := Digest(nil); e == nil {
		t.Fatal("missing payload")
	}
	a, _ := Digest(Timestamp(1))
	b, _ := Digest(Timestamp(2))
	if a == b {
		t.Fatal("changed payload")
	}
}
