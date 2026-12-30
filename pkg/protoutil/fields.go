// Package protoutil handles shared protobuf field and payload conventions.
package protoutil

import (
	"crypto/sha256"
	"errors"
	"slices"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/fieldmaskpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Timestamp maps an unset Unix time to an absent optional API field.
func Timestamp(seconds int64) *timestamppb.Timestamp {
	if seconds == 0 {
		return nil
	}
	return timestamppb.New(time.Unix(seconds, 0))
}

// ValidSeconds accepts an absent timestamp or a positive whole-second time.
func ValidSeconds(t *timestamppb.Timestamp) bool {
	return t == nil || t.IsValid() && t.Nanos == 0 && t.Seconds > 0
}

// AllowedPaths requires unique, exact field names. Callers decide if an empty mask is allowed.
func AllowedPaths(mask *fieldmaskpb.FieldMask, allowed ...string) bool {
	for i, path := range mask.GetPaths() {
		if !slices.Contains(allowed, path) || slices.Contains(mask.Paths[:i], path) {
			return false
		}
	}
	return true
}

// Digest hashes deterministic protobuf bytes. Both peers must use the same message schema.
func Digest(msg proto.Message) ([32]byte, error) {
	if msg == nil || !msg.ProtoReflect().IsValid() {
		return [32]byte{}, errors.New("missing protobuf payload")
	}
	raw, err := (proto.MarshalOptions{Deterministic: true}).Marshal(msg)
	if err != nil {
		return [32]byte{}, err
	}
	return sha256.Sum256(raw), nil
}
