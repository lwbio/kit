// Package requestid defines the wire format shared by RPC clients and servers.
package requestid

import "github.com/google/uuid"

func New() string { return uuid.Must(uuid.NewV7()).String() }

func Normalize(id string) (string, bool) {
	u, err := uuid.Parse(id)
	if err != nil || len(id) != 36 || u.Version() != 7 || u.Variant() != uuid.RFC4122 {
		return "", false
	}
	return u.String(), true
}
