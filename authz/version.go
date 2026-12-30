package authz

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
)

// Version binds the method name and effective user, permission and streaming declarations.
func (m Method) Version() string {
	data, err := json.Marshal(m)
	if err != nil {
		return ""
	}
	digest := sha256.Sum256(data)
	return hex.EncodeToString(digest[:])
}
