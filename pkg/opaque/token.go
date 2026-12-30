// Package opaque generates random identifiers and derives storage keys without retaining plaintext.
package opaque

import (
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
)

const EncodedLength = 43

func New() string {
	var raw [32]byte
	rand.Read(raw[:])
	return base64.RawURLEncoding.EncodeToString(raw[:])
}

func Digest(token string) [32]byte { return sha256.Sum256([]byte(token)) }

func Matches(expected []byte, token string) bool {
	d := Digest(token)
	return subtle.ConstantTimeCompare(expected, d[:]) == 1
}
