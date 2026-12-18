// Package token encodes stateless query-bound page boundaries.
package token

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"
)

const (
	version   = 3
	MaxValues = 64
	maxLength = 16384
)

var encoding = base64.RawURLEncoding.Strict()

type Codec struct {
	Key []byte
	TTL time.Duration
}

func (c Codec) sign(payload string) string {
	mac := hmac.New(sha256.New, c.Key)
	mac.Write([]byte(payload))
	return encoding.EncodeToString(mac.Sum(nil))
}

func (c Codec) Encode(hash [32]byte, values [][]byte, now time.Time) (string, error) {
	if len(values) == 0 || len(values) > MaxValues {
		return "", errors.New("invalid sort key count")
	}
	t := &PageToken{Version: version, QueryHash: hash[:], Values: values}
	if c.TTL > 0 {
		t.ExpiresAt = now.Add(c.TTL).UnixNano()
	}
	if proto.Size(t) > maxLength {
		return "", errors.New("page token too large")
	}
	wire, err := proto.Marshal(t)
	if err != nil {
		return "", err
	}
	out := encoding.EncodeToString(wire)
	if len(c.Key) > 0 {
		out += "." + c.sign(out)
	}
	if len(out) > maxLength {
		return "", errors.New("page token too large")
	}
	return out, nil
}

func (c Codec) Decode(raw string, hash [32]byte, count int, now time.Time) ([][]byte, error) {
	if len(raw) > maxLength || strings.ContainsAny(raw, "\r\n") {
		return nil, errors.New("invalid page token length or whitespace")
	}
	body, signature, signed := strings.Cut(raw, ".")
	// The server configuration decides whether a signature is required.
	if signed != (len(c.Key) > 0) || signed && !hmac.Equal([]byte(signature), []byte(c.sign(body))) {
		return nil, errors.New("invalid page token signature")
	}
	wire, err := encoding.DecodeString(body)
	if err != nil {
		return nil, err
	}
	var t PageToken
	if err := proto.Unmarshal(wire, &t); err != nil {
		return nil, err
	}
	if t.Version != version || !bytes.Equal(t.QueryHash, hash[:]) {
		return nil, errors.New("page token version or query mismatch")
	}
	if count < 1 || count > MaxValues || len(t.Values) != count {
		return nil, errors.New("invalid sort key count")
	}
	if (c.TTL > 0 && t.ExpiresAt == 0) || (t.ExpiresAt != 0 && now.UnixNano() >= t.ExpiresAt) {
		return nil, errors.New("expired page token")
	}
	return t.Values, nil
}
