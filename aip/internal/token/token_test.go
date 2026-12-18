package token

import (
	"bytes"
	"encoding/base64"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
)

func TestTokenPolicy(t *testing.T) {
	now := time.Unix(1000, 0)
	hash := [32]byte{1}
	values := [][]byte{{}, {0, 1, 255}}
	c := Codec{Key: []byte("shared test key"), TTL: time.Minute}
	raw, err := c.Encode(hash, values, now)
	if err != nil {
		t.Fatal(err)
	}
	got, err := c.Decode(raw, hash, 2, now.Add(time.Minute-time.Nanosecond))
	if err != nil || len(got[0]) != 0 || !bytes.Equal(values[1], got[1]) {
		t.Fatalf("decode: %v %v", got, err)
	}
	body, _, _ := strings.Cut(raw, ".")
	for _, tc := range []struct {
		name  string
		codec Codec
		raw   string
		hash  [32]byte
		count int
		at    time.Time
	}{
		{"expired", c, raw, hash, 2, now.Add(time.Minute)},
		{"query", c, raw, [32]byte{}, 2, now},
		{"arity", c, raw, hash, 1, now},
		{"stripped", c, body, hash, 2, now},
		{"tamper", c, "A" + raw, hash, 2, now},
		{"wrong_key", Codec{Key: []byte("wrong")}, raw, hash, 2, now},
		{"unexpected_mac", Codec{}, raw, hash, 2, now},
		{"expired_unsigned", Codec{}, body, hash, 2, now.Add(time.Hour)},
		{"legacy", Codec{}, base64.RawURLEncoding.EncodeToString([]byte(`{"v":2,"k":["1"]}`)), hash, 1, now},
		{"oversized", Codec{}, strings.Repeat("a", maxLength+1), hash, 2, now},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := tc.codec.Decode(tc.raw, tc.hash, tc.count, tc.at); err == nil {
				t.Fatal("accepted invalid token")
			}
		})
	}
}

func TestUnsignedToken(t *testing.T) {
	c := Codec{}
	hash := [32]byte{1}
	now := time.Now()
	raw, err := c.Encode(hash, [][]byte{{1}}, now)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = c.Decode(raw, hash, 1, now.Add(365*24*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if _, err = (Codec{TTL: time.Minute}).Decode(raw, hash, 1, now); err == nil {
		t.Fatal("missing expiry accepted")
	}
	wire, _ := base64.RawURLEncoding.DecodeString(raw)
	var msg PageToken
	if err := proto.Unmarshal(wire, &msg); err != nil {
		t.Fatal(err)
	}
	msg.Version++
	wire, _ = proto.Marshal(&msg)
	if _, err := c.Decode(base64.RawURLEncoding.EncodeToString(wire), hash, 1, now); err == nil {
		t.Fatal("unsupported version accepted")
	}
	for _, values := range [][][]byte{nil, make([][]byte, MaxValues+1), {make([]byte, maxLength)}} {
		if _, err := c.Encode(hash, values, now); err == nil {
			t.Fatal("encoded unsupported boundary")
		}
	}
}
