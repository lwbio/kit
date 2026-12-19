package observability

import (
	"log/slog"
	"strings"
)

// Redact is a slog ReplaceAttr hook. Withhold a whole field when an opaque
// capability is embedded in free text instead of trying to parse its secrets.
func Redact(groups []string, a slog.Attr) slog.Attr {
	if sensitiveKey(a.Key) {
		return slog.String(a.Key, "[redacted]")
	}
	for _, g := range groups {
		if sensitiveKey(g) {
			return slog.String(a.Key, "[redacted]")
		}
	}
	if a.Value.Kind() == slog.KindString || a.Value.Kind() == slog.KindAny {
		s := strings.ToLower(a.Value.String())
		if strings.Contains(s, "bearer ") || strings.Contains(s, "x-amz-") || strings.Contains(s, "/d/") || strings.Contains(s, "token=") || strings.Contains(s, "signature=") || strings.Contains(s, "access_code=") || strings.Contains(s, "authorization:") {
			return slog.String(a.Key, "[redacted]")
		}
	}
	return a
}

func sensitiveKey(key string) bool {
	k := strings.ToLower(strings.ReplaceAll(key, "-", "_"))
	switch k {
	case "body", "url", "access_code", "accesscode", "api_key", "apikey", "cookie", "set_cookie", "private_key":
		return true
	}
	for _, word := range []string{"authorization", "token", "password", "secret", "credential", "signature"} {
		if strings.Contains(k, word) {
			return true
		}
	}
	return false
}
