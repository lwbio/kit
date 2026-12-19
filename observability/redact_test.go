package observability

import (
	"bytes"
	"errors"
	"log/slog"
	"strings"
	"testing"
)

func TestRedact(t *testing.T) {
	var b bytes.Buffer
	logger := NewLogger(&b)
	logger.Info("request", "request_id", "safe", "Authorization", "Bearer forbidden", "client_secret", "forbidden", "error", errors.New("GET /d/forbidden"), slog.Group("headers", "cookie", "forbidden"))
	logger.Warn("GET https://private.invalid?q=forbidden&X-Amz-Signature=forbidden")
	logger.Info("URL /public?token=forbidden", "api-key", "forbidden", slog.Group("credentials", "value", "forbidden"))
	if strings.Contains(b.String(), "forbidden") || !strings.Contains(b.String(), "safe") {
		t.Fatal("unsafe or missing fields")
	}
}
