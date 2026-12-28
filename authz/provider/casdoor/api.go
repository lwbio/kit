package casdoor

import (
	"context"
	"io"
	"net/http"
	"net/url"
	"time"

	"github.com/lwbio/kit/auth/provider"
	"github.com/lwbio/kit/internal/casdoorapi"
)

type api struct{ endpoint, id, secret string }

var client = &http.Client{Timeout: 5 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}

func (a api) call(ctx context.Context, method, path string, q url.Values, body io.Reader, out any) error {
	if err := casdoorapi.Call(ctx, client, a.endpoint, a.id, a.secret, method, path, q, body, out); err != nil {
		return provider.ErrUnavailable
	}
	return nil
}
