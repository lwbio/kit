package miniapp

import (
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/lwbio/kit/auth/provider"
)

type transport func(*http.Request) (*http.Response, error)

func (t transport) RoundTrip(r *http.Request) (*http.Response, error) { return t(r) }

func TestExchange(t *testing.T) {
	c, err := New("wx", "private-secret")
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		body, want string
		err        error
	}{
		{`{"openid":"subject","session_key":"private"}`, "subject", nil},
		{`{"errcode":40029,"errmsg":"private"}`, "", provider.ErrInvalid},
		{`{"errcode":45011}`, "", provider.ErrUnavailable},
		{"bad", "", provider.ErrUnavailable},
	} {
		c.http.Transport = transport(func(r *http.Request) (*http.Response, error) {
			if r.URL.Host != "api.weixin.qq.com" || r.URL.Query().Get("js_code") != "a&b" || r.URL.Query().Get("appid") != "wx" {
				t.Fatal("unexpected exchange")
			}
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(test.body))}, nil
		})
		got, err := c.Exchange(t.Context(), "a&b")
		if got != test.want || !errors.Is(err, test.err) {
			t.Fatalf("got %q %v", got, err)
		}
	}
	c.http.Transport = transport(func(r *http.Request) (*http.Response, error) { return nil, errors.New(r.URL.String()) })
	if _, err := c.Exchange(t.Context(), "a"); err != provider.ErrUnavailable {
		t.Fatal("request error leaked")
	}
}
