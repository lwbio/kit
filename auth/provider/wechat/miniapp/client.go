// Package miniapp exchanges a one-time WeChat login code. The session key never
// leaves this adapter. Only the identity service may bind OpenID to a user.
package miniapp

import (
	"context"
	"encoding/json"
	"github.com/lwbio/kit/auth/provider"
	"io"
	"net/http"
	"net/url"
	"time"
)

type Client struct {
	appID, secret string
	http          *http.Client
}

func New(appID, secret string) (*Client, error) {
	if appID == "" || secret == "" {
		return nil, provider.ErrInvalid
	}
	return &Client{appID, secret, &http.Client{Timeout: time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}, nil
}
func (c *Client) Exchange(ctx context.Context, code string) (string, error) {
	if code == "" {
		return "", provider.ErrInvalid
	}
	q := url.Values{"appid": {c.appID}, "secret": {c.secret}, "js_code": {code}, "grant_type": {"authorization_code"}}
	r, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://api.weixin.qq.com/sns/jscode2session?"+q.Encode(), nil)
	if err != nil {
		return "", provider.ErrInvalid
	}
	res, err := c.http.Do(r)
	if err != nil {
		return "", provider.ErrUnavailable
	}
	defer res.Body.Close()
	var reply struct {
		OpenID string `json:"openid"`
		Code   int    `json:"errcode"`
	}
	if res.StatusCode != http.StatusOK || json.NewDecoder(io.LimitReader(res.Body, 16384)).Decode(&reply) != nil {
		return "", provider.ErrUnavailable
	}
	if reply.Code == 40029 || reply.Code == 40163 {
		return "", provider.ErrInvalid
	}
	if reply.Code != 0 || reply.OpenID == "" {
		return "", provider.ErrUnavailable
	}
	return reply.OpenID, nil
}
