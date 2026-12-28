package casdoorapi

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
)

var ErrUnavailable = errors.New("casdoor: unavailable")

func Call(ctx context.Context, client *http.Client, endpoint, id, secret, method, path string, q url.Values, body io.Reader, out any) error {
	req, err := http.NewRequestWithContext(ctx, method, endpoint+path+"?"+q.Encode(), body)
	if err != nil {
		return ErrUnavailable
	}
	req.SetBasicAuth(id, secret)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := client.Do(req)
	if err != nil {
		return ErrUnavailable
	}
	defer resp.Body.Close()
	const maxBytes = 1 << 20
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxBytes+1))
	var result struct {
		Status string
		Data   json.RawMessage
	}
	if err != nil || resp.StatusCode != http.StatusOK || len(data) > maxBytes || json.Unmarshal(data, &result) != nil || result.Status != "ok" || json.Unmarshal(result.Data, out) != nil {
		return ErrUnavailable
	}
	return nil
}
