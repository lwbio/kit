package casdoor

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/url"
	"strings"

	"github.com/lwbio/kit/auth/provider"
	"github.com/lwbio/kit/authz"
)

// Enforcer binds both API operations to exactly one server-selected permission.
type Enforcer struct {
	api        api
	permission string
	local      bool
}

func NewEnforcer(endpoint, permission, id, secret string, opts ...Option) (*Enforcer, error) {
	e := &Enforcer{api: api{strings.TrimSuffix(endpoint, "/"), id, secret}, permission: permission}
	for _, o := range opts {
		o(e)
	}
	if err := e.Validate(); err != nil {
		return nil, err
	}
	return e, nil
}

func (e *Enforcer) Validate() error {
	if e == nil {
		return provider.ErrInvalid
	}
	u, err := url.Parse(e.api.endpoint)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" ||
		strings.TrimSpace(e.permission) == "" || e.api.id == "" || e.api.secret == "" {
		return provider.ErrInvalid
	}
	loopback := u.Hostname() == "localhost" || net.ParseIP(u.Hostname()).IsLoopback()
	if u.Scheme != "https" && !(e.local && loopback && u.Scheme == "http") {
		return provider.ErrInvalid
	}
	return nil
}

func (e *Enforcer) call(ctx context.Context, path string, v, out any) error {
	if err := e.Validate(); err != nil {
		return err
	}
	body, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return e.api.call(ctx, http.MethodPost, path, url.Values{"permissionId": {e.permission}}, bytes.NewReader(body), out)
}

func (e *Enforcer) Enforce(ctx context.Context, r authz.DecisionRequest) (bool, error) {
	var data []*bool
	if e.call(ctx, "/api/enforce", []string{r.Subject, r.Object, r.Action}, &data) != nil || len(data) != 1 || data[0] == nil {
		return false, provider.ErrUnavailable
	}
	return *data[0], nil
}

func (e *Enforcer) BatchEnforce(ctx context.Context, requests []authz.DecisionRequest) ([]bool, error) {
	if len(requests) == 0 {
		return []bool{}, nil
	}
	rows := make([][3]string, len(requests))
	for i, d := range requests {
		rows[i] = [3]string{d.Subject, d.Object, d.Action}
	}
	var data [][]*bool
	if e.call(ctx, "/api/batch-enforce", rows, &data) != nil || len(data) != 1 || len(data[0]) != len(rows) {
		return nil, provider.ErrUnavailable
	}
	result := make([]bool, len(rows))
	for i, v := range data[0] {
		if v == nil {
			return nil, provider.ErrUnavailable
		}
		result[i] = *v
	}
	return result, nil
}

type Option func(*Enforcer)

func WithLocalDevelopment() Option { return func(e *Enforcer) { e.local = true } }
