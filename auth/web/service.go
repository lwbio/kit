package web

import (
	"context"
	"errors"
	"mime"
	"net/http"
	"strings"

	khttp "github.com/go-kratos/kratos/v3/transport/http"
	"github.com/lwbio/kit/auth"
	v1 "github.com/lwbio/kit/auth/api/v1"
	"github.com/lwbio/kit/auth/internal/failure"
	"github.com/lwbio/kit/auth/login"
	"github.com/lwbio/kit/auth/provider"
	"github.com/lwbio/kit/auth/session"
)

type httpService struct{ a *Web }
type logoutResult struct {
	RedirectURL string
	Pending     bool
}

func unauthorized() error { return v1.ErrorUnauthenticated("valid credentials required") }
func (w *Web) HasSession(r *http.Request) bool {
	name, _ := w.names()
	return len(r.CookiesNamed(name)) != 0
}

func (w *Web) Resolve(ctx context.Context, r *http.Request) (*auth.Identity, error) {
	record, err := w.restore(ctx, r)
	if err != nil || record == nil {
		return nil, err
	}
	return &record.Identity, nil
}

func (w *Web) SignIn(ctx context.Context, id auth.Identity) error {
	r, ok := khttp.RequestFromServerContext(ctx)
	if !ok {
		return authFailure()
	}
	if err := w.checkRequest(r); err != nil {
		return err
	}
	name, _ := w.names()
	if len(r.CookiesNamed(name)) > 1 {
		return unauthorized()
	}
	if err := w.create(ctx, session.Input{Identity: id, Previous: cookieValue(r, name)}); err != nil {
		return failure.Public(err)
	}
	return nil
}

func (w *Web) checkRequest(r *http.Request) error {
	origin, err := w.origin(r)
	if err != nil || len(r.Header.Values("Origin")) != 1 || r.Header.Get("Origin") != origin {
		return v1.ErrorInvalidOrigin("invalid request origin")
	}
	return nil
}

func (w *Web) create(ctx context.Context, input session.Input) error {
	key, err := w.session.Create(ctx, input)
	if err != nil {
		return err
	}
	name, _ := w.names()
	w.set(ctx, name, key, w.session.MaxAge())
	return nil
}

func (w *Web) SignOut(ctx context.Context) error {
	r, ok := khttp.RequestFromServerContext(ctx)
	if !ok {
		return authFailure()
	}
	if err := w.checkRequest(r); err != nil {
		return err
	}
	_, err := (&httpService{w}).logout(ctx, false, false)
	return err
}

func (a *Web) names() (string, string) {
	if a.session != nil && a.cfg.local {
		return "kit-dev-session", "kit-dev-login"
	}
	return "__Host-session", "__Host-login"
}

func (a *Web) set(ctx context.Context, name, value string, age int) {
	khttp.SetCookie(ctx, &http.Cookie{Name: name, Value: value, Path: "/", Secure: !a.cfg.local, HttpOnly: true, SameSite: http.SameSiteLaxMode, MaxAge: age})
}

func cookieValue(r *http.Request, name string) string {
	if c, err := r.Cookie(name); err == nil {
		return c.Value
	}
	return ""
}

func (a *Web) origin(r *http.Request) (string, error) {
	scheme := "http"
	if r.TLS != nil {
		scheme = "https"
	}
	origin, err := a.Origin(r.RemoteAddr, scheme, r.Host, r.Header.Get("X-Forwarded-Proto"), r.Header.Get("X-Forwarded-Host"))
	if err != nil {
		return "", v1.ErrorInvalidOrigin("untrusted application origin")
	}
	return origin, nil
}

func authFailure() error { return v1.ErrorAuthUnavailable("authentication unavailable") }
func (a *Web) restore(ctx context.Context, r *http.Request) (*session.Record, error) {
	name, _ := a.names()
	cookies := r.CookiesNamed(name)
	if len(cookies) > 1 {
		return nil, unauthorized()
	}
	if len(cookies) == 0 {
		return nil, nil
	}
	if r.Method != "GET" && r.Method != "HEAD" && r.Method != "OPTIONS" {
		if err := a.checkRequest(r); err != nil {
			return nil, err
		}
	}
	record, err := a.session.Restore(ctx, cookies[0].Value)
	if errors.Is(err, session.ErrDisabled) {
		a.set(ctx, name, "", -1)
		return nil, v1.ErrorAccountDisabled("account disabled")
	}
	if err != nil {
		return nil, authFailure()
	}
	if record == nil {
		a.set(ctx, name, "", -1)
	}
	return record, nil
}

func (h *httpService) Login(ctx context.Context, in *v1.LoginRequest) (*v1.LoginReply, error) {
	r, _ := khttp.RequestFromServerContext(ctx)
	origin, err := h.a.origin(r)
	if err != nil {
		return nil, err
	}
	m := h.a.flow
	dest, err := m.ReturnTo(in.ReturnTo)
	if err != nil {
		return nil, v1.ErrorInvalidReturnTo("invalid return path")
	}
	if _, ok := auth.UserFromContext(ctx); ok && !in.Reauth {
		return nil, khttp.NewRedirect(dest, 303)
	}
	_, binding := h.a.names()
	result, err := m.Login(ctx, login.LoginRequest{Origin: origin, Binding: cookieValue(r, binding), Reauth: in.Reauth, ReturnTo: dest})
	if err != nil {
		return nil, h.failure(err)
	}
	h.a.set(ctx, binding, result.Binding, int(login.LoginTTL.Seconds()))
	return nil, khttp.NewRedirect(result.RedirectURL, 302)
}

func (h *httpService) failure(err error) error {
	var reason string
	var response error
	switch {
	case errors.Is(err, login.ErrExpired):
		reason = "login_expired"
		response = v1.ErrorLoginExpired("login expired")
	case errors.Is(err, login.ErrDenied):
		reason = "access_denied"
		response = v1.ErrorAccessDenied("login denied")
	case errors.Is(err, session.ErrDisabled):
		reason = "account_disabled"
		response = v1.ErrorAccountDisabled("account disabled")
	case errors.Is(err, provider.ErrInvalid):
		reason = "authentication_failed"
		response = v1.ErrorLoginFailed("login failed")
	default:
		reason = "provider_unavailable"
		response = authFailure()
	}
	if target := h.a.flow.FailureRedirect(reason); target != "" {
		return khttp.NewRedirect(target, 303)
	}
	return response
}

func (h *httpService) Callback(ctx context.Context, in *v1.CallbackRequest) (*v1.CallbackReply, error) {
	r, _ := khttp.RequestFromServerContext(ctx)
	origin, err := h.a.origin(r)
	if err != nil {
		return nil, err
	}
	name, binding := h.a.names()
	result, err := h.a.flow.Callback(ctx, login.CallbackRequest{
		Origin: origin, Binding: cookieValue(r, binding),
		State: in.State, Code: in.Code, Issuer: in.Iss, Error: in.Error,
	})
	if err != nil {
		return nil, h.failure(err)
	}
	if err = h.a.create(ctx, session.Input{Identity: result.Identity, Subject: result.Subject, ProviderSID: result.ProviderSID, Previous: cookieValue(r, name)}); err != nil {
		return nil, h.failure(err)
	}
	return nil, khttp.NewRedirect(result.RedirectURL, 303)
}

func (h *httpService) Me(ctx context.Context, _ *v1.MeRequest) (*v1.MeReply, error) {
	user, ok := auth.UserFromContext(ctx)
	if !ok {
		return nil, unauthorized()
	}
	return &v1.MeReply{UserId: user.UserID, Username: user.Username, DisplayName: user.DisplayName, Avatar: user.Avatar}, nil
}

func (h *httpService) logout(ctx context.Context, all, single bool) (logoutResult, error) {
	r, _ := khttp.RequestFromServerContext(ctx)
	origin, err := h.a.origin(r)
	if err != nil {
		return logoutResult{}, err
	}
	name, _ := h.a.names()
	record, err := h.a.restore(ctx, r)
	if err != nil {
		return logoutResult{}, err
	}
	if record == nil && all {
		return logoutResult{}, unauthorized()
	}
	result := logoutResult{RedirectURL: "/"}
	if record != nil {
		if all {
			err = h.a.session.RevokeUser(ctx, record.Identity.UserID)
		} else {
			err = h.a.session.Revoke(ctx, cookieValue(r, name))
		}
		if err == nil && h.a.cfg.logout != nil {
			result.RedirectURL, result.Pending = h.a.cfg.logout.LogoutURL(ctx, origin, record.ProviderSID, all, single)
		}
	}
	if err != nil {
		return result, authFailure()
	}
	h.a.set(ctx, name, "", -1)
	return result, nil
}

func (h *httpService) Logout(ctx context.Context, in *v1.LogoutRequest) (*v1.LogoutReply, error) {
	result, err := h.logout(ctx, false, in.SingleLogout)
	return &v1.LogoutReply{RedirectUrl: result.RedirectURL, SingleLogoutPending: result.Pending}, err
}

func (h *httpService) LogoutAll(ctx context.Context, in *v1.LogoutAllRequest) (*v1.LogoutAllReply, error) {
	result, err := h.logout(ctx, true, in.SingleLogout)
	return &v1.LogoutAllReply{RedirectUrl: result.RedirectURL, SingleLogoutPending: result.Pending}, err
}

func (h *httpService) BackchannelLogout(ctx context.Context, in *v1.BackchannelLogoutRequest) (*v1.BackchannelLogoutReply, error) {
	r, _ := khttp.RequestFromServerContext(ctx)
	kind, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if kind != "application/x-www-form-urlencoded" || strings.TrimSpace(in.LogoutToken) == "" {
		return nil, v1.ErrorInvalidLogoutToken("invalid logout request")
	}
	event, err := h.a.flow.BackchannelLogout(ctx, in.LogoutToken)
	if err == nil {
		err = h.a.session.Logout(ctx, event)
	}
	if errors.Is(err, provider.ErrInvalid) {
		return nil, v1.ErrorInvalidLogoutToken("invalid logout token")
	}
	if err != nil {
		return nil, authFailure()
	}
	return &v1.BackchannelLogoutReply{}, nil
}
