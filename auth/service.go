package auth

import (
	"context"
	"errors"
	"mime"
	"net/http"
	"strings"

	khttp "github.com/go-kratos/kratos/v3/transport/http"
	v1 "github.com/lwbio/kit/auth/api/v1"
	"github.com/lwbio/kit/auth/provider"
	"github.com/lwbio/kit/auth/session"
)

type httpService struct{ a *Auth }

// HTTPService returns the generated HTTP implementation. Calling this without
// a complete web session is an application wiring error.
func (a *Auth) HTTPService() v1.AuthServiceHTTPServer {
	if a.session == nil {
		panic("auth: HTTPService requires WithWebSession or WithSession")
	}
	return &httpService{a}
}

func (a *Auth) names() (string, string) {
	if a.session != nil && a.session.Local() {
		return "kit-dev-session", "kit-dev-login"
	}
	return "__Host-session", "__Host-login"
}

func (a *Auth) set(ctx context.Context, name, value string, age int) {
	khttp.SetCookie(ctx, &http.Cookie{Name: name, Value: value, Path: "/", Secure: !a.session.Local(), HttpOnly: true, SameSite: http.SameSiteLaxMode, MaxAge: age})
}

func cookieValue(r *http.Request, name string) string {
	if c, err := r.Cookie(name); err == nil {
		return c.Value
	}
	return ""
}

func (a *Auth) origin(r *http.Request) (string, error) {
	scheme := "http"
	if r.TLS != nil {
		scheme = "https"
	}
	origin, err := a.session.Origin(r.RemoteAddr, scheme, r.Host, r.Header.Get("X-Forwarded-Proto"), r.Header.Get("X-Forwarded-Host"))
	if err != nil {
		return "", v1.ErrorInvalidOrigin("untrusted application origin")
	}
	return origin, nil
}

func authFailure() error { return v1.ErrorAuthUnavailable("authentication unavailable") }
func (a *Auth) restore(ctx context.Context, r *http.Request) (*session.Record, error) {
	if a.resolver != nil {
		return a.resolver.Restore(ctx, r)
	}
	if a.session == nil {
		return nil, nil
	}
	name, _ := a.names()
	cookies := r.CookiesNamed(name)
	if len(cookies) > 1 {
		return nil, unauthorized()
	}
	if len(cookies) == 0 {
		return nil, nil
	}
	if r.Method != "GET" && r.Method != "HEAD" && r.Method != "OPTIONS" {
		origin, err := a.origin(r)
		if err != nil || len(r.Header.Values("Origin")) != 1 || r.Header.Get("Origin") != origin {
			return nil, v1.ErrorInvalidOrigin("invalid request origin")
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
	m := h.a.session
	dest, err := m.ReturnTo(in.ReturnTo)
	if err != nil {
		return nil, v1.ErrorInvalidReturnTo("invalid return path")
	}
	if current(ctx).session != nil && !in.Reauth {
		return nil, khttp.NewRedirect(dest, 303)
	}
	_, binding := h.a.names()
	result, err := m.Login(ctx, session.LoginRequest{Origin: origin, Binding: cookieValue(r, binding), Reauth: in.Reauth, ReturnTo: dest})
	if err != nil {
		return nil, h.failure(err)
	}
	h.a.set(ctx, binding, result.Binding, int(session.LoginTTL.Seconds()))
	return nil, khttp.NewRedirect(result.RedirectURL, 302)
}

func (h *httpService) failure(err error) error {
	var reason string
	var response error
	switch {
	case errors.Is(err, session.ErrExpired):
		reason = "login_expired"
		response = v1.ErrorLoginExpired("login expired")
	case errors.Is(err, session.ErrDenied):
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
	if target := h.a.session.FailureRedirect(reason); target != "" {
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
	result, err := h.a.session.Callback(ctx, session.CallbackRequest{
		Origin: origin, Binding: cookieValue(r, binding), Previous: cookieValue(r, name),
		State: in.State, Code: in.Code, Issuer: in.Iss, Error: in.Error,
	})
	if err != nil {
		return nil, h.failure(err)
	}
	h.a.set(ctx, name, result.ID, h.a.session.MaxAge())
	return nil, khttp.NewRedirect(result.RedirectURL, 303)
}

func (h *httpService) Me(ctx context.Context, _ *v1.MeRequest) (*v1.MeReply, error) {
	user, ok := FromContext(ctx)
	if !ok {
		return nil, unauthorized()
	}
	return &v1.MeReply{UserId: user.UserID, Username: user.Username, DisplayName: user.DisplayName, Avatar: user.Avatar}, nil
}

func (h *httpService) Permissions(ctx context.Context, _ *v1.PermissionsRequest) (*v1.PermissionsReply, error) {
	user, ok := FromContext(ctx)
	if !ok {
		return nil, unauthorized()
	}
	codes, err := h.a.GrantedPermissions(ctx, user.UserID)
	if err != nil {
		return nil, err
	}
	return &v1.PermissionsReply{Permissions: codes}, nil
}

func (h *httpService) logout(ctx context.Context, all, single bool) (session.LogoutResult, error) {
	r, _ := khttp.RequestFromServerContext(ctx)
	origin, err := h.a.origin(r)
	if err != nil {
		return session.LogoutResult{}, err
	}
	name, _ := h.a.names()
	record := current(ctx).session
	if record == nil && all {
		return session.LogoutResult{}, unauthorized()
	}
	result, err := h.a.session.Logout(ctx, cookieValue(r, name), origin, record, all, single)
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
	err := h.a.session.BackchannelLogout(ctx, in.LogoutToken)
	if errors.Is(err, provider.ErrInvalid) {
		return nil, v1.ErrorInvalidLogoutToken("invalid logout token")
	}
	if err != nil {
		return nil, authFailure()
	}
	return &v1.BackchannelLogoutReply{}, nil
}
