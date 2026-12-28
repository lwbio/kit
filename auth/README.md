# kit/auth

Install `auth.Server` before [authorization](../authz/README.md), validation
and idempotency middleware. See the [migration guide](MIGRATION.md),
[working examples](examples/casdoor/example.go) and
[Casdoor demo](examples/casdoor/README.md).

## Choose the inbound role

```go
v, err := jwt.NewVerifier(cfg)
if err != nil {
    return err
}
server := khttp.NewServer(khttp.Middleware(
    auth.Server(auth.WithBearer(v)),
    authz.Server(policy),
))
```

`auth.Server` accepts one user configuration (Bearer, Session, or both) or
one service verifier. Invalid combinations panic during server construction.
User authentication alone permits anonymous requests. Check
`auth.UserFromContext(ctx)` in your code or install `authz.Server` to enforce
method declarations. An audit actor alone never creates an authenticated user.

Business endpoints reject simultaneous Bearer and session credentials with
400 AMBIGUOUS_CREDENTIALS. The web service uses only the session cookie.
Callback and BackchannelLogout validate their own protocol credentials. A malformed or invalid
token returns 401 even on public routes. Expired and revoked session cookies
are cleared. A verifier or session dependency failure returns 503. Cache
personalized responses privately. Kratos generated HTTP handlers set the
operation and call the middleware chain. Native HTTP handlers bypass this
chain unless explicitly wrapped. Use the guarded session routes below and
review every custom handler separately.

## Internal services

```go
v, err := jwt.NewServiceVerifier(cfg)
if err != nil {
    return err
}
authenticate := auth.Server(auth.WithService(v))
authorize := authz.Server(policy)
server := kgrpc.NewServer(
    kgrpc.Middleware(authenticate, authorize),
    kgrpc.StreamInterceptor(auth.Stream(authenticate, authorize)),
)
```

Both chains run once per call or at stream creation. Omit the authorization
middleware only for deliberately authentication-only endpoints. Set up
authenticated probes or isolate health endpoints on a separate listener.

Both JWT verifiers require RS256, a nonempty kid, an RSA signing key of at
least 2048 bits, exact issuer, matching audience, nonempty subject, expiry
and a dedicated audience distinct from OIDC client IDs. When present,
`tokenType` must be `access-token`. Optional nbf and iat use zero skew. Configure
a trusted HTTPS JWKS endpoint. Loopback HTTP is allowed for tests. Public
keys are cached for five minutes with rate-limited refresh on an unknown kid.

Use distinct user and machine audiences. Check the deployed issuer's signed
[claims](https://casdoor.ai/docs/token/overview/) before enabling service
authentication. Configure a string claim exclusive to machine grants and
map signed application subjects to stable logical service IDs. Supply this
mapping from trusted configuration. If no reliable discriminator exists,
do not substitute a common claim or trust a caller-supplied service ID.

For JWT credentials, choose exactly one of `ServiceConfig.Principals` or
`ServiceConfig.IDClaim`. The latter must identify a stable, unique application
in an issuer-controlled signed string claim. A separate machine claim is
required. The optional `CheckActive` callback runs after local validation on
each request or new stream. Use `casdoor.NewIntrospector` with the HTTPS
introspection URL and resource server credentials to check revocation without
caching. Inactive tokens produce 401. Provider failures produce 503.

## Web login

```go
web, err := authweb.New(ctx, p, redisstore.NewStore(rdb),
    authweb.WithAppID("orders"),
    authweb.WithOrigin(origin),
)
if err != nil {
    return err
}
defer web.Close()
server := khttp.NewServer(khttp.Middleware(
    auth.Server(auth.WithSession(web)),
    authz.Server(policy),
))
web.Register(server)
```

Use `auth/web` as authweb and `auth/store/redis` as redisstore. The caller
owns the Redis client. Use a unique app ID per application and environment.
Choose `auth/store/memory` for a single process. Configure the login flow
through `authweb.WithLoginOptions` and session limits through
`authweb.WithSessionOptions`. The provider must implement account status
lookup or supply `authweb.WithUserStatusProvider`. Explicitly opting out with
`authweb.WithoutUserStatusCheck()` disables polling for disabled accounts.
Redis needs Lua support and must retain revocation records.

### Existing or custom login

```go
m, err := session.New(ctx, redisstore.NewStore(rdb),
    session.WithAppID("orders"), session.WithUserStatusProvider(users))
if err != nil {
    return err
}
defer m.Close()
web := authweb.NewSession(m, authweb.WithOrigin(origin))
server := khttp.NewServer(khttp.Middleware(auth.Server(auth.WithSession(web))))
web.Register(server)
```

Register your own login handler. After checking the credentials, call
`web.SignIn(ctx, verifiedIdentity)` inside the Kratos HTTP request. Use
`web.SignOut(ctx)` to revoke the session. These operations require the
configured Origin. The borrowed manager remains application-owned.
A custom `auth.SessionResolver` must check CSRF itself and return a nil identity
for anonymous requests. Return `provider.ErrInvalid` for invalid credentials
(401) or `session.ErrDisabled` for disabled accounts (403). Return
`authv1.ErrorInvalidOrigin` for a rejected origin (403). Other dependency
failures become 503. The middleware replaces private adapter messages.

`NewSession` borrows the manager and accepts origin, proxy, local development
and optional single logout settings. Configure app ID, status checks and
limits on the manager itself. Passing construction options to a borrowed
manager panics during startup. `WithSingleLogout(flow)` enables logout
redirects without registering Login, Callback or BackchannelLogout.
Choose only one of `WithOrigin` and `WithAllowedOrigins`.

When using `web.New`, configure session limits through
`web.WithSessionOptions(session.WithMaxSessions(3))`. An explicit status
provider or opt-out takes precedence over provider auto-detection.
Conflicting app IDs or duplicate status providers fail construction.

For manual OIDC assembly, create `login.New(ctx, p, loginStore, opts...)`,
use `authweb.LoginService(flow, m, authweb.WithOrigin(origin))` and
`authweb.SessionService(m, authweb.WithOrigin(origin), authweb.WithSingleLogout(flow))`
with the generated registration functions. Use the same origin and proxy
settings throughout. Close both owned components.

## Shared identity mapping

Reuse the same mapper for bearer credentials, external login and delegated
verification. Session restoration returns the identity saved at sign-in.
The default mapper uses subject and organization. A custom mapper owns both
the local user ID and tenant ID and should validate the issuer and tenant.

```go
w, err := authweb.New(ctx, p, store,
    authweb.WithAppID("orders"), authweb.WithOrigin(origin),
    authweb.WithLoginOptions(login.WithIdentityMapper(mapper)),
)
if err != nil {
    return err
}
defer w.Close()
authenticate := auth.Server(auth.WithBearer(v), auth.WithSession(w),
    auth.WithIdentityMapper(mapper))
```

Use the same `auth.WithIdentityMapper(mapper)` alongside
`delegation.WithVerifier` on the receiving service.

## Browser flow

Register the exact public callback `<origin>/auth/callback`. Use
`authweb.WithOrigin("https://app.example.com")` or configure
`authweb.WithAllowedOrigins(...)` and, behind a proxy, `authweb.WithTrustedProxies(...)`
with trusted peer CIDRs. Only trusted peers can supply the external scheme
and host. Configure the ingress to overwrite forwarded headers. For loopback
HTTP use `authweb.WithLocalDevelopment()` and separate development cookies.
A local HTTP issuer additionally needs its provider's local development option.

| Route | Behavior |
| --- | --- |
| GET /auth/login | Start PKCE login or redirect an existing user. Accept a same-site path in `return_to` or force login with `reauth=true` |
| GET /auth/callback | Consume state once, verify ID token and nonce, check status, rotate the session and redirect with 303 |
| GET /auth/me | Return user ID and available username, display name and avatar |
| GET /authz/permissions | Return UI permission codes |
| POST /auth/logout | Idempotently clear this device's session |
| POST /auth/logout-all | Revoke this user's sessions for this application |
| POST /auth/backchannel-logout | Validate form-encoded `logout_token`, deduplicate JTI and revoke by SID, subject or both |

Login state supports eight pending attempts per browser binding for five
minutes. `WithLoginRedirect`, `WithLoginFailureRedirect` and `WithLogoutRedirect`
take local paths. By default failures return a Kratos error. Cookies are
HttpOnly, Secure and SameSite=Lax in production. Cookie-authenticated writes
require an exact Origin. Session storage contains identity fields and revocation
metadata, with no user tokens or full claims.

Send a JSON body such as `{}` for local logout. For provider logout send
`{"single_logout":true}`. After local revocation the browser should navigate
to `redirect_url`. A pending single logout does not confirm provider success.
If no end-session URL is available the response points to the local landing
page. Configure back-channel notifications at the issuer for other applications.

| Session option | Default |
| --- | --- |
| WithIdleTimeout | 2 hours |
| WithAbsoluteTimeout | 24 hours |
| WithRenewalInterval | 5 minutes, at most half the defaulted idle window |
| WithMaxSessions | 5 per user, zero removes the limit |
| WithStatusCheckInterval | 5 minutes |
| WithStatusMaxStaleness | 10 minutes |

Login always checks status when enabled. A disabled or deleted account revokes
the user's sessions. During outages an earlier positive result is valid only
until the maximum staleness limit. Thereafter requests fail with 503.

## Outbound calls and events

Use `auth.Client(source)` on a BFF, an internal service or a
client-only process. The built-in source requests a token over HTTPS,
caches it per resource and refreshes on demand. Casdoor v4.37.0 requires
an absolute URI for the OAuth resource. Map each logical service name
to the same URI used for the receiving service's JWT audience.

```go
source := &oauth2.ClientCredentials{
    TokenURL: tokenURL, ClientID: id, ClientSecret: secret,
    Resources: map[string]string{
        "inventory-service": "https://inventory.example.test",
    },
}
```

When Resources is set, unmapped services fail before a token request.
When it is nil, the service name itself is passed through. Keep the map
immutable once the source is shared. The resource URI identifies the API
independently of the network endpoint.

```go
client, err := grpcclient.New(
    grpcclient.WithEndpoint(endpoint),
    grpcclient.WithServiceName("inventory-service"),
    grpcclient.WithAuth(auth.Client(source)),
)
```

WithAuth requires TLS for calls. It supplies new service credentials at
delivery and extracts the actor from context for unary, streaming and outbox
calls. Configure both writer and relay. Do not combine it with another
credential provider or user token forwarding.

`auth.UserFromContext` identifies the BFF user. `auth.ServiceFromContext` identifies
the direct caller. `auth.ActorFromContext` returns audit metadata only.
Use `auth.WithActor(ctx, auth.SystemActor("daily-settlement"))` in scheduled jobs.
The [Actor](api/v1/actor.proto) has required `Type` and `ID` plus optional
`Name`, `TenantID` and `AppID`. The BFF creates a user actor from the verified
identity. `WithActorMapper` can enrich the optional fields. Services preserve
the original actor or fall back to their verified caller. `WithActor` never
overwrites an existing actor or authenticated user. Audit metadata is unsigned
and must never grant access or determine tenant authorization.

```go
ctx = auth.WithActor(ctx, auth.SystemActor("daily-settlement",
    auth.WithActorName("Daily settlement"),
    auth.WithActorAppID("scheduler"),
))
```

Use `auth.ExplicitActorFromContext(ctx)` when a missing actor should remain
absent. It preserves authenticated users, task actors and forwarded actors,
including a forwarded service actor with the same ID as the caller.

For messaging, import `authmq "github.com/lwbio/kit/auth/pubsub"`.
The former `auth.Publisher()` and `auth.Subscriber()` have moved to this
optional adapter. Use `pubsub.WithPublisherMiddleware(authmq.Publisher())`
and `pubsub.WithSubscriberMiddleware(authmq.Subscriber())`. gRPC, pubsub and both
outboxes carry the same unpadded Base64URL Protobuf in `x-actor`.
`actor.String()` is a log label. Only `actor.Encode()` produces the wire value.
Old string actors are rejected and legacy user headers are ignored.
Consumers clear ambient identities before restoring the event actor.


## Delegated unary calls

Use `auth.Client(source, auth.WithDelegator(exchange))` and
`auth.Server(auth.WithService(machine), delegation.WithVerifier(user))`.
Link the generated RPC descriptors on both sides. Delegation requires a
verified bearer token, a machine client ID, and a target-scoped token exchange.
A cookie session alone cannot supply the subject token. See the
[declaration rules](../authz/README.md). Delegated calls cannot be queued.
