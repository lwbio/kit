# kit/auth

Initialize one component per inbound role with `auth.New(ctx, opts...)` before
creating servers. Use an application-lifetime context and `defer security.Close()`.
Initialization validates configuration, compiles BFF declarations and loads the
first local snapshot synchronously. A failure returns an error before the app
starts. Close cancels refreshes and waits for them to finish. Auth implements
no Kratos server or application hook.

A BFF can accept web sessions, bearer tokens or both. Use
`WithService` or `WithServiceTokenVerifier` for an internal service.
`WithOutbound` works with either role or on its own.
See the [Docker Compose demo](examples/casdoor/README.md),
[embedding examples](examples/casdoor/example.go) and
[orders and inventory](../outbox/examples/kratosoutbox/README.md) for actor propagation through both outboxes.

## Web BFF

The application creates the provider before auth initialization. This example
uses `auth/provider/casdoor`, `auth/session/redis` as `redisstore` and
`auth/api/v1` as `authv1`. The caller owns the Redis connection.

```go
p, err := casdoor.New(ctx, issuer, clientID, clientSecret)
if err != nil {
    return err
}
security, err := auth.New(ctx,
    auth.WithWebSession(p, redisstore.NewStore(rdb), session.WithOrigin(origin)),
    auth.WithEnforce(p.Enforcer("lixin/bff")),
)
if err != nil {
    return err
}
defer security.Close()
server := khttp.NewServer(khttp.Middleware(security.User()))
authv1.RegisterAuthServiceHTTPServer(server, security.HTTPService())
// Register business services and run the server before returning.
```

`HTTPService()` panics if called without a full web session. Other initialization
failures return errors. The generated [HTTP contract](api/v1/auth.proto) uses
[Kratos errors](api/v1/error.proto). Keep redirect handling enabled in custom
HTTP error encoders. Registration uses neither a custom route hook nor an
additional service constructor.

## BFF method discovery

Import [auth/options.proto](options.proto) and use the normal Go protobuf
generator. No additional plugin, package prefix or service marker is required.

```protobuf
import "auth/options.proto";

service Orders {
  rpc Home(HomeRequest) returns (HomeReply) {
    option (kit.auth.v1.public) = true;
  }
  rpc Me(MeRequest) returns (Profile) {
    option (kit.auth.v1.authenticated) = true;
  }
  rpc Create(CreateRequest) returns (Order) {
    option (kit.auth.v1.permission) = {
      permissions: "order.create"
      permissions: "order.manage"
      match: ANY
    };
  }
}
```

Any BFF credential enables discovery. New walks
the linked Go Proto registry once. Any of these three options on any method
selects **every method of that service**, including streaming methods.
Declarations in linked dependencies also participate. False boolean options,
conflicts, missing declarations, empty permission lists, invalid codes and
unknown match modes fail startup. Codes contain at least two lowercase
dot-separated segments. Each starts with a letter and may contain digits,
underscores and hyphens. ALL is the default.

A completely unannotated service is skipped. When routed through `User()`,
its methods and all other unknown operations return 403. This is the one
omission that discovery cannot detect at startup. `Operations()` and
`Permissions()` return sorted copies of the compiled inventory. They do not
enumerate live routes or write permissions to Casdoor.

```go
security, err := auth.New(ctx,
    auth.WithUserJWT(auth.JWTConfig{Issuer: issuer, Audience: audience, JWKSURL: jwksURL}),
    auth.WithPolicySource(loadUserSnapshot),
)
if err != nil {
    return err
}
defer security.Close()
server := khttp.NewServer(khttp.Middleware(security.User()))
// Register the generated HTTP services as usual.
```

| Policy | No credential | Valid credential |
| --- | --- | --- |
| public | Anonymous | Restore user and actor |
| authenticated | 401 | Allow |
| permission | 401 | Evaluate permissions, return 403 on denial |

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
security, err := auth.New(ctx,
    auth.WithService(auth.ServiceConfig{
        JWTConfig: auth.JWTConfig{Issuer: issuer, Audience: "https://inventory.example.test", JWKSURL: jwksURL},
        Principals: map[string]string{ordersSubject: "orders"},
        MachineClaim: machineClaim, MachineValue: machineValue,
    }),
    auth.WithPolicySource(loadServiceSnapshot),
)
if err != nil {
    return err
}
defer security.Close()
server := kgrpc.NewServer(
    kgrpc.Middleware(security.Service()),
    kgrpc.StreamInterceptor(security.StreamServerInterceptor()),
)
```

Internal components skip BFF discovery. The server authorizes the actual
`/package.Service/Method` operation on every unary call and at stream creation.
Register authentication before validation and idempotency replay. The combined
chains are also available as `UserServer()` then `UserAuthorize()` or
`ServiceServer()` then `ServiceAuthorize()`. Configure authenticated probes
or isolate health and management endpoints on a separate listener.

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

## Authorization

Choose one policy backend per component. Use Casdoor Enforce for remote
decisions or inject a complete local snapshot. There is no automatic
switching or direct Casdoor database access.

- `auth.WithPolicySource(load)` loads a complete `PolicySnapshot` including role
  membership. Inject a loader for the deployed API. Return an error for
  partial reads. A valid empty snapshot revokes all grants. Tests can return
  a static snapshot. After startup, refresh every 60 seconds with a 5-second
  timeout. The loader must respect cancellation. Publish validated snapshots
  atomically. A failed refresh keeps the previous snapshot for at most 10
  minutes since the last successful load. Override these defaults with
  `auth.WithPolicyRefreshInterval(d)`, `auth.WithPolicyRefreshTimeout(d)` and
  `auth.WithPolicyMaxStaleness(d)` alongside the local source. Check `Ready()` and `LastError()`.
- `auth.WithEnforce(p.Enforcer(permissionID))` selects one Casdoor permission.
  Standalone services can use `casdoor.NewEnforcer(endpoint, permissionID, id, secret)`
  without OIDC discovery. Custom backends can implement `auth.Authorizer`
  or use `auth.AuthorizerFunc(check)`. Decision failures return 503.

`GET /auth/permissions` returns the sorted intersection of granted codes
and the BFF inventory. Include UI-only codes with `auth.WithPermissions("dashboard.view")`.
The list uses local Casbin batch evaluation, [Casdoor Batch Enforce](https://casdoor.ai/docs/permission/exposed-casbin-apis/)
or up to eight concurrent checks for an authorizer without `BatchAuthorizer`.
Incomplete responses fail the entire listing. The per-instance UI cache holds
up to 4096 users for 30 seconds and is cleared on snapshot refresh.
`auth.WithPermissionCacheTTL(0)` disables it. Actual RPC authorization always
consults the configured backend.

| Role | Subject | Object | Action |
| --- | --- | --- | --- |
| User RBAC | user:10001 or role:operator | order | create |
| Service ACL | service:orders | kit.testing.v1.InventoryService | invoke |
| Method ACL | service:orders | /kit.testing.v1.InventoryService/ReserveStock | invoke |

User codes split at the final dot. Group pairs are member then role.
The remote service authorizer receives the full RPC method. Local ACL grants
can cover the service or method. Put sensitive full methods in `ExactMethods`
to require individual grants. Explicit denies take precedence. Keep ownership
and business-state validation inside the owning service.

## Authentication providers and storage

[provider](provider/provider.go) defines the code flow, account status, logout
and token verifier capabilities. Each BFF uses one issuer. The Casdoor adapter
reuses the application's credentials for login, account lookup and Enforce.
Protect these credentials as [organization administrator credentials](https://casdoor.ai/docs/basic/public-api/).
Set `casdoor.WithOrganization(name)` to constrain the organization or use the
verified owner claim. Verify your deployment exposes the organization, the
expected user ID and `isForbidden` field. The status lookup uses the original
subject even when `auth.WithIdentityMapper` maps it to another business ID.

For other issuers, use `auth/provider/oidc.New(ctx, issuer, clientID, secret)`
and `session.WithUserStatusProvider(status)`. Without this capability startup
fails unless `session.WithoutUserStatusCheck()` is explicit. That option prevents
detection of disabled accounts by polling. For custom access tokens or service
tokens use `WithUserTokenVerifier` or `WithServiceTokenVerifier` exclusively
in place of the corresponding built-in verifier. Validate token kind, issuer,
audience and expiry. Return `provider.ErrInvalid` for rejected credentials.

- `WithWebSession` opens a backend and closes it with Auth. The Redis store
  needs Lua support. Its namespace hashes issuer, client ID and the optional
  `session.WithNamespace` suffix. Avoid evicting revocation records.
- `memory.NewStore()` opens an isolated in-process backend per manager.
  Restarting drops its sessions. Configure `memory.WithCapacity(n)` and
  `memory.WithCleanupInterval(d)` to change the defaults of 10000 and one minute.
  Redis outages never trigger a switch to memory.
- For an externally owned manager use `session.New(ctx, store, p, opts...)`
  and `auth.WithSession(manager)`. Close it in the application. Configure
  `session.WithIdentityMapper` on that manager if mapping user IDs.
  `auth.WithSessionResolver` supports a custom restore-only integration. That
  resolver is responsible for CSRF protection and does not enable HTTPService.

## Browser flow

Register the exact public callback `<origin>/auth/callback`. Use
`session.WithOrigin("https://app.example.com")` or configure
`session.WithAllowedOrigins(...)` and, behind a proxy, `session.WithTrustedProxies(...)`
with trusted peer CIDRs. Only trusted peers can supply the external scheme
and host. Configure the ingress to overwrite forwarded headers. For loopback
HTTP use `session.WithLocalDevelopment()` and separate development cookies.
A local HTTP issuer additionally needs its provider's local development option.

| Route | Behavior |
| --- | --- |
| GET /auth/login | Start PKCE login or redirect an existing user. Accept a same-site path in `return_to` or force login with `reauth=true` |
| GET /auth/callback | Consume state once, verify ID token and nonce, check status, rotate the session and redirect with 303 |
| GET /auth/me | Return user ID and available username, display name and avatar |
| GET /auth/permissions | Return UI permission codes |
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

Use `auth.WithOutbound(source)` on a BFF, an internal service or a
client-only process. The built-in source requests a token over HTTPS,
caches it per resource and refreshes on demand. Casdoor v4.37.0 requires
an absolute URI for the OAuth resource. Map each logical service name
to the same URI used for the receiving service's JWT audience.

```go
source := &auth.ClientCredentials{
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
    grpcclient.WithAuth(security),
)
```

WithAuth requires TLS for calls. It supplies new service credentials at
delivery and extracts the actor from context for unary, streaming and outbox
calls. Configure both writer and relay. Do not combine it with another
credential provider or user token forwarding.

`auth.FromContext` identifies the BFF user. `auth.ServiceFromContext` identifies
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

### Authentication-only service endpoints

Use `WithServiceAuthenticationOnly()` alongside one inbound service credential
option to authenticate unary, streaming and HTTP callers without checking RPC
permissions. The default still requires a policy. Passing a policy together
with this option fails at construction. Calling `ServiceAuthorize()` explicitly
in this mode denies access. Application resource checks remain necessary.

For JWT credentials, choose exactly one of `ServiceConfig.Principals` or
`ServiceConfig.IDClaim`. The latter must identify a stable, unique application
in an issuer-controlled signed string claim. A separate machine claim is
required. The optional `CheckActive` callback runs after local validation on
each request or new stream. Use `casdoor.NewIntrospector` with the HTTPS
introspection URL and resource server credentials to check revocation without
caching. Inactive tokens produce 401. Provider failures produce 503.
