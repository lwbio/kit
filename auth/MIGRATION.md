# Authentication and authorization migration

This is a breaking change. Coordinate a single deployment cutover. Old
session and login keys expire naturally. Users sign in again and restart
pending login flows. No old cookies or Redis keys are migrated.

1. Replace imports of `auth/options.proto` with `authz/options.proto`.
   Move method options to `kit.authz.v1`. The new extension numbers for
   public, authenticated, permission and require_user are 53001–53004.
   Regenerate all clients and servers together. Run `make generate` here.
2. Replace `auth.New` with the components below. Put authentication before
   authorization on every protected route and stream. Omitting authorization
   allows anonymous user requests and skips service ACL checks.
3. Set a unique application ID for each independent session domain. Redis
   keys use separate `kit:auth:session:v2` and `kit:auth:login:v2` prefixes.
4. Register LoginService and SessionService in place of AuthService.
   Update proxies, clients and allowlists for GET /authz/permissions and
   the new RPC names. Register AuthzService separately. Other HTTP paths
   are unchanged.
5. Move PERMISSION_DENIED, MISSING_POLICY and POLICY_UNAVAILABLE handling
   to authz/api/v1. Check Reason strings when crossing API boundaries.
6. Stop queuing RPCs that require delegated identity. Drain eligible tasks
   before enabling delegation. The relay rejects newly protected old tasks.

| Previous API | Replacement |
| --- | --- |
| WithUserJWT | jwt.NewVerifier + auth.WithBearer |
| WithService | jwt.NewServiceVerifier + auth.WithService |
| WithServiceAuthenticationOnly | Install only auth.Server for service credentials |
| WithWebSession | authweb.New and auth.WithSession(web) |
| WithSessionResolver | auth.WithSession with Resolve(ctx, request) |
| auth/session/redis or memory | auth/store/redis or memory |
| FromContext | UserFromContext |
| User, Service | auth.Server followed by authz.Server |
| StreamServerInterceptor | auth.Stream(authentication, authorization) |
| WithOutbound | grpcclient.WithAuth(auth.Client(source)) |
| auth.ClientCredentials | auth/oauth2.ClientCredentials |
| WithEnforce | authz.WithUserEnforcer or authz.WithServiceEnforcer |
| WithPolicySource | casbin.NewUser or casbin.NewService |
| WithServicePolicy | casbin.NewServiceACL |
| casdoor.NewServiceAuth | jwt.NewServiceVerifier + ServicePolicies + casbin.NewServiceACL |
| GrantedPermissions | authz/web.NewPermissions |
| Authorizer.Enforce(ctx, sub, obj, act) | Enforce(ctx, authz.DecisionRequest{Subject: sub, Object: obj, Action: act}) |

See [authentication](README.md), [authorization](../authz/README.md) and
[compiling examples](examples/casdoor/example.go).

## Changes for early V2 adopters

- Replace `NewSessionStore` and `NewLoginStore` with `NewStore` in both
  memory and Redis adapters. Keep passing stores through the narrow interfaces.
- Replace `web.WithMaxSessions(n)` with `web.WithSessionOptions(session.WithMaxSessions(n))`
  on `web.New`. For `web.NewSession`, move creation options to the manager.
  Register external login explicitly when using standalone single logout.
- Replace `delegation.WithExchange(x)` with `auth.WithDelegator(x)`.
  Link business RPC descriptors in standalone outbox relays.
- Use the public Actor API in `auth`. The protobuf wire format is unchanged.
- Handle `ACCOUNT_DISABLED` as 403. Resolver errors are sanitized.
  Reuse your mapper for bearer, login and delegated flows. Custom mappers
  must populate the tenant ID when the application requires one.
- Pass `authz.WithServices(...)` to scope declaration validation and UI
  permissions when the process links unrelated client SDKs.
