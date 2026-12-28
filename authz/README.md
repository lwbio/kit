# kit/authz

Install authorization after [authentication](../auth/README.md). A policy
borrows its enforcers. Close the engine you create, even if several policies
share it. See the [migration guide](../auth/MIGRATION.md).

```go
engine, err := casbin.NewUser(ctx, source)
if err != nil {
    return err
}
defer engine.Close()
policy := authz.NewPolicy(authz.WithUserEnforcer(engine))
server := khttp.NewServer(khttp.Middleware(
    auth.Server(auth.WithBearer(verifier)),
    authz.Server(policy),
))
```

Use `authz.Server()` for public and login-only methods. Missing authentication
context returns 401. An absent required enforcer or a failed decision returns
503. A negative decision returns 403. For a business check call
`policy.Require(ctx, "order.refund")` or `policy.Can(ctx, "order.refund")`.

## Declare access

```protobuf
import "authz/options.proto";

service Orders {
  rpc List(ListRequest) returns (ListReply) {
    option (kit.authz.v1.require_user) = true;
  }
  rpc Create(CreateRequest) returns (CreateReply) {
    option (kit.authz.v1.permission) = {
      permissions: "order.create"
      permissions: "order.admin"
      match: ANY
    };
  }
}
```

BFF entrypoints require login by default. Use WithAnonymousMethods for an explicit entrypoint allowlist. Services can set all_require_user. An explicit false overrides the default, and permission always implies a user. ALL is the default.
Codes split at the final dot. Each segment starts with a lowercase letter
and can include digits, underscores and hyphens. Invalid declarations in
linked descriptors panic when constructing the policy or the default middleware. Unknown user operations
return 403. The built-in login and session methods have their own rules.

Internal services always check the verified service against the actual RPC
method or configured application target. No annotation is needed for ordinary
service calls. To require a delegated identity, declare the following on an
internal unary RPC. Omit the second option for identity-only delegation.

```protobuf
option (kit.authz.v1.require_user) = true;
option (kit.authz.v1.permission) = { permissions: "order.refund" };
```

Configure both enforcers on the policy when checking delegated permissions.
The service ACL and user permission must both allow the operation. Keep BFF
and delegated methods in separate services. Never use Actor metadata for access.

## Limit the service scope

By default all linked services participate in declaration validation.
Use fully qualified protobuf service names to restrict a policy to the
services this application serves. A misspelled or unlinked name fails at
startup. Out-of-scope business operations are denied. Built-in auth and
permission routes keep their own access rules.

```go
policy := authz.NewPolicy(
    authz.WithServices("example.auth.v1.Storefront"),
    authz.WithUserEnforcer(engine),
)
authorize := authz.Server(policy)
permissions := authzweb.NewPermissions(policy)
```

Both consumers use the same compiled declarations. `policy.PermissionCodes()`
returns a sorted copy of the declared BFF permissions. Explicit UI extras
remain local to the permission list. Use `policy.CheckManyForUser(ctx, id, codes)`
for trusted lookups by user ID. Results follow the input order. A batch-capable
engine receives a single request. Other engines handle up to eight concurrent
checks per lookup. Use `Can` or `Require` to check the authenticated caller.

## Engines

| Constructor | Subject | Object | Action |
| --- | --- | --- | --- |
| casbin.NewUser(ctx, source) | user:10001 or role:operator | order | create |
| casbin.NewService(ctx, source) | service:orders | inventory.v1.Stock | invoke |
| casbin.NewService(ctx, source) | service:orders | /inventory.v1.Stock/Get | invoke |
| casbin.NewServiceACL(ctx, "inventory", source) | service:orders | inventory | invoke |

A source returns a complete snapshot. Group pairs are member then role.
Explicit denies take precedence. List sensitive RPCs in ExactMethods to
require a method grant even when the service is allowed. Application ACLs
accept only rules for the configured receiver.

The first load runs synchronously. Refresh defaults to one minute, with a
five-second load timeout and ten-minute staleness limit. A failed refresh
retains the prior snapshot until that limit. Monitor Ready and LastError.
Use WithRefreshInterval, WithRefreshTimeout and WithMaxStaleness to tune them.

For remote checks use `authz/provider/casdoor.NewEnforcer` or implement
`Authorizer.Enforce(context.Context, DecisionRequest) (bool, error)`.
BatchAuthorizer is optional. For local Casdoor ACLs, pass the source from
`ServicePolicies` to NewServiceACL. Configure a dedicated HTTPS get-policies
endpoint, reader credentials, an organization/name enforcer ID and a fixed
target. A valid empty list revokes all grants. Malformed rows reject the
whole refresh.

## UI permissions

```go
permissions := authzweb.NewPermissions(policy,
    authzweb.WithExtraPermissions("dashboard.view"),
    authzweb.WithCacheTTL(30*time.Second),
)
authzv1.RegisterAuthzServiceHTTPServer(server, authzweb.Service(permissions))
```

GET /authz/permissions returns the signed-in user's sorted permission codes.
Cache TTL defaults to 30 seconds. Set it to zero to disable caching. A new
local snapshot invalidates old entries. Access checks always use the enforcer.
