# Kratos v3 + Casdoor 本地联调

在仓库根目录执行以下命令。只需 Docker 和支持 `--wait` 的 Compose v2，首次构建需要联网拉取镜像和 Go 依赖。Go 代码和 Proto 绑定都已提供。

```sh
cd auth/examples/casdoor
docker compose up -d --build --wait --wait-timeout 240
docker compose ps -a
```

打开 [BFF 联调页](http://127.0.0.1:18101/)，点击「登录 Casdoor」，使用 **`reader` / `KitDemo!2026`**。请使用地址中的 `127.0.0.1`，切换成 `localhost` 会影响 Cookie、Origin 和 OIDC 回调。一次性容器 `init` 正常结束时显示 `Exited (0)`，其余五个服务应为 `healthy`。

WSL2 镜像网络下，若 WSL 内能访问而 Windows 超时，请检查 Docker Engine 版本。
本地使用 Docker Engine 29.10.2 和默认 Compose 配置，已验证 Windows 可直接访问两个端口。

## 验证调用链

| 操作 | 请求 | 默认结果 |
| --- | --- | --- |
| 登录前读取库存 | GET /api/stock | 401 |
| 登录后查看当前用户 | GET /auth/me | 200，显示 reader 的 user_id |
| 查看权限列表 | GET /authz/permissions | 200，只有 stock.read |
| 读取库存 | GET /api/stock | 200，返回 PUMP-042、可用量 16、caller 为 storefront、actor_id 与 user_id 一致 |
| 写入预览 | POST /api/stock/preview | 403，BFF 拦截，无下游调用。即使授予 stock.write，预览也只查询库存 |
| 退出当前会话 | POST /auth/logout | 清除本次登录，Casdoor 仍可能自动登录 |
| 退出所有设备 | POST /auth/logout-all | 撤销该用户在本应用中的所有会话 |
| 单点退出 | POST /auth/logout | 请求 single_logout，浏览器继续跳转至 Casdoor 退出 |

```sh
docker compose logs -f bff inventory
```

- [BFF](cmd/bff.go) 注册LoginService、SessionService 和 AuthzService，完成 OIDC 授权码登录，以 HttpOnly Cookie 关联 Redis 会话。用户权限在 [Storefront Proto](api/demo.proto) 中声明，由 BFF 调用 Casdoor Enforce。示例关闭权限列表缓存。
- [库存服务](cmd/main.go) 通过 TLS 接收 gRPC 请求，使用 Casdoor JWKS 校验应用 JWT、受众和 `type=application`，将 `admin/demo-web` 映射到 `storefront`。服务 ACL 只允许它调用 Inventory.Lookup。日志中的 Actor 记录原始用户，内部调用不传用户 Token。

## 初始化与调整

[Compose](docker-compose.yml) 固定 Casdoor v4.37.0，启动时生成管理员密码、应用密钥和本地 TLS 证书。[初始化模板](init_data.json) 创建组织 kit-demo、应用 demo-web、reader 用户及库存权限模型。首次启动时 BFF 通过 Casdoor API 将权限中的占位符替换为 `user:<reader UUID>`。重启会保留已修改的授权。

可在独立浏览器窗口中登录 [Casdoor 管理后台](http://127.0.0.1:18100/)，使用内置组织的 `admin` 和以下命令显示的初始密码。用无痕窗口隔离管理员和 reader 会话。

```sh
docker compose exec -T casdoor cat /seed/admin
```

在 kit-demo 中禁用 reader，等待 5 秒再请求「当前用户」，可验证会话失效。恢复用户后重新登录。BFF 每 5 秒按请求检查状态，最大允许陈旧时间为 15 秒。

## 停止和重置

```sh
docker compose down
```

普通停止保留 MySQL 和密钥卷，Redis 会话随容器删除。修改初始化模板后，如需从零导入，可执行 **`docker compose down -v`，会删除本示例的全部数据和密钥**，然后重新运行启动命令。构建时可通过环境变量 `GOPROXY` 指定可访问的模块代理。

仅用于本机联调。BFF、库存和 Casdoor 共享网络命名空间，让浏览器和容器使用同一个 issuer。默认配置只绑定宿主机回环地址的 18100 和 18101，库存的 18102、MySQL 和 Redis 未发布。示例为本地 HTTP 使用专用 TokenSource，生产环境请使用 HTTPS、独立凭据和 `auth/oauth2.ClientCredentials`，并移除本地开发选项及初始化授权逻辑。

## Embedding in another application

[example.go](example.go) contains functions to embed in an application.
Use an application-lifetime context and initialize auth before creating servers.

| Function | Use |
| --- | --- |
| RunWeb | Casdoor login, account status, Redis sessions, remote Enforce and generated HTTP registration |
| NewLocalWeb | A pluggable provider and status lookup with process-local sessions on loopback |
| RunBFF | JWT bearer calls and local RBAC for the order fixture |
| RunInventory | TLS service authentication and ACL checks for unary and streaming RPCs |
| InventoryClient | Outbound service credentials and structured actor propagation |

## Browser login

Configure WebConfig with the issuer, client credentials, public HTTPS origin
and an organization-qualified permission ID such as `lixin/bff`. Register
`<origin>/auth/callback` and `<origin>/auth/backchannel-logout` at the issuer.
Route the application's `/auth/*` and `/authz/*` paths to RunWeb through your TLS proxy.
The Redis client remains application-owned. The local example returns a Web
that the caller must close. Mount both variants using the generated API.

```go
server := khttp.NewServer(khttp.Middleware(auth.Server(auth.WithSession(web)), authz.Server(policy)))
web.Register(server)
authzv1.RegisterAuthzServiceHTTPServer(server, authzweb.Service(authzweb.NewPermissions(policy)))
```

Navigate to `/auth/login?return_to=/orders`. After the callback, read
`/auth/me` and `/authz/permissions` with same-origin cookies. To sign out
of the current device and request provider logout from a browser, use

```js
const response = await fetch("/auth/logout", {
  method: "POST",
  headers: { "Content-Type": "application/json" },
  body: JSON.stringify({ single_logout: true })
})
if (response.ok) window.location.replace((await response.json()).redirect_url)
```

## Service calls

The [order fixture](../../../internal/testpb/fixture.proto) declares
`order.create`. RunBFF grants that permission to subject `10001` through
the operator role. The equivalent remote decision is
`["user:10001","order","create"]`. Replace the fixture with your generated API
and declare every method of each participating service.

For InventoryClient, pass the outgoing token source directly
and map its signed subject to `orders` in the inventory ServiceConfig.
Use a machine-only claim and a dedicated audience URI. The
`InventoryCredentials` example maps `inventory-service` to
`https://inventory.example.test`. Set the receiving JWT audience to that
same URI. In a local Casdoor v4.37.0 client credentials test the signed
machine claim was `type=application` and the subject was `admin/kit-web`.
Verify both values for your own application and token format. The
[orders example](../../../outbox/examples/kratosoutbox/example.go) passes the actor across outboxes.
See the [authentication guide](../../README.md) for options and lifecycle.
