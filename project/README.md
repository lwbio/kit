# kit/project

Application identity for service registration and telemetry.

Use `project.Name`, `project.Version`, and `project.ID` directly. Set the name
before startup. The version defaults to `dev` and the ID defaults to the hostname.
The name and version can also be set at build time:

```sh
go build -ldflags "-X github.com/lwbio/kit/project.Name=my-service -X github.com/lwbio/kit/project.Version=v1.2.3" ./cmd/server
```

## Run the example

Print the name, version and instance ID of a Kratos application without starting a server.

From the repository root, run the [example](examples/identity/main.go) with the following command.

```sh
go run ./project/examples/identity
```
