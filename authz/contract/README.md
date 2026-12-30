# Permission contracts

Declare one file option `(kit.authz.v1.permission_catalog)` from
`authz/permission.proto` per receiver package. Use `service_id` from the workload
registry. Groups support four levels. A leaf can live directly under the service
or under any group. Only leaf codes enter RPC permission checks.

From a receiver module with Buf imports installed, run

```sh
buf build --as-file-descriptor-set -o api.binpb
go run github.com/lwbio/kit/cmd/kit-contract generate finance-service finance.v1 api.binpb > finance.json
go run github.com/lwbio/kit/cmd/kit-contract merge identity-service=identity.json finance-service=finance.json > bundle.json
```

Generate selects the exact protobuf package, including the file with no RPCs.
Receivers spanning several packages can pass their explicit service descriptors
to `contract.Generate`. Each manifest contains a recursive `catalog` and effective
`methods` compiled by Kit. Merge takes an explicit service inventory, resolves
cross-service references and replacement codes, and rejects duplicate owners.
The result contains ordered `services`. Identity supplies scopes separately.
Display ordering, group moves and deprecation hints never change method versions.

Optional `resource_scopes` on a permission lists service-defined resource grant
targets. An omitted list permits no resource grants. Names are unique lowercase
segments of up to 64 bytes. Generation sorts them for deterministic manifests.
These names do not select Identity tenant/platform scope or change RPC versions.
