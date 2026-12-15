# JJ Server Protocol Buffers (`jjserver.io/jjserver/proto`)

Protocol Buffer contracts and generated bindings for JJ Server (Milestone M0):

-   `commit_store/backend.proto`, `commit_store/op_store.proto`: Commit Store
    backend and op-store protobuf definitions (`common/proto/`, Apache-2.0) with
    `option go_package` added for Go code generation.
-   `jjserver/v1/workspaces.proto`: `jjserver.v1.Workspaces` service
    (`OpenWorkspace`, `WriteChanges`, `RunActions` with all 10 typed jj-lib
    actions, `Query`, `Checkout`, `CloseWorkspace`).
-   `jjserver/v1/admin.proto`: `jjserver.v1.Admin` service (`RegisterProject`,
    `DeleteRepository`, `MirrorTree`, `GetStats`).
-   `jjserver/v1/provenance.proto`: `jjserver.v1.Provenance` service
    (`RecordEntityContext`, `CreateAssociation`, `GetCommitProvenance`) for
    `jj-meta`.
-   `jjserver/build/v1/builds.proto`: `jjserver.build.v1.Builds` service
    (`Warm`, `Test`, `Build`) for `bazel-build`.
-   `gen/go/`: Generated Go protobuf and gRPC bindings
    (`module jjserver.io/jjserver/proto`).
-   `jjserver-proto/`: Rust crate compiling all Commit Store and JJ Server
    `.proto` files via `tonic-build` (`0.12`) and `prost` (`0.13`).

## Regenerating Go Bindings

```bash
./generate.sh
```

## Testing

```bash
go test -race ./...
cargo test --manifest-path jjserver-proto/Cargo.toml
```
