// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

fn main() -> Result<(), Box<dyn std::error::Error>> {
    tonic_build::configure().build_server(true).build_client(true).compile_protos(
        &[
            "proto/google/rpc/status.proto",
            "proto/google/bytestream/bytestream.proto",
            "proto/build/bazel/remote/execution/v2/remote_execution.proto",
            "proto/google/longrunning/operations.proto",
            "proto/google/spanner/admin/database/v1/spanner_database_admin.proto",
            "proto/google/spanner/v1/type.proto",
            "proto/google/spanner/v1/keys.proto",
            "proto/google/spanner/v1/mutation.proto",
            "proto/google/spanner/v1/transaction.proto",
            "proto/google/spanner/v1/commit_response.proto",
            "proto/google/spanner/v1/result_set.proto",
            "proto/google/spanner/v1/spanner.proto",
        ],
        &["proto"],
    )?;
    println!("cargo:rerun-if-changed=proto");
    Ok(())
}
