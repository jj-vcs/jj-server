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

//! Offline `.tar.gz` seed archive importer, gRPC bearer-auth connector,
//! and task repository GC helpers for `jj-server-operator`.

pub mod cli;
pub mod duration;
pub mod grpc;
pub mod importer;

pub use duration::parse_go_duration;
pub use grpc::{
    connect_admin, connect_builds, connect_channel, connect_workspaces, normalize_grpc_target,
    AuthAdminClient, AuthBuildsClient, AuthWorkspacesClient, FileBearerAuthInterceptor,
};
pub use importer::{
    delete_repositories, extract_tar_gz, import_archive, import_archive_from_reader,
    normalize_tar_path, parse_expected_seq_message, AdminRpc, ImportOptions, ImportResult,
    WorkspacesRpc, DEFAULT_MAX_BATCH_BYTES,
};
