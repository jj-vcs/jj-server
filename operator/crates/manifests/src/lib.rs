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

//! Deterministic Kubernetes workload manifest builders for `JjServer`, `JjMeta`,
//! `JjRepository`, and `JjVfs` custom resources.

pub mod defaults;
pub mod jjmeta;
pub mod jjrepository;
pub mod jjserver;
pub mod jjvfs;

pub use defaults::{
    builds_address, canonical_jj_meta, canonical_jj_repository, canonical_jj_server,
    canonical_jj_vfs, default_container_security_context, default_pod_security_context,
    meta_endpoint, meta_resource_prefix, server_admin_address, server_admin_service_name,
    server_endpoint, server_resource_prefix, sha256_hex, BuildOptions, ManifestError,
    OrchestratorMode, ANNOTATION_BASE_COMMIT_ID, ANNOTATION_CONFIG_SHA256,
    ANNOTATION_SCHEMA_VERSION, ANNOTATION_SPEC_HASH, CANONICAL_BASE_COMMIT_ID, DEFAULT_NAMESPACE,
    DEFAULT_OPERATOR_IMAGE, DEFAULT_SCHEMA_VERSION, MANAGED_BY_LABEL, MANAGED_BY_VALUE,
    PART_OF_LABEL, PART_OF_VALUE,
};
pub use jjmeta::{build_jj_meta, build_jj_meta_with_options, JjMetaObjects};
pub use jjrepository::{build_jj_repository, JjRepositoryObjects};
pub use jjserver::{build_jj_server, build_jj_server_with_options, JjServerObjects};
pub use jjvfs::{
    build_jj_vfs_config_map, default_vfs_ignore_patterns, VfsMountConfig,
    DEFAULT_VFS_CACHE_SIZE_BYTES, DEFAULT_VFS_CACHE_SOCKET_PATH,
};
