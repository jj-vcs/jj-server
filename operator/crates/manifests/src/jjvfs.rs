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

use jj_server_operator_api::{JjVfs, JjVfsMode};
use k8s_openapi::api::core::v1::ConfigMap;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;
use serde::{Deserialize, Serialize};

use crate::defaults::{
    btreemap, namespace_or_default, server_endpoint, ANNOTATION_BASE_COMMIT_ID, MANAGED_BY_LABEL,
    MANAGED_BY_VALUE, PART_OF_LABEL, PART_OF_VALUE,
};

/// Default 256 MiB local blob cache cap for `jj-vfs`.
pub const DEFAULT_VFS_CACHE_SIZE_BYTES: i64 = 256 * 1024 * 1024;

/// Default per-node `jj-cache` Unix domain socket path.
pub const DEFAULT_VFS_CACHE_SOCKET_PATH: &str = "/run/jj-cache/jj-cache.sock";

/// Returns default build/cache patterns excluded from the FUSE write journal.
pub fn default_vfs_ignore_patterns() -> Vec<String> {
    vec![
        "__pycache__".to_string(),
        ".pytest_cache".to_string(),
        "bazel-*".to_string(),
    ]
}

/// Deterministic JSON payload stored in the reconciled `JjVfs` ConfigMap.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VfsMountConfig {
    pub mode: JjVfsMode,
    pub project_id: String,
    pub server_endpoint: String,
    pub base_commit_id: String,
    pub cache_size_bytes: i64,
    pub ignore_patterns: Vec<String>,
    pub cache_socket_path: String,
}

/// Constructs the deterministic mount configuration `ConfigMap` for `vfs`.
/// `JjVfs` reconciles mount configuration and status only; it never builds images or Jobs.
pub fn build_jj_vfs_config_map(
    vfs: &JjVfs,
    project_id: &str,
    server_name: &str,
    base_commit_id: &str,
) -> ConfigMap {
    let vfs_name = vfs.metadata.name.as_deref().unwrap_or("workspace-mount");
    let ns = namespace_or_default(vfs.metadata.namespace.as_deref().unwrap_or("")).to_string();
    let mode = vfs.spec.mode;

    let cache_size_bytes = match vfs.spec.cache_size_bytes {
        Some(v) if v != 0 => v,
        _ => DEFAULT_VFS_CACHE_SIZE_BYTES,
    };

    let cache_socket_path = vfs
        .spec
        .cache_socket_path
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(DEFAULT_VFS_CACHE_SOCKET_PATH)
        .to_string();

    let mut ignore_patterns: Vec<String> = vfs
        .spec
        .ignore_patterns
        .iter()
        .map(|p| p.trim())
        .filter(|p| !p.is_empty())
        .map(ToOwned::to_owned)
        .collect();
    if ignore_patterns.is_empty() {
        ignore_patterns = default_vfs_ignore_patterns();
    }

    let srv_endpoint = server_endpoint(server_name, &ns);
    let cfg = VfsMountConfig {
        mode,
        project_id: project_id.to_string(),
        server_endpoint: srv_endpoint.clone(),
        base_commit_id: base_commit_id.to_string(),
        cache_size_bytes,
        ignore_patterns: ignore_patterns.clone(),
        cache_socket_path: cache_socket_path.clone(),
    };
    let mut cfg_json =
        serde_json::to_string_pretty(&cfg).expect("VfsMountConfig JSON serialization cannot fail");
    cfg_json.push('\n');

    ConfigMap {
        metadata: ObjectMeta {
            name: Some(format!("{vfs_name}-config")),
            namespace: Some(ns),
            labels: Some(btreemap([
                ("app", "jjserver-vfs-config"),
                (MANAGED_BY_LABEL, MANAGED_BY_VALUE),
                (PART_OF_LABEL, PART_OF_VALUE),
                ("jjserver.io/jjvfs", vfs_name),
            ])),
            annotations: Some(btreemap([(ANNOTATION_BASE_COMMIT_ID, base_commit_id)])),
            ..Default::default()
        },
        data: Some(btreemap([
            ("JJ_SERVER_MOUNT_MODE", mode.as_str()),
            ("JJ_SERVER_PROJECT", project_id),
            ("JJ_SERVER_URL", srv_endpoint.as_str()),
            ("JJ_SERVER_BASE", base_commit_id),
            (
                "JJ_SERVER_CACHE_SIZE_BYTES",
                cache_size_bytes.to_string().as_str(),
            ),
            ("JJ_SERVER_CACHE_SOCKET", cache_socket_path.as_str()),
            (
                "JJ_SERVER_IGNORE_PATTERNS",
                ignore_patterns.join(",").as_str(),
            ),
            ("mount-config.json", cfg_json.as_str()),
        ])),
        ..Default::default()
    }
}
