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

use anyhow::Result;
use clap::{ArgAction, Parser};
use jj_server_operator_manifests::{BuildOptions, DEFAULT_NAMESPACE, DEFAULT_OPERATOR_IMAGE};

/// Required leader election `coordination.k8s.io/v1` Lease name.
pub const CANONICAL_LEADER_ELECTION_ID: &str = "jj-server-operator.jjserver.io";

/// Default projected ServiceAccount token path for operator gRPC calls.
pub const DEFAULT_TOKEN_FILE: &str = "/var/run/secrets/jj-server/token";

#[derive(Debug, Clone, Parser)]
#[command(
    name = "jj-server-operator",
    about = "Kubernetes operator for jj-server"
)]
struct RawManagerArgs {
    /// Address the Prometheus metrics endpoint binds to (for example `:8080` or `0` to disable).
    #[arg(long = "metrics-bind-address", default_value = ":8080")]
    metrics_bind_address: String,

    /// Address the health probe endpoint binds to (for example `:8081` or `0` to disable).
    #[arg(long = "health-probe-bind-address", default_value = ":8081")]
    health_probe_bind_address: String,

    /// Enable leader election for controller manager (supports `--leader-elect`, `--leader-elect=true`, `--leader-elect=false`).
    #[arg(
        long = "leader-elect",
        default_value_t = false,
        default_missing_value = "true",
        num_args = 0..=1,
        action = ArgAction::Set
    )]
    leader_elect: bool,

    /// Namespace watched by jj-server-operator (falls back to `WATCH_NAMESPACE`, then `jj-server-system`).
    #[arg(long = "namespace")]
    namespace: Option<String>,

    /// Operator container image used for repository seed and GC helper Jobs.
    #[arg(long = "operator-image")]
    operator_image: Option<String>,

    /// Projected ServiceAccount token path for gRPC calls.
    #[arg(long = "token-file", default_value = DEFAULT_TOKEN_FILE)]
    token_file: String,
}

/// Resolved runtime configuration for the operator manager.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ManagerConfig {
    pub metrics_bind_address: String,
    pub health_probe_bind_address: String,
    pub leader_elect: bool,
    pub leader_election_id: String,
    pub namespace: String,
    pub operator_image: String,
    pub token_file: String,
    pub build_options: BuildOptions,
}

/// Parses CLI arguments (excluding argv[0]) and environment variables into `ManagerConfig`.
pub fn parse_manager_config<F>(args: &[String], getenv: F) -> Result<ManagerConfig>
where
    F: Fn(&str) -> Option<String>,
{
    let mut argv = Vec::with_capacity(args.len() + 1);
    argv.push("jj-server-operator".to_string());
    argv.extend(args.iter().cloned());

    let parsed = RawManagerArgs::try_parse_from(argv)?;

    let env_ns = getenv("WATCH_NAMESPACE")
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let namespace = parsed
        .namespace
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .or(env_ns)
        .unwrap_or_else(|| DEFAULT_NAMESPACE.to_string());

    let env_img = getenv("OPERATOR_IMAGE")
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let operator_image = parsed
        .operator_image
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .or(env_img)
        .unwrap_or_else(|| DEFAULT_OPERATOR_IMAGE.to_string());

    let build_options = BuildOptions::from_env_lookup(getenv);

    Ok(ManagerConfig {
        metrics_bind_address: parsed.metrics_bind_address,
        health_probe_bind_address: parsed.health_probe_bind_address,
        leader_elect: parsed.leader_elect,
        leader_election_id: CANONICAL_LEADER_ELECTION_ID.to_string(),
        namespace,
        operator_image,
        token_file: parsed.token_file,
        build_options,
    })
}

/// Normalizes Go-style bind addresses (`:8080` -> `0.0.0.0:8080`, `0` or empty -> `None`).
pub fn normalize_bind_address(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed == "0" {
        return None;
    }
    if trimmed.starts_with(':') {
        Some(format!("0.0.0.0{trimmed}"))
    } else {
        Some(trimmed.to_string())
    }
}
