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

use std::fs;
use std::io::ErrorKind;
use std::path::PathBuf;

use anyhow::{anyhow, Context, Result};
use jjserver_proto::jjserver::build::v1::builds_client::BuildsClient;
use jjserver_proto::jjserver::v1::admin_client::AdminClient;
use jjserver_proto::jjserver::v1::workspaces_client::WorkspacesClient;
use tonic::metadata::MetadataValue;
use tonic::service::interceptor::InterceptedService;
use tonic::service::Interceptor;
use tonic::transport::{Channel, ClientTlsConfig, Endpoint};
use tonic::{Request, Status};

/// Tonic `Workspaces` client with per-RPC bearer token file injection.
pub type AuthWorkspacesClient =
    WorkspacesClient<InterceptedService<Channel, FileBearerAuthInterceptor>>;

/// Tonic `Admin` client with per-RPC bearer token file injection.
pub type AuthAdminClient = AdminClient<InterceptedService<Channel, FileBearerAuthInterceptor>>;

/// Tonic `Builds` client with per-RPC bearer token file injection.
pub type AuthBuildsClient = BuildsClient<InterceptedService<Channel, FileBearerAuthInterceptor>>;

/// Per-RPC interceptor that reads a projected Kubernetes ServiceAccount token from disk.
#[derive(Debug, Clone)]
pub struct FileBearerAuthInterceptor {
    token_file: Option<PathBuf>,
}

impl FileBearerAuthInterceptor {
    pub fn new(token_file: Option<&str>) -> Self {
        let path = token_file
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(PathBuf::from);
        Self { token_file: path }
    }
}

impl Interceptor for FileBearerAuthInterceptor {
    fn call(&mut self, mut req: Request<()>) -> Result<Request<()>, Status> {
        let Some(path) = &self.token_file else {
            return Ok(req);
        };
        let raw = match fs::read_to_string(path) {
            Ok(s) => s,
            Err(err) if err.kind() == ErrorKind::NotFound => return Ok(req),
            Err(err) => {
                return Err(Status::internal(format!(
                    "reading bearer token {:?}: {err}",
                    path
                )));
            }
        };
        let tok = raw.trim();
        if tok.is_empty() {
            return Ok(req);
        }
        let header = if tok
            .split_once(char::is_whitespace)
            .is_some_and(|(scheme, _)| scheme.eq_ignore_ascii_case("bearer"))
        {
            tok.to_string()
        } else {
            format!("Bearer {tok}")
        };
        let val = MetadataValue::try_from(header).map_err(|_| {
            Status::invalid_argument("bearer token contains invalid metadata bytes")
        })?;
        req.metadata_mut().insert("authorization", val);
        Ok(req)
    }
}

/// Normalizes bare `host:port`, `http://`, `grpc://`, `https://`, or `grpcs://` endpoints
/// into `(tonic_uri, use_tls)`.
pub fn normalize_grpc_target(endpoint: &str) -> Option<(String, bool)> {
    let ep = endpoint.trim();
    if ep.is_empty() {
        return None;
    }
    let (host, use_tls) = if let Some(rest) = ep.strip_prefix("https://") {
        (rest.trim_end_matches('/'), true)
    } else if let Some(rest) = ep.strip_prefix("grpcs://") {
        (rest.trim_end_matches('/'), true)
    } else if let Some(rest) = ep.strip_prefix("http://") {
        (rest.trim_end_matches('/'), false)
    } else if let Some(rest) = ep.strip_prefix("grpc://") {
        (rest.trim_end_matches('/'), false)
    } else {
        (ep.trim_end_matches('/'), false)
    };
    if host.is_empty() {
        return None;
    }
    let scheme = if use_tls { "https" } else { "http" };
    Some((format!("{scheme}://{host}"), use_tls))
}

/// Opens a Tonic `Channel` to `endpoint` with rustls TLS when `https://` or `grpcs://` is used.
pub async fn connect_channel(endpoint: &str) -> Result<Channel> {
    let (uri, use_tls) = normalize_grpc_target(endpoint)
        .ok_or_else(|| anyhow!("empty gRPC endpoint {endpoint:?}"))?;
    let mut ep = Endpoint::from_shared(uri.clone())
        .with_context(|| format!("invalid gRPC endpoint URI {uri:?}"))?;
    if use_tls {
        ep = ep
            .tls_config(ClientTlsConfig::new().with_enabled_roots())
            .with_context(|| format!("configuring TLS for {uri:?}"))?;
    }
    ep.connect()
        .await
        .with_context(|| format!("connecting gRPC channel to {uri:?}"))
}

/// Connects a `Workspaces` gRPC client with optional projected ServiceAccount bearer auth.
pub async fn connect_workspaces(
    endpoint: &str,
    token_file: Option<&str>,
) -> Result<AuthWorkspacesClient> {
    let channel = connect_channel(endpoint).await?;
    Ok(WorkspacesClient::with_interceptor(
        channel,
        FileBearerAuthInterceptor::new(token_file),
    ))
}

/// Connects an `Admin` gRPC client with optional projected ServiceAccount bearer auth.
pub async fn connect_admin(endpoint: &str, token_file: Option<&str>) -> Result<AuthAdminClient> {
    let channel = connect_channel(endpoint).await?;
    Ok(AdminClient::with_interceptor(
        channel,
        FileBearerAuthInterceptor::new(token_file),
    ))
}

/// Connects a `Builds` gRPC client with optional projected ServiceAccount bearer auth.
pub async fn connect_builds(endpoint: &str, token_file: Option<&str>) -> Result<AuthBuildsClient> {
    let channel = connect_channel(endpoint).await?;
    Ok(BuildsClient::with_interceptor(
        channel,
        FileBearerAuthInterceptor::new(token_file),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_grpc_schemes() {
        assert_eq!(
            normalize_grpc_target("jj-server.ns.svc:50051"),
            Some(("http://jj-server.ns.svc:50051".to_string(), false))
        );
        assert_eq!(
            normalize_grpc_target("grpc://127.0.0.1:50051/"),
            Some(("http://127.0.0.1:50051".to_string(), false))
        );
        assert_eq!(
            normalize_grpc_target("http://127.0.0.1:50051"),
            Some(("http://127.0.0.1:50051".to_string(), false))
        );
        assert_eq!(
            normalize_grpc_target("grpcs://server.example.com:443/"),
            Some(("https://server.example.com:443".to_string(), true))
        );
        assert_eq!(
            normalize_grpc_target("https://server.example.com:443"),
            Some(("https://server.example.com:443".to_string(), true))
        );
        assert_eq!(normalize_grpc_target("   "), None);
        assert_eq!(normalize_grpc_target("http://"), None);
    }

    #[test]
    fn interceptor_reads_and_rotates_token_file() {
        let dir = tempfile::tempdir().unwrap();
        let tok_path = dir.path().join("token");
        let mut interceptor = FileBearerAuthInterceptor::new(Some(tok_path.to_str().unwrap()));

        // Missing file is allowed (matches Go os.IsNotExist behavior).
        let req = interceptor.call(Request::new(())).unwrap();
        assert!(req.metadata().get("authorization").is_none());

        fs::write(&tok_path, "first-token\n").unwrap();
        let req = interceptor.call(Request::new(())).unwrap();
        assert_eq!(
            req.metadata()
                .get("authorization")
                .unwrap()
                .to_str()
                .unwrap(),
            "Bearer first-token"
        );

        // Token rotation on disk is picked up on the next RPC.
        fs::write(&tok_path, "second-token\n").unwrap();
        let req = interceptor.call(Request::new(())).unwrap();
        assert_eq!(
            req.metadata()
                .get("authorization")
                .unwrap()
                .to_str()
                .unwrap(),
            "Bearer second-token"
        );
    }
}
