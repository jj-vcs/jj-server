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

//! Deploy probe for a running jj-server: prints what `Admin.GetServerInfo` reports (build,
//! protocol version, metadata store and expected schema digest, limits) and optionally requires
//! a build commit.
//!
//! ```text
//! JJ_SERVER_CLIENT_AUTH_TOKEN=... cargo run -p jj-server --example probe -- \
//!     https://jj-server.example.com --expect-commit <full commit id>
//! ```
//!
//! # Cross-Process and RPC Boundaries
//! Connects and authenticates like the jj client: TLS for `https://` URLs, and the credential
//! bound to the URL's origin in the user's credentials file or legacy variables. A
//! successful call also shows that the server is up, so the probe runs no separate health
//! check. Exits non-zero if connecting or the call fails or times out (10 seconds each), or
//! if the commit differs.

use std::time::Duration;

use clap::Parser;
use jj_server_common::v1::GetServerInfoRequest;
use jj_server_common::v1::admin_client::AdminClient;
use jj_server_lib::util::{ClientInterceptor, connect_channel, credential_for_url};

#[derive(Parser)]
#[command(about = "Check which build commit a running jj-server reports")]
struct Args {
    /// Server URL, e.g. http://127.0.0.1:8080
    url: String,

    /// Fail unless GetServerInfo reports exactly this build commit
    #[arg(long)]
    expect_commit: Option<String>,
}

#[tokio::main]
async fn main() {
    if let Err(e) = run(Args::parse()).await {
        eprintln!("probe failed: {e}");
        std::process::exit(1);
    }
}

async fn run(args: Args) -> Result<(), Box<dyn std::error::Error>> {
    let credential = credential_for_url(&args.url).map_err(|e| format!("{e}"))?;
    credential.prepare().await?;
    let channel = connect_channel(credential.origin())
        .await
        .map_err(|e| format!("cannot connect to {}: {e}", credential.origin()))?;
    let mut request = tonic::Request::new(GetServerInfoRequest {});
    request.set_timeout(Duration::from_secs(10));
    let info = AdminClient::with_interceptor(channel, ClientInterceptor::direct(credential))
        .get_server_info(request)
        .await
        .map_err(|e| match e.code() {
            tonic::Code::Unimplemented => "server does not implement Admin.GetServerInfo: it was \
                 built before that RPC existed; deploy an image built from a newer commit"
                .to_string(),
            code => format!("GetServerInfo failed: {code:?}: {}", e.message()),
        })?
        .into_inner();
    println!("build_commit: {}", info.build_commit);
    // A server built before these fields existed leaves them empty.
    if !info.server_name.is_empty() {
        println!("server: {} {}", info.server_name, info.server_version);
        println!("protocol_version: {}", info.protocol_version);
        println!(
            "metadata_store: {} (expected schema {})",
            info.metadata_store,
            if info.expected_schema_digest.is_empty() {
                "none"
            } else {
                &info.expected_schema_digest
            }
        );
    }
    if let Some(limits) = &info.limits {
        println!(
            "limits: message {} bytes (Admin {}), file {} bytes, batch {} objects and {} inline \
             bytes, WriteFiles {} files, path {} bytes",
            limits.max_message_bytes,
            limits.admin_max_message_bytes,
            limits.max_file_bytes,
            limits.max_batch_objects,
            limits.max_batch_file_bytes,
            limits.max_write_files_count,
            limits.max_repo_path_bytes
        );
        println!(
            "inline_changes limits: file {} bytes, total {} bytes, {} entries, path component {} \
             bytes",
            limits.max_inline_file_bytes,
            limits.max_inline_total_bytes,
            limits.max_inline_changes_count,
            limits.max_repo_path_component_bytes
        );
    }
    if let Some(expected) = args.expect_commit
        && info.build_commit != expected
    {
        if info.build_commit == "unknown" {
            return Err(format!(
                "server was built without BUILD_COMMIT, so it cannot confirm {expected}"
            )
            .into());
        }
        return Err(format!(
            "server reports build commit {}, expected {expected}",
            info.build_commit
        )
        .into());
    }
    Ok(())
}
