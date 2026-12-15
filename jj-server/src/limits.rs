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

//! Server-side transport, shutdown, input, and graph-traversal bounds for `jj-server`.

use std::env::VarError;
use std::time::Duration;

/// Default maximum gRPC message size (256 MiB) applied to both data and admin services.
///
/// Kept at 256 MiB rather than lowered immediately to 64 MiB because
/// `client/jj-lite/src/server/git_import.rs` uploads blobs via unary `BackendService::WriteFile`
/// (`MAX_BACKEND_WRITE_FILE_BYTES = rpc::MAX_GRPC_MESSAGE_BYTES - 1 MiB`), `Workspaces::Checkout`
/// returns inline file contents in a single unary `CheckoutResponse`, and `client/jj`,
/// `jj-vfs`, and `client/jj-sync` configure 256 MiB channels. Individual Linux kernel
/// `WriteTree` directories (< 2 MiB) and source/header files (< 64 MiB) fit inside 64 MiB, so
/// operators may lower `GRPC_MAX_MESSAGE_BYTES` to `67108864` once live Linux import measurements
/// confirm max object size and `git-import` migrates large blobs to chunked uploads.
pub const DEFAULT_GRPC_MAX_MESSAGE_BYTES: usize = 256 * 1024 * 1024;

/// Environment variable overriding [`DEFAULT_GRPC_MAX_MESSAGE_BYTES`].
pub const GRPC_MAX_MESSAGE_BYTES_ENV: &str = "GRPC_MAX_MESSAGE_BYTES";

/// Server-side HTTP/2 keepalive PING interval (`5s`).
///
/// `hyper`'s HTTP/2 server runs with `keep_alive_while_idle = true` (permitting keepalive pings
/// without active streams) and does not reject client pings sent without open streams.
pub const HTTP2_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(5);

/// Server-side HTTP/2 keepalive PING acknowledgement timeout (`20s`).
pub const HTTP2_KEEPALIVE_TIMEOUT: Duration = Duration::from_secs(20);

/// Maximum time allowed to read HTTP/1 request headers (and initial first-byte protocol peek) on
/// the admin HTTP/h2c listener (`10s`).
pub const ADMIN_HEADER_READ_TIMEOUT: Duration = Duration::from_secs(10);

/// Graceful drain deadline for both data and admin listeners (`15s`), sized inside Kubernetes'
/// default `terminationGracePeriodSeconds = 30`.
pub const GRACEFUL_DRAIN_TIMEOUT: Duration = Duration::from_secs(15);

/// Maximum time allowed for the store ping executed by `GET`/`HEAD /healthz` (`5s`, matching the
/// Kubernetes readiness probe `timeoutSeconds: 5`).
pub const HEALTHZ_PING_TIMEOUT: Duration = Duration::from_secs(5);

/// Maximum number of parent commit IDs permitted on a single commit.
pub const MAX_COMMIT_PARENTS: usize = 1024;

/// Maximum number of parent operation IDs permitted on a single operation.
pub const MAX_OPERATION_PARENTS: usize = 1024;

/// Maximum byte length for metadata identifiers (`ViewId`, `OperationId`, and bounded string IDs).
pub const MAX_METADATA_ID_LEN: usize = 256;

/// Maximum UTF-8 byte length for symlink target payloads (64 KiB).
pub const MAX_SYMLINK_BYTES: usize = 64 * 1024;

/// Maximum number of operation nodes visited during an operation ancestry traversal.
pub const MAX_OP_ANCESTRY_VISITED: usize = 50_000;

/// Maximum number of commit nodes visited during a commit ancestry or revset traversal.
pub const MAX_COMMIT_ANCESTRY_VISITED: usize = 200_000;

/// Validates a configured `GRPC_MAX_MESSAGE_BYTES` value.
///
/// Rejects zero and values exceeding `i32::MAX` (protobuf's 2 GiB wire frame bound).
pub fn validate_grpc_max_message_bytes(value: usize) -> Result<usize, String> {
    if value == 0 {
        return Err(format!(
            "{GRPC_MAX_MESSAGE_BYTES_ENV} must be a positive integer (got 0)"
        ));
    }
    if value > i32::MAX as usize {
        return Err(format!(
            "{GRPC_MAX_MESSAGE_BYTES_ENV} ({value}) exceeds maximum allowed {} bytes",
            i32::MAX
        ));
    }
    Ok(value)
}

/// Parses an optional raw `GRPC_MAX_MESSAGE_BYTES` string, returning
/// [`DEFAULT_GRPC_MAX_MESSAGE_BYTES`] when unset or whitespace-only.
pub fn parse_grpc_max_message_bytes(raw: Option<&str>) -> Result<usize, String> {
    let Some(trimmed) = raw.map(str::trim).filter(|s| !s.is_empty()) else {
        return Ok(DEFAULT_GRPC_MAX_MESSAGE_BYTES);
    };
    let parsed = trimmed.parse::<usize>().map_err(|_| {
        format!("invalid {GRPC_MAX_MESSAGE_BYTES_ENV} {trimmed:?}: must be a positive integer")
    })?;
    validate_grpc_max_message_bytes(parsed)
}

/// Reads and validates `GRPC_MAX_MESSAGE_BYTES` from the process environment.
pub fn grpc_max_message_bytes_from_env() -> Result<usize, String> {
    match std::env::var(GRPC_MAX_MESSAGE_BYTES_ENV) {
        Ok(raw) => parse_grpc_max_message_bytes(Some(&raw)),
        Err(VarError::NotPresent) => Ok(DEFAULT_GRPC_MAX_MESSAGE_BYTES),
        Err(VarError::NotUnicode(_)) => Err(format!(
            "invalid {GRPC_MAX_MESSAGE_BYTES_ENV}: value is not valid UTF-8"
        )),
    }
}

/// Returns the effective `GRPC_MAX_MESSAGE_BYTES` from the environment, logging a warning and
/// falling back to [`DEFAULT_GRPC_MAX_MESSAGE_BYTES`] if unparseable (binary startup calls
/// [`grpc_max_message_bytes_from_env`] directly to fail fast).
pub fn effective_grpc_max_message_bytes() -> usize {
    match grpc_max_message_bytes_from_env() {
        Ok(bytes) => bytes,
        Err(err) => {
            tracing::warn!(
                error = %err,
                default_bytes = DEFAULT_GRPC_MAX_MESSAGE_BYTES,
                "using default gRPC max message size"
            );
            DEFAULT_GRPC_MAX_MESSAGE_BYTES
        }
    }
}

/// Rejects commits with more than [`MAX_COMMIT_PARENTS`] parents (`INVALID_ARGUMENT`).
pub fn validate_commit_parents(parent_count: usize) -> Result<(), tonic::Status> {
    if parent_count > MAX_COMMIT_PARENTS {
        return Err(tonic::Status::invalid_argument(format!(
            "commit parent count {parent_count} exceeds maximum {MAX_COMMIT_PARENTS}"
        )));
    }
    Ok(())
}

/// Rejects operations with more than [`MAX_OPERATION_PARENTS`] parents (`INVALID_ARGUMENT`).
pub fn validate_operation_parents(parent_count: usize) -> Result<(), tonic::Status> {
    if parent_count > MAX_OPERATION_PARENTS {
        return Err(tonic::Status::invalid_argument(format!(
            "operation parent count {parent_count} exceeds maximum {MAX_OPERATION_PARENTS}"
        )));
    }
    Ok(())
}

/// Validates a raw byte metadata identifier (`ViewId`, `OperationId`, etc.) against non-emptiness,
/// [`MAX_METADATA_ID_LEN`], and optional all-zero rejection (`INVALID_ARGUMENT`).
pub fn validate_metadata_id(
    kind: &str,
    id: &[u8],
    allow_all_zero: bool,
) -> Result<(), tonic::Status> {
    if id.is_empty() {
        return Err(tonic::Status::invalid_argument(format!("empty {kind}")));
    }
    if id.len() > MAX_METADATA_ID_LEN {
        return Err(tonic::Status::invalid_argument(format!(
            "{kind} length {} exceeds maximum {MAX_METADATA_ID_LEN} bytes",
            id.len()
        )));
    }
    if !allow_all_zero && id.iter().all(|&b| b == 0) {
        return Err(tonic::Status::invalid_argument(format!(
            "all-zero {kind} is not allowed"
        )));
    }
    Ok(())
}

/// Validates a hex-encoded metadata ID prefix against `MAX_METADATA_ID_LEN * 2` characters
/// (`INVALID_ARGUMENT`).
pub fn validate_metadata_id_hex_prefix(kind: &str, hex_prefix: &str) -> Result<(), tonic::Status> {
    let max_hex = MAX_METADATA_ID_LEN * 2;
    if hex_prefix.len() > max_hex {
        return Err(tonic::Status::invalid_argument(format!(
            "{kind} length {} exceeds maximum {max_hex} hex characters",
            hex_prefix.len()
        )));
    }
    Ok(())
}

/// Validates a string metadata identifier (`project_id`, `repo_id`, `workspace_id`) is non-empty
/// and at most [`MAX_METADATA_ID_LEN`] UTF-8 bytes (`INVALID_ARGUMENT`).
pub fn validate_identifier_len(kind: &str, value: &str) -> Result<(), tonic::Status> {
    if value.is_empty() {
        return Err(tonic::Status::invalid_argument(format!(
            "{kind} must not be empty"
        )));
    }
    if value.len() > MAX_METADATA_ID_LEN {
        return Err(tonic::Status::invalid_argument(format!(
            "{kind} length {} exceeds maximum {MAX_METADATA_ID_LEN} bytes",
            value.len()
        )));
    }
    Ok(())
}

/// Validates a UTF-8 symlink target contains no NUL byte and is at most [`MAX_SYMLINK_BYTES`]
/// bytes (`INVALID_ARGUMENT`).
pub fn validate_symlink_target(target: &str) -> Result<(), tonic::Status> {
    if target.contains('\0') {
        return Err(tonic::Status::invalid_argument(
            "symlink target must not contain NUL byte",
        ));
    }
    if target.len() > MAX_SYMLINK_BYTES {
        return Err(tonic::Status::invalid_argument(format!(
            "symlink target size {} exceeds maximum {MAX_SYMLINK_BYTES} bytes",
            target.len()
        )));
    }
    Ok(())
}

/// Checks an updated operation-ancestry visited count against [`MAX_OP_ANCESTRY_VISITED`].
///
/// Counts `1..=MAX_OP_ANCESTRY_VISITED` succeed; `MAX_OP_ANCESTRY_VISITED + 1` returns
/// `RESOURCE_EXHAUSTED`.
pub fn check_op_ancestry_visited(visited: usize) -> Result<(), tonic::Status> {
    if visited > MAX_OP_ANCESTRY_VISITED {
        return Err(tonic::Status::resource_exhausted(format!(
            "operation ancestry traversal exceeded maximum {MAX_OP_ANCESTRY_VISITED} visited nodes"
        )));
    }
    Ok(())
}

/// Checks an updated commit-ancestry visited count against [`MAX_COMMIT_ANCESTRY_VISITED`].
///
/// Counts `1..=MAX_COMMIT_ANCESTRY_VISITED` succeed; `MAX_COMMIT_ANCESTRY_VISITED + 1` returns
/// `RESOURCE_EXHAUSTED`.
pub fn check_commit_ancestry_visited(visited: usize) -> Result<(), tonic::Status> {
    if visited > MAX_COMMIT_ANCESTRY_VISITED {
        return Err(tonic::Status::resource_exhausted(format!(
            "commit ancestry traversal exceeded maximum {MAX_COMMIT_ANCESTRY_VISITED} visited nodes"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use tonic::Code;

    use super::*;

    #[test]
    fn constants_match_hardening_contract() {
        assert_eq!(DEFAULT_GRPC_MAX_MESSAGE_BYTES, 256 * 1024 * 1024);
        assert_eq!(HTTP2_KEEPALIVE_INTERVAL, Duration::from_secs(5));
        assert_eq!(HTTP2_KEEPALIVE_TIMEOUT, Duration::from_secs(20));
        assert_eq!(ADMIN_HEADER_READ_TIMEOUT, Duration::from_secs(10));
        assert_eq!(GRACEFUL_DRAIN_TIMEOUT, Duration::from_secs(15));
        assert_eq!(HEALTHZ_PING_TIMEOUT, Duration::from_secs(5));
        assert_eq!(MAX_COMMIT_PARENTS, 1024);
        assert_eq!(MAX_OPERATION_PARENTS, 1024);
        assert_eq!(MAX_METADATA_ID_LEN, 256);
        assert_eq!(MAX_SYMLINK_BYTES, 64 * 1024);
        assert_eq!(MAX_OP_ANCESTRY_VISITED, 50_000);
        assert_eq!(MAX_COMMIT_ANCESTRY_VISITED, 200_000);
    }

    #[test]
    fn parse_grpc_max_message_bytes_handles_defaults_and_bounds() {
        assert_eq!(
            parse_grpc_max_message_bytes(None).unwrap(),
            DEFAULT_GRPC_MAX_MESSAGE_BYTES
        );
        assert_eq!(
            parse_grpc_max_message_bytes(Some("")).unwrap(),
            DEFAULT_GRPC_MAX_MESSAGE_BYTES
        );
        assert_eq!(
            parse_grpc_max_message_bytes(Some("  \t\n ")).unwrap(),
            DEFAULT_GRPC_MAX_MESSAGE_BYTES
        );
        assert_eq!(
            parse_grpc_max_message_bytes(Some("67108864")).unwrap(),
            64 * 1024 * 1024
        );
        assert_eq!(
            parse_grpc_max_message_bytes(Some(" 4194304 ")).unwrap(),
            4 * 1024 * 1024
        );
        assert_eq!(
            parse_grpc_max_message_bytes(Some(&i32::MAX.to_string())).unwrap(),
            i32::MAX as usize
        );
        assert!(parse_grpc_max_message_bytes(Some("0")).is_err());
        assert!(parse_grpc_max_message_bytes(Some("-1")).is_err());
        assert!(parse_grpc_max_message_bytes(Some("64MiB")).is_err());
        let over_i32 = (i32::MAX as u64) + 1;
        assert!(parse_grpc_max_message_bytes(Some(&over_i32.to_string())).is_err());
    }

    #[test]
    fn parent_count_bounds_enforce_invalid_argument() {
        assert!(validate_commit_parents(0).is_ok());
        assert!(validate_commit_parents(1).is_ok());
        assert!(validate_commit_parents(MAX_COMMIT_PARENTS).is_ok());
        let commit_err = validate_commit_parents(MAX_COMMIT_PARENTS + 1).unwrap_err();
        assert_eq!(commit_err.code(), Code::InvalidArgument);

        assert!(validate_operation_parents(0).is_ok());
        assert!(validate_operation_parents(1).is_ok());
        assert!(validate_operation_parents(MAX_OPERATION_PARENTS).is_ok());
        let op_err = validate_operation_parents(MAX_OPERATION_PARENTS + 1).unwrap_err();
        assert_eq!(op_err.code(), Code::InvalidArgument);
    }

    #[test]
    fn metadata_id_and_identifier_bounds_enforce_invalid_argument() {
        assert_eq!(
            validate_metadata_id("view_id", &[], false)
                .unwrap_err()
                .code(),
            Code::InvalidArgument
        );
        assert!(validate_metadata_id("view_id", &[0x01], false).is_ok());
        assert!(validate_metadata_id("view_id", &[0xab; MAX_METADATA_ID_LEN], false).is_ok());
        assert_eq!(
            validate_metadata_id("view_id", &[0xab; MAX_METADATA_ID_LEN + 1], false)
                .unwrap_err()
                .code(),
            Code::InvalidArgument
        );

        let zero_16 = [0u8; 16];
        assert_eq!(
            validate_metadata_id("operation_id", &zero_16, false)
                .unwrap_err()
                .code(),
            Code::InvalidArgument
        );
        assert!(validate_metadata_id("operation_id", &zero_16, true).is_ok());
        assert_eq!(
            validate_metadata_id("operation_id", &[0u8; MAX_METADATA_ID_LEN + 1], true)
                .unwrap_err()
                .code(),
            Code::InvalidArgument
        );

        assert!(validate_metadata_id_hex_prefix("op_prefix", "").is_ok());
        assert!(
            validate_metadata_id_hex_prefix("op_prefix", &"a".repeat(MAX_METADATA_ID_LEN * 2))
                .is_ok()
        );
        assert_eq!(
            validate_metadata_id_hex_prefix("op_prefix", &"a".repeat(MAX_METADATA_ID_LEN * 2 + 1))
                .unwrap_err()
                .code(),
            Code::InvalidArgument
        );

        assert_eq!(
            validate_identifier_len("project_id", "")
                .unwrap_err()
                .code(),
            Code::InvalidArgument
        );
        assert!(validate_identifier_len("project_id", &"p".repeat(MAX_METADATA_ID_LEN)).is_ok());
        assert_eq!(
            validate_identifier_len("project_id", &"p".repeat(MAX_METADATA_ID_LEN + 1))
                .unwrap_err()
                .code(),
            Code::InvalidArgument
        );
    }

    #[test]
    fn symlink_target_bounds_enforce_invalid_argument() {
        assert!(validate_symlink_target("").is_ok());
        assert!(validate_symlink_target("../include/linux/types.h").is_ok());
        assert!(validate_symlink_target(&"x".repeat(MAX_SYMLINK_BYTES)).is_ok());
        assert_eq!(
            validate_symlink_target(&"x".repeat(MAX_SYMLINK_BYTES + 1))
                .unwrap_err()
                .code(),
            Code::InvalidArgument
        );
        assert_eq!(
            validate_symlink_target("bad\0target").unwrap_err().code(),
            Code::InvalidArgument
        );
    }

    #[test]
    fn ancestry_visited_bounds_enforce_resource_exhausted() {
        assert!(check_op_ancestry_visited(0).is_ok());
        assert!(check_op_ancestry_visited(MAX_OP_ANCESTRY_VISITED).is_ok());
        assert_eq!(
            check_op_ancestry_visited(MAX_OP_ANCESTRY_VISITED + 1)
                .unwrap_err()
                .code(),
            Code::ResourceExhausted
        );

        assert!(check_commit_ancestry_visited(0).is_ok());
        assert!(check_commit_ancestry_visited(MAX_COMMIT_ANCESTRY_VISITED).is_ok());
        assert_eq!(
            check_commit_ancestry_visited(MAX_COMMIT_ANCESTRY_VISITED + 1)
                .unwrap_err()
                .code(),
            Code::ResourceExhausted
        );
    }
}
