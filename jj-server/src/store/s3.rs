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

use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures::StreamExt as _;
use hmac::{Hmac, Mac};
use http::header::HeaderName;
use http::{HeaderMap, HeaderValue, Method, StatusCode};
use rand::Rng as _;
use sha2::{Digest as _, Sha256};
use url::Url;

use crate::error_util::{StoreError, StoreResult};
use crate::store::blob_store::{
    slice_blob_range, validate_blob_key_path, validate_blob_prefix, BlobByteStream, BlobObjectMeta,
    BlobStore,
};

type HmacSha256 = Hmac<Sha256>;

/// Default AWS SigV4 region used when `BLOB_STORE_REGION` is unset or empty.
pub const DEFAULT_S3_REGION: &str = "us-east-1";
/// Default total attempts (initial request + 2 retries) for idempotent S3 requests and safe PUTs.
pub const DEFAULT_S3_MAX_ATTEMPTS: usize = 3;
/// Initial exponential backoff base delay after the first retryable S3 failure.
pub const S3_RETRY_BASE_DELAY: Duration = Duration::from_millis(100);
/// Maximum bounded exponential backoff delay between S3 retries.
pub const S3_RETRY_MAX_DELAY: Duration = Duration::from_secs(2);

const S3_SERVICE: &str = "s3";
const EMPTY_PAYLOAD_SHA256_HEX: &str =
    "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
const MAX_LIST_PAGES: usize = 1000;

/// Formats the canonical S3 object key `blobs/{aa}/{bb}/{sha256_hex}` for a 32-byte content
/// SHA-256.
pub fn blob_object_key(sha256: &[u8; 32]) -> String {
    let hex_digest = hex::encode(sha256);
    let aa = &hex_digest[0..2];
    let bb = &hex_digest[2..4];
    format!("blobs/{aa}/{bb}/{hex_digest}")
}

/// Validates and normalizes an S3 region name, defaulting empty/whitespace input to
/// [`DEFAULT_S3_REGION`] (`"us-east-1"`).
pub fn validate_s3_region(raw: &str) -> StoreResult<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(DEFAULT_S3_REGION.to_string());
    }
    if trimmed.len() > 64
        || !trimmed
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
    {
        return Err(StoreError::InvalidArgument(format!(
            "invalid S3 region {raw:?}: expected ASCII alphanumeric, '-', or '_'"
        )));
    }
    Ok(trimmed.to_string())
}

/// Pure helper resolving the effective S3 region from an explicit config value, an environment
/// variable value (`BLOB_STORE_REGION`), and finally [`DEFAULT_S3_REGION`].
pub fn resolve_s3_region_from(
    configured: Option<&str>,
    env_region: Option<&str>,
) -> StoreResult<String> {
    if let Some(val) = configured {
        let trimmed = val.trim();
        if !trimmed.is_empty() {
            return validate_s3_region(trimmed);
        }
    }
    if let Some(val) = env_region {
        let trimmed = val.trim();
        if !trimmed.is_empty() {
            return validate_s3_region(trimmed);
        }
    }
    Ok(DEFAULT_S3_REGION.to_string())
}

/// Resolves the effective S3 region, reading `BLOB_STORE_REGION` when `configured` is empty/unset.
pub fn resolve_s3_region(configured: Option<&str>) -> StoreResult<String> {
    if let Some(val) = configured {
        if !val.trim().is_empty() {
            return validate_s3_region(val);
        }
    }
    let env_val = std::env::var("BLOB_STORE_REGION").ok();
    resolve_s3_region_from(None, env_val.as_deref())
}

/// Pure helper resolving S3 credentials with precedence:
/// 1. Explicit `(primary_access, primary_secret)` when either is non-blank.
/// 2. `MINIO_ACCESS_KEY` / `MINIO_SECRET_KEY` when either is non-blank.
/// 3. `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` when either is non-blank.
/// 4. Empty `("", "")` if none are set.
///
/// Pairs are never mixed across providers (for example a `MINIO_ACCESS_KEY` is never paired with
/// `AWS_SECRET_ACCESS_KEY`).
pub fn resolve_s3_credentials_from(
    primary_access: &str,
    primary_secret: &str,
    minio_env_access: Option<&str>,
    minio_env_secret: Option<&str>,
    aws_env_access: Option<&str>,
    aws_env_secret: Option<&str>,
) -> (String, String) {
    let has_pair = |a: &str, s: &str| !a.trim().is_empty() || !s.trim().is_empty();
    if has_pair(primary_access, primary_secret) {
        return (primary_access.to_string(), primary_secret.to_string());
    }
    let minio_a = minio_env_access.unwrap_or("");
    let minio_s = minio_env_secret.unwrap_or("");
    if has_pair(minio_a, minio_s) {
        return (minio_a.to_string(), minio_s.to_string());
    }
    let aws_a = aws_env_access.unwrap_or("");
    let aws_s = aws_env_secret.unwrap_or("");
    if has_pair(aws_a, aws_s) {
        return (aws_a.to_string(), aws_s.to_string());
    }
    (String::new(), String::new())
}

/// Resolves S3 static credentials, falling back to `MINIO_ACCESS_KEY`/`MINIO_SECRET_KEY` and then
/// `AWS_ACCESS_KEY_ID`/`AWS_SECRET_ACCESS_KEY` when both explicit inputs are empty/blank.
pub fn resolve_s3_credentials(access_key: &str, secret_key: &str) -> (String, String) {
    if !access_key.trim().is_empty() || !secret_key.trim().is_empty() {
        return (access_key.to_string(), secret_key.to_string());
    }
    let minio_a = std::env::var("MINIO_ACCESS_KEY").ok();
    let minio_s = std::env::var("MINIO_SECRET_KEY").ok();
    let aws_a = std::env::var("AWS_ACCESS_KEY_ID").ok();
    let aws_s = std::env::var("AWS_SECRET_ACCESS_KEY").ok();
    resolve_s3_credentials_from(
        access_key,
        secret_key,
        minio_a.as_deref(),
        minio_s.as_deref(),
        aws_a.as_deref(),
        aws_s.as_deref(),
    )
}

/// Returns `true` when an S3 HTTP response status code is a retryable `5xx` server error.
pub fn is_retryable_s3_status(status: StatusCode) -> bool {
    status.is_server_error()
}

/// Returns `true` when a `reqwest::Error` indicates a transient network/transport failure.
pub fn is_retryable_reqwest_error(err: &reqwest::Error) -> bool {
    !err.is_builder()
        && !err.is_redirect()
        && !err.is_status()
        && (err.is_timeout() || err.is_connect() || err.is_body() || err.is_request())
}

/// Computes the unjittered bounded exponential retry delay (`100ms * 2^retry_index`, capped at 2s).
pub fn s3_retry_base_delay(retry_index: usize) -> Duration {
    let shift = retry_index.min(5) as u32;
    let base_ms = S3_RETRY_BASE_DELAY.as_millis() as u64;
    let ms = base_ms.saturating_mul(1u64 << shift);
    Duration::from_millis(ms).min(S3_RETRY_MAX_DELAY)
}

fn s3_retry_delay(retry_index: usize) -> Duration {
    let max_ms = (s3_retry_base_delay(retry_index).as_millis() as u64).max(1);
    let min_ms = (max_ms / 2).max(1);
    let jitter_ms = {
        let mut rng = rand::thread_rng();
        rng.gen_range(min_ms..=max_ms)
    };
    Duration::from_millis(jitter_ms)
}

/// Normalized HTTP `Range` specification derived from `(offset, length)`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ByteRangeSpec {
    /// `offset == 0 && length == 0`: plain `GET` of the full object without a `Range` header.
    FullObject,
    /// RFC 9110 byte-range value suitable for the HTTP `Range` header (`"bytes=start-end"` or
    /// `"bytes=start-"`).
    Header(String),
    /// `offset > i64::MAX as u64`: beyond S3/MinIO's signed 64-bit object size ceiling; probe
    /// total size via `HEAD` instead of sending an out-of-range integer that MinIO rejects with
    /// 400.
    PastMaxSignedOffset,
}

/// Formats `(offset, length)` into a safe HTTP `Range` request strategy without integer overflow.
///
/// `length == 0` requests all bytes from `offset` through EOF.
pub fn format_byte_range_header(offset: u64, length: u64) -> ByteRangeSpec {
    let max_signed = i64::MAX as u64;
    if offset > max_signed {
        return ByteRangeSpec::PastMaxSignedOffset;
    }
    if length == 0 {
        if offset == 0 {
            return ByteRangeSpec::FullObject;
        }
        return ByteRangeSpec::Header(format!("bytes={offset}-"));
    }
    let end = offset.saturating_add(length - 1);
    if end > max_signed {
        ByteRangeSpec::Header(format!("bytes={offset}-"))
    } else {
        ByteRangeSpec::Header(format!("bytes={offset}-{end}"))
    }
}

/// Parsed HTTP `Content-Range` response header (RFC 9110 Section 14.4).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ContentRange {
    /// `bytes <start>-<end>/<total>` (`total` is `None` when formatted with `/*`).
    Bytes {
        start: u64,
        end: u64,
        total: Option<u64>,
    },
    /// `bytes */<total>` returned on HTTP 416 Range Not Satisfiable (`total` is `None` for `*/*`).
    Unsatisfied { total: Option<u64> },
}

fn parse_strict_ascii_u64(raw: &str, label: &str) -> StoreResult<u64> {
    if raw.is_empty() || !raw.bytes().all(|b| b.is_ascii_digit()) {
        return Err(StoreError::Internal(format!(
            "invalid {label} value {raw:?}"
        )));
    }
    raw.parse::<u64>()
        .map_err(|e| StoreError::Internal(format!("invalid {label} value {raw:?}: {e}")))
}

/// Parses an RFC 9110 `Content-Range` header for `bytes` ranges.
pub fn parse_content_range(raw: &str) -> StoreResult<ContentRange> {
    let trimmed = raw.trim();
    let Some((unit, rest)) = trimmed.split_once(' ') else {
        return Err(StoreError::Internal(format!(
            "malformed Content-Range header {raw:?}"
        )));
    };
    if !unit.eq_ignore_ascii_case("bytes") {
        return Err(StoreError::Internal(format!(
            "unsupported Content-Range unit {unit:?} in {raw:?}"
        )));
    }
    let spec = rest.trim_start();
    if spec.is_empty() || spec.bytes().any(|b| b.is_ascii_whitespace()) {
        return Err(StoreError::Internal(format!(
            "malformed Content-Range header {raw:?}"
        )));
    }
    let Some((range_part, total_part)) = spec.split_once('/') else {
        return Err(StoreError::Internal(format!(
            "missing '/' in Content-Range header {raw:?}"
        )));
    };
    let total = if total_part == "*" {
        None
    } else {
        Some(parse_strict_ascii_u64(total_part, "Content-Range total")?)
    };
    if range_part == "*" {
        return Ok(ContentRange::Unsatisfied { total });
    }
    let Some((start_str, end_str)) = range_part.split_once('-') else {
        return Err(StoreError::Internal(format!(
            "missing '-' in Content-Range header {raw:?}"
        )));
    };
    let start = parse_strict_ascii_u64(start_str, "Content-Range start")?;
    let end = parse_strict_ascii_u64(end_str, "Content-Range end")?;
    if start > end {
        return Err(StoreError::Internal(format!(
            "inverted Content-Range bounds {start}-{end} in {raw:?}"
        )));
    }
    if let Some(t) = total {
        if end >= t {
            return Err(StoreError::Internal(format!(
                "Content-Range end {end} >= total {t} in {raw:?}"
            )));
        }
    }
    Ok(ContentRange::Bytes { start, end, total })
}

/// Single parsed page of an S3 `ListObjectsV2` XML response.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ListObjectsV2Page {
    pub objects: Vec<BlobObjectMeta>,
    pub is_truncated: bool,
    pub next_continuation_token: Option<String>,
}

fn xml_unescape(raw: &str) -> StoreResult<String> {
    if !raw.contains('&') {
        return Ok(raw.to_string());
    }
    let mut out = String::with_capacity(raw.len());
    let mut rest = raw;
    while let Some(amp) = rest.find('&') {
        out.push_str(&rest[..amp]);
        let after = &rest[amp + 1..];
        let Some(semi) = after.find(';') else {
            return Err(StoreError::Internal(format!(
                "unterminated XML entity in S3 response: {raw:?}"
            )));
        };
        let entity = &after[..semi];
        match entity {
            "amp" => out.push('&'),
            "lt" => out.push('<'),
            "gt" => out.push('>'),
            "quot" => out.push('"'),
            "apos" => out.push('\''),
            other => {
                if let Some(hex_digits) = other
                    .strip_prefix("#x")
                    .or_else(|| other.strip_prefix("#X"))
                {
                    let code = u32::from_str_radix(hex_digits, 16).map_err(|e| {
                        StoreError::Internal(format!("invalid hex XML entity &{entity};: {e}"))
                    })?;
                    let ch = char::from_u32(code).ok_or_else(|| {
                        StoreError::Internal(format!(
                            "invalid Unicode scalar in XML entity &{entity};"
                        ))
                    })?;
                    out.push(ch);
                } else if let Some(dec_digits) = other.strip_prefix('#') {
                    let code = dec_digits.parse::<u32>().map_err(|e| {
                        StoreError::Internal(format!("invalid decimal XML entity &{entity};: {e}"))
                    })?;
                    let ch = char::from_u32(code).ok_or_else(|| {
                        StoreError::Internal(format!(
                            "invalid Unicode scalar in XML entity &{entity};"
                        ))
                    })?;
                    out.push(ch);
                } else {
                    return Err(StoreError::Internal(format!(
                        "unsupported XML entity &{entity}; in S3 response"
                    )));
                }
            }
        }
        rest = &after[semi + 1..];
    }
    out.push_str(rest);
    Ok(out)
}

fn find_next_xml_element_with_start<'a>(
    xml: &'a str,
    tag: &str,
) -> Option<(usize, &'a str, usize)> {
    let open_prefix = format!("<{tag}");
    let close_tag = format!("</{tag}>");
    let bytes = xml.as_bytes();
    let mut search_from = 0usize;

    while let Some(rel) = xml[search_from..].find(&open_prefix) {
        let start = search_from + rel;
        let after_name = start + open_prefix.len();
        let next = *bytes.get(after_name)?;
        if next == b'>' || next == b'/' || next.is_ascii_whitespace() {
            let open_end_rel = xml[after_name..].find('>')?;
            let open_end = after_name + open_end_rel;
            if bytes[open_end.saturating_sub(1)] == b'/' {
                return Some((start, "", open_end + 1));
            }
            let body_start = open_end + 1;
            let close_rel = xml[body_start..].find(&close_tag)?;
            let body_end = body_start + close_rel;
            return Some((
                start,
                &xml[body_start..body_end],
                body_end + close_tag.len(),
            ));
        }
        search_from = after_name;
    }
    None
}

fn find_next_xml_element<'a>(xml: &'a str, tag: &str) -> Option<(&'a str, usize)> {
    find_next_xml_element_with_start(xml, tag).map(|(_, inner, end)| (inner, end))
}

fn extract_top_level_xml_tag<'a>(xml: &'a str, tag: &str) -> Option<&'a str> {
    let mut cursor = 0usize;
    while cursor < xml.len() {
        let slice = &xml[cursor..];
        let next_contents = find_next_xml_element_with_start(slice, "Contents");
        let found = find_next_xml_element_with_start(slice, tag);
        match (next_contents, found) {
            (Some((c_start, _, c_end)), Some((t_start, _, _))) if c_start <= t_start => {
                cursor += c_end;
            }
            (_, Some((_, val, _))) => return Some(val),
            (_, None) => return None,
        }
    }
    None
}

/// Parses an S3 `ListObjectsV2` (`list-type=2`) XML response body.
pub fn parse_list_objects_v2_xml(xml: &str) -> StoreResult<ListObjectsV2Page> {
    let is_truncated = match extract_top_level_xml_tag(xml, "IsTruncated") {
        Some(raw) => {
            let trimmed = raw.trim();
            if trimmed.eq_ignore_ascii_case("true") {
                true
            } else if trimmed.eq_ignore_ascii_case("false") || trimmed.is_empty() {
                false
            } else {
                return Err(StoreError::Internal(format!(
                    "invalid IsTruncated value {trimmed:?} in S3 ListObjectsV2 XML"
                )));
            }
        }
        None => false,
    };

    let next_continuation_token = match extract_top_level_xml_tag(xml, "NextContinuationToken") {
        Some(raw) => {
            let decoded = xml_unescape(raw.trim())?;
            if decoded.is_empty() {
                None
            } else {
                Some(decoded)
            }
        }
        None => None,
    };

    if is_truncated && next_continuation_token.is_none() {
        return Err(StoreError::Internal(
            "S3 ListObjectsV2 returned IsTruncated=true without NextContinuationToken".into(),
        ));
    }

    let mut objects = Vec::new();
    let mut cursor = 0usize;
    while let Some((block, consumed)) = find_next_xml_element(&xml[cursor..], "Contents") {
        cursor += consumed;
        let raw_key = find_next_xml_element(block, "Key")
            .map(|(v, _)| v)
            .ok_or_else(|| {
                StoreError::Internal("S3 ListObjectsV2 <Contents> missing <Key>".into())
            })?;
        let key = xml_unescape(raw_key)?;
        let raw_size = find_next_xml_element(block, "Size")
            .map(|(v, _)| v.trim())
            .ok_or_else(|| {
                StoreError::Internal(format!(
                    "S3 ListObjectsV2 <Contents> for {key:?} missing <Size>"
                ))
            })?;
        let size = parse_strict_ascii_u64(raw_size, "ListObjectsV2 Size")?;
        let etag = match find_next_xml_element(block, "ETag") {
            Some((raw_etag, _)) => {
                let decoded = xml_unescape(raw_etag.trim())?;
                let unquoted = decoded.trim_matches('"').to_string();
                if unquoted.is_empty() {
                    None
                } else {
                    Some(unquoted)
                }
            }
            None => None,
        };
        objects.push(BlobObjectMeta { key, size, etag });
    }

    Ok(ListObjectsV2Page {
        objects,
        is_truncated,
        next_continuation_token,
    })
}

fn hmac_sha256(key: &[u8], data: &[u8]) -> [u8; 32] {
    let mut mac = HmacSha256::new_from_slice(key).expect("HMAC accepts keys of any length");
    mac.update(data);
    let result = mac.finalize().into_bytes();
    let mut out = [0u8; 32];
    out.copy_from_slice(&result);
    out
}

fn uri_encode_path(path: &str) -> String {
    let mut out = String::with_capacity(path.len());
    for &b in path.as_bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~' | b'/') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    if out.is_empty() {
        "/".to_string()
    } else {
        out
    }
}

fn uri_encode_component(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for &b in raw.as_bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// Encodes and sorts query parameters according to AWS SigV4 canonical query string rules.
pub fn canonicalize_query_params(params: &[(&str, &str)]) -> String {
    let mut encoded: Vec<(String, String)> = params
        .iter()
        .map(|(k, v)| (uri_encode_component(k), uri_encode_component(v)))
        .collect();
    encoded.sort();
    encoded
        .into_iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&")
}

fn normalize_sigv4_header_value(raw: &str) -> String {
    let trimmed = raw.trim();
    let mut out = String::with_capacity(trimmed.len());
    let mut prev_space = false;
    for ch in trimmed.chars() {
        if ch == ' ' || ch == '\t' {
            if !prev_space {
                out.push(' ');
                prev_space = true;
            }
        } else {
            out.push(ch);
            prev_space = false;
        }
    }
    out
}

/// Computes AWS Signature Version 4 (`AWS4-HMAC-SHA256`) headers for an S3 path-style request
/// using explicit `region` and additional signed headers (such as `("range", "bytes=0-1023")` or
/// `("if-match", "\"etag\"")`).
#[allow(clippy::too_many_arguments)]
pub fn sign_s3_request_with_headers(
    method: &Method,
    canonical_uri: &str,
    canonical_query: &str,
    host_header: &str,
    payload_sha256_hex: &str,
    access_key: &str,
    secret_key: &str,
    region: &str,
    extra_headers: &[(&str, &str)],
    now: DateTime<Utc>,
) -> (String, String, String) {
    let effective_region = {
        let trimmed = region.trim();
        if trimmed.is_empty() {
            DEFAULT_S3_REGION
        } else {
            trimmed
        }
    };
    let amz_date = now.format("%Y%m%dT%H%M%SZ").to_string();
    let date_stamp = now.format("%Y%m%d").to_string();
    let encoded_uri = uri_encode_path(canonical_uri);

    let mut headers: Vec<(String, String)> = Vec::with_capacity(3 + extra_headers.len());
    headers.push((
        "host".to_string(),
        normalize_sigv4_header_value(host_header),
    ));
    headers.push((
        "x-amz-content-sha256".to_string(),
        normalize_sigv4_header_value(payload_sha256_hex),
    ));
    headers.push(("x-amz-date".to_string(), amz_date.clone()));
    for &(name, value) in extra_headers {
        let lower = name.trim().to_ascii_lowercase();
        if lower.is_empty()
            || matches!(
                lower.as_str(),
                "host" | "x-amz-content-sha256" | "x-amz-date"
            )
        {
            continue;
        }
        headers.push((lower, normalize_sigv4_header_value(value)));
    }
    headers.sort_by(|a, b| a.0.cmp(&b.0));

    let mut canonical_headers = String::new();
    let mut signed_headers = String::new();
    for (idx, (name, value)) in headers.iter().enumerate() {
        if idx > 0 {
            signed_headers.push(';');
        }
        signed_headers.push_str(name);
        canonical_headers.push_str(name);
        canonical_headers.push(':');
        canonical_headers.push_str(value);
        canonical_headers.push('\n');
    }

    let canonical_request = format!(
        "{}\n{encoded_uri}\n{canonical_query}\n{canonical_headers}\n{signed_headers}\n{payload_sha256_hex}",
        method.as_str()
    );
    let canonical_request_hash = hex::encode(Sha256::digest(canonical_request.as_bytes()));
    let credential_scope = format!("{date_stamp}/{effective_region}/{S3_SERVICE}/aws4_request");
    let string_to_sign =
        format!("AWS4-HMAC-SHA256\n{amz_date}\n{credential_scope}\n{canonical_request_hash}");

    let k_secret = format!("AWS4{secret_key}");
    let k_date = hmac_sha256(k_secret.as_bytes(), date_stamp.as_bytes());
    let k_region = hmac_sha256(&k_date, effective_region.as_bytes());
    let k_service = hmac_sha256(&k_region, S3_SERVICE.as_bytes());
    let k_signing = hmac_sha256(&k_service, b"aws4_request");
    let signature = hex::encode(hmac_sha256(&k_signing, string_to_sign.as_bytes()));

    let authorization = format!(
        "AWS4-HMAC-SHA256 Credential={access_key}/{credential_scope}, SignedHeaders={signed_headers}, Signature={signature}"
    );
    (authorization, amz_date, signature)
}

/// Computes AWS Signature Version 4 (`AWS4-HMAC-SHA256`) headers for an S3 path-style request
/// scoped to `region`.
#[allow(clippy::too_many_arguments)]
pub fn sign_s3_request_with_region(
    method: &Method,
    canonical_uri: &str,
    canonical_query: &str,
    host_header: &str,
    payload_sha256_hex: &str,
    access_key: &str,
    secret_key: &str,
    region: &str,
    now: DateTime<Utc>,
) -> (String, String, String) {
    sign_s3_request_with_headers(
        method,
        canonical_uri,
        canonical_query,
        host_header,
        payload_sha256_hex,
        access_key,
        secret_key,
        region,
        &[],
        now,
    )
}

/// Computes AWS Signature Version 4 (`AWS4-HMAC-SHA256`) headers for an S3 path-style request
/// using the default region (`us-east-1`).
#[allow(clippy::too_many_arguments)]
pub fn sign_s3_request(
    method: &Method,
    canonical_uri: &str,
    canonical_query: &str,
    host_header: &str,
    payload_sha256_hex: &str,
    access_key: &str,
    secret_key: &str,
    now: DateTime<Utc>,
) -> (String, String, String) {
    sign_s3_request_with_region(
        method,
        canonical_uri,
        canonical_query,
        host_header,
        payload_sha256_hex,
        access_key,
        secret_key,
        DEFAULT_S3_REGION,
        now,
    )
}

fn normalize_if_match_etag(raw: &str) -> StoreResult<Option<String>> {
    let trimmed = raw.trim().trim_matches('"');
    if trimmed.is_empty() {
        return Ok(None);
    }
    if trimmed.contains('"')
        || trimmed.contains('\r')
        || trimmed.contains('\n')
        || trimmed.contains('\0')
    {
        return Err(StoreError::InvalidArgument(format!(
            "invalid ETag precondition {raw:?}"
        )));
    }
    Ok(Some(format!("\"{trimmed}\"")))
}

/// Path-style S3 / MinIO HTTP client using `reqwest` and AWS Signature Version 4.
#[derive(Clone)]
pub struct S3BlobClient {
    http: reqwest::Client,
    origin: String,
    base_path: String,
    host_header: String,
    bucket: String,
    region: String,
    access_key: String,
    secret_key: String,
    max_attempts: usize,
}

impl S3BlobClient {
    /// Constructs a client using the default SigV4 region (`us-east-1`) and credential fallback
    /// (`MINIO_*` then `AWS_*` when both `access_key` and `secret_key` are blank).
    pub fn new(
        endpoint: impl Into<String>,
        bucket: impl Into<String>,
        access_key: impl Into<String>,
        secret_key: impl Into<String>,
    ) -> StoreResult<Self> {
        Self::with_region(endpoint, bucket, access_key, secret_key, DEFAULT_S3_REGION)
    }

    /// Constructs a client with an explicit SigV4 `region` (defaulting empty strings to
    /// `us-east-1`), 3-attempt bounded exponential retry, and `AWS_ACCESS_KEY_ID` /
    /// `AWS_SECRET_ACCESS_KEY` fallback when `access_key` and `secret_key` are empty.
    pub fn with_region(
        endpoint: impl Into<String>,
        bucket: impl Into<String>,
        access_key: impl Into<String>,
        secret_key: impl Into<String>,
        region: impl Into<String>,
    ) -> StoreResult<Self> {
        let raw_endpoint = endpoint.into();
        let endpoint_str = raw_endpoint.trim().trim_end_matches('/');
        let parsed = Url::parse(endpoint_str).map_err(|e| {
            StoreError::InvalidArgument(format!(
                "invalid blob_store_endpoint {endpoint_str:?}: {e}"
            ))
        })?;
        if !matches!(parsed.scheme(), "http" | "https") {
            return Err(StoreError::InvalidArgument(format!(
                "unsupported blob_store_endpoint scheme {:?} (expected http or https)",
                parsed.scheme()
            )));
        }
        if !parsed.username().is_empty() || parsed.password().is_some() {
            return Err(StoreError::InvalidArgument(
                "blob_store_endpoint must not embed credentials".into(),
            ));
        }
        if parsed.query().is_some() || parsed.fragment().is_some() {
            return Err(StoreError::InvalidArgument(
                "blob_store_endpoint must not contain query or fragment".into(),
            ));
        }
        let host = parsed.host_str().filter(|h| !h.is_empty()).ok_or_else(|| {
            StoreError::InvalidArgument(format!(
                "missing host in blob_store_endpoint {endpoint_str:?}"
            ))
        })?;
        let host_header = match parsed.port() {
            Some(port) => format!("{host}:{port}"),
            None => host.to_string(),
        };
        let origin = format!("{}://{host_header}", parsed.scheme());
        let base_path = parsed.path().trim_end_matches('/').to_string();

        let bucket_str = bucket.into().trim().to_string();
        if bucket_str.is_empty()
            || bucket_str.contains('/')
            || bucket_str.contains('\\')
            || bucket_str.contains('\0')
            || bucket_str.contains("..")
            || bucket_str.bytes().any(|b| b.is_ascii_whitespace())
        {
            return Err(StoreError::InvalidArgument(format!(
                "invalid blob_store_bucket {bucket_str:?}"
            )));
        }

        let region_str = validate_s3_region(&region.into())?;
        let raw_access = access_key.into();
        let raw_secret = secret_key.into();
        let (resolved_access, resolved_secret) = resolve_s3_credentials(&raw_access, &raw_secret);

        let http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(60))
            .pool_max_idle_per_host(64)
            .build()
            .map_err(|e| StoreError::Internal(format!("build S3 reqwest client: {e}")))?;

        Ok(Self {
            http,
            origin,
            base_path,
            host_header,
            bucket: bucket_str,
            region: region_str,
            access_key: resolved_access,
            secret_key: resolved_secret,
            max_attempts: DEFAULT_S3_MAX_ATTEMPTS,
        })
    }

    pub fn bucket(&self) -> &str {
        &self.bucket
    }

    pub fn region(&self) -> &str {
        &self.region
    }

    pub fn max_attempts(&self) -> usize {
        self.max_attempts
    }

    /// Overrides the total attempt budget (clamped to at least 1).
    pub fn with_max_attempts(mut self, max_attempts: usize) -> Self {
        self.max_attempts = max_attempts.max(1);
        self
    }

    fn build_object_target(&self, key: &str) -> StoreResult<(Url, String)> {
        validate_blob_key_path(key)?;
        let raw_path = format!("{}/{}/{}", self.base_path, self.bucket, key);
        let encoded_path = uri_encode_path(&raw_path);
        let raw_url = format!("{}{encoded_path}", self.origin);
        let parsed = Url::parse(&raw_url)
            .map_err(|e| StoreError::Internal(format!("invalid S3 object URL {raw_url:?}: {e}")))?;
        Ok((parsed, raw_path))
    }

    fn build_list_target(
        &self,
        prefix: &str,
        continuation_token: Option<&str>,
    ) -> StoreResult<(Url, String, String)> {
        validate_blob_prefix(prefix)?;
        let mut params = vec![("list-type", "2"), ("prefix", prefix)];
        if let Some(tok) = continuation_token {
            params.push(("continuation-token", tok));
        }
        let canonical_query = canonicalize_query_params(&params);
        let raw_path = format!("{}/{}", self.base_path, self.bucket);
        let encoded_path = uri_encode_path(&raw_path);
        let raw_url = format!("{}{encoded_path}?{canonical_query}", self.origin);
        let parsed = Url::parse(&raw_url)
            .map_err(|e| StoreError::Internal(format!("invalid S3 list URL {raw_url:?}: {e}")))?;
        Ok((parsed, raw_path, canonical_query))
    }

    fn build_sigv4_headers(
        &self,
        method: &Method,
        raw_canonical_uri: &str,
        canonical_query: &str,
        payload_sha256_hex: &str,
        extra_headers: &[(&str, &str)],
    ) -> StoreResult<HeaderMap> {
        let (authorization, amz_date, _) = sign_s3_request_with_headers(
            method,
            raw_canonical_uri,
            canonical_query,
            &self.host_header,
            payload_sha256_hex,
            &self.access_key,
            &self.secret_key,
            &self.region,
            extra_headers,
            Utc::now(),
        );
        let mut headers = HeaderMap::new();
        headers.insert(
            http::header::HOST,
            HeaderValue::from_str(&self.host_header)
                .map_err(|e| StoreError::Internal(format!("invalid host header: {e}")))?,
        );
        headers.insert(
            "x-amz-content-sha256",
            HeaderValue::from_str(payload_sha256_hex)
                .map_err(|e| StoreError::Internal(format!("invalid sha256 header: {e}")))?,
        );
        headers.insert(
            "x-amz-date",
            HeaderValue::from_str(&amz_date)
                .map_err(|e| StoreError::Internal(format!("invalid x-amz-date header: {e}")))?,
        );
        for &(name, value) in extra_headers {
            let hdr_name = HeaderName::from_bytes(name.as_bytes()).map_err(|e| {
                StoreError::Internal(format!("invalid S3 header name {name:?}: {e}"))
            })?;
            let hdr_val = HeaderValue::from_str(value).map_err(|e| {
                StoreError::Internal(format!("invalid S3 header {name:?} value: {e}"))
            })?;
            headers.insert(hdr_name, hdr_val);
        }
        headers.insert(
            http::header::AUTHORIZATION,
            HeaderValue::from_str(&authorization)
                .map_err(|e| StoreError::Internal(format!("invalid authorization header: {e}")))?,
        );
        Ok(headers)
    }

    /// Uploads a blob via path-style `PUT {endpoint}/{bucket}/{key}` with bounded exponential
    /// retry (safe because `content` is a zero-copy `Bytes` buffer guarded by exact SHA-256).
    pub async fn put_object(
        &self,
        key: &str,
        content: Bytes,
        sha256: &[u8; 32],
    ) -> StoreResult<()> {
        let (url, raw_path) = self.build_object_target(key)?;
        let payload_sha256_hex = hex::encode(sha256);

        for attempt in 0..self.max_attempts {
            let headers =
                self.build_sigv4_headers(&Method::PUT, &raw_path, "", &payload_sha256_hex, &[])?;
            let resp = match self
                .http
                .put(url.as_str())
                .headers(headers)
                .header(http::header::CONTENT_TYPE, "application/octet-stream")
                .body(content.clone())
                .send()
                .await
            {
                Ok(r) => r,
                Err(e) => {
                    if is_retryable_reqwest_error(&e) && attempt + 1 < self.max_attempts {
                        tokio::time::sleep(s3_retry_delay(attempt)).await;
                        continue;
                    }
                    return Err(StoreError::Internal(format!(
                        "S3 PUT {key} transport error: {e}"
                    )));
                }
            };

            let status = resp.status();
            if status.is_success() {
                return Ok(());
            }
            if is_retryable_s3_status(status) && attempt + 1 < self.max_attempts {
                drop(resp);
                tokio::time::sleep(s3_retry_delay(attempt)).await;
                continue;
            }
            let body = resp.text().await.unwrap_or_default();
            return Err(StoreError::Internal(format!(
                "S3 PUT {key} failed with HTTP {status}: {body}"
            )));
        }

        Err(StoreError::Internal(format!(
            "S3 PUT {key} exhausted retry attempts"
        )))
    }

    /// Streams an object of exact declared `content_len` and content `sha256` via path-style
    /// `PUT {endpoint}/{bucket}/{key}` without buffering the full body in memory.
    pub async fn put_object_stream(
        &self,
        key: &str,
        content_len: u64,
        sha256: &[u8; 32],
        mut stream: BlobByteStream,
    ) -> StoreResult<()> {
        let (url, raw_path) = self.build_object_target(key)?;
        if content_len == 0 {
            while let Some(chunk) = stream.next().await {
                let chunk = chunk?;
                if !chunk.is_empty() {
                    return Err(StoreError::InvalidArgument(format!(
                        "stream for {key:?} exceeded declared size 0"
                    )));
                }
            }
            return self.put_object(key, Bytes::new(), sha256).await;
        }

        let payload_sha256_hex = hex::encode(sha256);
        let headers =
            self.build_sigv4_headers(&Method::PUT, &raw_path, "", &payload_sha256_hex, &[])?;
        let resp = self
            .http
            .put(url.as_str())
            .headers(headers)
            .header(http::header::CONTENT_TYPE, "application/octet-stream")
            .header(http::header::CONTENT_LENGTH, HeaderValue::from(content_len))
            .body(reqwest::Body::wrap_stream(stream))
            .send()
            .await
            .map_err(|e| {
                StoreError::Internal(format!("S3 streaming PUT {key} transport error: {e}"))
            })?;

        let status = resp.status();
        if !status.is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(StoreError::Internal(format!(
                "S3 streaming PUT {key} failed with HTTP {status}: {body}"
            )));
        }
        Ok(())
    }

    /// Downloads a blob via path-style `GET {endpoint}/{bucket}/{key}` with retry on 5xx and
    /// transient transport errors.
    pub async fn get_object(&self, key: &str) -> StoreResult<Option<Bytes>> {
        self.get_object_if_match(key, None).await
    }

    /// Downloads a blob via path-style `GET {endpoint}/{bucket}/{key}`, optionally sending a
    /// signed `If-Match` header for ETag concurrency protection.
    pub async fn get_object_if_match(
        &self,
        key: &str,
        expected_etag: Option<&str>,
    ) -> StoreResult<Option<Bytes>> {
        let (url, raw_path) = self.build_object_target(key)?;
        let quoted_etag = match expected_etag {
            Some(raw) => normalize_if_match_etag(raw)?,
            None => None,
        };

        for attempt in 0..self.max_attempts {
            let extra: Vec<(&str, &str)> = match quoted_etag.as_deref() {
                Some(tag) => vec![("if-match", tag)],
                None => Vec::new(),
            };
            let headers = self.build_sigv4_headers(
                &Method::GET,
                &raw_path,
                "",
                EMPTY_PAYLOAD_SHA256_HEX,
                &extra,
            )?;

            let resp = match self.http.get(url.as_str()).headers(headers).send().await {
                Ok(r) => r,
                Err(e) => {
                    if is_retryable_reqwest_error(&e) && attempt + 1 < self.max_attempts {
                        tokio::time::sleep(s3_retry_delay(attempt)).await;
                        continue;
                    }
                    return Err(StoreError::Internal(format!(
                        "S3 GET {key} transport error: {e}"
                    )));
                }
            };

            match resp.status() {
                StatusCode::OK => match resp.bytes().await {
                    Ok(bytes) => return Ok(Some(bytes)),
                    Err(e) => {
                        if is_retryable_reqwest_error(&e) && attempt + 1 < self.max_attempts {
                            tokio::time::sleep(s3_retry_delay(attempt)).await;
                            continue;
                        }
                        return Err(StoreError::Internal(format!(
                            "S3 GET {key} body error: {e}"
                        )));
                    }
                },
                StatusCode::NOT_FOUND => return Ok(None),
                StatusCode::PRECONDITION_FAILED => {
                    return Err(StoreError::InvalidArgument(format!(
                        "S3 GET {key} staged object modified concurrently (HTTP 412)"
                    )));
                }
                other if is_retryable_s3_status(other) && attempt + 1 < self.max_attempts => {
                    drop(resp);
                    tokio::time::sleep(s3_retry_delay(attempt)).await;
                }
                other => {
                    let body = resp.text().await.unwrap_or_default();
                    return Err(StoreError::Internal(format!(
                        "S3 GET {key} failed with HTTP {other}: {body}"
                    )));
                }
            }
        }

        Err(StoreError::Internal(format!(
            "S3 GET {key} exhausted retry attempts"
        )))
    }

    /// Reads up to `length` bytes starting at `offset` (or through EOF when `length == 0`) via a
    /// signed HTTP `Range` request, returning `Ok(Some((bytes, total_size)))` or `Ok(None)`.
    pub async fn get_object_range(
        &self,
        key: &str,
        offset: u64,
        length: u64,
    ) -> StoreResult<Option<(Bytes, u64)>> {
        let (url, raw_path) = self.build_object_target(key)?;
        let range_header = match format_byte_range_header(offset, length) {
            ByteRangeSpec::PastMaxSignedOffset => {
                return Ok(self
                    .head_object_size(key)
                    .await?
                    .map(|total| (Bytes::new(), total)));
            }
            ByteRangeSpec::FullObject => {
                return Ok(self.get_object(key).await?.map(|b| {
                    let total = b.len() as u64;
                    (b, total)
                }));
            }
            ByteRangeSpec::Header(h) => h,
        };

        for attempt in 0..self.max_attempts {
            let extra = [("range", range_header.as_str())];
            let headers = self.build_sigv4_headers(
                &Method::GET,
                &raw_path,
                "",
                EMPTY_PAYLOAD_SHA256_HEX,
                &extra,
            )?;

            let resp = match self.http.get(url.as_str()).headers(headers).send().await {
                Ok(r) => r,
                Err(e) => {
                    if is_retryable_reqwest_error(&e) && attempt + 1 < self.max_attempts {
                        tokio::time::sleep(s3_retry_delay(attempt)).await;
                        continue;
                    }
                    return Err(StoreError::Internal(format!(
                        "S3 range GET {key} transport error: {e}"
                    )));
                }
            };

            match resp.status() {
                StatusCode::PARTIAL_CONTENT => {
                    let raw_cr = resp
                        .headers()
                        .get(http::header::CONTENT_RANGE)
                        .ok_or_else(|| {
                            StoreError::Internal(format!(
                                "S3 range GET {key} returned 206 without Content-Range"
                            ))
                        })?
                        .to_str()
                        .map_err(|e| {
                            StoreError::Internal(format!(
                                "S3 range GET {key} non-ASCII Content-Range: {e}"
                            ))
                        })?;
                    let (start, end, total_opt) = match parse_content_range(raw_cr)? {
                        ContentRange::Bytes { start, end, total } => (start, end, total),
                        ContentRange::Unsatisfied { .. } => {
                            return Err(StoreError::Internal(format!(
                                "S3 range GET {key} returned unsatisfied Content-Range {raw_cr:?} on 206"
                            )));
                        }
                    };
                    if start != offset {
                        return Err(StoreError::Internal(format!(
                            "S3 range GET {key} returned start offset {start} != requested {offset}"
                        )));
                    }
                    let expected_len = (end - start).checked_add(1).ok_or_else(|| {
                        StoreError::Internal(format!(
                            "S3 range GET {key} Content-Range length overflow: {raw_cr:?}"
                        ))
                    })?;
                    if length > 0 && expected_len > length {
                        return Err(StoreError::Internal(format!(
                            "S3 range GET {key} returned {expected_len} bytes > requested {length}"
                        )));
                    }
                    let bytes = match resp.bytes().await {
                        Ok(b) => b,
                        Err(e) => {
                            if is_retryable_reqwest_error(&e) && attempt + 1 < self.max_attempts {
                                tokio::time::sleep(s3_retry_delay(attempt)).await;
                                continue;
                            }
                            return Err(StoreError::Internal(format!(
                                "S3 range GET {key} body error: {e}"
                            )));
                        }
                    };
                    if bytes.len() as u64 != expected_len {
                        return Err(StoreError::Internal(format!(
                            "S3 range GET {key} body length {} != Content-Range length {expected_len}",
                            bytes.len()
                        )));
                    }
                    let total_size = match total_opt {
                        Some(t) => t,
                        None => match self.head_object_size(key).await? {
                            Some(t) => t,
                            None => return Ok(None),
                        },
                    };
                    return Ok(Some((bytes, total_size)));
                }
                StatusCode::OK => {
                    let bytes = match resp.bytes().await {
                        Ok(b) => b,
                        Err(e) => {
                            if is_retryable_reqwest_error(&e) && attempt + 1 < self.max_attempts {
                                tokio::time::sleep(s3_retry_delay(attempt)).await;
                                continue;
                            }
                            return Err(StoreError::Internal(format!(
                                "S3 range GET {key} 200 body error: {e}"
                            )));
                        }
                    };
                    return Ok(Some(slice_blob_range(bytes, offset, length)));
                }
                StatusCode::RANGE_NOT_SATISFIABLE => {
                    let parsed_total = resp
                        .headers()
                        .get(http::header::CONTENT_RANGE)
                        .and_then(|v| v.to_str().ok())
                        .and_then(|s| parse_content_range(s).ok())
                        .and_then(|cr| match cr {
                            ContentRange::Unsatisfied { total }
                            | ContentRange::Bytes { total, .. } => total,
                        });
                    drop(resp);
                    let total_size = match parsed_total {
                        Some(t) => t,
                        None => match self.head_object_size(key).await? {
                            Some(t) => t,
                            None => return Ok(None),
                        },
                    };
                    if total_size == 0 || offset >= total_size {
                        return Ok(Some((Bytes::new(), total_size)));
                    }
                    return Err(StoreError::Internal(format!(
                        "S3 range GET {key} returned 416 for offset {offset} < total_size {total_size}"
                    )));
                }
                StatusCode::NOT_FOUND => return Ok(None),
                other if is_retryable_s3_status(other) && attempt + 1 < self.max_attempts => {
                    drop(resp);
                    tokio::time::sleep(s3_retry_delay(attempt)).await;
                }
                other => {
                    let body = resp.text().await.unwrap_or_default();
                    return Err(StoreError::Internal(format!(
                        "S3 range GET {key} failed with HTTP {other}: {body}"
                    )));
                }
            }
        }

        Err(StoreError::Internal(format!(
            "S3 range GET {key} exhausted retry attempts"
        )))
    }

    /// Probes existence of a blob via path-style `HEAD {endpoint}/{bucket}/{key}`.
    pub async fn head_object(&self, key: &str) -> StoreResult<bool> {
        let (url, raw_path) = self.build_object_target(key)?;

        for attempt in 0..self.max_attempts {
            let headers = self.build_sigv4_headers(
                &Method::HEAD,
                &raw_path,
                "",
                EMPTY_PAYLOAD_SHA256_HEX,
                &[],
            )?;
            let resp = match self.http.head(url.as_str()).headers(headers).send().await {
                Ok(r) => r,
                Err(e) => {
                    if is_retryable_reqwest_error(&e) && attempt + 1 < self.max_attempts {
                        tokio::time::sleep(s3_retry_delay(attempt)).await;
                        continue;
                    }
                    return Err(StoreError::Internal(format!(
                        "S3 HEAD {key} transport error: {e}"
                    )));
                }
            };

            match resp.status() {
                StatusCode::OK => return Ok(true),
                StatusCode::NOT_FOUND => return Ok(false),
                other if is_retryable_s3_status(other) && attempt + 1 < self.max_attempts => {
                    drop(resp);
                    tokio::time::sleep(s3_retry_delay(attempt)).await;
                }
                other => {
                    return Err(StoreError::Internal(format!(
                        "S3 HEAD {key} failed with HTTP {other}"
                    )));
                }
            }
        }

        Err(StoreError::Internal(format!(
            "S3 HEAD {key} exhausted retry attempts"
        )))
    }

    /// Probes the total byte length of an object via `HEAD {endpoint}/{bucket}/{key}`.
    pub async fn head_object_size(&self, key: &str) -> StoreResult<Option<u64>> {
        let (url, raw_path) = self.build_object_target(key)?;

        for attempt in 0..self.max_attempts {
            let headers = self.build_sigv4_headers(
                &Method::HEAD,
                &raw_path,
                "",
                EMPTY_PAYLOAD_SHA256_HEX,
                &[],
            )?;
            let resp = match self.http.head(url.as_str()).headers(headers).send().await {
                Ok(r) => r,
                Err(e) => {
                    if is_retryable_reqwest_error(&e) && attempt + 1 < self.max_attempts {
                        tokio::time::sleep(s3_retry_delay(attempt)).await;
                        continue;
                    }
                    return Err(StoreError::Internal(format!(
                        "S3 HEAD {key} transport error: {e}"
                    )));
                }
            };

            match resp.status() {
                StatusCode::OK => {
                    let raw_len = resp
                        .headers()
                        .get(http::header::CONTENT_LENGTH)
                        .ok_or_else(|| {
                            StoreError::Internal(format!(
                                "S3 HEAD {key} returned 200 without Content-Length"
                            ))
                        })?
                        .to_str()
                        .map_err(|e| {
                            StoreError::Internal(format!(
                                "S3 HEAD {key} invalid Content-Length header: {e}"
                            ))
                        })?;
                    let size = parse_strict_ascii_u64(raw_len.trim(), "Content-Length")?;
                    return Ok(Some(size));
                }
                StatusCode::NOT_FOUND => return Ok(None),
                other if is_retryable_s3_status(other) && attempt + 1 < self.max_attempts => {
                    drop(resp);
                    tokio::time::sleep(s3_retry_delay(attempt)).await;
                }
                other => {
                    return Err(StoreError::Internal(format!(
                        "S3 HEAD {key} failed with HTTP {other}"
                    )));
                }
            }
        }

        Err(StoreError::Internal(format!(
            "S3 HEAD {key} exhausted retry attempts"
        )))
    }

    /// Idempotently deletes an object via path-style `DELETE {endpoint}/{bucket}/{key}`.
    pub async fn delete_object(&self, key: &str) -> StoreResult<()> {
        let (url, raw_path) = self.build_object_target(key)?;

        for attempt in 0..self.max_attempts {
            let headers = self.build_sigv4_headers(
                &Method::DELETE,
                &raw_path,
                "",
                EMPTY_PAYLOAD_SHA256_HEX,
                &[],
            )?;
            let resp = match self.http.delete(url.as_str()).headers(headers).send().await {
                Ok(r) => r,
                Err(e) => {
                    if is_retryable_reqwest_error(&e) && attempt + 1 < self.max_attempts {
                        tokio::time::sleep(s3_retry_delay(attempt)).await;
                        continue;
                    }
                    return Err(StoreError::Internal(format!(
                        "S3 DELETE {key} transport error: {e}"
                    )));
                }
            };

            match resp.status() {
                StatusCode::OK | StatusCode::NO_CONTENT | StatusCode::NOT_FOUND => return Ok(()),
                other if is_retryable_s3_status(other) && attempt + 1 < self.max_attempts => {
                    drop(resp);
                    tokio::time::sleep(s3_retry_delay(attempt)).await;
                }
                other => {
                    let body = resp.text().await.unwrap_or_default();
                    return Err(StoreError::Internal(format!(
                        "S3 DELETE {key} failed with HTTP {other}: {body}"
                    )));
                }
            }
        }

        Err(StoreError::Internal(format!(
            "S3 DELETE {key} exhausted retry attempts"
        )))
    }

    async fn list_prefix_page(
        &self,
        prefix: &str,
        continuation_token: Option<&str>,
    ) -> StoreResult<ListObjectsV2Page> {
        let (url, raw_path, canonical_query) =
            self.build_list_target(prefix, continuation_token)?;

        for attempt in 0..self.max_attempts {
            let headers = self.build_sigv4_headers(
                &Method::GET,
                &raw_path,
                &canonical_query,
                EMPTY_PAYLOAD_SHA256_HEX,
                &[],
            )?;
            let resp = match self.http.get(url.as_str()).headers(headers).send().await {
                Ok(r) => r,
                Err(e) => {
                    if is_retryable_reqwest_error(&e) && attempt + 1 < self.max_attempts {
                        tokio::time::sleep(s3_retry_delay(attempt)).await;
                        continue;
                    }
                    return Err(StoreError::Internal(format!(
                        "S3 LIST {prefix} transport error: {e}"
                    )));
                }
            };

            match resp.status() {
                StatusCode::OK => match resp.text().await {
                    Ok(xml) => return parse_list_objects_v2_xml(&xml),
                    Err(e) => {
                        if is_retryable_reqwest_error(&e) && attempt + 1 < self.max_attempts {
                            tokio::time::sleep(s3_retry_delay(attempt)).await;
                            continue;
                        }
                        return Err(StoreError::Internal(format!(
                            "S3 LIST {prefix} body error: {e}"
                        )));
                    }
                },
                other if is_retryable_s3_status(other) && attempt + 1 < self.max_attempts => {
                    drop(resp);
                    tokio::time::sleep(s3_retry_delay(attempt)).await;
                }
                other => {
                    let body = resp.text().await.unwrap_or_default();
                    return Err(StoreError::Internal(format!(
                        "S3 LIST {prefix} failed with HTTP {other}: {body}"
                    )));
                }
            }
        }

        Err(StoreError::Internal(format!(
            "S3 LIST {prefix} exhausted retry attempts"
        )))
    }

    async fn list_prefix_bounded(
        &self,
        prefix: &str,
        limit: Option<usize>,
    ) -> StoreResult<Vec<BlobObjectMeta>> {
        validate_blob_prefix(prefix)?;
        if limit == Some(0) {
            return Ok(Vec::new());
        }

        let mut out = Vec::new();
        let mut token: Option<String> = None;
        for _ in 0..MAX_LIST_PAGES {
            let page = self.list_prefix_page(prefix, token.as_deref()).await?;
            out.extend(page.objects);
            if let Some(max) = limit {
                if out.len() >= max {
                    out.sort_by(|a, b| a.key.cmp(&b.key));
                    out.truncate(max);
                    return Ok(out);
                }
            }
            if !page.is_truncated {
                out.sort_by(|a, b| a.key.cmp(&b.key));
                return Ok(out);
            }
            token = page.next_continuation_token;
        }

        Err(StoreError::Internal(format!(
            "S3 LIST {prefix} exceeded maximum {MAX_LIST_PAGES} pagination pages"
        )))
    }

    /// Lists all objects matching `prefix` using S3 `ListObjectsV2`.
    pub async fn list_prefix(&self, prefix: &str) -> StoreResult<Vec<BlobObjectMeta>> {
        self.list_prefix_bounded(prefix, None).await
    }

    /// Lists at most `limit` objects matching `prefix` using S3 `ListObjectsV2`.
    pub async fn list_prefix_with_limit(
        &self,
        prefix: &str,
        limit: usize,
    ) -> StoreResult<Vec<BlobObjectMeta>> {
        self.list_prefix_bounded(prefix, Some(limit)).await
    }
}

#[async_trait]
impl BlobStore for S3BlobClient {
    async fn put_object(&self, key: &str, content: Bytes, sha256: &[u8; 32]) -> StoreResult<()> {
        S3BlobClient::put_object(self, key, content, sha256).await
    }

    async fn put_object_stream(
        &self,
        key: &str,
        content_len: u64,
        sha256: &[u8; 32],
        stream: BlobByteStream,
    ) -> StoreResult<()> {
        S3BlobClient::put_object_stream(self, key, content_len, sha256, stream).await
    }

    async fn get_object(&self, key: &str) -> StoreResult<Option<Bytes>> {
        S3BlobClient::get_object(self, key).await
    }

    async fn get_object_if_match(
        &self,
        key: &str,
        expected_etag: Option<&str>,
    ) -> StoreResult<Option<Bytes>> {
        S3BlobClient::get_object_if_match(self, key, expected_etag).await
    }

    async fn get_object_range(
        &self,
        key: &str,
        offset: u64,
        length: u64,
    ) -> StoreResult<Option<(Bytes, u64)>> {
        S3BlobClient::get_object_range(self, key, offset, length).await
    }

    async fn head_object(&self, key: &str) -> StoreResult<bool> {
        S3BlobClient::head_object(self, key).await
    }

    async fn delete_object(&self, key: &str) -> StoreResult<()> {
        S3BlobClient::delete_object(self, key).await
    }

    async fn list_prefix(&self, prefix: &str) -> StoreResult<Vec<BlobObjectMeta>> {
        S3BlobClient::list_prefix(self, prefix).await
    }

    async fn list_prefix_with_limit(
        &self,
        prefix: &str,
        limit: usize,
    ) -> StoreResult<Vec<BlobObjectMeta>> {
        S3BlobClient::list_prefix_with_limit(self, prefix, limit).await
    }

    fn backend_name(&self) -> &'static str {
        "s3"
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone as _;

    #[test]
    fn content_range_parser_handles_valid_headers() {
        assert_eq!(
            parse_content_range("bytes 0-1023/4096").unwrap(),
            ContentRange::Bytes {
                start: 0,
                end: 1023,
                total: Some(4096)
            }
        );
        assert_eq!(
            parse_content_range("  Bytes 500-500/501  ").unwrap(),
            ContentRange::Bytes {
                start: 500,
                end: 500,
                total: Some(501)
            }
        );
        assert_eq!(
            parse_content_range("bytes 10-19/*").unwrap(),
            ContentRange::Bytes {
                start: 10,
                end: 19,
                total: None
            }
        );
        assert_eq!(
            parse_content_range("bytes */2048").unwrap(),
            ContentRange::Unsatisfied { total: Some(2048) }
        );
        assert_eq!(
            parse_content_range("bytes */0").unwrap(),
            ContentRange::Unsatisfied { total: Some(0) }
        );
        assert_eq!(
            parse_content_range("bytes */*").unwrap(),
            ContentRange::Unsatisfied { total: None }
        );
    }

    #[test]
    fn content_range_parser_rejects_malformed_headers() {
        for bad in [
            "",
            "bytes",
            "items 0-1/2",
            "bytes 0-1",
            "bytes 0/10",
            "bytes 10-5/20",
            "bytes 0-10/10",
            "bytes 0-0/0",
            "bytes +0-1/10",
            "bytes 0-+1/10",
            "bytes 0-1/+10",
            "bytes -5/10",
            "bytes 0-1/2 extra",
            "bytes 0-1/99999999999999999999999",
            "bytes a-b/10",
        ] {
            assert!(
                parse_content_range(bad).is_err(),
                "expected Content-Range parser to reject {bad:?}"
            );
        }
    }

    #[test]
    fn format_byte_range_header_handles_bounds_and_overflow() {
        assert_eq!(format_byte_range_header(0, 0), ByteRangeSpec::FullObject);
        assert_eq!(
            format_byte_range_header(128, 0),
            ByteRangeSpec::Header("bytes=128-".into())
        );
        assert_eq!(
            format_byte_range_header(0, 1),
            ByteRangeSpec::Header("bytes=0-0".into())
        );
        assert_eq!(
            format_byte_range_header(50_000, 70_000),
            ByteRangeSpec::Header("bytes=50000-119999".into())
        );
        assert_eq!(
            format_byte_range_header(100, u64::MAX),
            ByteRangeSpec::Header("bytes=100-".into())
        );
        let max_signed = i64::MAX as u64;
        assert_eq!(
            format_byte_range_header(max_signed, 1),
            ByteRangeSpec::Header(format!("bytes={max_signed}-{max_signed}"))
        );
        assert_eq!(
            format_byte_range_header(max_signed + 1, 1),
            ByteRangeSpec::PastMaxSignedOffset
        );
        assert_eq!(
            format_byte_range_header(u64::MAX, u64::MAX),
            ByteRangeSpec::PastMaxSignedOffset
        );
    }

    #[test]
    fn sigv4_signs_non_default_regions_and_range_header() {
        let now = Utc.with_ymd_and_hms(2026, 6, 15, 12, 30, 0).unwrap();
        let (default_auth, default_date, default_sig) = sign_s3_request(
            &Method::GET,
            "/jjserver-blobs/blobs/ab/cd/abcdef",
            "",
            "minio.local:9000",
            EMPTY_PAYLOAD_SHA256_HEX,
            "AKIAEXAMPLE",
            "secret-example-key",
            now,
        );
        let (explicit_us_auth, _, explicit_us_sig) = sign_s3_request_with_region(
            &Method::GET,
            "/jjserver-blobs/blobs/ab/cd/abcdef",
            "",
            "minio.local:9000",
            EMPTY_PAYLOAD_SHA256_HEX,
            "AKIAEXAMPLE",
            "secret-example-key",
            "us-east-1",
            now,
        );
        assert_eq!(default_auth, explicit_us_auth);
        assert_eq!(default_sig, explicit_us_sig);
        assert_eq!(default_date, "20260615T123000Z");

        // Non-default region embeds the region in Credential scope and produces a distinct HMAC.
        let (alt_auth, _, alt_sig) = sign_s3_request_with_region(
            &Method::GET,
            "/jjserver-blobs/blobs/ab/cd/abcdef",
            "",
            "minio.local:9000",
            EMPTY_PAYLOAD_SHA256_HEX,
            "AKIAEXAMPLE",
            "secret-example-key",
            "us-central1",
            now,
        );
        assert!(alt_auth.contains("Credential=AKIAEXAMPLE/20260615/us-central1/s3/aws4_request"));
        assert!(alt_auth.contains("SignedHeaders=host;x-amz-content-sha256;x-amz-date"));
        assert_ne!(alt_sig, default_sig);

        // Empty region falls back to us-east-1.
        let (_, _, empty_region_sig) = sign_s3_request_with_region(
            &Method::GET,
            "/jjserver-blobs/blobs/ab/cd/abcdef",
            "",
            "minio.local:9000",
            EMPTY_PAYLOAD_SHA256_HEX,
            "AKIAEXAMPLE",
            "secret-example-key",
            "  ",
            now,
        );
        assert_eq!(empty_region_sig, default_sig);

        // Signed Range header sorts alphabetically between host and x-amz-content-sha256.
        let (range_auth_a, _, range_sig_a) = sign_s3_request_with_headers(
            &Method::GET,
            "/jjserver-blobs/blobs/ab/cd/abcdef",
            "",
            "minio.local:9000",
            EMPTY_PAYLOAD_SHA256_HEX,
            "AKIAEXAMPLE",
            "secret-example-key",
            "eu-west-1",
            &[("Range", "bytes=0-1023")],
            now,
        );
        let (_, _, range_sig_b) = sign_s3_request_with_headers(
            &Method::GET,
            "/jjserver-blobs/blobs/ab/cd/abcdef",
            "",
            "minio.local:9000",
            EMPTY_PAYLOAD_SHA256_HEX,
            "AKIAEXAMPLE",
            "secret-example-key",
            "eu-west-1",
            &[("range", "bytes=1024-2047")],
            now,
        );
        assert!(range_auth_a.contains("SignedHeaders=host;range;x-amz-content-sha256;x-amz-date"));
        assert_ne!(range_sig_a, range_sig_b);
    }

    #[test]
    fn canonicalize_query_params_sorts_and_encodes_rfc3986() {
        let q = canonicalize_query_params(&[
            ("prefix", "uploads/proj/key/"),
            ("list-type", "2"),
            ("continuation-token", "abc+def/ghi="),
        ]);
        assert_eq!(
            q,
            "continuation-token=abc%2Bdef%2Fghi%3D&list-type=2&prefix=uploads%2Fproj%2Fkey%2F"
        );
    }

    #[test]
    fn retry_status_classifier_and_exponential_backoff() {
        for status in [
            StatusCode::INTERNAL_SERVER_ERROR,
            StatusCode::BAD_GATEWAY,
            StatusCode::SERVICE_UNAVAILABLE,
            StatusCode::GATEWAY_TIMEOUT,
            StatusCode::from_u16(599).unwrap(),
        ] {
            assert!(
                is_retryable_s3_status(status),
                "expected retryable {status}"
            );
        }
        for status in [
            StatusCode::OK,
            StatusCode::NO_CONTENT,
            StatusCode::PARTIAL_CONTENT,
            StatusCode::MOVED_PERMANENTLY,
            StatusCode::BAD_REQUEST,
            StatusCode::UNAUTHORIZED,
            StatusCode::FORBIDDEN,
            StatusCode::NOT_FOUND,
            StatusCode::CONFLICT,
            StatusCode::PRECONDITION_FAILED,
            StatusCode::RANGE_NOT_SATISFIABLE,
            StatusCode::TOO_MANY_REQUESTS,
        ] {
            assert!(
                !is_retryable_s3_status(status),
                "expected non-retryable {status}"
            );
        }

        assert_eq!(s3_retry_base_delay(0), Duration::from_millis(100));
        assert_eq!(s3_retry_base_delay(1), Duration::from_millis(200));
        assert_eq!(s3_retry_base_delay(2), Duration::from_millis(400));
        assert_eq!(s3_retry_base_delay(3), Duration::from_millis(800));
        assert_eq!(s3_retry_base_delay(4), Duration::from_millis(1600));
        assert_eq!(s3_retry_base_delay(5), S3_RETRY_MAX_DELAY);
        assert_eq!(s3_retry_base_delay(64), S3_RETRY_MAX_DELAY);
    }

    #[test]
    fn credential_and_region_resolution_precedence() {
        assert_eq!(
            resolve_s3_credentials_from(
                "primary-ak",
                "primary-sk",
                Some("minio-ak"),
                Some("minio-sk"),
                Some("aws-ak"),
                Some("aws-sk"),
            ),
            ("primary-ak".into(), "primary-sk".into())
        );
        assert_eq!(
            resolve_s3_credentials_from(
                "",
                "   ",
                Some("minio-ak"),
                Some("minio-sk"),
                Some("aws-ak"),
                Some("aws-sk"),
            ),
            ("minio-ak".into(), "minio-sk".into())
        );
        assert_eq!(
            resolve_s3_credentials_from("", "", Some(""), None, Some("aws-ak"), Some("aws-sk"),),
            ("aws-ak".into(), "aws-sk".into())
        );
        // Never mix half a MINIO credential pair with AWS fallback.
        assert_eq!(
            resolve_s3_credentials_from(
                "",
                "",
                Some("minio-only-ak"),
                None,
                Some("aws-ak"),
                Some("aws-sk"),
            ),
            ("minio-only-ak".into(), String::new())
        );
        assert_eq!(
            resolve_s3_credentials_from("", "", None, None, None, None),
            (String::new(), String::new())
        );

        assert_eq!(
            resolve_s3_region_from(Some("eu-west-1"), Some("us-west-2")).unwrap(),
            "eu-west-1"
        );
        assert_eq!(
            resolve_s3_region_from(Some(""), Some("us-west-2")).unwrap(),
            "us-west-2"
        );
        assert_eq!(
            resolve_s3_region_from(None, None).unwrap(),
            DEFAULT_S3_REGION
        );
        assert!(validate_s3_region("us-east-1/evil").is_err());
        assert!(validate_s3_region("us east 1").is_err());
        assert!(validate_s3_region("us-east-1\0").is_err());
    }

    #[test]
    fn parse_list_objects_v2_xml_handles_entities_and_pagination() {
        let xml = r#"<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Name>jjserver-blobs</Name>
  <Prefix>uploads/p/k/</Prefix>
  <KeyCount>2</KeyCount>
  <IsTruncated>true</IsTruncated>
  <NextContinuationToken>tok+1&amp;2=</NextContinuationToken>
  <Contents>
    <Key>uploads/p/k/00000000000000000000</Key>
    <ETag>&quot;d41d8cd98f00b204e9800998ecf8427e&quot;</ETag>
    <Size>1048576</Size>
  </Contents>
  <Contents>
    <Key>uploads/p/k/_meta</Key>
    <ETag>"0123456789abcdef"</ETag>
    <Size>92</Size>
  </Contents>
</ListBucketResult>"#;
        let page = parse_list_objects_v2_xml(xml).unwrap();
        assert!(page.is_truncated);
        assert_eq!(page.next_continuation_token.as_deref(), Some("tok+1&2="));
        assert_eq!(page.objects.len(), 2);
        assert_eq!(page.objects[0].key, "uploads/p/k/00000000000000000000");
        assert_eq!(page.objects[0].size, 1_048_576);
        assert_eq!(
            page.objects[0].etag.as_deref(),
            Some("d41d8cd98f00b204e9800998ecf8427e")
        );
        assert_eq!(page.objects[1].key, "uploads/p/k/_meta");
        assert_eq!(page.objects[1].size, 92);
        assert_eq!(page.objects[1].etag.as_deref(), Some("0123456789abcdef"));

        // Verify NextContinuationToken appearing after <Contents> blocks (standard S3 order).
        let xml_trailing_tok = r#"<ListBucketResult>
  <IsTruncated>true</IsTruncated>
  <Contents><Key>uploads/p/k/00000000000000000000</Key><Size>12</Size></Contents>
  <Contents><Key>uploads/p/k/00000000000000000012</Key><Size>8</Size></Contents>
  <NextContinuationToken>after-contents-token</NextContinuationToken>
</ListBucketResult>"#;
        let trailing_page = parse_list_objects_v2_xml(xml_trailing_tok).unwrap();
        assert!(trailing_page.is_truncated);
        assert_eq!(
            trailing_page.next_continuation_token.as_deref(),
            Some("after-contents-token")
        );
        assert_eq!(trailing_page.objects.len(), 2);

        let bad_truncated = "<ListBucketResult><IsTruncated>true</IsTruncated></ListBucketResult>";
        assert!(parse_list_objects_v2_xml(bad_truncated).is_err());
    }

    #[test]
    fn client_validates_endpoint_and_bucket() {
        assert!(S3BlobClient::new("http://127.0.0.1:9000", "jjserver-blobs", "k", "s").is_ok());
        assert!(S3BlobClient::with_region(
            "https://s3.eu-west-1.amazonaws.com",
            "jjserver-blobs",
            "k",
            "s",
            "eu-west-1"
        )
        .is_ok());
        assert!(S3BlobClient::new("ftp://127.0.0.1:9000", "b", "k", "s").is_err());
        assert!(S3BlobClient::new("http://user:pass@127.0.0.1:9000", "b", "k", "s").is_err());
        assert!(S3BlobClient::new("http://127.0.0.1:9000?a=1", "b", "k", "s").is_err());
        assert!(S3BlobClient::new("http://127.0.0.1:9000", "", "k", "s").is_err());
        assert!(S3BlobClient::new("http://127.0.0.1:9000", "a/b", "k", "s").is_err());
    }
}

/// Real MinIO / S3 backend integration tests gated behind `TEST_MINIO_ENDPOINT`,
/// `TEST_MINIO_BUCKET`, `TEST_MINIO_ACCESS_KEY`, and `TEST_MINIO_SECRET_KEY`.
#[cfg(test)]
mod live_minio_tests {
    use super::*;
    use crate::hash_utils::compute_content_sha256;
    use rand::RngCore as _;

    fn live_minio_client() -> Option<S3BlobClient> {
        let endpoint = std::env::var("TEST_MINIO_ENDPOINT")
            .ok()
            .filter(|s| !s.trim().is_empty())?;
        let bucket = std::env::var("TEST_MINIO_BUCKET")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .expect("TEST_MINIO_BUCKET must be set when TEST_MINIO_ENDPOINT is set");
        let access_key = std::env::var("TEST_MINIO_ACCESS_KEY").unwrap_or_default();
        let secret_key = std::env::var("TEST_MINIO_SECRET_KEY").unwrap_or_default();
        let region = std::env::var("TEST_MINIO_REGION")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| DEFAULT_S3_REGION.to_string());
        Some(
            S3BlobClient::with_region(endpoint, bucket, access_key, secret_key, region)
                .expect("build live MinIO S3BlobClient"),
        )
    }

    fn real_repo_bytes() -> Bytes {
        if let Ok(path) = std::env::var("TEST_BLOB_FILE") {
            if !path.trim().is_empty() {
                return Bytes::from(std::fs::read(&path).expect("read TEST_BLOB_FILE"));
            }
        }
        let manifest_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
        let mut raw = std::fs::read(manifest_dir.join("src/store/s3.rs"))
            .expect("read real jj-server src/store/s3.rs");
        assert!(
            raw.len() > 4096,
            "expected non-trivial repository source file"
        );
        raw.extend_from_slice(
            &std::fs::read(manifest_dir.join("Cargo.toml")).expect("read real Cargo.toml"),
        );
        Bytes::from(raw)
    }

    fn unique_nonce() -> String {
        let mut raw = [0u8; 8];
        rand::rngs::OsRng.fill_bytes(&mut raw);
        hex::encode(raw)
    }

    #[tokio::test]
    async fn live_minio_range_reads_empty_blob_list_delete_and_key_validation() {
        let Some(client) = live_minio_client() else {
            return;
        };

        // Key-path traversal rejection happens client-side before any network call.
        for bad in ["", "/abs", "a/", "a/../b", "a//b", "a\\b", "a\0b"] {
            assert!(matches!(
                client.get_object_range(bad, 0, 16).await,
                Err(StoreError::InvalidArgument(_))
            ));
        }

        let nonce = unique_nonce();
        let prefix = format!("blob-range-live/{nonce}/");
        let data_key = format!("{prefix}s3.rs");
        let empty_key = format!("{prefix}empty");
        let missing_key = format!("{prefix}does-not-exist");

        let payload = real_repo_bytes();
        let total = payload.len() as u64;
        assert!(
            total >= 512,
            "TEST_BLOB_FILE must be at least 512 bytes for range assertions"
        );
        let payload_sha = compute_content_sha256(&payload);
        let empty_sha = compute_content_sha256(b"");

        client
            .put_object(&data_key, payload.clone(), &payload_sha)
            .await
            .expect("put payload");
        client
            .put_object(&empty_key, Bytes::new(), &empty_sha)
            .await
            .expect("put empty");

        // Missing object returns None.
        assert_eq!(
            client.get_object_range(&missing_key, 0, 64).await.unwrap(),
            None
        );
        assert_eq!(
            client
                .get_object_range(&missing_key, u64::MAX, 64)
                .await
                .unwrap(),
            None
        );

        // Full read (offset=0, length=0).
        let (full, full_total) = client
            .get_object_range(&data_key, 0, 0)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(full_total, total);
        assert_eq!(full, payload);

        // Mid-file 206 byte range.
        let mid_off = (total / 4).min(257);
        let mid_len = (total / 2).min(1024);
        let (mid, mid_total) = client
            .get_object_range(&data_key, mid_off, mid_len)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(mid_total, total);
        assert_eq!(
            mid.as_ref(),
            &payload[mid_off as usize..(mid_off + mid_len) as usize]
        );

        // Open-ended range from offset through EOF (length=0).
        let open_off = total - (total / 3).min(333);
        let (open_tail, open_total) = client
            .get_object_range(&data_key, open_off, 0)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(open_total, total);
        assert_eq!(open_tail.as_ref(), &payload[open_off as usize..]);

        // Tail range extending past EOF clamps cleanly.
        let clamp_off = total - (total / 4).min(100);
        let (clamped, clamped_total) = client
            .get_object_range(&data_key, clamp_off, 4096)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(clamped_total, total);
        assert_eq!(clamped.as_ref(), &payload[clamp_off as usize..]);

        // Exact EOF and past-EOF (including u64::MAX) return empty Bytes + total_size.
        assert_eq!(
            client
                .get_object_range(&data_key, total, 128)
                .await
                .unwrap(),
            Some((Bytes::new(), total))
        );
        assert_eq!(
            client
                .get_object_range(&data_key, total + 999, 128)
                .await
                .unwrap(),
            Some((Bytes::new(), total))
        );
        assert_eq!(
            client
                .get_object_range(&data_key, u64::MAX, u64::MAX)
                .await
                .unwrap(),
            Some((Bytes::new(), total))
        );

        // Empty 0-byte blob.
        assert_eq!(
            client.get_object_range(&empty_key, 0, 0).await.unwrap(),
            Some((Bytes::new(), 0))
        );
        assert_eq!(
            client.get_object_range(&empty_key, 0, 1024).await.unwrap(),
            Some((Bytes::new(), 0))
        );
        assert_eq!(
            client.get_object_range(&empty_key, 50, 10).await.unwrap(),
            Some((Bytes::new(), 0))
        );

        // ListObjectsV2 returns sorted keys with ETags + conditional If-Match check.
        let listed = client.list_prefix(&prefix).await.expect("list_prefix");
        assert_eq!(listed.len(), 2);
        assert_eq!(listed[0].key, empty_key);
        assert_eq!(listed[0].size, 0);
        assert_eq!(listed[1].key, data_key);
        assert_eq!(listed[1].size, total);
        let etag = listed[1].etag.as_deref().expect("MinIO returns ETag");
        assert_eq!(
            client
                .get_object_if_match(&data_key, Some(etag))
                .await
                .unwrap(),
            Some(payload)
        );
        assert!(matches!(
            client
                .get_object_if_match(&data_key, Some("00000000000000000000000000000000"))
                .await,
            Err(StoreError::InvalidArgument(_))
        ));

        let limited = client
            .list_prefix_with_limit(&prefix, 1)
            .await
            .expect("list_prefix_limit");
        assert_eq!(limited.len(), 1);
        assert_eq!(limited[0].key, empty_key);

        // Idempotent cleanup.
        client
            .delete_object(&data_key)
            .await
            .expect("delete payload");
        client
            .delete_object(&empty_key)
            .await
            .expect("delete empty");
        client
            .delete_object(&missing_key)
            .await
            .expect("delete missing idempotent");
        assert!(!client.head_object(&data_key).await.expect("head deleted"));
    }
}
