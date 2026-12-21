// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Shared validation for `Commit.external_ids` map entries across client and server crates.
//!
//! # Cross-Process and RPC Boundaries
//! Enforces the `common/proto/backend.proto` `Commit.external_ids` wire contract: at most
//! [`MAX_EXTERNAL_IDS`] (16) entries per commit outside the reserved [`ACTOR_EXTERNAL_ID_PREFIX`]
//! (`actor-`), lowercase ASCII `[a-z0-9._-]` keys of `1..=MAX_EXTERNAL_ID_KEY_LEN` (64) bytes
//! excluding `"."` and `".."`, and values of `1..=MAX_EXTERNAL_ID_VALUE_LEN` (64) bytes (exact 20
//! bytes for `"git-sha1"`, exact 32 bytes for `"git-sha256"`, `1..=MAX_ACTOR_EXTERNAL_ID_LEN`
//! (256) valid non-blank non-control UTF-8 bytes for `"actor-sub"` and `"actor-uid"`, and
//! `1..=MAX_ACTOR_EXTERNAL_ID_LEN` bytes for `"actor-iss"`).
//!
//! # Authority and Compatibility Ordering
//! jj-server owns every `actor-*` key: it strips all client-supplied `actor-*` keys before
//! stamping its own, so `actor-*` keys do not count toward the 16 client entries. Clients run
//! this validator when they read commits, so it must accept every key a server may stamp before
//! any server stamps it, and every commit stored by earlier servers. `actor-iss` keeps no content
//! rule beyond its length because earlier servers did not reserve it and stored client values
//! under the generic rule, so `actor-iss` on commits written before the reservation is
//! untrusted. Servers check the stricter `actor-sub` rule on what they stamp. The total entry
//! count stays bounded by [`MAX_TOTAL_EXTERNAL_IDS`].

use std::collections::HashMap;

pub const MAX_EXTERNAL_IDS: usize = 16;
pub const MAX_EXTERNAL_ID_KEY_LEN: usize = 64;
pub const MAX_EXTERNAL_ID_VALUE_LEN: usize = 64;
pub const MAX_ACTOR_EXTERNAL_ID_LEN: usize = 256;
/// Key prefix reserved for server-stamped provenance. jj-server strips every client-supplied key
/// with this prefix on commit writes.
pub const ACTOR_EXTERNAL_ID_PREFIX: &str = "actor-";
/// Upper bound on all entries, reserved keys included: 16 client entries plus the three keys a
/// server stamps (`actor-sub`, `actor-uid`, `actor-iss`). Commits stored before the prefix was
/// reserved hold at most 16 entries outside `actor-sub` and `actor-uid`, so they stay within it.
pub const MAX_TOTAL_EXTERNAL_IDS: usize = MAX_EXTERNAL_IDS + 3;
pub const GIT_SHA1_ID_LENGTH: usize = 20;
pub const GIT_SHA256_ID_LENGTH: usize = 32;

/// Validates `Commit.external_ids` entries against the `backend.proto` wire contract.
pub fn validate_external_ids(external_ids: &HashMap<String, Vec<u8>>) -> Result<(), String> {
    // Server-stamped `actor-*` keys are added alongside up to 16 client keys.
    let non_actor_count = external_ids
        .keys()
        .filter(|k| !k.starts_with(ACTOR_EXTERNAL_ID_PREFIX))
        .count();
    if non_actor_count > MAX_EXTERNAL_IDS {
        return Err(format!(
            "external_ids count ({non_actor_count}) exceeds maximum ({MAX_EXTERNAL_IDS})"
        ));
    }
    if external_ids.len() > MAX_TOTAL_EXTERNAL_IDS {
        return Err(format!(
            "external_ids count including server-managed `actor-*` keys ({}) exceeds maximum ({MAX_TOTAL_EXTERNAL_IDS})",
            external_ids.len()
        ));
    }
    for (key, value) in external_ids {
        if key.is_empty()
            || key.len() > MAX_EXTERNAL_ID_KEY_LEN
            || key == "."
            || key == ".."
            || !key.bytes().all(|b| {
                b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'-' | b'_' | b'.')
            })
        {
            return Err(format!(
                "invalid external_ids key {key:?} (must be 1..={MAX_EXTERNAL_ID_KEY_LEN} ASCII [a-z0-9._-] characters, excluding \".\" and \"..\")"
            ));
        }
        match key.as_str() {
            "git-sha1" => {
                if value.len() != GIT_SHA1_ID_LENGTH {
                    return Err(format!(
                        "external_ids['git-sha1'] must be {GIT_SHA1_ID_LENGTH} bytes (got {} bytes)",
                        value.len()
                    ));
                }
            }
            "git-sha256" => {
                if value.len() != GIT_SHA256_ID_LENGTH {
                    return Err(format!(
                        "external_ids['git-sha256'] must be {GIT_SHA256_ID_LENGTH} bytes (got {} bytes)",
                        value.len()
                    ));
                }
            }
            // Rollout ordering: older clients enforce the generic 64-byte `external_ids` cap
            // across all keys, so clients must pick up this codec change before servers enable
            // OIDC or Kubernetes identities whose `actor-sub` or `actor-uid` exceeds 64 bytes
            // (matching `MAX_ACTOR_EXTERNAL_ID_LEN` on the server). The same holds for `actor-iss`,
            // which config mode stamps on every commit by an OIDC or Google caller: with an issuer
            // longer than 64 bytes, such as a GKE cluster's URL, an older client can read none of
            // the stamped commits.
            "actor-sub" | "actor-uid" => {
                if value.is_empty() || value.len() > MAX_ACTOR_EXTERNAL_ID_LEN {
                    return Err(format!(
                        "external_ids[{key:?}] must be 1..={MAX_ACTOR_EXTERNAL_ID_LEN} bytes (got {} bytes)",
                        value.len()
                    ));
                }
                let text = std::str::from_utf8(value)
                    .map_err(|_| format!("external_ids[{key:?}] must be valid UTF-8"))?;
                if text.trim().is_empty() || text.bytes().any(|b| b.is_ascii_control()) {
                    return Err(format!(
                        "external_ids[{key:?}] must not be blank or contain ASCII control characters"
                    ));
                }
            }
            // An issuer URL can exceed the generic 64-byte cap. Servers stamp only validated
            // issuer text, but commits stored before the prefix was reserved may carry a
            // client-written value that met only the generic rule, so readers check length only.
            "actor-iss" => {
                if value.is_empty() || value.len() > MAX_ACTOR_EXTERNAL_ID_LEN {
                    return Err(format!(
                        "external_ids[{key:?}] must be 1..={MAX_ACTOR_EXTERNAL_ID_LEN} bytes (got {} bytes)",
                        value.len()
                    ));
                }
            }
            _ => {
                if value.is_empty() || value.len() > MAX_EXTERNAL_ID_VALUE_LEN {
                    return Err(format!(
                        "external_ids[{key:?}] must be 1..={MAX_EXTERNAL_ID_VALUE_LEN} bytes (got {} bytes)",
                        value.len()
                    ));
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validate_external_ids_accepts_valid_entries_up_to_limits() {
        let mut map = HashMap::new();
        map.insert("git-sha1".to_string(), vec![0xaa; GIT_SHA1_ID_LENGTH]);
        map.insert("git-sha256".to_string(), vec![0xbb; GIT_SHA256_ID_LENGTH]);
        map.insert("perforce-cl".to_string(), b"123456".to_vec());
        map.insert(
            "k".repeat(MAX_EXTERNAL_ID_KEY_LEN),
            vec![0x11; MAX_EXTERNAL_ID_VALUE_LEN],
        );
        for i in map.len()..MAX_EXTERNAL_IDS {
            map.insert(format!("custom.key_{i}-v1"), vec![0x22]);
        }
        assert_eq!(map.len(), MAX_EXTERNAL_IDS);
        // Server-stamped actor keys may be added alongside 16 client entries up to 256 bytes each.
        map.insert(
            "actor-sub".to_string(),
            vec![b'a'; MAX_ACTOR_EXTERNAL_ID_LEN],
        );
        map.insert(
            "actor-uid".to_string(),
            vec![b'u'; MAX_ACTOR_EXTERNAL_ID_LEN],
        );
        assert_eq!(map.len(), MAX_EXTERNAL_IDS + 2);
        assert!(validate_external_ids(&map).is_ok());
        // A server-stamped issuer may be longer than the generic 64-byte cap.
        map.insert(
            "actor-iss".to_string(),
            vec![b'i'; MAX_ACTOR_EXTERNAL_ID_LEN],
        );
        assert_eq!(map.len(), MAX_TOTAL_EXTERNAL_IDS);
        assert!(validate_external_ids(&map).is_ok());
    }

    #[test]
    fn validate_external_ids_exempts_the_actor_prefix_from_the_client_count() {
        // Sixteen client keys plus every server-stamped key, including `actor-iss`.
        let mut map = HashMap::new();
        for i in 0..MAX_EXTERNAL_IDS {
            map.insert(format!("k{i}"), vec![1]);
        }
        map.insert("actor-sub".to_string(), b"sub".to_vec());
        map.insert("actor-uid".to_string(), b"uid".to_vec());
        map.insert(
            "actor-iss".to_string(),
            b"https://accounts.google.com".to_vec(),
        );
        assert!(validate_external_ids(&map).is_ok());

        // A commit stored before the prefix was reserved: a client wrote `actor-iss` with the
        // generic rule (arbitrary bytes, up to 64) and other `actor-*` keys.
        let mut legacy = HashMap::new();
        legacy.insert("actor-iss".to_string(), vec![0x00, 0xff, b'\n']);
        legacy.insert(
            "actor-custom".to_string(),
            vec![0x01; MAX_EXTERNAL_ID_VALUE_LEN],
        );
        assert!(validate_external_ids(&legacy).is_ok());

        // The total stays bounded even though `actor-*` keys are exempt from the client count.
        let mut too_many_actor = HashMap::new();
        for i in 0..=MAX_TOTAL_EXTERNAL_IDS {
            too_many_actor.insert(format!("actor-k{i}"), vec![1]);
        }
        assert!(validate_external_ids(&too_many_actor).is_err());

        // Seventeen keys outside the prefix still fail.
        let mut seventeen = HashMap::new();
        for i in 0..=MAX_EXTERNAL_IDS {
            seventeen.insert(format!("k{i}"), vec![1]);
        }
        assert!(validate_external_ids(&seventeen).is_err());
    }

    #[test]
    fn validate_external_ids_rejects_uppercase_oversized_and_excess_entries() {
        let overlong_key = "a".repeat(MAX_EXTERNAL_ID_KEY_LEN + 1);
        for (bad_key, bad_val) in [
            ("", vec![1]),
            (".", vec![1]),
            ("..", vec![1]),
            ("bad/key", vec![1]),
            ("bad key", vec![1]),
            ("bad\0key", vec![1]),
            ("café", vec![1]),
            ("GIT-SHA1", vec![0xaa; GIT_SHA1_ID_LENGTH]),
            ("Git-Sha256", vec![0xbb; GIT_SHA256_ID_LENGTH]),
            ("UpperKey", vec![1]),
            (overlong_key.as_str(), vec![1]),
            ("git-sha1", vec![0xaa; GIT_SHA1_ID_LENGTH - 1]),
            ("git-sha1", vec![0xaa; GIT_SHA1_ID_LENGTH + 1]),
            ("git-sha256", vec![0xbb; GIT_SHA256_ID_LENGTH - 1]),
            ("git-sha256", vec![0xbb; GIT_SHA256_ID_LENGTH + 1]),
            ("perforce-cl", vec![]),
            ("perforce-cl", vec![1; MAX_EXTERNAL_ID_VALUE_LEN + 1]),
            ("actor-sub", vec![]),
            ("actor-sub", vec![b'a'; MAX_ACTOR_EXTERNAL_ID_LEN + 1]),
            ("actor-sub", b"   ".to_vec()),
            ("actor-sub", b"user\nid".to_vec()),
            ("actor-sub", vec![0xff, 0xfe]),
            ("actor-uid", vec![]),
            ("actor-uid", vec![b'u'; MAX_ACTOR_EXTERNAL_ID_LEN + 1]),
            ("actor-uid", b"\t".to_vec()),
            ("actor-uid", b"uid\x00x".to_vec()),
            ("actor-uid", vec![0x80]),
            ("actor-iss", vec![]),
            ("actor-iss", vec![b'i'; MAX_ACTOR_EXTERNAL_ID_LEN + 1]),
            ("actor-other", vec![1; MAX_EXTERNAL_ID_VALUE_LEN + 1]),
        ] {
            let mut map = HashMap::new();
            map.insert(bad_key.to_string(), bad_val);
            assert!(
                validate_external_ids(&map).is_err(),
                "expected invalid external_ids key={bad_key:?} to be rejected"
            );
        }

        let mut too_many = HashMap::new();
        for i in 0..=MAX_EXTERNAL_IDS {
            too_many.insert(format!("k{i}"), vec![1]);
        }
        assert!(
            validate_external_ids(&too_many).is_err(),
            "17 external_ids entries must be rejected"
        );
    }
}
