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

//! Authenticating the metadata this process attaches to statuses for itself.
//!
//! # Invariants
//! The local-failure marker and the client hint are HMAC-SHA256 tags under a 32-byte key
//! drawn from the operating system's random number generator once per process. A status from
//! a server, or from another process such as jj-server-daemon, cannot carry a valid tag, so it
//! can never pass as local. Tags are compared in constant time. If the generator fails, this
//! process signs nothing and accepts nothing: markers are then simply absent.

use std::sync::OnceLock;

use hmac::{Hmac, KeyInit as _, Mac as _};
use sha2::Sha256;

fn key() -> Option<&'static [u8; 32]> {
    static KEY: OnceLock<Option<[u8; 32]>> = OnceLock::new();
    KEY.get_or_init(|| {
        let mut key = [0u8; 32];
        getrandom::fill(&mut key).ok().map(|()| key)
    })
    .as_ref()
}

/// HMAC-SHA256 under `key` over `label`, a zero byte, and `value`.
fn mac(key: &[u8; 32], label: &str, value: &str) -> Hmac<Sha256> {
    let mut mac = Hmac::<Sha256>::new_from_slice(key).expect("HMAC accepts a key of any length");
    mac.update(label.as_bytes());
    mac.update(&[0]);
    mac.update(value.as_bytes());
    mac
}

/// The hex tag for `value` under `label`, or `None` when this process has no key.
pub(crate) fn sign(label: &str, value: &str) -> Option<String> {
    let tag = mac(key()?, label, value).finalize().into_bytes();
    Some(tag.iter().map(|b| format!("{b:02x}")).collect())
}

/// Whether `tag` is this process's tag for `value` under `label`.
pub(crate) fn verify(label: &str, value: &str, tag: &str) -> bool {
    let Some(key) = key() else {
        return false;
    };
    let Some(presented) = decode_hex(tag) else {
        return false;
    };
    // Compared in constant time.
    mac(key, label, value).verify_slice(&presented).is_ok()
}

fn decode_hex(tag: &str) -> Option<[u8; 32]> {
    let bytes = tag.as_bytes();
    if bytes.len() != 64 {
        return None;
    }
    let mut out = [0u8; 32];
    let (pairs, _) = bytes.as_chunks::<2>();
    for (i, pair) in pairs.iter().enumerate() {
        let hi = (pair[0] as char).to_digit(16)?;
        let lo = (pair[1] as char).to_digit(16)?;
        out[i] = (hi * 16 + lo) as u8;
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The tag is HMAC-SHA256 of `label`, a zero byte, and `value` (RFC 4231 test case 2's
    /// key and output, with its message split at a zero byte the label ends with). A key shorter
    /// than the block is zero-padded by HMAC, so the 4-byte key in a 32-byte slot is the same.
    #[test]
    fn tags_are_hmac_sha256_of_label_and_value() {
        let mut key = [0u8; 32];
        key[..4].copy_from_slice(b"Jefe");
        let mut joined = Hmac::<Sha256>::new_from_slice(&key).unwrap();
        joined.update(b"label\0value");
        assert_eq!(
            mac(&key, "label", "value").finalize().into_bytes(),
            joined.finalize().into_bytes()
        );
        let mut rfc = Hmac::<Sha256>::new_from_slice(&key).unwrap();
        rfc.update(b"what do ya want for nothing?");
        let hex: String = rfc
            .finalize()
            .into_bytes()
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        assert_eq!(
            hex,
            "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
        );
    }

    #[test]
    fn tags_verify_only_for_the_same_label_and_value() {
        let tag = sign("marker", "plaintext").unwrap();
        assert!(verify("marker", "plaintext", &tag));
        assert!(!verify("marker", "conflict", &tag));
        assert!(!verify("hint", "plaintext", &tag));
        let mut flipped = tag.clone().into_bytes();
        flipped[63] = if flipped[63] == b'0' { b'1' } else { b'0' };
        assert!(!verify(
            "marker",
            "plaintext",
            std::str::from_utf8(&flipped).unwrap()
        ));
        assert!(!verify("marker", "plaintext", &tag[..62]));
        assert!(!verify("marker", "plaintext", ""));
    }
}
