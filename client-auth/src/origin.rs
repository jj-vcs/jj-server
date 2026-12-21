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

//! The one server-origin normaliser for every client: jj-server-lib, jj-server-thin and
//! jj-server-daemon.
//!
//! # Invariants
//! Every credential decision, every dial, every channel-pool key and every
//! `x-jj-server-upstream` value uses [`Origin::as_str`], so the origin a credential is bound
//! to is the origin that is dialled. The raw URL from a repository is never dialled.
//!
//! Parsing uses `http::Uri`, the parser tonic's `Endpoint` dials with, and then refuses every
//! spelling that a resolver or a later parser could read differently: userinfo, backslashes,
//! fragments, queries, paths, numeric host spellings that are not a canonical dotted quad
//! (`127.1`, `0x7f.1`, `0177.0.0.1`), trailing dots, and invalid DNS labels. The canonical form
//! is `scheme://host[:port]` with a lower-case scheme and host, compressed IPv6 in brackets,
//! and the scheme's default port omitted.
//!
//! Error messages never echo the input, which may carry credentials.

use std::fmt;
use std::net::{Ipv4Addr, Ipv6Addr};

/// Why a server URL is not a valid origin. The message never contains the input.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OriginError(&'static str);

impl fmt::Display for OriginError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid server URL: {}", self.0)
    }
}

impl std::error::Error for OriginError {}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum Host {
    Dns(String),
    V4(Ipv4Addr),
    V6(Ipv6Addr),
}

/// A canonical `http` or `https` server origin.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct Origin {
    canonical: String,
    https: bool,
    host: Host,
    port: u16,
}

impl fmt::Debug for Origin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Origin").field(&self.canonical).finish()
    }
}

impl fmt::Display for Origin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.canonical)
    }
}

impl PartialOrd for Origin {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Origin {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.canonical.cmp(&other.canonical)
    }
}

impl std::str::FromStr for Origin {
    type Err = OriginError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s)
    }
}

impl Origin {
    /// Parses and canonicalises a server URL. Surrounding whitespace and a single `/` path are
    /// accepted; everything else outside `scheme://host[:port]` is refused.
    pub fn parse(raw: &str) -> Result<Self, OriginError> {
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Err(OriginError("the URL is empty"));
        }
        if trimmed
            .chars()
            .any(|c| c.is_control() || c.is_whitespace() || !c.is_ascii())
        {
            return Err(OriginError(
                "the URL contains whitespace, control or non-ASCII characters",
            ));
        }
        if trimmed.contains('\\') {
            return Err(OriginError("the URL contains a backslash"));
        }
        if trimmed.contains('@') {
            return Err(OriginError("the URL must not contain userinfo ('@')"));
        }
        if trimmed.contains('#') {
            return Err(OriginError("the URL must not contain a fragment"));
        }
        if trimmed.contains('%') {
            return Err(OriginError("the URL must not contain percent-encoding"));
        }
        let uri: http::Uri = trimmed
            .parse()
            .map_err(|_| OriginError("the URL does not parse"))?;
        let https = match uri.scheme_str() {
            Some(s) if s.eq_ignore_ascii_case("https") => true,
            Some(s) if s.eq_ignore_ascii_case("http") => false,
            Some(_) => return Err(OriginError("the scheme must be http or https")),
            None => {
                return Err(OriginError(
                    "the URL has no scheme (expected http or https)",
                ));
            }
        };
        let authority = uri.authority().ok_or(OriginError("the URL has no host"))?;
        if let Some(pq) = uri.path_and_query()
            && pq.as_str() != "/"
            && !pq.as_str().is_empty()
        {
            return Err(OriginError("the URL must not contain a path or query"));
        }
        let raw_host = authority.host();
        if raw_host.is_empty() {
            return Err(OriginError("the URL has no host"));
        }
        let rest = authority
            .as_str()
            .strip_prefix(raw_host)
            .ok_or(OriginError("the URL has a malformed authority"))?;
        let default_port = if https { 443 } else { 80 };
        let port = if rest.is_empty() {
            default_port
        } else if let Some(port_str) = rest.strip_prefix(':') {
            if port_str.is_empty() || !port_str.bytes().all(|b| b.is_ascii_digit()) {
                return Err(OriginError("the URL has an invalid port"));
            }
            let port: u16 = port_str
                .parse()
                .map_err(|_| OriginError("the URL has an out-of-range port"))?;
            if port == 0 {
                return Err(OriginError("the URL has port 0"));
            }
            port
        } else {
            return Err(OriginError("the URL has a malformed authority"));
        };
        let host = parse_host(raw_host)?;
        let host_str = match &host {
            Host::Dns(name) => name.clone(),
            Host::V4(addr) => addr.to_string(),
            Host::V6(addr) => format!("[{addr}]"),
        };
        let scheme = if https { "https" } else { "http" };
        let canonical = if port == default_port {
            format!("{scheme}://{host_str}")
        } else {
            format!("{scheme}://{host_str}:{port}")
        };
        Ok(Self {
            canonical,
            https,
            host,
            port,
        })
    }

    /// The canonical `scheme://host[:port]` string: the only string to dial, key or compare.
    pub fn as_str(&self) -> &str {
        &self.canonical
    }

    pub fn is_https(&self) -> bool {
        self.https
    }

    /// The port, with the scheme's default filled in.
    pub fn port(&self) -> u16 {
        self.port
    }

    /// The host as it appears in the canonical form (IPv6 in brackets).
    pub fn host(&self) -> &str {
        let start = self.canonical.find("://").map_or(0, |i| i + 3);
        let host_and_port = &self.canonical[start..];
        match &self.host {
            Host::V6(_) => {
                let end = host_and_port
                    .find(']')
                    .map_or(host_and_port.len(), |i| i + 1);
                &host_and_port[..end]
            }
            _ => host_and_port
                .split_once(':')
                .map_or(host_and_port, |(h, _)| h),
        }
    }

    /// A literal address in `127.0.0.0/8`, `::1`, or the name `localhost`, which
    /// [`crate::dial::connect`] dials at a literal loopback address with no lookup.
    pub fn is_loopback(&self) -> bool {
        match &self.host {
            Host::Dns(name) => crate::dial::is_localhost_name(name),
            Host::V4(addr) => addr.is_loopback(),
            Host::V6(addr) => addr.is_loopback(),
        }
    }

    /// True when a credential sent to this origin would cross the network in clear.
    pub fn is_plaintext_non_loopback(&self) -> bool {
        !self.https && !self.is_loopback()
    }
}

fn parse_host(raw_host: &str) -> Result<Host, OriginError> {
    if let Some(inner) = raw_host.strip_prefix('[') {
        let inner = inner
            .strip_suffix(']')
            .ok_or(OriginError("the URL has a malformed IPv6 host"))?;
        let addr: Ipv6Addr = inner
            .parse()
            .map_err(|_| OriginError("the URL has an invalid IPv6 host"))?;
        return Ok(Host::V6(addr));
    }
    if raw_host.contains('[') || raw_host.contains(']') {
        return Err(OriginError("the URL has a malformed host"));
    }
    let lower = raw_host.to_ascii_lowercase();
    if let Ok(addr) = lower.parse::<Ipv4Addr>() {
        return Ok(Host::V4(addr));
    }
    if lower.ends_with('.') {
        return Err(OriginError("the host must not end with '.'"));
    }
    if lower.len() > 253 {
        return Err(OriginError("the host name is too long"));
    }
    let labels: Vec<&str> = lower.split('.').collect();
    for label in &labels {
        if label.is_empty() || label.len() > 63 {
            return Err(OriginError("the host has an empty or over-long label"));
        }
        if label.starts_with('-') || label.ends_with('-') {
            return Err(OriginError("a host label starts or ends with '-'"));
        }
        if !label
            .bytes()
            // `_` is not valid in a DNS host name, but container runtimes name services
            // such as `jj_server`, and the daemon accepted it before.
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'_')
        {
            return Err(OriginError("the host contains an invalid character"));
        }
    }
    // Resolvers read `127.1`, `2130706433`, `0x7f.1` and `0177.0.0.1` as IPv4 addresses. Only
    // the canonical dotted quad (parsed above) is accepted as an address; any other spelling
    // whose last label is numeric is refused rather than treated as a name.
    // A hexadecimal label is `0x` followed by hex digits only (none counts too), as in the URL
    // standard's IPv4 parser; `0xengineering` is a name.
    let last = labels.last().copied().unwrap_or_default();
    let is_hex = last
        .strip_prefix("0x")
        .is_some_and(|digits| digits.bytes().all(|b| b.is_ascii_hexdigit()));
    if last.bytes().all(|b| b.is_ascii_digit()) || is_hex {
        return Err(OriginError(
            "the host is a numeric address that is not a canonical dotted quad",
        ));
    }
    Ok(Host::Dns(lower))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonicalises_equivalent_spellings() {
        let cases = [
            ("  HTTPS://Jj.Example.COM:443/ ", "https://jj.example.com"),
            ("http://jj.example.com:80", "http://jj.example.com"),
            ("http://127.0.0.1:50051/", "http://127.0.0.1:50051"),
            ("https://[0:0:0:0:0:0:0:1]:443/", "https://[::1]"),
            (
                "http://[2001:0DB8:0000:0000::0001]:8080/",
                "http://[2001:db8::1]:8080",
            ),
            ("http://LOCALHOST:8080", "http://localhost:8080"),
            ("https://jj.example.com:8443", "https://jj.example.com:8443"),
            // `0x` followed by more than hex digits is a name, not a hexadecimal number.
            ("https://jj.0xengineering", "https://jj.0xengineering"),
            ("http://JJ_Server:50051", "http://jj_server:50051"),
        ];
        for (raw, want) in cases {
            assert_eq!(Origin::parse(raw).unwrap().as_str(), want, "{raw}");
        }
    }

    #[test]
    fn refuses_hostile_spellings_without_echoing_them() {
        let hostile = [
            "",
            "jj.example.com",
            "ftp://jj.example.com",
            "https://user:secret@jj.example.com",
            "https://jj.example.com@evil.example",
            "https://evil.example\\@jj.example.com",
            "https://jj.example.com\\evil",
            "http://127.1:8080",
            "http://2130706433:8080",
            "http://0x7f.0.0.1:8080",
            "http://0177.0.0.1:8080",
            "http://127.0.0.1.:8080",
            "https://jj.example.com.",
            "https://jj.example.com/path",
            "https://jj.example.com/?token=secret",
            "https://jj.example.com#frag-secret",
            "https://jj.example.com:0",
            "https://jj.example.com:99999",
            "https://jj.example.com:",
            "https://jj.example.com:+1",
            "https://jj.0x",
            "https://jj.0xfF",
            "http://[::1]garbage",
            "http://[not-ipv6]:8080",
            "http://[fe80::1%25eth0]:8080",
            "https://bad!host",
            "https://-bad.example.com",
            "https://bad-.example.com",
            "https://a..b.example.com",
            "https://bad%20host",
            "https://jj ex.com",
            "https://jjé.example",
        ];
        for raw in hostile {
            let err = Origin::parse(raw).expect_err(raw);
            let msg = err.to_string();
            for needle in ["secret", "evil", "frag-", "token="] {
                assert!(!msg.contains(needle), "{raw:?} leaked {needle}: {msg}");
            }
        }
    }

    #[test]
    fn loopback_is_a_literal_address_or_localhost() {
        for raw in [
            "http://127.0.0.1:1",
            "http://127.255.0.9:1",
            "http://[::1]:1",
            "http://localhost:1",
        ] {
            assert!(Origin::parse(raw).unwrap().is_loopback(), "{raw}");
        }
        for raw in [
            "http://10.0.0.1:1",
            "http://localhost.example:1",
            "http://sub.localhost:1",
            "http://[::ffff:127.0.0.1]:1",
            "http://[::]:1",
            "http://0.0.0.0:1",
        ] {
            assert!(!Origin::parse(raw).unwrap().is_loopback(), "{raw}");
        }
    }

    #[test]
    fn host_and_port_accessors() {
        let o = Origin::parse("https://[::1]:8443").unwrap();
        assert_eq!((o.host(), o.port()), ("[::1]", 8443));
        let o = Origin::parse("http://jj.example").unwrap();
        assert_eq!((o.host(), o.port()), ("jj.example", 80));
        let o = Origin::parse("http://10.1.2.3:9").unwrap();
        assert_eq!((o.host(), o.port()), ("10.1.2.3", 9));
        assert!(o.is_plaintext_non_loopback());
    }
}
