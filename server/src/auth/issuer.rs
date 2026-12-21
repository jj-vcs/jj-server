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

//! Issuer normalisation and the public-issuer refusal list.
//!
//! # Authority and Crash-Safety Ordering
//! [`normalize_issuer`] maps an issuer spelling to one comparison form. It widens rather than
//! narrows: scheme-less spellings, case, surrounding whitespace, a trailing `/` or `.`, a
//! default port, user info, query and fragment all collapse to one form. It is the one
//! normaliser for every issuer comparison: the public-issuer check and the registry's routing of
//! a JWT to the authenticator that claims its issuer both use it. Token verification always
//! compares the exact configured issuer string, never this form.
//!
//! [`public_issuer_host`] matches hosts of multi-tenant identity providers where anyone can obtain a
//! token for a shared audience. The legacy OIDC validator has no allowlist, so it refuses every
//! issuer on these hosts, including tenant-scoped paths: a refusal that is too wide fails closed.
//!
//! The list is a denylist and cannot be complete: any identity provider can be shared, and a
//! host that serves many tenants under per-tenant paths (CI providers, for example) is only
//! sometimes public. It is a second check (invariant I4 of the authentication design), not the
//! guarantee: the legacy flag still requires a deployment-private issuer and audience, and config
//! mode admits a public issuer only through a type with explicit admission rules. Hosts are
//! compared in their normalised form ([`normalize_issuer`]: case, trailing dots, scheme, port,
//! user info, query, fragment and surrounding whitespace never matter), so a respelling cannot
//! slip past it.

/// Hosts of multi-tenant issuers that mint tokens for anyone with an account there.
const PUBLIC_ISSUER_HOSTS: &[&str] = &[
    // Google accounts, including every gcloud user token (shared audience).
    "accounts.google.com",
    // Microsoft Entra ID multi-tenant and consumer accounts.
    "login.microsoftonline.com",
    "login.windows.net",
    "sts.windows.net",
    "login.live.com",
    // Microsoft Entra ID national clouds (US government and China), multi-tenant as above.
    "login.microsoftonline.us",
    "login.chinacloudapi.cn",
    "login.partner.microsoftonline.cn",
    "sts.chinacloudapi.cn",
    // GitHub Actions: any workflow on github.com can mint a token for any audience.
    "token.actions.githubusercontent.com",
    "vstoken.actions.githubusercontent.com",
    // GitLab.com CI and accounts.
    "gitlab.com",
    // Sign in with Apple and Facebook Login.
    "appleid.apple.com",
    "facebook.com",
    "www.facebook.com",
];

/// Returns the canonical comparison form of an issuer spelling, or `None` when it has no host.
///
/// The form is `<scheme>://<host>[:<port>]<path>` with a lowercase scheme and host, the host's
/// trailing dots removed, the default port dropped, user info, query and fragment dropped, and
/// trailing `/` removed from the path. The spelling is parsed as a URL first, so the forms a URL
/// parser reads as `https://` (`https:/host`, `https:\\host`, `https:host`) keep their scheme
/// and host. A spelling that does not parse to a URL with a host (`accounts.google.com`, or
/// `host:443`, which parses as scheme `host`) is read as `https://`, matching the scheme-less
/// `accounts.google.com` that Google may put in `iss`.
pub(crate) fn normalize_issuer(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.chars().any(char::is_control) {
        return None;
    }
    let parsed = match url::Url::parse(trimmed) {
        Ok(url) if url.host().is_some() => url,
        // A spelling that names a scheme with `://` and still has no host is not an issuer.
        _ if trimmed.contains("://") => return None,
        _ => url::Url::parse(&format!("https://{trimmed}")).ok()?,
    };
    let scheme = parsed.scheme();
    let host = match parsed.host()? {
        url::Host::Domain(domain) => {
            let domain = domain.trim_end_matches('.').to_ascii_lowercase();
            if domain.is_empty() {
                return None;
            }
            domain
        }
        url::Host::Ipv4(ip) => ip.to_string(),
        url::Host::Ipv6(ip) => format!("[{ip}]"),
    };
    // `Url::port` is `None` for the scheme's default port.
    let port = parsed.port().map(|p| format!(":{p}")).unwrap_or_default();
    let path = parsed.path().trim_end_matches('/');
    Some(format!("{scheme}://{host}{port}{path}"))
}

/// Returns the normalised host of an issuer spelling.
fn issuer_host(raw: &str) -> Option<String> {
    let normalized = normalize_issuer(raw)?;
    let parsed = url::Url::parse(&normalized).ok()?;
    parsed.host_str().map(str::to_string)
}

/// Returns `true` when any spelling of `issuer` names a known public multi-tenant issuer.
#[cfg(test)]
fn is_public_issuer(issuer: &str) -> bool {
    public_issuer_host(issuer).is_some()
}

/// Returns the normalised host when any spelling of `issuer` names a known public multi-tenant
/// issuer. Error messages print this host, never the configured spelling, which may carry user
/// info.
pub(crate) fn public_issuer_host(issuer: &str) -> Option<String> {
    issuer_host(issuer).filter(|host| PUBLIC_ISSUER_HOSTS.contains(&host.as_str()))
}

#[cfg(test)]
/// Every spelling of one issuer that a token or a flag may carry.
pub(crate) fn issuer_spellings(host: &str, path: &str) -> Vec<String> {
    let upper_host = host.to_ascii_uppercase();
    let mixed_host: String = host
        .chars()
        .enumerate()
        .map(|(i, c)| {
            if i % 2 == 0 {
                c.to_ascii_uppercase()
            } else {
                c
            }
        })
        .collect();
    let mut out = Vec::new();
    for h in [host.to_string(), upper_host, mixed_host, format!("{host}.")] {
        for scheme in [
            "https://",
            "HTTPS://",
            "Https://",
            "",
            "https:/",
            "https:\\\\",
            "https:\\",
            "https:",
        ] {
            // Scheme-less spellings read as https, so `:443` is the default port there too.
            for port in ["", ":443"] {
                for suffix in ["", "/", "//"] {
                    for ws in [("", ""), (" ", ""), ("", "\t"), ("\n ", " \n")] {
                        out.push(format!("{}{scheme}{h}{port}{path}{suffix}{}", ws.0, ws.1));
                    }
                }
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalize_issuer_collapses_every_spelling_to_one_form() {
        for spelling in issuer_spellings("accounts.google.com", "") {
            assert_eq!(
                normalize_issuer(&spelling).as_deref(),
                Some("https://accounts.google.com"),
                "spelling {spelling:?}"
            );
        }
        for spelling in issuer_spellings("idp.ate-system.svc", "/tenant/A") {
            assert_eq!(
                normalize_issuer(&spelling).as_deref(),
                Some("https://idp.ate-system.svc/tenant/A"),
                "spelling {spelling:?}"
            );
        }
        // Forms a URL parser reads as `https://` keep their host instead of becoming host `https`.
        for spelling in [
            "https:/accounts.google.com",
            "https:\\\\accounts.google.com",
            "https:accounts.google.com",
            "HTTPS:/Accounts.Google.Com/",
        ] {
            assert_eq!(
                normalize_issuer(spelling).as_deref(),
                Some("https://accounts.google.com"),
                "spelling {spelling:?}"
            );
        }
        // User info, query and fragment never separate two spellings.
        assert_eq!(
            normalize_issuer("https://user:pw@accounts.google.com/?x=1#frag").as_deref(),
            Some("https://accounts.google.com")
        );
        // Path case is significant, the default port of plain http is dropped, and a
        // non-default port is kept.
        assert_eq!(
            normalize_issuer("http://127.0.0.1:80/Issuer/").as_deref(),
            Some("http://127.0.0.1/Issuer")
        );
        assert_eq!(
            normalize_issuer("https://idp.example:8443").as_deref(),
            Some("https://idp.example:8443")
        );
        assert_eq!(
            normalize_issuer("HTTPS://[::1]:443/").as_deref(),
            Some("https://[::1]")
        );
        for bad in [
            "",
            "   ",
            "https://",
            "https://./",
            "accounts.google.com\0",
            "\u{7f}",
        ] {
            assert_eq!(normalize_issuer(bad), None, "spelling {bad:?}");
        }
    }

    #[test]
    fn is_public_issuer_matches_every_spelling() {
        for host in PUBLIC_ISSUER_HOSTS {
            for spelling in issuer_spellings(host, "") {
                assert!(is_public_issuer(&spelling), "spelling {spelling:?}");
            }
            // Paths do not make a public issuer private (Microsoft puts the tenant in the path).
            for spelling in issuer_spellings(host, "/common/v2.0") {
                assert!(is_public_issuer(&spelling), "spelling {spelling:?}");
            }
            let with_userinfo = format!("https://someone@{host}");
            assert!(is_public_issuer(&with_userinfo), "{with_userinfo}");
        }
        // Both forms Google puts in `iss`, and the forms an operator might type.
        for google in [
            "accounts.google.com",
            "https://accounts.google.com",
            "https://accounts.google.com/",
            "HTTPS://ACCOUNTS.GOOGLE.COM.",
            "https://accounts.google.com:443/o/oauth2",
            "http://accounts.google.com",
        ] {
            assert!(is_public_issuer(google), "{google:?}");
        }
        // Entra ID's national clouds issue per-tenant paths on shared hosts, like the public one.
        for national in [
            "https://login.microsoftonline.us/00000000-0000-0000-0000-000000000000/v2.0",
            "https://login.chinacloudapi.cn/00000000-0000-0000-0000-000000000000/v2.0",
            "https://login.partner.microsoftonline.cn/common/v2.0",
            "https://sts.chinacloudapi.cn/00000000-0000-0000-0000-000000000000/",
        ] {
            assert!(is_public_issuer(national), "{national:?}");
        }
        for private in [
            "https://idp.ate-system.svc",
            "https://accounts.google.com.example.internal",
            "https://evil-accounts.google.com",
            "https://kubernetes.default.svc.cluster.local",
            "http://127.0.0.1:8080",
            "",
        ] {
            assert!(!is_public_issuer(private), "{private:?}");
        }
    }
}
