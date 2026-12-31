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

//! Google ID tokens: classification by audience, and admission of users and service accounts.
//!
//! # Authority and Crash-Safety Ordering
//! Google is a public issuer: anyone with a Google account can mint a token for a shared
//! audience. So a token is classified by the audience it matched, using verified claims only,
//! and a token that fits no class yields no identity, just a typed "not admissible" result.
//! A Workspace user needs `email_verified` (boolean `true` or the string `"true"`), an email and
//! a hosted domain (`hd`); `azp`, when present, must equal `aud`, and `aud` must be one string.
//! Domain membership is decided by `hd` only, never by the email's suffix. A service account
//! needs its own audiences (never a gcloud client ID, never shared with users), a verified
//! `*.gserviceaccount.com` email (`format=full`), no `hd`, and `azp` equal to `sub`. Admission
//! then needs an explicit domain, email or subject; there is no `any` rule for a public issuer.
//!
//! # Cross-Process and RPC Boundaries
//! The JWKS endpoint is pinned and has no production override; tests build the authenticator
//! in process with a test JWKS. The identity records the canonical `https://` issuer and the
//! stable numeric `sub`; the email feeds admission and the Git author, never the subject.
//! Users and service accounts draw `sub` from Google's one numeric ID space, so the principal
//! (issuer and `sub`) needs no class.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use serde_json::Value;

use super::oidc::OidcClaims;
use super::{Authenticated, CallerIdentity, CallerKind, NotAdmitted, ServerRole, VerifyError};

/// Exact Google `iss` values; the first is canonical.
pub(super) const GOOGLE_ISSUERS: [&str; 2] = ["https://accounts.google.com", "accounts.google.com"];

/// Google's signing keys. Pinned: no discovery, no production override.
pub(super) const GOOGLE_JWKS_URI: &str = "https://www.googleapis.com/oauth2/v3/certs";

/// The message for a validly signed Google token that is not a Workspace user's.
pub(super) const NOT_A_WORKSPACE_USER: &str = "this Google token is not for a Workspace user; it \
     is probably a service account or a personal account. Run `gcloud auth login` with your \
     work account.";

/// Hosted domains that can never appear as `hd`, so a rule naming one is a mistake.
const CONSUMER_DOMAINS: [&str; 2] = ["gmail.com", "googlemail.com"];

/// The message for a validly signed token under a service-account audience that carries no
/// verified service-account email.
pub(super) const NOT_A_SERVICE_ACCOUNT: &str = "this Google token is not a service account \
     token with an email. On a VM, run `gcloud auth print-identity-token --audiences=<audience> \
     --token-format=full`, or ask the metadata server with format=full. Elsewhere, run `gcloud \
     auth print-identity-token --audiences=<audience> --include-email \
     --impersonate-service-account=<account>`.";

/// Domain suffix of every Google service-account email.
const SERVICE_ACCOUNT_EMAIL_SUFFIX: &str = ".gserviceaccount.com";

/// The message for a validly signed token under a service-account audience that is not a
/// service account's: a user-shaped token, or an unverified or non-service-account email.
pub(super) const NOT_A_SERVICE_ACCOUNT_TOKEN: &str = "this Google token is not a service \
     account's; this audience is for service accounts only.";

/// Suffix of OAuth client IDs, which are user audiences and never service-account audiences.
pub(super) const OAUTH_CLIENT_AUDIENCE_SUFFIX: &str = ".apps.googleusercontent.com";

/// The audiences of each Google token class. Lists never overlap.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct GoogleClasses {
    pub(super) user_audiences: Vec<String>,
    pub(super) service_account_audiences: Vec<String>,
}

impl GoogleClasses {
    /// Refuses overlapping classes, and OAuth client IDs as service-account audiences.
    pub(super) fn new(
        user_audiences: Vec<String>,
        service_account_audiences: Vec<String>,
    ) -> Result<Self, String> {
        for aud in &service_account_audiences {
            if aud
                .to_ascii_lowercase()
                .ends_with(OAUTH_CLIENT_AUDIENCE_SUFFIX)
            {
                return Err(format!(
                    "service-account audience {aud:?} is an OAuth client ID; use a private \
                     audience such as the server's URL"
                ));
            }
            if user_audiences.contains(aud) {
                return Err(format!(
                    "audience {aud:?} is listed for both users and service accounts"
                ));
            }
        }
        Ok(Self {
            user_audiences,
            service_account_audiences,
        })
    }

    pub(super) fn all_audiences(&self) -> Vec<String> {
        let mut all = self.user_audiences.clone();
        all.extend(self.service_account_audiences.iter().cloned());
        all
    }
}

fn claim_str(value: Option<&Value>) -> Option<&str> {
    value.and_then(Value::as_str)
}

pub(super) fn email_verified(value: Option<&Value>) -> bool {
    match value {
        Some(Value::Bool(verified)) => *verified,
        Some(Value::String(verified)) => verified == "true",
        _ => false,
    }
}

/// Lower-cases a signed claim that reaches messages and commits, after the same length,
/// whitespace and control-character checks as `sub`.
fn checked_text(value: &str, field: &str) -> Result<String, VerifyError> {
    super::validate_identity_text(value, field)
        .map(|text| text.to_ascii_lowercase())
        .map_err(VerifyError::InvalidCredential)
}

/// Whether `domain` is a plain DNS name: lower-case labels of letters, digits and inner hyphens,
/// at least two of them, with no empty label.
fn is_dns_name(domain: &str) -> bool {
    let labels: Vec<&str> = domain.split('.').collect();
    labels.len() >= 2
        && labels.iter().all(|label| {
            !label.is_empty()
                && label.len() <= 63
                && !label.starts_with('-')
                && !label.ends_with('-')
                && label
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        })
}

/// The token's hosted domain for the audit log, or `None` when it has none or an unusable one.
pub(super) fn hosted_domain(claims: &OidcClaims) -> Option<String> {
    claim_str(claims.hd.as_ref())
        .filter(|hd| !hd.is_empty())
        .and_then(|hd| checked_text(hd, "hd").ok())
}

/// Classifies a token whose signature, issuer, audience and expiry already verified.
pub(super) fn classify_google(
    claims: &OidcClaims,
    classes: &GoogleClasses,
    issuer: &Arc<str>,
    subject: String,
) -> Result<Authenticated, VerifyError> {
    let Some(Value::String(aud)) = &claims.aud else {
        return Err(VerifyError::InvalidCredential(
            "Google token aud must be a single string".to_string(),
        ));
    };
    // Only a verified email is ever used.
    let email = email_verified(claims.email_verified.as_ref())
        .then(|| claim_str(claims.email.as_ref()))
        .flatten()
        .filter(|email| email.contains('@'))
        .map(|email| checked_text(email, "email"))
        .transpose()?;
    if classes.service_account_audiences.contains(aud) {
        return classify_service_account(claims, aud, email, issuer, subject);
    }
    if !classes.user_audiences.contains(aud) {
        return Err(VerifyError::InvalidCredential(
            "Google token audience matches no configured class".to_string(),
        ));
    }
    let hosted_domain = claim_str(claims.hd.as_ref())
        .filter(|hd| !hd.is_empty())
        .map(|hd| checked_text(hd, "hd"))
        .transpose()?;
    let (Some(email), Some(hosted_domain)) = (email, hosted_domain) else {
        // A personal account (no `hd`) or a VM service account's default token (no verified
        // email) under the user audience: signed by Google, but nothing to admit.
        return Err(VerifyError::NotAdmissible(NOT_A_WORKSPACE_USER.to_string()));
    };
    if let Some(azp) = claims.azp.as_ref()
        && azp.as_str() != Some(aud.as_str())
    {
        // A validly signed token for another client fits no class: not admissible, since a
        // fresh token from the same client would fail the same way.
        return Err(VerifyError::NotAdmissible(format!(
            "this Google token was issued to another client: its authorized party (azp) is not \
             the audience {aud}; get the token with `gcloud auth print-identity-token`."
        )));
    }
    Ok(Authenticated {
        kind: CallerKind::OidcUser,
        issuer: Some(Arc::clone(issuer)),
        subject,
        audience: Some(Arc::from(aud.as_str())),
        email: Some(email),
        hosted_domain: Some(hosted_domain),
        actor_uid: None,
        actor_name: None,
        atespace: None,
        is_worker_for_actor: false,
    })
}

fn classify_service_account(
    claims: &OidcClaims,
    aud: &str,
    email: Option<String>,
    issuer: &Arc<str>,
    subject: String,
) -> Result<Authenticated, VerifyError> {
    let email = email.filter(|email| {
        email.split_once('@').is_some_and(|(local, domain)| {
            !local.is_empty() && domain.ends_with(SERVICE_ACCOUNT_EMAIL_SUFFIX)
        })
    });
    let has_hd = claims.hd.as_ref().is_some_and(|hd| !hd.is_null());
    if claims.email.is_none() && !has_hd {
        // No `format=full` email: the caller can fix the request.
        return Err(VerifyError::NotAdmissible(
            NOT_A_SERVICE_ACCOUNT.to_string(),
        ));
    }
    let (Some(email), false) = (email, has_hd) else {
        // A user's token, or an email that is unverified or not a service account's.
        return Err(VerifyError::NotAdmissible(
            NOT_A_SERVICE_ACCOUNT_TOKEN.to_string(),
        ));
    };
    // A service account's own token names itself, by unique ID, as the authorized party: on
    // the metadata server and with impersonation, with or without --audiences.
    if claim_str(claims.azp.as_ref()) != Some(subject.as_str()) {
        // Validly signed but fits no class: not admissible, as for a user token whose azp is
        // another client.
        return Err(VerifyError::NotAdmissible(
            "this Google service-account token does not name the account itself (azp = its \
             unique ID) as the authorized party; get it from the metadata server or with \
             `gcloud auth print-identity-token --impersonate-service-account`."
                .to_string(),
        ));
    }
    Ok(Authenticated {
        kind: CallerKind::OidcServiceAccount,
        issuer: Some(Arc::clone(issuer)),
        subject,
        audience: Some(Arc::from(aud)),
        email: Some(email),
        hosted_domain: None,
        actor_uid: None,
        actor_name: None,
        atespace: None,
        is_worker_for_actor: false,
    })
}

/// Admission rules for Google service accounts: members by email or numeric unique ID (`sub`),
/// admins by unique ID only.
///
/// A deleted service account's email can be reused by a new account with a new unique ID, so
/// email rules trust whoever may create service accounts in that project. That is accepted for
/// membership, never for the admin role or project creation: unique IDs are never reused. The
/// config loader refuses `create_projects` beside email rules.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct GoogleServiceAccountRules {
    pub(crate) emails: BTreeSet<String>,
    pub(crate) subjects: BTreeSet<String>,
    pub(crate) admin_subjects: BTreeSet<String>,
    pub(crate) project_creator_subjects: BTreeSet<String>,
    pub(crate) create_projects: bool,
}

impl GoogleServiceAccountRules {
    /// Names the rule that admitted `identity`, for the admission log, in the precedence of
    /// [`Self::admit`]: admin subject, then subject, then email.
    pub(super) fn matched_rule(&self, identity: &CallerIdentity) -> Cow<'static, str> {
        Cow::Borrowed(if self.admin_subjects.contains(identity.subject()) {
            "google.service_accounts.admin_subjects"
        } else if self.subjects.contains(identity.subject()) {
            "google.service_accounts.subjects"
        } else {
            "google.service_accounts.emails"
        })
    }

    /// Names the rule that lets a member create projects; see [`Self::admit`].
    pub(super) fn create_rule(&self, identity: &CallerIdentity) -> Option<Cow<'static, str>> {
        let subject = identity.subject();
        if self.project_creator_subjects.contains(subject) {
            Some("google.service_accounts.project_creator_subjects".into())
        } else if self.create_projects && self.subjects.contains(subject) {
            Some("google.service_accounts.create_projects".into())
        } else {
            None
        }
    }

    /// Admits a classified service account, or says why not.
    pub(super) fn admit(
        &self,
        authenticated: Authenticated,
    ) -> Result<(Authenticated, ServerRole, bool), NotAdmitted> {
        let Some(email) = authenticated.email.as_deref() else {
            return Err(NotAdmitted {
                message: NOT_A_SERVICE_ACCOUNT.to_string(),
            });
        };
        let is_admin = self.admin_subjects.contains(&authenticated.subject);
        if !(is_admin
            || self.emails.contains(email)
            || self.subjects.contains(&authenticated.subject))
        {
            return Err(NotAdmitted {
                message: format!(
                    "{email} is signed in but is not allowed on this server; ask the operator."
                ),
            });
        }
        let role = if is_admin {
            ServerRole::Admin
        } else {
            ServerRole::Member
        };
        // The section-wide grant covers accounts admitted by unique ID only, never one admitted
        // by an email that a new account may have re-created.
        let create = is_admin
            || (self.create_projects && self.subjects.contains(&authenticated.subject))
            || self
                .project_creator_subjects
                .contains(&authenticated.subject);
        Ok((authenticated, role, create))
    }
}

/// Validates service-account emails: lower-cased, ending in `.gserviceaccount.com`.
pub(super) fn service_account_email_set(
    field: &str,
    entries: &[String],
) -> Result<BTreeSet<String>, String> {
    let set = email_set(field, entries)?;
    if let Some(bad) = set.iter().find(|email| {
        !email
            .split_once('@')
            .is_some_and(|(_, domain)| domain.ends_with(SERVICE_ACCOUNT_EMAIL_SUFFIX))
    }) {
        return Err(format!(
            "{field} entry {bad:?} is not a service-account email (*{SERVICE_ACCOUNT_EMAIL_SUFFIX})"
        ));
    }
    Ok(set)
}

/// Validates service-account unique IDs: the decimal `sub` Google issues.
pub(super) fn subject_set(field: &str, entries: &[String]) -> Result<BTreeSet<String>, String> {
    let mut set = BTreeSet::new();
    for entry in entries {
        // Google unique IDs are decimal with no leading zero (21 digits today); anything else
        // could never match and would silently admit no one.
        if entry.is_empty()
            || entry.len() > 32
            || entry.starts_with('0')
            || !entry.bytes().all(|b| b.is_ascii_digit())
        {
            return Err(format!(
                "{field} entry {entry:?} must be a numeric service-account unique ID"
            ));
        }
        if !set.insert(entry.clone()) {
            return Err(format!("{field} lists {entry:?} twice"));
        }
    }
    Ok(set)
}

/// Admission rules for Google Workspace users.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct GoogleUserRules {
    /// Admitted hosted domains, compared with `hd` only.
    pub(crate) domains: BTreeSet<String>,
    pub(crate) emails: BTreeSet<String>,
    pub(crate) admin_emails: BTreeSet<String>,
    pub(crate) creator_domains: BTreeSet<String>,
    pub(crate) creator_emails: BTreeSet<String>,
    /// For selectors from a `rules` entry, the entry's index, so the admission log names the
    /// rule when rules overlap. A selector belongs to one rule only.
    pub(crate) domain_rule: BTreeMap<String, usize>,
    pub(crate) email_rule: BTreeMap<String, usize>,
}

impl GoogleUserRules {
    /// Names the rule that admitted `identity`, for the admission log, in the precedence of
    /// [`Self::admit`]: admin email, then email, then domain; a selector from a `rules` entry
    /// is named with its index (`google.users.rules[1].emails`).
    pub(super) fn matched_rule(&self, identity: &CallerIdentity) -> Cow<'static, str> {
        let email = identity.email().unwrap_or_default();
        if self.admin_emails.contains(email) {
            Cow::Borrowed("google.users.admin_emails")
        } else if self.emails.contains(email) {
            match self.email_rule.get(email) {
                Some(index) => Cow::Owned(format!("google.users.rules[{index}].emails")),
                None => Cow::Borrowed("google.users.emails"),
            }
        } else {
            match identity
                .hosted_domain()
                .and_then(|domain| self.domain_rule.get(domain))
            {
                Some(index) => Cow::Owned(format!("google.users.rules[{index}].domains")),
                None => Cow::Borrowed("google.users.domains"),
            }
        }
    }

    /// Names the rule that lets a member create projects; see [`Self::admit`].
    pub(super) fn create_rule(&self, identity: &CallerIdentity) -> Option<Cow<'static, str>> {
        let named = |index: Option<&usize>, kind: &str| match index {
            Some(index) => Cow::Owned(format!("google.users.rules[{index}].{kind}")),
            None => Cow::Owned(format!("google.users.{kind}")),
        };
        let email = identity.email()?;
        let domain = identity.hosted_domain()?;
        if self.creator_emails.contains(email) {
            Some(named(self.email_rule.get(email), "emails"))
        } else if self.creator_domains.contains(domain) {
            Some(named(self.domain_rule.get(domain), "domains"))
        } else {
            None
        }
    }

    /// Admits a classified Workspace user, or says why not.
    pub(super) fn admit(
        &self,
        authenticated: Authenticated,
    ) -> Result<(Authenticated, ServerRole, bool), NotAdmitted> {
        let (Some(email), Some(hd)) = (
            authenticated.email.as_deref(),
            authenticated.hosted_domain.as_deref(),
        ) else {
            return Err(NotAdmitted {
                message: NOT_A_WORKSPACE_USER.to_string(),
            });
        };
        let is_admin = self.admin_emails.contains(email);
        if !(is_admin || self.emails.contains(email) || self.domains.contains(hd)) {
            return Err(NotAdmitted {
                message: format!(
                    "{email} is signed in but is not allowed on this server; ask the operator."
                ),
            });
        }
        let role = if is_admin {
            ServerRole::Admin
        } else {
            ServerRole::Member
        };
        let create =
            is_admin || self.creator_domains.contains(hd) || self.creator_emails.contains(email);
        Ok((authenticated, role, create))
    }
}

/// Validates and lower-cases a list of domains.
pub(super) fn domain_set(field: &str, entries: &[String]) -> Result<BTreeSet<String>, String> {
    let mut set = BTreeSet::new();
    for entry in entries {
        let domain = entry.to_ascii_lowercase();
        if !is_dns_name(&domain) {
            return Err(format!(
                "{field} entry {entry:?} must be a domain such as example.com"
            ));
        }
        if CONSUMER_DOMAINS.contains(&domain.as_str()) {
            return Err(format!(
                "{field} entry {entry:?} can never be a Workspace hosted domain"
            ));
        }
        if !set.insert(domain) {
            return Err(format!("{field} lists {entry:?} twice"));
        }
    }
    Ok(set)
}

/// Validates and lower-cases a list of emails.
pub(super) fn email_set(field: &str, entries: &[String]) -> Result<BTreeSet<String>, String> {
    let mut set = BTreeSet::new();
    for entry in entries {
        let email = entry.to_ascii_lowercase();
        // Exactly one `@`, a non-empty local part and a DNS-name domain; anything else could
        // never match a token and would silently admit no one.
        let valid = email.split_once('@').is_some_and(|(local, domain)| {
            !local.is_empty() && !local.contains('@') && is_dns_name(domain)
        });
        if !valid
            || email.contains('*')
            || email.chars().any(|c| c.is_whitespace() || c.is_control())
        {
            return Err(format!(
                "{field} entry {entry:?} must be an email such as alice@example.com"
            ));
        }
        // A consumer account carries no `hd`, so the user class refuses it before any rule is
        // read: an email rule in a consumer domain could never admit anyone.
        if email
            .split_once('@')
            .is_some_and(|(_, domain)| CONSUMER_DOMAINS.contains(&domain))
        {
            return Err(format!(
                "{field} entry {entry:?} is a consumer Google account, which never has a \
                 Workspace hosted domain (hd) and so can never be admitted"
            ));
        }
        if !set.insert(email) {
            return Err(format!("{field} lists {entry:?} twice"));
        }
    }
    Ok(set)
}

/// [`domain_set`] for user rules: a service account's token carries no `hd`, so the user class
/// refuses it before any rule is read.
pub(super) fn user_domain_set(field: &str, entries: &[String]) -> Result<BTreeSet<String>, String> {
    let set = domain_set(field, entries)?;
    match set.iter().find(|domain| is_service_account_domain(domain)) {
        Some(bad) => Err(names_a_service_account(field, bad)),
        None => Ok(set),
    }
}

/// [`email_set`] for user rules; see [`user_domain_set`].
pub(super) fn user_email_set(field: &str, entries: &[String]) -> Result<BTreeSet<String>, String> {
    let set = email_set(field, entries)?;
    let bad = set.iter().find(|email| {
        email
            .split_once('@')
            .is_some_and(|(_, domain)| is_service_account_domain(domain))
    });
    match bad {
        Some(bad) => Err(names_a_service_account(field, bad)),
        None => Ok(set),
    }
}

fn is_service_account_domain(domain: &str) -> bool {
    domain.ends_with(SERVICE_ACCOUNT_EMAIL_SUFFIX)
        || domain == SERVICE_ACCOUNT_EMAIL_SUFFIX.trim_start_matches('.')
}

fn names_a_service_account(field: &str, entry: &str) -> String {
    format!(
        "{field} entry {entry:?} names a service account, which is never admitted as a user; list \
         it in [google.service_accounts]"
    )
}

/// The Git author for a caller with a verified email.
pub(crate) fn git_author_from_email(identity: &CallerIdentity) -> Option<(String, String)> {
    let email = identity.email()?;
    let local = email.split('@').next().filter(|l| !l.is_empty())?;
    Some((local.to_string(), email.to_string()))
}

#[cfg(test)]
mod tests {
    use std::time::{SystemTime, UNIX_EPOCH};

    use aws_lc_rs::encoding::AsDer as _;
    use aws_lc_rs::rsa::{KeyPair as RsaKeyPair, KeySize};
    use base64::Engine as _;
    use jsonwebtoken::jwk::{Jwk, JwkSet, PublicKeyUse};
    use jsonwebtoken::{Algorithm, EncodingKey, Header};
    use serde_json::json;

    use super::*;
    use crate::auth::oidc::OidcValidator;

    const USER_AUD: &str = "32555940559.apps.googleusercontent.com";
    const SA_AUD: &str = "https://jj.example.com";

    struct TestKey {
        encoding_key: EncodingKey,
        jwk: Jwk,
    }

    impl TestKey {
        fn generate(kid: &str) -> Self {
            let _ = jsonwebtoken::crypto::aws_lc::DEFAULT_PROVIDER.install_default();
            let kp = RsaKeyPair::generate(KeySize::Rsa2048).expect("RSA-2048 generation");
            let der = kp.as_der().expect("PKCS#8 DER export");
            let b64 = base64::engine::general_purpose::STANDARD.encode(der.as_ref());
            let mut pem = String::from("-----BEGIN PRIVATE KEY-----\n");
            for chunk in b64.as_bytes().chunks(64) {
                pem.push_str(std::str::from_utf8(chunk).unwrap());
                pem.push('\n');
            }
            pem.push_str("-----END PRIVATE KEY-----\n");
            let encoding_key = EncodingKey::from_rsa_pem(pem.as_bytes()).expect("EncodingKey");
            let mut jwk = Jwk::from_encoding_key(&encoding_key, Algorithm::RS256).expect("JWK");
            jwk.common.key_id = Some(kid.to_string());
            jwk.common.public_key_use = Some(PublicKeyUse::Signature);
            Self { encoding_key, jwk }
        }

        fn sign(&self, claims: &serde_json::Value) -> String {
            let mut header = Header::new(Algorithm::RS256);
            header.kid = self.jwk.common.key_id.clone();
            jsonwebtoken::encode(&header, claims, &self.encoding_key).expect("sign")
        }
    }

    /// Serves `jwks` on loopback, standing in for Google's pinned endpoint.
    async fn serve_jwks(jwks: JwkSet) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let app = axum::Router::new().route(
            "/oauth2/v3/certs",
            axum::routing::get(move || {
                let jwks = jwks.clone();
                async move { axum::Json(jwks) }
            }),
        );
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        format!("http://{addr}/oauth2/v3/certs")
    }

    async fn google(key: &TestKey) -> OidcValidator {
        let uri = serve_jwks(JwkSet {
            keys: vec![key.jwk.clone()],
        })
        .await;
        OidcValidator::google_for_test(classes(), uri)
    }

    fn classes() -> GoogleClasses {
        GoogleClasses::new(vec![USER_AUD.to_string()], vec![SA_AUD.to_string()]).unwrap()
    }

    fn now() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs()
    }

    /// The claims of a real gcloud user token, as observed.
    fn user_claims() -> serde_json::Value {
        json!({
            "iss": "https://accounts.google.com",
            "aud": USER_AUD,
            "azp": USER_AUD,
            "sub": "112233445566778899001",
            "email": "Alice@Example.com",
            "email_verified": true,
            "hd": "example.com",
            "at_hash": "x",
            "iat": now(),
            "exp": now() + 3600,
        })
    }

    fn with(
        mut claims: serde_json::Value,
        key: &str,
        value: serde_json::Value,
    ) -> serde_json::Value {
        if value.is_null() {
            claims.as_object_mut().unwrap().remove(key);
        } else {
            claims[key] = value;
        }
        claims
    }

    #[tokio::test]
    async fn workspace_user_tokens_classify_with_verified_email_and_hosted_domain() {
        let key = TestKey::generate("k1");
        let validator = google(&key).await;
        let verified = validator
            .verify_detailed(&key.sign(&user_claims()))
            .await
            .expect("a Workspace user token verifies");
        let a = verified.authenticated;
        assert_eq!(a.kind, CallerKind::OidcUser);
        assert_eq!(a.issuer.as_deref(), Some("https://accounts.google.com"));
        assert_eq!(a.subject, "112233445566778899001");
        assert_eq!(a.audience.as_deref(), Some(USER_AUD));
        assert_eq!(a.email.as_deref(), Some("alice@example.com"));
        assert_eq!(a.hosted_domain.as_deref(), Some("example.com"));

        // The scheme-less issuer spelling and the string "true" are accepted.
        let alias = with(user_claims(), "iss", json!("accounts.google.com"));
        let alias = with(alias, "email_verified", json!("true"));
        let a = validator
            .verify_detailed(&key.sign(&alias))
            .await
            .unwrap()
            .authenticated;
        assert_eq!(a.issuer.as_deref(), Some("https://accounts.google.com"));
        // `azp` is optional.
        let no_azp = with(user_claims(), "azp", serde_json::Value::Null);
        assert!(validator.verify_detailed(&key.sign(&no_azp)).await.is_ok());
    }

    #[tokio::test]
    async fn tokens_that_fit_no_class_are_not_admissible_and_build_no_identity() {
        let key = TestKey::generate("k1");
        let validator = google(&key).await;
        let not_admissible = |res: Result<_, VerifyError>| match res {
            Err(VerifyError::NotAdmissible(message)) => message,
            Err(other) => panic!("expected not admissible, got {:?}", other.into_message()),
            Ok(_) => panic!("expected not admissible, got an identity"),
        };
        // A VM service account's default token under the user audience, exactly as gcloud
        // returns it on a VM with no user login: azp = sub (numeric), no email, no hd.
        let vm_sa = json!({
            "iss": "https://accounts.google.com",
            "aud": USER_AUD,
            "azp": "109876543210987654321",
            "sub": "109876543210987654321",
            "iat": now(),
            "exp": now() + 3600,
        });
        let message = not_admissible(validator.verify_detailed(&key.sign(&vm_sa)).await);
        assert_eq!(message, NOT_A_WORKSPACE_USER);
        assert!(message.contains("gcloud auth login"));
        // A personal account has no `hd`.
        let personal = with(user_claims(), "hd", serde_json::Value::Null);
        let personal = with(personal, "email", json!("alice@gmail.com"));
        not_admissible(validator.verify_detailed(&key.sign(&personal)).await);
        // An unverified or missing email is never used.
        for verified in [
            json!(false),
            json!("false"),
            json!("TRUE"),
            json!(1),
            serde_json::Value::Null,
        ] {
            let claims = with(user_claims(), "email_verified", verified.clone());
            not_admissible(validator.verify_detailed(&key.sign(&claims)).await);
        }
        let no_email = with(user_claims(), "email", serde_json::Value::Null);
        not_admissible(validator.verify_detailed(&key.sign(&no_email)).await);
        let empty_hd = with(user_claims(), "hd", json!(""));
        not_admissible(validator.verify_detailed(&key.sign(&empty_hd)).await);
    }

    #[tokio::test]
    async fn an_impersonated_service_account_under_the_user_audience_is_not_admissible() {
        let key = TestKey::generate("k1");
        let validator = google(&key).await;
        // `gcloud auth print-identity-token --impersonate-service-account X --include-email`
        // without --audiences, as observed: the gcloud client ID as aud, azp = sub, the service
        // account's verified email, no hd. Never a Workspace user.
        let impersonated = json!({
            "iss": "https://accounts.google.com",
            "aud": USER_AUD,
            "azp": "109876543210987654321",
            "sub": "109876543210987654321",
            "email": "ci@proj.iam.gserviceaccount.com",
            "email_verified": true,
            "iat": now(),
            "exp": now() + 3600,
        });
        match validator.verify_detailed(&key.sign(&impersonated)).await {
            Err(VerifyError::NotAdmissible(message)) => assert_eq!(message, NOT_A_WORKSPACE_USER),
            Err(other) => panic!("expected not admissible, got {:?}", other.into_message()),
            Ok(_) => panic!("an impersonated service account must not be a Workspace user"),
        }
    }

    #[tokio::test]
    async fn email_and_hosted_domain_pass_the_identity_text_checks() {
        let key = TestKey::generate("k1");
        let validator = google(&key).await;
        for (claim, value) in [("email", "alice\n@example.com"), ("hd", "example.com\u{7}")] {
            let claims = with(user_claims(), claim, json!(value));
            assert!(
                matches!(
                    validator.verify_detailed(&key.sign(&claims)).await,
                    Err(VerifyError::InvalidCredential(_))
                ),
                "{claim} = {value:?}"
            );
        }
    }

    #[tokio::test]
    async fn malformed_google_tokens_are_invalid() {
        let key = TestKey::generate("k1");
        let validator = google(&key).await;
        let invalid = |claims: serde_json::Value| {
            let token = key.sign(&claims);
            let validator = &validator;
            async move {
                matches!(
                    validator.verify_detailed(&token).await,
                    Err(VerifyError::InvalidCredential(_))
                )
            }
        };
        assert!(invalid(with(user_claims(), "aud", json!([USER_AUD]))).await);
        assert!(
            invalid(with(
                user_claims(),
                "aud",
                json!("other.apps.googleusercontent.com")
            ))
            .await
        );
        assert!(
            invalid(with(
                user_claims(),
                "iss",
                json!("https://accounts.google.com/")
            ))
            .await
        );
        assert!(
            invalid(with(
                user_claims(),
                "iss",
                json!("http://accounts.google.com")
            ))
            .await
        );
    }

    /// A registry with the Google authenticator for Workspace users and nothing else.
    fn google_registry(validator: OidcValidator) -> crate::auth::registry::AuthenticatorRegistry {
        crate::auth::registry::AuthenticatorRegistry::new(
            (
                crate::auth::BearerAuthInterceptor::default(),
                crate::auth::Admission::Static {
                    role: ServerRole::Member,
                },
            ),
            vec![(
                crate::auth::registry::JwtAuthenticator::Oidc(validator),
                crate::auth::Admission::Google {
                    users: Some(rules()),
                    service_accounts: None,
                },
            )],
            None,
        )
        .unwrap()
    }

    #[tokio::test]
    async fn a_user_token_issued_to_another_client_is_not_admitted() {
        let key = TestKey::generate("k1");
        let other_client = with(user_claims(), "azp", json!("other-client"));
        match google(&key)
            .await
            .verify_detailed(&key.sign(&other_client))
            .await
        {
            Err(VerifyError::NotAdmissible(message)) => {
                assert!(message.contains("(azp)"), "{message}");
                assert!(message.contains(USER_AUD), "{message}");
            }
            other => panic!("expected not admissible, got {other:?}"),
        }
        let registry = google_registry(google(&key).await);
        let err = registry
            .authenticate(&key.sign(&other_client))
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::PermissionDenied);
        assert_eq!(
            err.metadata()
                .get(jj_server_common::AUTH_REASON_HEADER)
                .and_then(|v| v.to_str().ok()),
            Some(jj_server_common::AUTH_REASON_NOT_ADMITTED)
        );
    }

    #[test]
    fn a_refused_user_is_logged_with_the_hosted_domain() {
        // A user in a secondary domain: the address looks admitted, its `hd` is not.
        let admission = crate::auth::Admission::Google {
            users: Some(rules()),
            service_accounts: None,
        };
        let name = format!("alice-{}@example.com", uuid::Uuid::new_v4());
        let logs = crate::auth::admission::tests::capture_audit(|| {
            admission
                .admit_and_log(user(&name, Some("other.example")))
                .unwrap_err();
        });
        assert!(
            logs.contains("caller_hosted_domain=Some(\"other.example\")"),
            "{logs}"
        );
    }

    #[tokio::test]
    async fn clock_skew_of_up_to_a_minute_is_tolerated_on_exp_and_nbf() {
        assert_eq!(crate::auth::oidc::JWT_CLOCK_LEEWAY_SECS, 60);
        let key = TestKey::generate("k1");
        let validator = google(&key).await;
        let verify = |claims: serde_json::Value| {
            let token = key.sign(&claims);
            let validator = &validator;
            async move { validator.verify_detailed(&token).await }
        };
        let just_expired = with(user_claims(), "exp", json!(now() - 50));
        assert!(verify(just_expired).await.is_ok());
        let expired = with(user_claims(), "exp", json!(now() - 70));
        assert!(matches!(
            verify(expired).await,
            Err(VerifyError::Expired(_))
        ));
        let nearly_valid = with(user_claims(), "nbf", json!(now() + 50));
        assert!(verify(nearly_valid).await.is_ok());
        let not_yet_valid = with(user_claims(), "nbf", json!(now() + 70));
        assert!(matches!(
            verify(not_yet_valid).await,
            Err(VerifyError::InvalidCredential(_))
        ));
    }

    /// Startup fetches Google's keys like any issuer's, and the server is not ready before.
    #[tokio::test]
    async fn the_server_is_not_ready_before_google_keys_are_fetched() {
        let key = TestKey::generate("k1");
        let registry = google_registry(google(&key).await);
        assert_eq!(
            registry.issuers_without_keys().await,
            ["https://accounts.google.com"]
        );
        registry
            .fetch_issuer_keys(std::time::Duration::from_millis(20))
            .await;
        assert!(registry.issuers_without_keys().await.is_empty());
    }

    /// Google signs with RS256 only, so a set of other keys counts as a failed fetch.
    #[tokio::test]
    async fn a_google_key_set_without_an_rs256_key_is_a_failed_fetch() {
        let (_key, ec) = crate::auth::tests::es256_key("k1");
        let validator =
            OidcValidator::google_for_test(classes(), serve_jwks(JwkSet { keys: vec![ec] }).await);
        let err = validator.prefetch_keys().await.unwrap_err();
        assert!(err.contains("no usable signing key"), "{err}");
        assert!(!validator.has_fetched_keys().await);
    }

    #[tokio::test]
    async fn an_unreachable_google_jwks_is_unavailable_and_admits_no_one() {
        let key = TestKey::generate("k1");
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);
        let validator = OidcValidator::google_for_test(
            GoogleClasses {
                user_audiences: vec![USER_AUD.to_string()],
                service_account_audiences: Vec::new(),
            },
            format!("http://{addr}/oauth2/v3/certs"),
        );
        let token = key.sign(&user_claims());
        assert!(matches!(
            validator.verify_detailed(&token).await,
            Err(VerifyError::Backend(_))
        ));
        let err = google_registry(validator)
            .authenticate(&token)
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::Unavailable);
    }

    #[tokio::test]
    async fn stale_google_keys_are_used_only_within_the_bound_and_counted() {
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::time::Duration;

        let key = TestKey::generate("k1");
        let (ttl, max_stale) = google(&key).await.jwks_bounds_for_test();
        assert_eq!(ttl, Duration::from_secs(15 * 60));
        assert_eq!(max_stale, Duration::from_secs(60 * 60));

        let outage = Arc::new(AtomicBool::new(false));
        let jwks = JwkSet {
            keys: vec![key.jwk.clone()],
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let down = Arc::clone(&outage);
        let app = axum::Router::new().route(
            "/oauth2/v3/certs",
            axum::routing::get(move || {
                let jwks = jwks.clone();
                let down = down.load(Ordering::SeqCst);
                async move {
                    if down {
                        Err(axum::http::StatusCode::SERVICE_UNAVAILABLE)
                    } else {
                        Ok(axum::Json(jwks))
                    }
                }
            }),
        );
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let validator = OidcValidator::google_for_test(
            GoogleClasses {
                user_audiences: vec![USER_AUD.to_string()],
                service_account_audiences: Vec::new(),
            },
            format!("http://{addr}/oauth2/v3/certs"),
        )
        .with_jwks_timing_for_test(Duration::from_millis(50), Duration::from_secs(60))
        .with_jwks_max_stale_age(Duration::from_millis(400));
        let token = key.sign(&user_claims());
        assert!(validator.verify_detailed(&token).await.is_ok());

        tokio::time::sleep(Duration::from_millis(80)).await;
        outage.store(true, Ordering::SeqCst);
        let counted = crate::metrics::JWKS_STALE_KEYS_SERVED.get();
        // The failed refresh, then the cooldown after it, both serve the cached keys.
        assert!(validator.verify_detailed(&token).await.is_ok());
        assert!(validator.verify_detailed(&token).await.is_ok());
        assert!(crate::metrics::JWKS_STALE_KEYS_SERVED.get() >= counted + 2);

        tokio::time::sleep(Duration::from_millis(400)).await;
        assert!(matches!(
            validator.verify_detailed(&token).await,
            Err(VerifyError::Backend(_))
        ));
    }

    #[tokio::test]
    async fn tokens_that_fit_no_class_are_logged_as_not_admitted() {
        use std::sync::Mutex;

        #[derive(Clone, Default)]
        struct Buffer(Arc<Mutex<Vec<u8>>>);
        impl std::io::Write for Buffer {
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(buf);
                Ok(buf.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let buffer = Buffer::default();
        let writer = buffer.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .with_env_filter("audit=info")
            .finish();
        let _guard = tracing::subscriber::set_default(subscriber);

        let key = TestKey::generate("k1");
        // A subject no other test uses, since the log repeats a decision only after a while.
        let subject = format!("{}", uuid::Uuid::new_v4().as_u128() % 10u128.pow(21));
        let vm_sa = with(user_claims(), "sub", json!(subject));
        let vm_sa = with(vm_sa, "hd", serde_json::Value::Null);
        let token = key.sign(&vm_sa);
        assert!(matches!(
            google(&key).await.verify_detailed(&token).await,
            Err(VerifyError::NotAdmissible(_))
        ));
        let logs = String::from_utf8(buffer.0.lock().unwrap().clone()).unwrap();
        let line = logs
            .lines()
            .find(|line| line.contains("event=\"not_admitted\""))
            .unwrap_or_else(|| panic!("no admission line:\n{logs}"));
        for field in [
            "caller_kind=\"unclassified\"".to_string(),
            format!("caller_subject={subject}"),
            "caller_email=Some(\"Alice@Example.com\")".to_string(),
            "caller_issuer=Some(\"https://accounts.google.com\")".to_string(),
        ] {
            assert!(line.contains(&field), "{field} missing: {line}");
        }
        assert!(!logs.contains(&token), "the credential is never logged");

        // A token of another client: its hosted domain is logged, since the token has one.
        let subject = format!("{}", uuid::Uuid::new_v4().as_u128() % 10u128.pow(21));
        let other_client = with(user_claims(), "sub", json!(subject));
        let other_client = with(other_client, "azp", json!("other-client"));
        google(&key)
            .await
            .verify_detailed(&key.sign(&other_client))
            .await
            .unwrap_err();
        let logs = String::from_utf8(buffer.0.lock().unwrap().clone()).unwrap();
        let line = logs
            .lines()
            .find(|line| line.contains(&format!("caller_subject={subject}")))
            .unwrap_or_else(|| panic!("no admission line for the other client:\n{logs}"));
        assert!(
            line.contains("caller_hosted_domain=Some(\"example.com\")"),
            "{line}"
        );

        // An email that Google did not verify is left out of the audit record.
        let subject = format!("{}", uuid::Uuid::new_v4().as_u128() % 10u128.pow(21));
        let unverified = with(user_claims(), "sub", json!(subject));
        let unverified = with(unverified, "email_verified", json!(false));
        let unverified = with(unverified, "email", json!("mallory@example.com"));
        assert!(matches!(
            google(&key)
                .await
                .verify_detailed(&key.sign(&unverified))
                .await,
            Err(VerifyError::NotAdmissible(_))
        ));
        let logs = String::from_utf8(buffer.0.lock().unwrap().clone()).unwrap();
        let line = logs
            .lines()
            .find(|line| line.contains(&format!("caller_subject={subject}")))
            .unwrap_or_else(|| panic!("no admission line for the unverified email:\n{logs}"));
        assert!(line.contains("caller_email=None"), "{line}");
        assert!(!logs.contains("mallory@example.com"), "{logs}");
    }

    #[test]
    fn the_admission_log_names_the_google_rule_that_admitted() {
        let admission = crate::auth::Admission::Google {
            users: Some(rules()),
            service_accounts: Some(sa_rules()),
        };
        for (email, sub, rule) in [
            (
                "ci@proj.iam.gserviceaccount.com",
                "100000000000000000009",
                "google.service_accounts.admin_subjects",
            ),
            (
                "other@proj.iam.gserviceaccount.com",
                "100000000000000000001",
                "google.service_accounts.subjects",
            ),
            (
                "ci@proj.iam.gserviceaccount.com",
                "109876543210987654321",
                "google.service_accounts.emails",
            ),
        ] {
            let identity = admission.admit(sa(email, sub)).unwrap();
            assert_eq!(admission.matched_rule(&identity), rule, "{sub}");
        }
        for (email, hd, rule) in [
            (
                "lead@example.com",
                "example.com",
                "google.users.admin_emails",
            ),
            (
                "contractor@partner.example",
                "partner.example",
                "google.users.emails",
            ),
            ("alice@example.com", "example.com", "google.users.domains"),
        ] {
            let identity = admission.admit(user(email, Some(hd))).unwrap();
            assert_eq!(admission.matched_rule(&identity), rule, "{email}");
        }
    }

    #[test]
    fn google_callers_are_stamped_with_the_issuer() {
        let admission = crate::auth::Admission::Google {
            users: Some(rules()),
            service_accounts: Some(sa_rules()),
        };
        let google = |mut caller: Authenticated| {
            caller.issuer = Some(GOOGLE_ISSUERS[0].into());
            caller.audience = Some("aud".into());
            caller
        };
        let user = admission
            .admit(google(user("alice@example.com", Some("example.com"))))
            .unwrap();
        assert_eq!(user.issuer_to_stamp().as_deref(), Some(GOOGLE_ISSUERS[0]));
        let account = google(sa(
            "ci@proj.iam.gserviceaccount.com",
            "100000000000000000001",
        ));
        let account = admission.admit(account).unwrap();
        assert_eq!(
            account.issuer_to_stamp().as_deref(),
            Some(GOOGLE_ISSUERS[0])
        );
    }

    #[test]
    fn consumer_accounts_are_refused_in_email_rules() {
        for entry in ["bob@gmail.com", "Bob@GoogleMail.com"] {
            for field in ["emails", "admin_emails"] {
                let err = email_set(field, &[entry.to_string()]).unwrap_err();
                assert!(err.contains("consumer Google account"), "{err}");
                assert!(err.contains(field), "{err}");
            }
        }
        assert!(email_set("emails", &["bob@gmail.example".to_string()]).is_ok());
    }

    #[tokio::test]
    async fn expired_is_reported_only_after_the_signature_verifies() {
        let key = TestKey::generate("k1");
        let validator = google(&key).await;
        let expired = with(user_claims(), "exp", json!(now() - 3600));
        let res = validator.verify_detailed(&key.sign(&expired)).await;
        assert!(matches!(res, Err(VerifyError::Expired(_))));
        // A genuinely signed, expired token for another audience is not "merely stale".
        let other_aud = with(
            expired.clone(),
            "aud",
            json!("other.apps.googleusercontent.com"),
        );
        let res = validator.verify_detailed(&key.sign(&other_aud)).await;
        assert!(matches!(res, Err(VerifyError::InvalidCredential(_))));
        // The same expired claims signed by another key with the trusted kid: the forged token
        // gets the generic result, never "expired".
        let forger = TestKey::generate("k1");
        let res = validator.verify_detailed(&forger.sign(&expired)).await;
        assert!(matches!(res, Err(VerifyError::InvalidCredential(_))));
    }

    #[tokio::test]
    async fn only_rs256_is_accepted_even_from_a_published_key() {
        use aws_lc_rs::rand::SystemRandom;
        use aws_lc_rs::signature::{ECDSA_P256_SHA256_FIXED_SIGNING, EcdsaKeyPair};
        let _ = jsonwebtoken::crypto::aws_lc::DEFAULT_PROVIDER.install_default();
        let pkcs8 =
            EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_FIXED_SIGNING, &SystemRandom::new())
                .unwrap();
        let encoding_key = EncodingKey::from_ec_der(pkcs8.as_ref());
        let mut jwk = Jwk::from_encoding_key(&encoding_key, Algorithm::ES256).unwrap();
        jwk.common.key_id = Some("ec".to_string());
        let uri = serve_jwks(JwkSet { keys: vec![jwk] }).await;
        let validator = OidcValidator::google_for_test(classes(), uri);
        let mut header = Header::new(Algorithm::ES256);
        header.kid = Some("ec".to_string());
        let token = jsonwebtoken::encode(&header, &user_claims(), &encoding_key).unwrap();
        assert!(matches!(
            validator.verify_detailed(&token).await,
            Err(VerifyError::InvalidCredential(_))
        ));
    }

    /// Sends one call with `token` through `layer`. Returns the identity the service saw, or the
    /// gRPC status and the reason header of the refusal.
    async fn call(
        layer: &crate::auth::ServerAuthLayer,
        token: &str,
    ) -> Result<CallerIdentity, (String, Option<String>)> {
        use tower::{Layer as _, ServiceExt as _};
        let seen = Arc::new(std::sync::Mutex::new(None));
        let inner = {
            let seen = Arc::clone(&seen);
            tower::service_fn(move |req: http::Request<tonic::body::BoxBody>| {
                *seen.lock().unwrap() = req.extensions().get::<CallerIdentity>().cloned();
                async move { Ok::<_, std::convert::Infallible>(tonic::Status::ok("").into_http()) }
            })
        };
        let request = http::Request::builder()
            .uri("/jj_server.v1.Workspaces/ReadTree")
            .header("content-type", "application/grpc")
            .header("authorization", format!("Bearer {token}"))
            .body(tonic::body::empty_body())
            .unwrap();
        let response = layer.clone().layer(inner).oneshot(request).await.unwrap();
        let header = |name: &str| {
            let value = response.headers().get(name)?;
            Some(value.to_str().unwrap().to_string())
        };
        match seen.lock().unwrap().take() {
            Some(identity) => Ok(identity),
            None => Err((
                header("grpc-status").expect("a refusal has a status"),
                header(jj_server_common::AUTH_REASON_HEADER),
            )),
        }
    }

    /// Joins the two halves the other tests check apart: what a configuration file says, and what
    /// a signed token gets.
    #[tokio::test]
    async fn a_config_file_admits_only_the_users_it_names() {
        let key = TestKey::generate("k1");
        let jwks_uri = serve_jwks(JwkSet {
            keys: vec![key.jwk.clone()],
        })
        .await;
        let config = crate::auth::AuthConfigFile::parse(&format!(
            r#"
            [google.users]
            audiences = ["{USER_AUD}"]
            domains = ["example.com"]
            emails = ["contractor@partner.example"]
            admin_emails = ["lead@example.com"]
            "#
        ))
        .unwrap();
        let layer = crate::auth::ServerAuthLayer::from_config_file_with_google_keys(
            config,
            Arc::new(crate::auth::CommitTokenAuthority::disabled()),
            &jwks_uri,
        )
        .unwrap();
        let user = |sub: &str, email: &str, hd: &str| {
            let claims = with(user_claims(), "sub", json!(sub));
            let claims = with(claims, "email", json!(email));
            key.sign(&with(claims, "hd", json!(hd)))
        };

        for (sub, email, hd, role, may_create) in [
            ("1", "alice@example.com", "example.com", "member", false),
            (
                "2",
                "contractor@partner.example",
                "partner.example",
                "member",
                false,
            ),
            ("3", "lead@example.com", "example.com", "admin", true),
        ] {
            let identity = call(&layer, &user(sub, email, hd)).await.expect(email);
            assert_eq!(identity.kind(), CallerKind::OidcUser, "{email}");
            assert_eq!(identity.subject(), sub, "{email}");
            assert_eq!(identity.audit_role().to_string(), role, "{email}");
            assert_eq!(identity.may_create_projects(), may_create, "{email}");
        }
        let not_admitted = Err((
            "7".to_string(),
            Some(jj_server_common::AUTH_REASON_NOT_ADMITTED.to_string()),
        ));
        for (email, hd) in [
            // A listed domain in the address only.
            ("alice@example.com", "other.example"),
            ("mallory@other.example", "other.example"),
            ("someone-else@partner.example", "partner.example"),
        ] {
            let outcome = call(&layer, &user("4", email, hd)).await;
            assert_eq!(outcome.map(|_| ()), not_admitted, "{email} {hd}");
        }
    }

    /// With both sections in one file, each audience admits its own kind of account only.
    #[tokio::test]
    async fn a_config_file_keeps_users_and_service_accounts_apart() {
        let key = TestKey::generate("k1");
        let jwks_uri = serve_jwks(JwkSet {
            keys: vec![key.jwk.clone()],
        })
        .await;
        let config = crate::auth::AuthConfigFile::parse(&format!(
            r#"
            [google.users]
            audiences = ["{USER_AUD}"]
            domains = ["example.com"]

            [google.service_accounts]
            audiences = ["{SA_AUD}"]
            subjects = ["109876543210987654321"]
            admin_subjects = ["109876543210987654322"]
            "#
        ))
        .unwrap();
        let layer = crate::auth::ServerAuthLayer::from_config_file_with_google_keys(
            config,
            Arc::new(crate::auth::CommitTokenAuthority::disabled()),
            &jwks_uri,
        )
        .unwrap();
        let account = |id: &str| with(with(sa_claims(), "sub", json!(id)), "azp", json!(id));

        let user = call(&layer, &key.sign(&user_claims())).await.unwrap();
        assert_eq!(user.kind(), CallerKind::OidcUser);
        assert_eq!(user.audit_role().to_string(), "member");
        for (id, role) in [
            ("109876543210987654321", "member"),
            ("109876543210987654322", "admin"),
        ] {
            let identity = call(&layer, &key.sign(&account(id))).await.expect(id);
            assert_eq!(identity.kind(), CallerKind::OidcServiceAccount, "{id}");
            assert_eq!(identity.audit_role().to_string(), role, "{id}");
        }

        let not_admitted = Err((
            "7".to_string(),
            Some(jj_server_common::AUTH_REASON_NOT_ADMITTED.to_string()),
        ));
        for (what, claims) in [
            (
                "an unlisted user",
                with(user_claims(), "hd", json!("other.example")),
            ),
            ("an unlisted account", account("109876543210987654323")),
            (
                "a user under the service-account audience",
                with(
                    with(user_claims(), "aud", json!(SA_AUD)),
                    "azp",
                    json!(SA_AUD),
                ),
            ),
            (
                "a listed account under the user audience",
                with(account("109876543210987654321"), "aud", json!(USER_AUD)),
            ),
        ] {
            let outcome = call(&layer, &key.sign(&claims)).await;
            assert_eq!(outcome.map(|_| ()), not_admitted, "{what}");
        }
    }

    #[test]
    fn a_refusal_reason_is_logged_escaped() {
        // A line separator and a C1 control, which some log viewers act on.
        let logs = crate::auth::admission::tests::capture_audit(|| {
            crate::auth::admission::log_not_admitted(
                Some(CallerKind::OidcUser),
                None,
                &uuid::Uuid::new_v4().to_string(),
                None,
                None,
                "eve\u{2028}\u{9b}31m@example.com is not allowed",
            );
        });
        assert!(
            logs.contains(r#"reason="eve\u{2028}\u{9b}31m@example.com is not allowed""#),
            "{logs}"
        );
    }

    #[tokio::test]
    async fn the_auth_layer_answers_a_vm_service_account_token_with_not_admitted() {
        use tower::{Layer as _, ServiceExt as _};
        let key = TestKey::generate("k1");
        let registry = crate::auth::registry::AuthenticatorRegistry::new(
            (
                crate::auth::BearerAuthInterceptor::default(),
                crate::auth::Admission::Static {
                    role: ServerRole::Member,
                },
            ),
            vec![(
                crate::auth::registry::JwtAuthenticator::Oidc(google(&key).await),
                crate::auth::Admission::Google {
                    users: Some(rules()),
                    service_accounts: None,
                },
            )],
            None,
        )
        .unwrap();
        let layer = crate::auth::ServerAuthLayer::from_registry_for_test(registry);
        let reached = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let inner = {
            let reached = std::sync::Arc::clone(&reached);
            tower::service_fn(move |_req: http::Request<tonic::body::BoxBody>| {
                reached.store(true, std::sync::atomic::Ordering::SeqCst);
                async move { Ok::<_, std::convert::Infallible>(tonic::Status::ok("").into_http()) }
            })
        };
        let vm_sa = json!({
            "iss": "https://accounts.google.com",
            "aud": USER_AUD,
            "azp": "109876543210987654321",
            "sub": "109876543210987654321",
            "iat": now(),
            "exp": now() + 3600,
        });
        let request = http::Request::builder()
            .uri("/jj_server.v1.Workspaces/ReadTree")
            .header("content-type", "application/grpc")
            .header("authorization", format!("Bearer {}", key.sign(&vm_sa)))
            .body(tonic::body::empty_body())
            .unwrap();
        let response = layer.layer(inner).oneshot(request).await.unwrap();
        let headers = response.headers();
        assert_eq!(headers.get("grpc-status").unwrap(), "7");
        assert_eq!(
            headers.get(jj_server_common::AUTH_REASON_HEADER).unwrap(),
            jj_server_common::AUTH_REASON_NOT_ADMITTED
        );
        assert!(headers.get(jj_server_common::CALLER_KEY_HEADER).is_none());
        assert!(!reached.load(std::sync::atomic::Ordering::SeqCst));
    }

    /// A VM service account's token requested with `format=full`, as observed.
    fn sa_claims() -> serde_json::Value {
        json!({
            "iss": "https://accounts.google.com",
            "aud": SA_AUD,
            "azp": "109876543210987654321",
            "sub": "109876543210987654321",
            "email": "CI@proj.iam.gserviceaccount.com",
            "email_verified": true,
            "google": { "compute_engine": { "project_id": "proj", "zone": "z" } },
            "iat": now(),
            "exp": now() + 3600,
        })
    }

    #[tokio::test]
    async fn service_account_tokens_classify_under_their_own_audience() {
        let key = TestKey::generate("k1");
        let validator = google(&key).await;
        let a = validator
            .verify_detailed(&key.sign(&sa_claims()))
            .await
            .expect("a format=full service-account token verifies")
            .authenticated;
        assert_eq!(a.kind, CallerKind::OidcServiceAccount);
        assert_eq!(a.subject, "109876543210987654321");
        assert_eq!(a.audience.as_deref(), Some(SA_AUD));
        assert_eq!(a.email.as_deref(), Some("ci@proj.iam.gserviceaccount.com"));
        assert_eq!(a.hosted_domain, None);
        let legacy_domain = with(
            sa_claims(),
            "email",
            json!("p@developer.gserviceaccount.com"),
        );
        assert!(
            validator
                .verify_detailed(&key.sign(&legacy_domain))
                .await
                .is_ok()
        );
    }

    #[tokio::test]
    async fn service_account_audience_needs_a_verified_service_account_email_and_no_hd() {
        let key = TestKey::generate("k1");
        let validator = google(&key).await;
        let not_admissible = |res: Result<_, VerifyError>| match res {
            Err(VerifyError::NotAdmissible(message)) => message,
            Err(other) => panic!("expected not admissible, got {:?}", other.into_message()),
            Ok(_) => panic!("expected not admissible, got an identity"),
        };
        // Without format=full there is no email: classification fails, without a crash.
        let no_email = with(sa_claims(), "email", serde_json::Value::Null);
        let no_email = with(no_email, "email_verified", serde_json::Value::Null);
        let message = not_admissible(validator.verify_detailed(&key.sign(&no_email)).await);
        assert_eq!(message, NOT_A_SERVICE_ACCOUNT);
        let user_shaped = with(sa_claims(), "hd", json!("example.com"));
        let message = not_admissible(validator.verify_detailed(&key.sign(&user_shaped)).await);
        assert_eq!(message, NOT_A_SERVICE_ACCOUNT_TOKEN);
        for (claim, value) in [
            ("email_verified", json!(false)),
            ("email", json!("alice@example.com")),
            ("email", json!("x@gserviceaccount.com.evil.example")),
            ("email", json!("@proj.iam.gserviceaccount.com")),
            ("hd", json!("example.com")),
        ] {
            let claims = with(sa_claims(), claim, value.clone());
            not_admissible(validator.verify_detailed(&key.sign(&claims)).await);
        }
        // A service account's token names itself, by unique ID, as the authorized party; its
        // own email as azp is refused too.
        for azp in [
            json!("ci@proj.iam.gserviceaccount.com"),
            json!(USER_AUD),
            json!(SA_AUD),
            json!("100000000000000000001"),
            serde_json::Value::Null,
        ] {
            let claims = with(sa_claims(), "azp", azp);
            not_admissible(validator.verify_detailed(&key.sign(&claims)).await);
        }
    }

    #[test]
    fn audience_classes_never_overlap_and_oauth_clients_are_user_audiences() {
        assert!(GoogleClasses::new(vec![USER_AUD.into()], vec![SA_AUD.into()]).is_ok());
        let err = GoogleClasses::new(vec![], vec![USER_AUD.into()]).unwrap_err();
        assert!(err.contains("OAuth client ID"), "{err}");
        let err = GoogleClasses::new(vec![SA_AUD.into()], vec![SA_AUD.into()]).unwrap_err();
        assert!(err.contains("both users and service accounts"), "{err}");
    }

    fn sa_rules() -> GoogleServiceAccountRules {
        GoogleServiceAccountRules {
            emails: service_account_email_set("e", &["ci@proj.iam.gserviceaccount.com".into()])
                .unwrap(),
            subjects: subject_set("s", &["100000000000000000001".into()]).unwrap(),
            admin_subjects: subject_set("as", &["100000000000000000009".into()]).unwrap(),
            ..Default::default()
        }
    }

    fn sa(email: &str, sub: &str) -> Authenticated {
        let mut a = Authenticated::bare(CallerKind::OidcServiceAccount, sub);
        a.email = Some(email.to_string());
        a
    }

    #[test]
    fn service_accounts_are_admitted_by_email_or_unique_id_and_admins_by_unique_id_only() {
        let rules = sa_rules();
        let (_, role, create) = rules
            .admit(sa(
                "ci@proj.iam.gserviceaccount.com",
                "109876543210987654321",
            ))
            .unwrap();
        assert_eq!((role, create), (ServerRole::Member, false));
        let (_, role, create) = rules
            .admit(sa(
                "recreated-elsewhere@proj.iam.gserviceaccount.com",
                "100000000000000000001",
            ))
            .unwrap();
        assert_eq!((role, create), (ServerRole::Member, false));
        // The admin is named by unique ID: whatever its email, and a recreated account with
        // the admin's email and a new unique ID is not an admin.
        let (_, role, create) = rules
            .admit(sa(
                "ops@proj.iam.gserviceaccount.com",
                "100000000000000000009",
            ))
            .unwrap();
        assert_eq!((role, create), (ServerRole::Admin, true));
        let recreated = GoogleServiceAccountRules {
            emails: service_account_email_set("e", &["ops@proj.iam.gserviceaccount.com".into()])
                .unwrap(),
            ..sa_rules()
        };
        let (_, role, create) = recreated
            .admit(sa(
                "ops@proj.iam.gserviceaccount.com",
                "100000000000000000077",
            ))
            .unwrap();
        assert_eq!((role, create), (ServerRole::Member, false));
        assert!(subject_set("s", &["0109876543210987654321".into()]).is_err());
        assert!(subject_set("s", &["1".repeat(33)]).is_err());
        let err = rules
            .admit(sa("other@proj.iam.gserviceaccount.com", "2"))
            .unwrap_err();
        assert!(
            err.message
                .contains("other@proj.iam.gserviceaccount.com is signed in")
        );
    }

    #[test]
    fn a_section_creation_grant_never_reaches_an_account_admitted_by_email() {
        let rules = GoogleServiceAccountRules {
            create_projects: true,
            ..sa_rules()
        };
        // Admitted by email only: a re-created account with that email must not create.
        let (_, role, create) = rules
            .admit(sa(
                "ci@proj.iam.gserviceaccount.com",
                "109876543210987654321",
            ))
            .unwrap();
        assert_eq!((role, create), (ServerRole::Member, false));
        // Admitted by unique ID: the grant applies.
        let (_, role, create) = rules
            .admit(sa(
                "ci@proj.iam.gserviceaccount.com",
                "100000000000000000001",
            ))
            .unwrap();
        assert_eq!((role, create), (ServerRole::Member, true));
    }

    #[test]
    fn a_service_account_named_as_creator_creates_projects() {
        let admission = crate::auth::Admission::Google {
            users: None,
            service_accounts: Some(GoogleServiceAccountRules {
                project_creator_subjects: BTreeSet::from(["100000000000000000001".to_string()]),
                ..sa_rules()
            }),
        };
        let identity = admission
            .admit(sa(
                "x@proj.iam.gserviceaccount.com",
                "100000000000000000001",
            ))
            .unwrap();
        assert!(identity.may_create_projects());
        assert_eq!(
            admission.create_rule(&identity).as_deref(),
            Some("google.service_accounts.project_creator_subjects")
        );
    }

    #[test]
    fn a_service_account_only_configuration_admits_service_accounts_and_no_users() {
        let admission = crate::auth::Admission::Google {
            users: None,
            service_accounts: Some(sa_rules()),
        };
        let identity = admission
            .admit(sa(
                "ci@proj.iam.gserviceaccount.com",
                "109876543210987654321",
            ))
            .unwrap();
        assert_eq!(identity.kind(), CallerKind::OidcServiceAccount);
        assert!(
            admission
                .admit(user("alice@example.com", Some("example.com")))
                .is_err()
        );
    }

    fn rules() -> GoogleUserRules {
        GoogleUserRules {
            domains: domain_set("d", &["example.com".to_string()]).unwrap(),
            emails: email_set("e", &["contractor@partner.example".to_string()]).unwrap(),
            admin_emails: email_set("a", &["Lead@Example.com".to_string()]).unwrap(),
            ..Default::default()
        }
    }

    fn user(email: &str, hd: Option<&str>) -> Authenticated {
        let mut a = Authenticated::bare(CallerKind::OidcUser, "112233445566778899001");
        a.email = Some(email.to_string());
        a.hosted_domain = hd.map(str::to_string);
        a
    }

    #[test]
    fn domain_membership_is_decided_by_hd_only() {
        let rules = rules();
        assert!(
            rules
                .admit(user("alice@example.com", Some("example.com")))
                .is_ok()
        );
        // An email in the allowed domain with another or no `hd` is denied.
        let err = rules
            .admit(user("alice@example.com", Some("other.example")))
            .unwrap_err();
        assert!(
            err.message
                .starts_with("alice@example.com is signed in but is not allowed"),
            "{err:?}"
        );
        assert!(rules.admit(user("alice@example.com", None)).is_err());
        // A secondary domain's user is admitted by `hd`, whatever the email suffix.
        assert!(
            rules
                .admit(user("bob@secondary.example", Some("example.com")))
                .is_ok()
        );
        // Listed emails need a Workspace `hd` too, but any domain.
        assert!(
            rules
                .admit(user("contractor@partner.example", Some("partner.example")))
                .is_ok()
        );
    }

    #[test]
    fn google_roles_come_only_from_admin_emails() {
        let rules = rules();
        let (_, role, create) = rules
            .admit(user("alice@example.com", Some("example.com")))
            .unwrap();
        assert_eq!((role, create), (ServerRole::Member, false));
        let (_, role, create) = rules
            .admit(user("lead@example.com", Some("example.com")))
            .unwrap();
        assert_eq!((role, create), (ServerRole::Admin, true));
        let creators = GoogleUserRules {
            creator_domains: rules.domains.clone(),
            ..rules
        };
        let (_, role, create) = creators
            .admit(user("alice@example.com", Some("example.com")))
            .unwrap();
        assert_eq!((role, create), (ServerRole::Member, true));
    }

    #[tokio::test]
    async fn the_layer_reports_not_admissible_and_not_admitted_with_the_reason() {
        let key = TestKey::generate("k1");
        let registry = crate::auth::registry::AuthenticatorRegistry::new(
            (
                crate::auth::BearerAuthInterceptor::default(),
                crate::auth::Admission::Static {
                    role: ServerRole::Member,
                },
            ),
            vec![(
                crate::auth::registry::JwtAuthenticator::Oidc(google(&key).await),
                crate::auth::Admission::Google {
                    users: Some(rules()),
                    service_accounts: Some(sa_rules()),
                },
            )],
            None,
        )
        .unwrap();
        let reason = |status: &tonic::Status| {
            status
                .metadata()
                .get(jj_server_common::AUTH_REASON_HEADER)
                .and_then(|v| v.to_str().ok())
                .map(str::to_string)
        };
        let vm_sa = with(user_claims(), "email", serde_json::Value::Null);
        let vm_sa = with(vm_sa, "hd", serde_json::Value::Null);
        let err = registry.authenticate(&key.sign(&vm_sa)).await.unwrap_err();
        assert_eq!(err.code(), tonic::Code::PermissionDenied);
        assert_eq!(
            reason(&err).as_deref(),
            Some(jj_server_common::AUTH_REASON_NOT_ADMITTED)
        );
        assert_eq!(err.message(), NOT_A_WORKSPACE_USER);

        let outsider = with(user_claims(), "email", json!("eve@other.example"));
        let outsider = with(outsider, "hd", json!("other.example"));
        let verdict = registry.authenticate(&key.sign(&outsider)).await.unwrap();
        let err = verdict
            .admission
            .admit(verdict.verified.authenticated)
            .unwrap_err();
        assert!(err.message.contains("eve@other.example is signed in"));

        let verdict = registry
            .authenticate(&key.sign(&user_claims()))
            .await
            .unwrap();
        let identity = verdict
            .admission
            .admit(verdict.verified.authenticated)
            .unwrap();
        assert_eq!(identity.email(), Some("alice@example.com"));
        assert_eq!(
            identity.principal().map(|p| p.encode()),
            Some("p1:27:https://accounts.google.com112233445566778899001".to_string())
        );
        assert_eq!(
            crate::auth::git_author_from_email(&identity),
            Some(("alice".to_string(), "alice@example.com".to_string()))
        );

        let verdict = registry
            .authenticate(&key.sign(&sa_claims()))
            .await
            .unwrap();
        let identity = verdict
            .admission
            .admit(verdict.verified.authenticated)
            .unwrap();
        assert_eq!(identity.kind(), CallerKind::OidcServiceAccount);
        assert_eq!(
            identity.principal().map(|p| p.encode()),
            Some("p1:27:https://accounts.google.com109876543210987654321".to_string())
        );
        assert_eq!(
            crate::auth::git_author_from_email(&identity),
            Some((
                "ci".to_string(),
                "ci@proj.iam.gserviceaccount.com".to_string()
            ))
        );
        let other_azp = with(sa_claims(), "azp", json!("100000000000000000001"));
        let err = registry
            .authenticate(&key.sign(&other_azp))
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::PermissionDenied);
        assert_eq!(
            reason(&err).as_deref(),
            Some(jj_server_common::AUTH_REASON_NOT_ADMITTED)
        );
        let no_email = with(sa_claims(), "email", serde_json::Value::Null);
        let err = registry
            .authenticate(&key.sign(&no_email))
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::PermissionDenied);
        assert_eq!(
            reason(&err).as_deref(),
            Some(jj_server_common::AUTH_REASON_NOT_ADMITTED)
        );
        assert_eq!(err.message(), NOT_A_SERVICE_ACCOUNT);

        let expired = with(user_claims(), "exp", json!(now() - 3600));
        let err = registry
            .authenticate(&key.sign(&expired))
            .await
            .unwrap_err();
        assert_eq!(err.code(), tonic::Code::Unauthenticated);
        assert_eq!(err.message(), "bearer token expired");
    }
}
