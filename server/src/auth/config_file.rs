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

//! Config mode: authenticators and their admission rules from one strict TOML file.
//!
//! # Authority and Crash-Safety Ordering
//! Every authenticator carries an explicit admission rule (`admit = { any = true }` or
//! `admit = { subjects = [...] }`); a missing rule, an unknown key or an empty list is a startup
//! error, and no role is implicit. The admin role comes only from `admin_subjects` (or, for
//! static tokens, an explicit `role`), and the project-creation capability only from
//! `create_projects = true` (default `false`) or a `project_creator_subjects` entry naming a
//! subject the section admits; admins always hold it. Entries that could never take effect
//! (a creator the section does not admit, an admin listed as a creator, a creator list beside
//! `create_projects = true`, a selector listed in two `[google.users]` rules, a Google
//! section-wide `create_projects = true` with no selectors of its own to cover) are startup errors,
//! and a Google service account gets creation only by unique ID, never by email. Static tokens
//! cannot sit beside a public-issuer authenticator unless `allow_alongside_public_issuers` is
//! set, and then never as admins. Configured issuers must be stampable as `actor-iss`.
//! `[google.users]` is the exception to `admit`: Google is a public issuer, so it admits only by
//! name (hosted domains matched against `hd`, and verified emails), has no `any`, and takes
//! admins only from `admin_emails`.
//!
//! # Cross-Process and RPC Boundaries
//! Config mode excludes the legacy `--auth-*` flags (checked in `main.rs`) and takes effect by
//! restart; there is no reload. Secrets stay in files the config names, never in the config.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use serde::Deserialize;

use super::google::{
    GoogleClasses, GoogleServiceAccountRules, GoogleUserRules, domain_set, email_set,
    service_account_email_set, subject_set as sa_subject_set,
};
use super::registry::{AuthenticatorRegistry, JwtAuthenticator};
use super::{
    Admission, Admit, BearerAuthInterceptor, CommitTokenAuthority, K8sTokenReviewConfig,
    K8sTokenReviewValidator, OidcAuthConfig, OidcValidator, ServerAuthLayer, ServerAuthState,
    ServerRole, is_stampable_issuer, load_tokens_from_file, scrub_tokens,
};

/// The parsed `--auth-config` file.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AuthConfigFile {
    /// Confines every OIDC actor's repository mutations to its own repositories, whichever
    /// issuer verified it. Server-wide, like the legacy flag.
    #[serde(default)]
    enforce_actor_repo_suffix: bool,
    static_tokens: Option<StaticTokensSection>,
    #[serde(default)]
    oidc: Vec<OidcSection>,
    tokenreview: Option<TokenReviewSection>,
    google: Option<GoogleSection>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct GoogleSection {
    users: Option<GoogleUsersSection>,
    service_accounts: Option<GoogleServiceAccountsSection>,
}

/// Google service accounts, with their own server-specific audiences and `format=full` tokens.
/// The audience is not a secret: any service account can mint a token for it, so only the rules
/// decide who gets in.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct GoogleServiceAccountsSection {
    audiences: Vec<String>,
    #[serde(default)]
    emails: Vec<String>,
    /// Numeric service-account unique IDs (the token's `sub`), never reused by a recreated
    /// account, unlike emails.
    #[serde(default)]
    subjects: Vec<String>,
    /// Admins by unique ID only: a recreated account reuses its email, never its unique ID.
    #[serde(default)]
    admin_subjects: Vec<String>,
    #[serde(default)]
    project_creator_subjects: Vec<String>,
    #[serde(default)]
    create_projects: bool,
}

/// Additional selectors grant membership and optionally project creation.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct UserRule {
    #[serde(default)]
    domains: Vec<String>,
    #[serde(default)]
    emails: Vec<String>,
    #[serde(default)]
    create_projects: bool,
}

/// Google Workspace users. No `admit` and no `any`: a public issuer admits only by name.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct GoogleUsersSection {
    #[serde(default)]
    rules: Vec<UserRule>,
    audiences: Vec<String>,
    #[serde(default)]
    domains: Vec<String>,
    #[serde(default)]
    emails: Vec<String>,
    #[serde(default)]
    admin_emails: Vec<String>,
    #[serde(default)]
    create_projects: bool,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct StaticTokensSection {
    token_file: PathBuf,
    role: RoleName,
    #[serde(default)]
    create_projects: bool,
    #[serde(default)]
    allow_alongside_public_issuers: bool,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
enum RoleName {
    Member,
    Admin,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
enum ClaimsName {
    /// Agent Substrate actor claims, as the legacy OIDC flags verify them.
    Actor,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct OidcSection {
    id: String,
    issuer: String,
    audience: String,
    jwks_uri: Option<String>,
    ca_cert: Option<PathBuf>,
    claims: ClaimsName,
    admit: AdmitSection,
    #[serde(default)]
    admin_subjects: Vec<String>,
    #[serde(default)]
    project_creator_subjects: Vec<String>,
    #[serde(default)]
    create_projects: bool,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct TokenReviewSection {
    url: String,
    audience: String,
    ca_cert: Option<PathBuf>,
    sa_token_file: Option<PathBuf>,
    /// The legacy flag's allowlist, refused here: `admit` replaces it (see `from_config_file`).
    allowed_service_accounts: Option<Vec<String>>,
    admit: AdmitSection,
    #[serde(default)]
    admin_subjects: Vec<String>,
    #[serde(default)]
    project_creator_subjects: Vec<String>,
    #[serde(default)]
    create_projects: bool,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct AdmitSection {
    any: Option<bool>,
    subjects: Option<Vec<String>>,
}

/// Upper bound on the `--auth-config` file. Real files are a few KiB; the bound keeps a wrong
/// path (a log, a device) from being read into memory at start-up.
const MAX_CONFIG_BYTES: u64 = 1024 * 1024;

impl AuthConfigFile {
    /// Reads and parses `path`, rejecting unknown keys.
    pub fn load(path: &Path) -> Result<Self, String> {
        let bytes =
            crate::bounded_read::read_regular_file(path, "--auth-config", MAX_CONFIG_BYTES)?;
        let raw = String::from_utf8(bytes)
            .map_err(|_| format!("--auth-config {} is not valid UTF-8", path.display()))?;
        Self::parse(&raw).map_err(|err| format!("--auth-config {}: {err}", path.display()))
    }

    /// Parses config text, rejecting unknown keys.
    pub fn parse(raw: &str) -> Result<Self, String> {
        let config: Self = toml::from_str(raw).map_err(|err| err.to_string())?;
        if config.static_tokens.is_none()
            && config.oidc.is_empty()
            && config.tokenreview.is_none()
            && config.google.is_none()
        {
            return Err("configures no authenticator".to_string());
        }
        Ok(config)
    }
}

/// Checks the static-token rule: no static tokens beside a public-issuer authenticator
/// unless explicitly allowed, and then never with the admin role.
fn check_static_token_rule(
    role: RoleName,
    allow_alongside_public_issuers: bool,
    public_issuer_configured: bool,
) -> Result<(), String> {
    if !public_issuer_configured {
        return Ok(());
    }
    if !allow_alongside_public_issuers {
        return Err(
            "[static_tokens] cannot be configured beside a public-issuer authenticator: \
                    anyone who learns a shared token bypasses per-person admission; set \
                    allow_alongside_public_issuers = true to accept that"
                .to_string(),
        );
    }
    if role == RoleName::Admin {
        return Err(
            "[static_tokens] beside a public-issuer authenticator cannot have role = \"admin\""
                .to_string(),
        );
    }
    Ok(())
}

fn subject_set(field: &str, entries: &[String]) -> Result<BTreeSet<String>, String> {
    let mut set = BTreeSet::new();
    for entry in entries {
        if entry.is_empty()
            || entry == "*"
            || entry.chars().any(|c| c.is_whitespace() || c.is_control())
        {
            return Err(format!(
                "{field} entry {entry:?} must be a non-empty subject without whitespace or '*'"
            ));
        }
        if !set.insert(entry.clone()) {
            return Err(format!("{field} lists {entry:?} twice"));
        }
    }
    Ok(set)
}

fn rule_admission(
    section: &str,
    admit: &AdmitSection,
    admin_subjects: &[String],
    project_creator_subjects: &[String],
    create_projects: bool,
    public_issuer: bool,
) -> Result<Admission, String> {
    let admit = match (admit.any, &admit.subjects) {
        (Some(true), None) => {
            if public_issuer {
                return Err(format!(
                    "{section}: admit = {{ any = true }} is refused for a public issuer"
                ));
            }
            Admit::Any
        }
        (None, Some(subjects)) if !subjects.is_empty() => {
            Admit::Subjects(subject_set(&format!("{section}.admit.subjects"), subjects)?)
        }
        _ => {
            return Err(format!(
                "{section}: admit must be exactly {{ any = true }} or {{ subjects = [...] }} \
                 with at least one subject"
            ));
        }
    };
    let admin_subjects = subject_set(&format!("{section}.admin_subjects"), admin_subjects)?;
    let creators_field = format!("{section}.project_creator_subjects");
    let project_creator_subjects = subject_set(&creators_field, project_creator_subjects)?;
    let admitted = match &admit {
        Admit::Any => None,
        Admit::Subjects(subjects) => Some((subjects, "admit.subjects")),
    };
    check_project_creators(
        &creators_field,
        &project_creator_subjects,
        admitted,
        &admin_subjects,
        create_projects,
    )?;
    Ok(Admission::Rules {
        admit,
        project_creator_subjects,
        admin_subjects,
        create_projects,
    })
}

/// Refuses `project_creator_subjects` entries that can never take effect, as every other list in
/// this file does: a subject the section does not admit by subject (`admitted`, when the
/// section names its members; `None` admits every subject), an admin (admins always create),
/// or any entry beside `create_projects = true`, which already covers every member.
fn check_project_creators(
    field: &str,
    creators: &BTreeSet<String>,
    admitted: Option<(&BTreeSet<String>, &str)>,
    admin_subjects: &BTreeSet<String>,
    create_projects: bool,
) -> Result<(), String> {
    if create_projects && !creators.is_empty() {
        return Err(format!(
            "{field} is redundant beside create_projects = true, which already lets every \
             member create projects"
        ));
    }
    for creator in creators {
        if admin_subjects.contains(creator) {
            return Err(format!(
                "{field} lists {creator:?}, which is an admin; admins always create projects"
            ));
        }
        if let Some((members, members_field)) = admitted
            && !members.contains(creator)
        {
            return Err(format!(
                "{field} lists {creator:?}, which {members_field} does not admit"
            ));
        }
    }
    Ok(())
}

fn audience_list(field: &str, entries: &[String]) -> Result<Vec<String>, String> {
    if entries.is_empty() {
        return Err(format!("{field} must list at least one audience"));
    }
    let mut seen = BTreeSet::new();
    for entry in entries {
        if entry.is_empty() || entry.chars().any(|c| c.is_whitespace() || c.is_control()) {
            return Err(format!(
                "{field} entry {entry:?} must be non-empty without whitespace"
            ));
        }
        if !seen.insert(entry.as_str()) {
            return Err(format!("{field} lists {entry:?} twice"));
        }
    }
    Ok(entries.to_vec())
}

fn google_authenticator(google: &GoogleSection) -> Result<(JwtAuthenticator, Admission), String> {
    if google.users.is_none() && google.service_accounts.is_none() {
        return Err(
            "[google] needs a [google.users] or [google.service_accounts] section".to_string(),
        );
    }
    let mut user_audiences = Vec::new();
    let users = match &google.users {
        Some(users) => {
            user_audiences = audience_list("[google.users] audiences", &users.audiences)?;
            let mut rules = GoogleUserRules {
                domains: domain_set("[google.users] domains", &users.domains)?,
                emails: email_set("[google.users] emails", &users.emails)?,
                admin_emails: email_set("[google.users] admin_emails", &users.admin_emails)?,
                ..Default::default()
            };
            // Compile the original section as one rule, then union the additional rules.
            // A broad grant on the original section must not extend to unrelated selectors.
            // With no selectors of its own it would grant creation to no one, silently.
            if users.create_projects && rules.domains.is_empty() && rules.emails.is_empty() {
                return Err(
                    "[google.users] create_projects = true covers the section's own domains and \
                     emails, and it lists none; set create_projects on a rules entry instead \
                     (admins always create projects)"
                        .to_string(),
                );
            }
            if users.create_projects {
                rules.creator_emails.clone_from(&rules.emails);
                rules.creator_domains.clone_from(&rules.domains);
            }
            // Each selector belongs to one rule: a second listing could only be a mistake, or
            // a creation grant hidden in another rule.
            let mut domain_owner: BTreeMap<String, String> = rules
                .domains
                .iter()
                .map(|domain| (domain.clone(), "[google.users] domains".to_string()))
                .collect();
            let mut email_owner: BTreeMap<String, String> = rules
                .emails
                .iter()
                .map(|email| (email.clone(), "[google.users] emails".to_string()))
                .collect();
            for (index, rule) in users.rules.iter().enumerate() {
                let label = format!("[google.users] rules[{index}]");
                let domains = domain_set(&format!("{label} domains"), &rule.domains)?;
                let emails = email_set(&format!("{label} emails"), &rule.emails)?;
                if domains.is_empty() && emails.is_empty() {
                    return Err(format!("{label} needs at least one domain or email"));
                }
                for (selectors, owner, kind) in [
                    (&domains, &mut domain_owner, "domains"),
                    (&emails, &mut email_owner, "emails"),
                ] {
                    for selector in selectors {
                        if let Some(first) =
                            owner.insert(selector.clone(), format!("{label} {kind}"))
                        {
                            return Err(format!(
                                "{label} {kind} lists {selector:?}, which {first} already lists"
                            ));
                        }
                    }
                }
                if rule.create_projects {
                    rules.creator_domains.extend(domains.iter().cloned());
                    rules.creator_emails.extend(emails.iter().cloned());
                }
                rules
                    .domain_rule
                    .extend(domains.iter().map(|domain| (domain.clone(), index)));
                rules
                    .email_rule
                    .extend(emails.iter().map(|email| (email.clone(), index)));
                rules.domains.extend(domains);
                rules.emails.extend(emails);
            }
            if rules.domains.is_empty() && rules.emails.is_empty() && rules.admin_emails.is_empty()
            {
                return Err(
                    "[google.users] admits no one: list domains, emails or admin_emails"
                        .to_string(),
                );
            }
            Some(rules)
        }
        None => None,
    };
    let mut service_account_audiences = Vec::new();
    let service_accounts = match &google.service_accounts {
        Some(sas) => {
            const SECTION: &str = "[google.service_accounts]";
            service_account_audiences =
                audience_list(&format!("{SECTION} audiences"), &sas.audiences)?;
            let rules = GoogleServiceAccountRules {
                emails: service_account_email_set(&format!("{SECTION} emails"), &sas.emails)?,
                subjects: sa_subject_set(&format!("{SECTION} subjects"), &sas.subjects)?,
                admin_subjects: sa_subject_set(
                    &format!("{SECTION} admin_subjects"),
                    &sas.admin_subjects,
                )?,
                project_creator_subjects: sa_subject_set(
                    &format!("{SECTION} project_creator_subjects"),
                    &sas.project_creator_subjects,
                )?,
                create_projects: sas.create_projects,
            };
            if rules.emails.is_empty()
                && rules.subjects.is_empty()
                && rules.admin_subjects.is_empty()
            {
                return Err(format!(
                    "{SECTION} admits no one: list emails, subjects or admin_subjects"
                ));
            }
            // A deleted service account's email can be re-created by a new account, so email
            // rules admit members only. A section-wide creation grant would reach those emails.
            if rules.create_projects && !rules.emails.is_empty() {
                return Err(format!(
                    "{SECTION} create_projects = true is refused beside emails: a deleted service \
                     account's email can be re-created by a new account, so emails admit members \
                     only; admit the accounts that may create projects by unique ID in subjects \
                     (or name them in project_creator_subjects)"
                ));
            }
            // The section-wide grant covers accounts admitted by unique ID; with none it would
            // grant creation to no one, silently.
            if rules.create_projects && rules.subjects.is_empty() {
                return Err(format!(
                    "{SECTION} create_projects = true covers the accounts in subjects, and it \
                     lists none; admit the accounts that may create projects by unique ID in \
                     subjects (admins always create projects)"
                ));
            }
            // Creators are named by unique ID among the accounts admitted by unique ID, never
            // through an email rule, for the same reason.
            check_project_creators(
                &format!("{SECTION} project_creator_subjects"),
                &rules.project_creator_subjects,
                Some((&rules.subjects, "subjects")),
                &rules.admin_subjects,
                rules.create_projects,
            )?;
            Some(rules)
        }
        None => None,
    };
    let classes = GoogleClasses::new(user_audiences, service_account_audiences)
        .map_err(|err| format!("[google]: {err}"))?;
    let validator = OidcValidator::google(classes).map_err(|err| format!("[google]: {err}"))?;
    Ok((
        JwtAuthenticator::Oidc(validator),
        Admission::Google {
            users,
            service_accounts,
        },
    ))
}

impl ServerAuthLayer {
    /// Builds the config-mode layer.
    pub fn from_config_file(
        config: AuthConfigFile,
        commit_tokens: Arc<CommitTokenAuthority>,
    ) -> Result<Self, String> {
        // Google is the only public-issuer type; the generic OIDC type refuses public issuers.
        let public_issuer_configured = config.google.is_some();

        let (static_tokens, static_admission) = match &config.static_tokens {
            // No tokens, so nothing matches; the admission is still the least privileged one, so
            // config mode holds no implicit role anywhere.
            None => (
                BearerAuthInterceptor::default(),
                Admission::Static {
                    role: ServerRole::Member,
                    create_projects: false,
                },
            ),
            Some(section) => {
                check_static_token_rule(
                    section.role,
                    section.allow_alongside_public_issuers,
                    public_issuer_configured,
                )?;
                let mut tokens = load_tokens_from_file(&section.token_file)?;
                let interceptor = BearerAuthInterceptor::try_from_tokens(&tokens);
                scrub_tokens(&mut tokens);
                let interceptor = interceptor?;
                if !interceptor.is_enabled() {
                    return Err(format!(
                        "[static_tokens] token_file {} holds no token",
                        section.token_file.display()
                    ));
                }
                let role = match section.role {
                    RoleName::Member => ServerRole::Member,
                    RoleName::Admin => ServerRole::Admin,
                };
                (
                    interceptor,
                    Admission::Static {
                        role,
                        create_projects: section.create_projects,
                    },
                )
            }
        };

        let mut ids = HashSet::new();
        let mut jwt = Vec::with_capacity(config.oidc.len());
        for section in &config.oidc {
            let label = format!("[[oidc]] id = {:?}", section.id);
            if section.id.trim().is_empty() || !ids.insert(section.id.clone()) {
                return Err(format!("{label}: id must be non-empty and unique"));
            }
            if !is_stampable_issuer(&section.issuer) {
                return Err(format!(
                    "{label}: issuer must be printable ASCII without spaces, at most {} bytes",
                    jj_server_common::MAX_ACTOR_EXTERNAL_ID_LEN
                ));
            }
            let ClaimsName::Actor = section.claims;
            let admission = rule_admission(
                &label,
                &section.admit,
                &section.admin_subjects,
                &section.project_creator_subjects,
                section.create_projects,
                false,
            )?;
            let validator = OidcValidator::new(OidcAuthConfig {
                issuer: section.issuer.clone(),
                audience: section.audience.clone(),
                jwks_uri: section.jwks_uri.clone(),
                ca_cert: section.ca_cert.clone(),
                enforce_actor_repo_suffix: config.enforce_actor_repo_suffix,
            })
            .map_err(|err| format!("{label}: {err}"))?;
            jwt.push((JwtAuthenticator::Oidc(validator), admission));
        }

        if let Some(google) = &config.google {
            jwt.push(google_authenticator(google)?);
        }

        let catch_all = match &config.tokenreview {
            None => None,
            Some(section) => {
                if section.allowed_service_accounts.is_some() {
                    // A second list beside `admit` would refuse accounts as an invalid credential
                    // (`UNAUTHENTICATED`, cached) instead of `not-admitted`, and split the policy
                    // in two. `admit = { subjects = [...] }` names the accounts instead.
                    return Err(
                        "[tokenreview]: allowed_service_accounts is not supported in \
                                --auth-config; list the accounts in admit = { subjects = [...] }, \
                                which refuses every other account as not admitted"
                            .to_string(),
                    );
                }
                let admission = rule_admission(
                    "[tokenreview]",
                    &section.admit,
                    &section.admin_subjects,
                    &section.project_creator_subjects,
                    section.create_projects,
                    false,
                )?;
                let validator = K8sTokenReviewValidator::new(K8sTokenReviewConfig {
                    url: section.url.clone(),
                    audience: section.audience.clone(),
                    ca_cert: section.ca_cert.clone(),
                    sa_token_file: section.sa_token_file.clone(),
                    allowed_service_accounts: Vec::new(),
                })
                .map_err(|err| format!("[tokenreview]: {err}"))?;
                Some((validator, admission))
            }
        };

        let registry =
            AuthenticatorRegistry::new((static_tokens, static_admission), jwt, catch_all)?;
        Ok(Self {
            inner: Arc::new(ServerAuthState::new(registry, commit_tokens)),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const OIDC: &str = r#"
        [[oidc]]
        id = "substrate"
        issuer = "https://idp.example.test"
        audience = "jj-server"
        jwks_uri = "https://idp.example.test/jwks"
        claims = "actor"
    "#;

    fn build(raw: &str) -> Result<ServerAuthLayer, String> {
        ServerAuthLayer::from_config_file(
            AuthConfigFile::parse(raw)?,
            Arc::new(CommitTokenAuthority::disabled()),
        )
    }

    #[test]
    fn every_authenticator_needs_an_explicit_admission_rule() {
        let err = build(OIDC).unwrap_err();
        assert!(err.contains("missing field `admit`"), "{err}");
        for admit in [
            "admit = {}",
            "admit = { any = false }",
            "admit = { subjects = [] }",
            "admit = { any = true, subjects = [\"a\"] }",
            "admit = { subjects = [\"*\"] }",
            "admit = { subjects = [\" a\"] }",
            "admit = { subjects = [\"\"] }",
            "admit = { subjects = [\"a\", \"a\"] }",
            "admit = { all = true }",
        ] {
            assert!(build(&format!("{OIDC}\n{admit}")).is_err(), "{admit}");
        }
        assert!(build(&format!("{OIDC}\nadmit = {{ any = true }}")).is_ok());
        assert!(build(&format!("{OIDC}\nadmit = {{ subjects = [\"a\"] }}")).is_ok());
        let tokenreview = r#"
            [tokenreview]
            url = "https://k8s.example.test"
            audience = "jj-server"
        "#;
        let err = build(tokenreview).unwrap_err();
        assert!(err.contains("missing field `admit`"), "{err}");
        let err = build("[static_tokens]\ntoken_file = \"/nonexistent\"").unwrap_err();
        assert!(err.contains("missing field `role`"), "{err}");
    }

    #[tokio::test]
    async fn the_auth_layer_logs_each_admission_decision() {
        use std::sync::Mutex;

        use tower::{Layer as _, Service as _};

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

        let dir = tempfile::tempdir().unwrap();
        let token = format!("static-{}", uuid::Uuid::new_v4().simple());
        let token_file = dir.path().join("tokens");
        std::fs::write(&token_file, format!("{token}\n")).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            std::fs::set_permissions(&token_file, std::fs::Permissions::from_mode(0o600)).unwrap();
        }
        let layer = build(&format!(
            "[static_tokens]\ntoken_file = {:?}\nrole = \"member\"\ncreate_projects = true\n",
            token_file.display().to_string()
        ))
        .unwrap();
        let mut service = layer.layer(tower::service_fn(|_req: http::Request<()>| async {
            Ok::<_, std::convert::Infallible>(http::Response::new(tonic::body::empty_body()))
        }));
        for _ in 0..2 {
            let request = http::Request::builder()
                .uri("/jj_server.backend.BackendService/ReadCommit")
                .header("authorization", format!("Bearer {token}"))
                .body(())
                .unwrap();
            let response = service.call(request).await.unwrap();
            assert!(response.status().is_success());
        }
        let logs = String::from_utf8(buffer.0.lock().unwrap().clone()).unwrap();
        let admitted: Vec<&str> = logs
            .lines()
            .filter(|line| line.contains("event=\"admitted\""))
            .collect();
        assert_eq!(admitted.len(), 1, "one line per decision:\n{logs}");
        for field in [
            "caller_kind=\"static_token\"",
            "rule=\"static_tokens.role\"",
            "caller_role=member",
            "create_projects=true",
        ] {
            assert!(
                admitted[0].contains(field),
                "{field} missing: {}",
                admitted[0]
            );
        }
        assert!(
            !logs.contains(&token),
            "the credential is never logged:\n{logs}"
        );
    }

    #[test]
    fn tokenreview_admission_rules_replace_the_legacy_allowlist() {
        let section = r#"
            [tokenreview]
            url = "https://k8s.example.test"
            audience = "jj-server"
            sa_token_file = "/nonexistent/jj-server-test-token"
            admit = { subjects = ["system:serviceaccount:ci:runner"] }
        "#;
        let parsed = AuthConfigFile::parse(&format!(
            "{section}\nallowed_service_accounts = [\"system:serviceaccount:ci:runner\"]"
        ))
        .unwrap();
        let err =
            ServerAuthLayer::from_config_file(parsed, Arc::new(CommitTokenAuthority::disabled()))
                .unwrap_err();
        assert!(
            err.contains("allowed_service_accounts is not supported")
                && err.contains("admit = { subjects"),
            "{err}"
        );
        // An empty list is refused too: the key itself belongs to the legacy flags.
        let parsed =
            AuthConfigFile::parse(&format!("{section}\nallowed_service_accounts = []")).unwrap();
        assert!(
            ServerAuthLayer::from_config_file(parsed, Arc::new(CommitTokenAuthority::disabled()))
                .unwrap_err()
                .contains("allowed_service_accounts")
        );
    }

    #[test]
    fn config_is_strict() {
        assert!(build("").unwrap_err().contains("no authenticator"));
        let err = build(&format!("{OIDC}\nadmit = {{ any = true }}\nunknown = 1")).unwrap_err();
        assert!(err.contains("unknown field"), "{err}");
        let err = build(&format!(
            "{}\nadmit = {{ any = true }}",
            OIDC.replace("\"actor\"", "\"google\"")
        ))
        .unwrap_err();
        assert!(err.contains("unknown variant"), "{err}");
        let twice = format!("{OIDC}\nadmit = {{ any = true }}\n{OIDC}\nadmit = {{ any = true }}");
        assert!(build(&twice).unwrap_err().contains("unique"));
        let same_issuer = format!(
            "{OIDC}\nadmit = {{ any = true }}\n{}\nadmit = {{ any = true }}",
            OIDC.replace("substrate", "other")
                .replace("https://idp.example.test\"", "HTTPS://IDP.example.test./\"")
        );
        let err = build(&same_issuer).unwrap_err();
        assert!(err.contains("two authenticators claim"), "{err}");
    }

    #[test]
    fn create_projects_defaults_to_false() {
        let config = AuthConfigFile::parse(&format!("{OIDC}\nadmit = {{ any = true }}")).unwrap();
        assert!(!config.oidc[0].create_projects);
        let Admission::Rules {
            create_projects, ..
        } = rule_admission("t", &config.oidc[0].admit, &[], &[], false, false).unwrap()
        else {
            panic!("rules");
        };
        assert!(!create_projects);
    }

    #[test]
    fn static_tokens_beside_a_public_issuer_need_an_override_and_are_never_admin() {
        assert!(check_static_token_rule(RoleName::Admin, false, false).is_ok());
        let err = check_static_token_rule(RoleName::Member, false, true).unwrap_err();
        assert!(err.contains("allow_alongside_public_issuers"), "{err}");
        let err = check_static_token_rule(RoleName::Admin, true, true).unwrap_err();
        assert!(err.contains("role = \"admin\""), "{err}");
        assert!(check_static_token_rule(RoleName::Member, true, true).is_ok());
    }

    #[test]
    fn public_issuer_types_cannot_admit_any() {
        let admit = AdmitSection {
            any: Some(true),
            subjects: None,
        };
        let err = rule_admission("[google.users]", &admit, &[], &[], false, true).unwrap_err();
        assert!(err.contains("refused for a public issuer"), "{err}");
    }

    const GOOGLE: &str = r#"
        [google.users]
        audiences = ["32555940559.apps.googleusercontent.com"]
        domains = ["Example.com"]
    "#;

    #[test]
    fn google_users_admit_only_by_name() {
        assert!(build(GOOGLE).is_ok());
        // I3: no `any`, no `admit` and no empty rule for a public issuer.
        for bad in [
            "admit = { any = true }",
            "any = true",
            "subjects = [\"1234\"]",
        ] {
            let err = build(&format!("{GOOGLE}\n{bad}")).unwrap_err();
            assert!(err.contains("unknown field"), "{bad}: {err}");
        }
        let empty = "[google.users]\naudiences = [\"a.apps.googleusercontent.com\"]";
        assert!(build(empty).unwrap_err().contains("admits no one"));
        let no_aud = "[google.users]\naudiences = []\ndomains = [\"example.com\"]";
        assert!(build(no_aud).unwrap_err().contains("at least one audience"));
        for (field, entry) in [
            ("domains", "gmail.com"),
            ("domains", "GoogleMail.com"),
            ("domains", "*.example.com"),
            ("domains", "alice@example.com"),
            ("domains", " example.com"),
            ("domains", ""),
            ("domains", "https://example.com"),
            ("domains", "example.com."),
            ("domains", ".example.com"),
            ("domains", "example.com/"),
            ("domains", "-example.com"),
            ("domains", "localhost"),
            ("emails", "a@b@example.com"),
            ("emails", "a@example"),
            ("emails", "alice"),
            ("emails", "@example.com"),
            ("emails", "*@example.com"),
            ("admin_emails", "bob example.com"),
        ] {
            let raw = format!(
                "[google.users]\naudiences = [\"a.apps.googleusercontent.com\"]\n{field} = [{entry:?}]"
            );
            assert!(build(&raw).is_err(), "{field} = {entry:?}");
        }
        assert!(build("[google]\n").unwrap_err().contains("[google.users]"));
    }

    #[test]
    fn service_account_project_creation_never_rests_on_an_email() {
        let sa = |rules: &str| {
            format!("[google.service_accounts]\naudiences = [\"https://jj.example.com\"]\n{rules}")
        };
        let email = "emails = [\"ci@proj.iam.gserviceaccount.com\"]";
        let subject = "subjects = [\"109876543210987654321\"]";
        let err = build(&sa(&format!("{email}\ncreate_projects = true"))).unwrap_err();
        assert!(
            err.contains("create_projects = true is refused beside emails"),
            "{err}"
        );
        let err = build(&sa(&format!("{email}\n{subject}\ncreate_projects = true"))).unwrap_err();
        assert!(err.contains("by unique ID in subjects"), "{err}");
        assert!(build(&sa(&format!("{subject}\ncreate_projects = true"))).is_ok());
        assert!(build(&sa(&format!("{email}\ncreate_projects = false"))).is_ok());
        // With no subjects the section-wide grant would reach no one: refused, not ignored.
        let admin = "admin_subjects = [\"100000000000000000009\"]";
        let err = build(&sa(&format!("{admin}\ncreate_projects = true"))).unwrap_err();
        assert!(err.contains("covers the accounts in subjects"), "{err}");
    }

    #[test]
    fn google_service_account_audiences_are_private_and_never_shared_with_users() {
        let sa = |aud: &str, rules: &str| {
            format!("[google.service_accounts]\naudiences = [{aud:?}]\n{rules}")
        };
        let ok_rule = "emails = [\"ci@proj.iam.gserviceaccount.com\"]";
        assert!(build(&sa("https://jj.example.com", ok_rule)).is_ok());
        // An OAuth client ID is a user audience: anyone's gcloud token carries it.
        let err = build(&sa("32555940559.apps.googleusercontent.com", ok_rule)).unwrap_err();
        assert!(err.contains("OAuth client ID"), "{err}");
        let err = build(&sa("X.Apps.GoogleUserContent.com", ok_rule)).unwrap_err();
        assert!(err.contains("OAuth client ID"), "{err}");
        // No audience may name two classes.
        let both = format!(
            "{GOOGLE}\n[google.service_accounts]\naudiences = [\"32555940559.apps.googleusercontent.com\", \"https://jj.example.com\"]\n{ok_rule}"
        );
        assert!(build(&both).is_err());
        let overlap = "[google.users]\naudiences = [\"https://jj.example.com\"]\ndomains = [\"example.com\"]\n\
            [google.service_accounts]\naudiences = [\"https://jj.example.com\"]\nemails = [\"ci@p.iam.gserviceaccount.com\"]";
        let err = build(overlap).unwrap_err();
        assert!(err.contains("both users and service accounts"), "{err}");
        // Rules name service accounts explicitly.
        assert!(
            build(&sa("https://jj.example.com", ""))
                .unwrap_err()
                .contains("admits no one")
        );
        for bad in [
            "emails = [\"alice@example.com\"]",
            "admin_emails = [\"ops@p.iam.gserviceaccount.com\"]",
            "admin_subjects = [\"ops@p.iam.gserviceaccount.com\"]",
            "subjects = [\"abc\"]",
            "subjects = [\"\"]",
            "domains = [\"example.com\"]",
            "admit = { any = true }",
        ] {
            assert!(build(&sa("https://jj.example.com", bad)).is_err(), "{bad}");
        }
        assert!(
            build(&sa(
                "https://jj.example.com",
                "subjects = [\"109876543210987654321\"]"
            ))
            .is_ok()
        );
    }

    #[test]
    fn static_tokens_beside_google_need_the_override_and_never_admin() {
        let dir = tempfile::tempdir().unwrap();
        let tokens = dir.path().join("tokens");
        std::fs::write(&tokens, "secret\n").unwrap();
        let with_static = |extra: &str| {
            format!(
                "{GOOGLE}\n[static_tokens]\ntoken_file = {:?}\n{extra}",
                tokens.display().to_string()
            )
        };
        let err = build(&with_static("role = \"member\"")).unwrap_err();
        assert!(err.contains("allow_alongside_public_issuers"), "{err}");
        let err = build(&with_static(
            "role = \"admin\"\nallow_alongside_public_issuers = true",
        ))
        .unwrap_err();
        assert!(err.contains("role = \"admin\""), "{err}");
        assert!(
            build(&with_static(
                "role = \"member\"\nallow_alongside_public_issuers = true"
            ))
            .is_ok()
        );
    }

    /// The top-level `create_projects` covers the top-level selectors only: a user admitted
    /// only through `rules` stays a member without project creation.
    #[test]
    fn a_top_level_creation_grant_never_reaches_the_rules_selectors() {
        use crate::auth::{CallerKind, admission::Authenticated};
        let config = AuthConfigFile::parse(
            r#"
            [google.users]
            audiences = ["test"]
            domains = ["a.example"]
            emails = ["carol@c.example"]
            create_projects = true
            rules = [{ domains = ["b.example"] }, { emails = ["dave@d.example"] }]
        "#,
        )
        .unwrap();
        let (_, admission) = google_authenticator(config.google.as_ref().unwrap()).unwrap();
        for (name, domain, create, rule) in [
            ("alice", "a.example", true, "google.users.domains"),
            ("carol", "c.example", true, "google.users.emails"),
            ("bob", "b.example", false, "google.users.rules[0].domains"),
            ("dave", "d.example", false, "google.users.rules[1].emails"),
        ] {
            let mut auth = Authenticated::bare(CallerKind::OidcUser, name);
            auth.email = Some(format!("{name}@{domain}"));
            auth.hosted_domain = Some(domain.into());
            let identity = admission.admit(auth).unwrap();
            assert_eq!(identity.may_create_projects(), create, "{name}");
            assert_eq!(identity.role(), ServerRole::Member, "{name}");
            // The admission log names the rule, so an operator can tell overlapping rules apart.
            assert_eq!(admission.matched_rule(&identity), rule, "{name}");
        }
    }

    #[test]
    fn google_user_selectors_are_listed_once_across_rules() {
        let users = |body: &str| format!("[google.users]\naudiences = [\"test\"]\n{body}");
        for (body, needle) in [
            (
                "domains = [\"a.example\"]\nrules = [{ domains = [\"A.example\"] }]",
                "[google.users] rules[0] domains lists \"a.example\", which [google.users] \
                 domains already lists",
            ),
            (
                "rules = [{ emails = [\"x@a.example\"] }, { emails = [\"X@A.example\"], \
                 create_projects = true }]",
                "[google.users] rules[1] emails lists \"x@a.example\", which [google.users] \
                 rules[0] emails already lists",
            ),
            (
                "emails = [\"x@a.example\"]\nrules = [{ emails = [\"x@a.example\"] }]",
                "which [google.users] emails already lists",
            ),
            (
                "rules = [{ create_projects = true }]",
                "[google.users] rules[0] needs",
            ),
            // A section-wide grant with no section selectors would grant creation to no one.
            (
                "create_projects = true\nadmin_emails = [\"lead@a.example\"]\n\
                 rules = [{ domains = [\"a.example\"] }]",
                "[google.users] create_projects = true covers the section's own domains",
            ),
            (
                "rules = [{ domains = [\"gmail.com\"] }]",
                "[google.users] rules[0] domains",
            ),
        ] {
            let err = build(&users(body)).unwrap_err();
            assert!(err.contains(needle), "{body}: {err}");
        }
        // The same domain as a domain rule and as an email's domain are different selectors.
        assert!(
            build(&users(
                "domains = [\"a.example\"]\nrules = [{ emails = [\"x@a.example\"] }]"
            ))
            .is_ok()
        );
    }

    #[test]
    fn project_creators_must_be_admitted_members_by_subject() {
        let oidc = |rules: &str| format!("{OIDC}{rules}");
        for (rules, needle) in [
            (
                "admit = { subjects = [\"a\"] }\nproject_creator_subjects = [\"c\"]",
                "project_creator_subjects lists \"c\", which admit.subjects does not admit",
            ),
            (
                "admit = { subjects = [\"a\"] }\nadmin_subjects = [\"b\"]\n\
                 project_creator_subjects = [\"b\"]",
                "which is an admin",
            ),
            (
                "admit = { any = true }\ncreate_projects = true\nproject_creator_subjects = [\"a\"]",
                "redundant beside create_projects = true",
            ),
        ] {
            let err = build(&oidc(rules)).unwrap_err();
            assert!(err.contains(needle), "{rules}: {err}");
        }
        assert!(
            build(&oidc(
                "admit = { subjects = [\"a\", \"b\"] }\nproject_creator_subjects = [\"b\"]"
            ))
            .is_ok()
        );
        assert!(
            build(&oidc(
                "admit = { any = true }\nproject_creator_subjects = [\"x\"]"
            ))
            .is_ok()
        );

        let sa = |rules: &str| {
            format!("[google.service_accounts]\naudiences = [\"https://jj.example.com\"]\n{rules}")
        };
        let creator = "109876543210987654321";
        for (rules, needle) in [
            // An account admitted only by email cannot be named a creator: its unique ID is
            // not among the admitted subjects.
            (
                format!(
                    "emails = [\"ci@proj.iam.gserviceaccount.com\"]\n\
                     project_creator_subjects = [\"{creator}\"]"
                ),
                "which subjects does not admit",
            ),
            (
                format!(
                    "admin_subjects = [\"{creator}\"]\nproject_creator_subjects = [\"{creator}\"]"
                ),
                "which is an admin",
            ),
            (
                format!(
                    "subjects = [\"{creator}\"]\ncreate_projects = true\n\
                     project_creator_subjects = [\"{creator}\"]"
                ),
                "redundant",
            ),
        ] {
            let err = build(&sa(&rules)).unwrap_err();
            assert!(err.contains(needle), "{rules}: {err}");
        }
        assert!(
            build(&sa(&format!(
                "emails = [\"ci@proj.iam.gserviceaccount.com\"]\nsubjects = [\"{creator}\"]\n\
                 project_creator_subjects = [\"{creator}\"]"
            )))
            .is_ok()
        );
    }

    #[test]
    fn overlapping_rules_are_additive_in_either_order() {
        use crate::auth::{CallerKind, admission::Authenticated};
        let domain = r#"{ domains = ["example.com"] }"#;
        let person = r#"{ emails = ["Alice@example.com"], create_projects = true }"#;
        for (first, second) in [(domain, person), (person, domain)] {
            let config = AuthConfigFile::parse(&format!(
                r#"
                [google.users]
                audiences = ["test"]
                rules = [{first}, {second}]
                admin_emails = ["lead@example.com"]
            "#
            ))
            .unwrap();
            let (_, admission) = google_authenticator(config.google.as_ref().unwrap()).unwrap();
            for (name, create, admin) in [
                ("alice", true, false),
                ("bob", false, false),
                ("lead", true, true),
            ] {
                let mut auth = Authenticated::bare(CallerKind::OidcUser, name);
                auth.email = Some(format!("{name}@example.com"));
                auth.hosted_domain = Some("example.com".into());
                let identity = admission.admit(auth).unwrap();
                assert_eq!(identity.may_create_projects(), create);
                assert_eq!(identity.role() == ServerRole::Admin, admin);
            }
        }
    }

    #[test]
    fn the_documented_example_config_starts() {
        let doc = include_str!("../../../docs/development-and-deployment.md");
        let start = doc
            .find("```toml\nenforce_actor_repo_suffix")
            .expect("documented example");
        let body = &doc[start + "```toml\n".len()..];
        let example = &body[..body.find("```").unwrap()];
        let dir = tempfile::tempdir().unwrap();
        let tokens = dir.path().join("tokens");
        std::fs::write(&tokens, "secret\n").unwrap();
        let example = example.replace(
            "\"/etc/jj-server/tokens\"",
            &format!("{:?}", tokens.display().to_string()),
        );
        build(&example).expect("the documented example starts");
    }

    #[test]
    fn google_issuer_cannot_also_be_a_generic_oidc_issuer() {
        let raw = format!(
            "{GOOGLE}\n[[oidc]]\nid = \"g\"\nissuer = \"https://accounts.google.com\"\n\
             audience = \"x\"\nclaims = \"actor\"\nadmit = {{ subjects = [\"a\"] }}"
        );
        let err = build(&raw).unwrap_err();
        assert!(err.contains("public multi-tenant"), "{err}");
    }

    #[test]
    fn issuers_must_be_stampable() {
        let raw = format!(
            "{}\nadmit = {{ any = true }}",
            OIDC.replace(
                "https://idp.example.test\"",
                &format!("https://idp.example.test/{}\"", "a".repeat(300))
            )
        );
        assert!(
            build(&raw)
                .unwrap_err()
                .contains("issuer must be printable")
        );
    }
}
