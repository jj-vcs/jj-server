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

//! Structural tests that pin the authorization boundary in the source itself.
//!
//! The type system makes a [`super::Granted`] unforgeable, but it cannot stop a new
//! `AuthorizedStore` method from reaching the raw store without asking for one, from asking for
//! one and then using the resource it was passed instead of the one granted, or new code from
//! naming `CompositeStore` directly. These tests read the source and fail when any of that
//! happens, so widening the boundary is a reviewed change to an explicit allowlist here.
//!
//! What they check, and no more:
//! * every `pub` method of an `impl ... AuthorizedStore<..>` block in any file under `auth/`, and
//!   every method of a trait impl for it, first uses `self` to ask a grant helper (or, for a method handed a grant, reads the grant's
//!   target), and binds that grant to a name it uses; a method that makes a raw store write names
//!   a write permission;
//! * every grant helper is private, returns a grant and calls `authorize`, `authorize_now` or
//!   another helper;
//! * a `&str` parameter naming a repository, project or namespace (`repo_id`, `project_id`,
//!   `namespace_id`, `expected_project_id`) reaches a raw store call only after the method
//!   rebinds it from the grant, in the block that makes the call or one around it;
//! * no function outside `auth/` and `store/`, and no `pub` function inside `auth/`, returns a
//!   type that names `CompositeStore`; files outside them that name it are listed below;
//! * no other code under `auth/` calls a method on a value named `store`, except the
//!   factory's own `ensure_repo_write_authorized` check, and every inline module there is a test
//!   module or a sealed trait's, so the checks above read every `impl` block;
//! * every `RepoContext` `impl` block except `RepoContext<WriteAccess>`'s makes no raw store write.
//!
//! Out of scope, so a reviewer checks these by hand: a resource parameter of another type
//! (`Option<&str>`) or name, or a value derived from one; what a private helper that is not a
//! grant helper passes to the raw store, such as `sanitize_repo_project_mismatch` and
//! `authorize_project_creation_if_missing`; local aliases of `self.store`; methods of
//! `ProjectObjects` and `RepoAccess`, which hold the store a grant minted; methods produced by a
//! macro; type aliases or re-exports of the store declared inside `auth/` or `store/`; the
//! `MetadataStore` and `BlobStore` traits, which `main.rs` and the store layer hold before the
//! factory wraps them; and the files allowed to name `CompositeStore` as a whole.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

/// `AuthorizedStore` methods that may skip the grant: they return the caller's own identity
/// or store-wide resource limits, never repository or object data.
const GRANT_FREE_GETTERS: &[&str] = &[
    "caller_identity",
    "max_blob_size_bytes",
    "stream_memory_budget_bytes",
    "try_acquire_stream_memory_permit",
];

/// The private helpers through which an entry point asks for its grant. Each one calls
/// `authorize` (or `authorize_now`) before it returns a grant; a new helper is a reviewed change
/// here.
const GRANT_HELPERS: &[&str] = &[
    "grant",
    "grant_namespace",
    "grant_now",
    "grant_project",
    "grant_project_store",
    "grant_repo",
    "grant_repo_in_store",
    "grant_resolved_namespace",
    "grant_resolved_repo",
    "grant_resolved_repo_or_absent",
    "grant_store",
];

/// Files outside `auth/` and `store/` that may name `CompositeStore`, and why.
const RAW_STORE_FILES: &[(&str, &str)] = &[
    (
        "main.rs",
        "builds the store at startup and hands it to the factory",
    ),
    (
        "backend/mod.rs",
        "service constructor wraps it in the factory",
    ),
    (
        "op_store/mod.rs",
        "service constructor wraps it in the factory",
    ),
    (
        "workspace/mod.rs",
        "service constructor wraps it in the factory",
    ),
    (
        "workspace_actions/engine.rs",
        "RepoContext, built only from a RepoAccess grant",
    ),
    ("jj_lib_adapters/backend.rs", "adapter built by RepoContext"),
    (
        "jj_lib_adapters/index/mod.rs",
        "adapter built by RepoContext",
    ),
    (
        "jj_lib_adapters/index/shared_cache.rs",
        "commit-graph cache views minted by AuthorizedStore::authorized_commit_graph_cache",
    ),
    (
        "jj_lib_adapters/op_heads.rs",
        "adapter built by RepoContext",
    ),
    (
        "jj_lib_adapters/op_store.rs",
        "adapter built by RepoContext",
    ),
    (
        "reconcile_op_heads/mod.rs",
        "merge engine run by RepoContext and AuthorizedStore::reconcile_op_heads",
    ),
];

/// A method declared in an `impl ... AuthorizedStore<...>` block.
struct Method {
    name: String,
    signature: String,
    body: String,
    /// An entry point: `pub`, `pub(crate)` or another `pub(..)`, or a method of a trait impl,
    /// which any holder of the store can call. Other private methods are helpers.
    public: bool,
}

/// For a line that declares a method at the first indent level of an `impl` block, returns
/// whether it is public and the method's name. Attributes on the same line, `const`, `async`,
/// `unsafe` and `extern` qualifiers are allowed.
fn method_header(line: &str) -> Option<(bool, String)> {
    let mut rest = line.strip_prefix("    ")?;
    if rest.starts_with(' ') {
        return None;
    }
    while let Some(attr) = rest.strip_prefix("#[") {
        rest = attr.split_once(']')?.1.trim_start();
    }
    let public = rest.starts_with("pub");
    if public {
        rest = rest.strip_prefix("pub")?;
        if let Some(scoped) = rest.strip_prefix('(') {
            rest = scoped.split_once(')')?.1;
        }
        rest = rest.trim_start();
    }
    loop {
        let before = rest;
        for qualifier in ["const ", "async ", "unsafe "] {
            rest = rest.strip_prefix(qualifier).unwrap_or(rest);
        }
        if let Some(after) = rest.strip_prefix("extern ") {
            // The ABI string is optional: `extern "C" fn` and `extern fn`.
            rest = match after.strip_prefix('"') {
                Some(abi) => abi.split_once('"')?.1.trim_start(),
                None => after,
            };
        }
        if rest == before {
            break;
        }
    }
    let name = rest.strip_prefix("fn ")?.split(['(', '<']).next()?;
    Some((public, name.to_string()))
}

/// `line` without its trailing `//` comment. A `//` inside a string literal is kept.
fn without_comment(line: &str) -> &str {
    line.match_indices("//")
        .map(|(at, _)| &line[..at])
        .find(|code| code.matches('"').count() % 2 == 0)
        .unwrap_or(line)
}

/// The lines of `source` without comments, with an `impl` header that rustfmt wrapped joined onto
/// one line, so a check that reads the header line sees all of it.
fn source_lines(source: &str) -> Vec<String> {
    let mut lines: Vec<String> = Vec::new();
    let mut in_header = false;
    for line in source.lines().map(without_comment) {
        if in_header && let Some(header) = lines.last_mut() {
            header.push(' ');
            header.push_str(line.trim());
        } else {
            lines.push(line.to_string());
        }
        in_header = (in_header || line.starts_with("impl")) && !line.contains('{');
    }
    lines
}

/// Raw store calls in `source` (non-test code under `auth/`) outside the types whose methods the
/// other checks read: `AuthorizedStore`, and `ProjectObjects`, which holds the store a grant
/// minted. Every service holds the factory, so a store call in one of its methods, or in a free
/// function, could be reached with no grant.
fn raw_store_calls_elsewhere(source: &str) -> Vec<String> {
    let mut checked = false;
    let mut tests = false;
    let mut elsewhere = String::new();
    for line in source_lines(source) {
        if line.starts_with("impl") {
            checked = line.contains("AuthorizedStore<") || line.contains("ProjectObjects");
        } else if line == "mod tests {" {
            tests = true;
        }
        if !checked && !tests {
            elsewhere.push_str(&line);
            elsewhere.push('\n');
        }
        if line == "}" {
            checked = false;
            tests = false;
        }
    }
    let code = elsewhere
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .replace(" .", ".");
    ident_positions(&code, "store")
        .into_iter()
        .filter_map(|at| {
            let call = code[at..].strip_prefix("store.")?;
            let name = call
                .split(|c: char| !(c.is_alphanumeric() || c == '_'))
                .next()?;
            call[name.len()..]
                .starts_with(['(', ':'])
                .then(|| name.to_string())
        })
        .collect()
}

/// Returns every method declared in an `impl ... AuthorizedStore<...>` block of `source`, with
/// comments removed, so a permission named in a comment is not taken for one the code uses.
fn authorized_store_methods(source: &str) -> Vec<Method> {
    let lines = source_lines(source);
    let mut methods = Vec::new();
    let mut in_impl = false;
    let mut in_trait_impl = false;
    let mut i = 0;
    while i < lines.len() {
        let line = lines[i].as_str();
        if line.starts_with("impl") && line.contains("AuthorizedStore<") {
            in_impl = true;
            in_trait_impl = line.contains(" for ");
        } else if line == "}" {
            in_impl = false;
        } else if let Some((public, name)) = in_impl.then(|| method_header(line)).flatten() {
            let mut signature = String::new();
            while !lines[i].trim_end().ends_with('{') {
                signature.push_str(&lines[i]);
                i += 1;
            }
            signature.push_str(&lines[i]);
            let mut body = String::new();
            i += 1;
            while lines[i] != "    }" {
                body.push_str(&lines[i]);
                body.push('\n');
                i += 1;
            }
            methods.push(Method {
                name,
                signature,
                body,
                public: public || in_trait_impl,
            });
        }
        i += 1;
    }
    methods
}

/// Joins a body onto one line and method chains split across lines, so `self\n.grant(..)` reads
/// `self.grant(..)`.
fn normalize(body: &str) -> String {
    body.split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .replace("self .", "self.")
}

/// Whether `ident` occurs in `text` at `at` as a whole identifier.
fn is_ident_at(text: &str, at: usize, ident: &str) -> bool {
    let before = text[..at].chars().next_back();
    let after = text[at + ident.len()..].chars().next();
    let ident_char = |c: char| c.is_alphanumeric() || c == '_';
    !before.is_some_and(ident_char) && !after.is_some_and(ident_char)
}

/// Byte offsets where `ident` occurs in `text` as a whole identifier.
fn ident_positions(text: &str, ident: &str) -> Vec<usize> {
    text.match_indices(ident)
        .map(|(at, _)| at)
        .filter(|&at| is_ident_at(text, at, ident))
        .collect()
}

/// Parameters of a store method that name a repository, project or namespace: the resources an
/// authorization decision is made on.
const RESOURCE_PARAMETERS: &[&str] = &[
    "repo_id",
    "project_id",
    "namespace_id",
    "expected_project_id",
];

/// The `&str` resource parameters of `signature`.
fn resource_parameters(signature: &str) -> Vec<&'static str> {
    RESOURCE_PARAMETERS
        .iter()
        .copied()
        .filter(|param| {
            ident_positions(signature, param)
                .into_iter()
                .any(|at| signature[at + param.len()..].starts_with(": &str"))
        })
        .collect()
}

/// The offset of the `}` that closes the block enclosing `at`, or the end of `body` when `at`
/// is at the method's top level.
fn enclosing_block_end(body: &str, at: usize) -> usize {
    let mut depth = 0usize;
    for (offset, c) in body[at..].char_indices() {
        match c {
            '{' => depth += 1,
            '}' if depth == 0 => return at + offset,
            '}' => depth -= 1,
            _ => {}
        }
    }
    body.len()
}

/// The arms of the `match` whose first arm starts at `start` in `body` (normalized): the offsets
/// of each arm's pattern, its `=>` and its end.
fn match_arms(body: &str, start: usize) -> Vec<(usize, usize, usize)> {
    let mut arms = Vec::new();
    let mut depth = 0usize;
    let mut pattern = start;
    let mut arrow = None;
    // Whether the arm's value is a block, which ends the arm without a comma.
    let mut block = false;
    for (offset, c) in body[start..].char_indices() {
        let at = start + offset;
        match c {
            '=' if depth == 0 && arrow.is_none() && body[at..].starts_with("=>") => {
                arrow = Some(at);
                block = body[at + "=>".len()..].trim_start().starts_with('{');
            }
            '(' | '[' | '{' => depth += 1,
            '}' if depth == 0 => {
                arms.extend(arrow.map(|arrow| (pattern, arrow, at)));
                return arms;
            }
            ')' | ']' | '}' => {
                depth = depth.saturating_sub(1);
                if c == '}' && depth == 0 && block {
                    arms.extend(arrow.take().map(|arrow| (pattern, arrow, at)));
                    block = false;
                    pattern = at + 1;
                }
            }
            ',' if depth == 0 => {
                arms.extend(arrow.take().map(|arrow| (pattern, arrow, at)));
                pattern = at + 1;
            }
            _ => {}
        }
    }
    arms
}

/// Ranges of `body` (normalized) in which `param` names a value taken from the grant: from a
/// `let` that binds it from an expression reading `grant` to the end of the block holding that
/// `let`, and each arm of a `match` on a `granted_*` helper whose pattern binds it. A `let` whose
/// value also names `param` (`granted_namespace(&grant).unwrap_or(project_id)`) may still hold
/// the caller's value, so it does not count.
fn rebound_from_grant(body: &str, param: &str) -> Vec<(usize, usize)> {
    let mut rebound = Vec::new();
    for (start, _) in body.match_indices("let ") {
        let Some(end) = body[start..].find(';').map(|end| start + end) else {
            continue;
        };
        let statement = &body[start..end];
        let Some((pattern, value)) = statement.split_once(" = ") else {
            continue;
        };
        if !ident_positions(pattern, param).is_empty()
            && value.contains("grant")
            && ident_positions(value, param).is_empty()
        {
            rebound.push((end, enclosing_block_end(body, start)));
        }
    }
    for (start, _) in body.match_indices("match granted_") {
        let Some(open) = body[start..].find('{').map(|open| start + open) else {
            continue;
        };
        for (pattern, arrow, end) in match_arms(body, open + 1) {
            if !ident_positions(&body[pattern..arrow], param).is_empty() {
                rebound.push((arrow, end));
            }
        }
    }
    rebound
}

/// Uses of `param` as a value in raw store calls of `body` (normalized) that no earlier rebinding
/// from the grant covers. A raw store call is the statement from `self.store` to the next `;`;
/// a struct field named like the parameter (`project_id: ..`) is not a use.
fn raw_store_uses_of_request_value(body: &str, param: &str) -> Vec<String> {
    let rebound = rebound_from_grant(body, param);
    let mut uses = Vec::new();
    for (start, _) in body.match_indices("self.store") {
        let end = body[start..]
            .find(';')
            .map_or(body.len(), |end| start + end);
        for at in ident_positions(&body[start..end], param) {
            let at = start + at;
            let after = &body[at + param.len()..];
            let field_name = after.starts_with(':') && !after.starts_with("::");
            if field_name || rebound.iter().any(|&(from, to)| from < at && at < to) {
                continue;
            }
            uses.push(body[start..end].to_string());
        }
    }
    uses
}

/// Methods that code under `auth/` outside `AuthorizedStore` may call on a value named `store`:
/// an `AuthorizedStore` there, asked for a grant or a check.
const STORE_CALLS_ELSEWHERE: &[&str] = &["ensure_repo_write_authorized", "grant_now"];

#[test]
fn no_other_auth_code_calls_the_raw_store() {
    let unexpected: Vec<String> = raw_store_calls_elsewhere(&auth_sources())
        .into_iter()
        .filter(|call| !STORE_CALLS_ELSEWHERE.contains(&call.as_str()))
        .collect();
    assert!(
        unexpected.is_empty(),
        "store calls with no grant: {unexpected:?}"
    );

    // The check itself: the factory's method and the free function are seen, however the call is
    // wrapped; the wrapped `impl` header is recognized, and so is the test module.
    let fixture = "impl AuthorizedStoreFactory {\n    pub fn a(&self) {\n        self.store\n            .wipe(1)\n    }\n}\n\
        async fn b(store: &S) {\n    store.drop_all().await\n}\n\
        impl<'a, M> Trait\n    for AuthorizedStore<'a, M>\n{\n    fn c(&self) { self.store.get(1) }\n}\n\
        mod tests {\n    fn d() { store.put(1) }\n}\n";
    assert_eq!(raw_store_calls_elsewhere(fixture), ["wipe", "drop_all"]);
    let methods = authorized_store_methods(
        "impl<'a, M> Trait\n    for AuthorizedStore<'a, M>\n{\n    fn c(&self) {\n    }\n}\n",
    );
    assert_eq!(methods.len(), 1);
    assert!(methods[0].public, "a trait impl's method is an entry point");
}

#[test]
fn inline_modules_under_auth_hold_no_unchecked_impl_blocks() {
    let unexpected: Vec<String> = auth_sources()
        .lines()
        .map(|line| {
            line.trim_start()
                .trim_start_matches("pub(crate) ")
                .to_string()
        })
        .filter(|line| {
            (line.starts_with("mod ") || line.starts_with("pub mod ")) && line.ends_with('{')
        })
        .filter(|line| {
            !matches!(
                line.as_str(),
                "mod tests {" | "mod perm {" | "mod sealed {" | "mod access_sealed {"
            )
        })
        .collect();
    assert!(
        unexpected.is_empty(),
        "the parser reads top-level impl blocks only: {unexpected:?}"
    );
}

#[test]
fn grant_helpers_exist_and_each_asks_authorize() {
    let source = auth_sources();
    let methods = authorized_store_methods(&source);
    for helper in GRANT_HELPERS {
        let method = methods
            .iter()
            .find(|method| method.name == *helper)
            .unwrap_or_else(|| panic!("stale grant helper {helper}"));
        assert!(!method.public, "grant helper {helper} must stay private");
        assert!(
            method.signature.contains("Granted<"),
            "grant helper {helper} must return a grant"
        );
        let body = normalize(&method.body);
        let asks = body.contains("authorize(")
            || body.contains("authorize_now(")
            || GRANT_HELPERS
                .iter()
                .any(|other| other != helper && body.contains(&format!("self.{other}(")));
        assert!(
            asks,
            "grant helper {helper} must call authorize, authorize_now or another grant helper"
        );
    }
}

#[test]
fn the_parameter_check_sees_raw_and_rebound_uses() {
    let raw = normalize(
        "let _grant = self.grant_project(project_id)?;\n\
         self.store.get(project_id).await",
    );
    assert_eq!(raw_store_uses_of_request_value(&raw, "project_id").len(), 1);
    let rebound = normalize(
        "let grant = self.grant_project(project_id)?;\n\
         let project_id = granted_namespace(&grant)?;\n\
         self.store.get(project_id).await",
    );
    assert!(raw_store_uses_of_request_value(&rebound, "project_id").is_empty());
    let matched = normalize(
        "let grant = self.grant_repo(repo_id).await?;\n\
         match granted_repo(&grant)? { (repo_id, None) => self.store.get(repo_id).await }",
    );
    assert!(raw_store_uses_of_request_value(&matched, "repo_id").is_empty());
    let field = normalize(
        "let grant = self.grant_project(project_id)?;\n\
         Ok(X { store: self.store, project_id: granted_namespace(&grant)? })",
    );
    assert!(raw_store_uses_of_request_value(&field, "project_id").is_empty());
    assert_eq!(
        resource_parameters("pub async fn f(&self, repo_id: &str, project_id: Option<&str>) {"),
        vec!["repo_id"]
    );
    // A rebinding inside a block covers only that block: the call after it sees the parameter.
    let scoped = normalize(
        "let grant = self.grant_project(project_id)?;\n\
         if cond { let project_id = granted_namespace(&grant)?; self.store.a(project_id).await; }\n\
         self.store.get(project_id).await",
    );
    assert_eq!(
        raw_store_uses_of_request_value(&scoped, "project_id").len(),
        1
    );
}

#[test]
fn a_rebinding_that_may_keep_the_request_value_does_not_count() {
    let fallback = normalize(
        "let grant = self.grant_project(project_id)?;\n\
         let project_id = granted_namespace(&grant).unwrap_or(project_id);\n\
         self.store.get(project_id).await",
    );
    assert_eq!(
        raw_store_uses_of_request_value(&fallback, "project_id").len(),
        1
    );
    // Every arm is read on its own: a later arm that does not bind the granted value still sees
    // the parameter, and one that does bind it is covered.
    let unbound_arm = normalize(
        "let grant = self.grant_repo(repo_id).await?;\n\
         match granted_repo(&grant)? {\n\
         (repo_id, None) => { self.store.a(repo_id).await }\n\
         _ => self.store.b(repo_id).await,\n\
         }",
    );
    assert!(!raw_store_uses_of_request_value(&unbound_arm, "repo_id").is_empty());
    let bound_later = normalize(
        "let grant = self.grant_repo(repo_id).await?;\n\
         match granted_repo(&grant)? {\n\
         (_, None) => Err(missing()),\n\
         (repo_id, Some(p)) => self.store.b(repo_id, p).await,\n\
         }",
    );
    assert!(raw_store_uses_of_request_value(&bound_later, "repo_id").is_empty());
}

#[test]
fn the_method_parser_sees_trait_impls_default_abis_and_no_comments() {
    assert_eq!(
        method_header("    pub(crate) extern fn inspect(&self) {"),
        Some((true, "inspect".to_owned()))
    );
    assert_eq!(
        method_header("    pub unsafe extern \"C\" fn inspect(&self) {"),
        Some((true, "inspect".to_owned()))
    );
    let source = "impl Lookup for AuthorizedStore<'_, WriteAccess> {\n    \
                  fn find(&self) {\n        \
                  // needs perm::ObjectWrite\n        \
                  self.store.put_tree(\"a//b\") // perm::ObjectWrite\n    \
                  }\n}\nimpl AuthorizedStore<'_, WriteAccess> {\n    \
                  fn helper(&self) {\n    }\n}\n";
    let methods = authorized_store_methods(source);
    let found: Vec<_> = methods
        .iter()
        .map(|m| (m.name.as_str(), m.public))
        .collect();
    assert_eq!(found, [("find", true), ("helper", false)]);
    let body = normalize(&methods[0].body);
    assert!(body.contains("a//b"), "{body}");
    assert!(writes_without_write_permission("", &body));
}

#[test]
fn the_entry_point_checks_see_unused_grants_and_read_grants_on_writes() {
    assert!(grant_is_dropped(&normalize(
        "let _ = self.grant_now(project_id)?;\nself.store.get(x).await"
    )));
    assert!(grant_is_dropped(&normalize(
        "let _grant: Granted<perm::ObjectRead> = self.grant_project(project_id)?;\n\
         self.store.get(x).await"
    )));
    assert!(!grant_is_dropped(&normalize(
        "let grant: Granted<perm::ObjectRead> = self.grant_project(project_id)?;\n\
         self.store.get(granted_namespace(&grant)?).await"
    )));
    // A server-wide grant has no target; dropping it is fine when no store call follows.
    assert!(!grant_is_dropped(&normalize(
        "let _: Granted<perm::RepoCreate> = self.grant_now(Resource::Server)?;\nOk(id)"
    )));
    let read_grant_write = normalize(
        "let grant: Granted<perm::ObjectRead> = self.grant_namespace(namespace_id).await?;\n\
         self.store.put_tree(granted_namespace(&grant)?, id, entries).await",
    );
    assert!(writes_without_write_permission("", &read_grant_write));
    let write_grant_write = read_grant_write.replace("ObjectRead", "ObjectWrite");
    assert!(!writes_without_write_permission("", &write_grant_write));
    assert!(!writes_without_write_permission(
        "",
        &normalize("let grant: Granted<perm::ObjectRead> = self.grant(x)?; self.store.get_tree(y)")
    ));
}

/// Prefixes of raw store methods that write.
const STORE_WRITE_PREFIXES: &[&str] = &[
    "put_",
    "write_",
    "register_",
    "delete_",
    "update_",
    "publish_",
    "compare_and_swap",
    "reconcile_",
];

/// Raw store write calls in `text` (normalized): `store.<write method>`.
fn store_writes(text: &str) -> Vec<String> {
    // Method chains split across lines read `store .put_..` once normalized.
    let text = &text.replace(" .", ".");
    text.match_indices("store.")
        .filter(|&(at, _)| is_ident_at(text, at, "store"))
        .map(|(at, _)| {
            text[at + "store.".len()..]
                .chars()
                .take_while(|c| c.is_alphanumeric() || *c == '_')
                .collect::<String>()
        })
        .filter(|method| STORE_WRITE_PREFIXES.iter().any(|p| method.starts_with(p)))
        .collect()
}

/// Permissions that allow a write.
const WRITE_PERMISSIONS: &[&str] = &[
    "perm::ObjectWrite",
    "perm::RepoStateWrite",
    "perm::RepoCreate",
    "perm::RepoDelete",
    "perm::ProjectCreate",
    "perm::ProjectRename",
];

/// Whether a method (its signature and normalized body) makes a raw store write while naming no
/// write permission, for example a write behind a `Granted<perm::ObjectRead>`.
fn writes_without_write_permission(signature: &str, body: &str) -> bool {
    !store_writes(body).is_empty()
        && !WRITE_PERMISSIONS
            .iter()
            .any(|perm| signature.contains(perm) || body.contains(perm))
}

/// Whether the grant the method asks for first is bound to `_` or an `_`-prefixed name, so its
/// target is never read, while the method still reaches the raw store. A server-wide grant
/// (`Resource::Server`) has no target, so a method that touches no store may drop it.
fn grant_is_dropped(body: &str) -> bool {
    if !body.contains("self.store") {
        return false;
    }
    let Some(at) = body.find("self.grant") else {
        return false;
    };
    let Some(let_at) = body[..at].rfind("let ") else {
        return false;
    };
    let pattern = body[let_at + "let ".len()..at].trim_start();
    pattern.starts_with('_') && !body[let_at..at].contains(';')
}

#[test]
fn every_authorized_store_entry_point_authorizes_before_touching_the_store() {
    let source = auth_sources();
    let methods: Vec<Method> = authorized_store_methods(&source)
        .into_iter()
        .filter(|method| method.public)
        .collect();
    assert!(methods.len() > 60, "found only {} methods", methods.len());
    let names: BTreeSet<&str> = methods.iter().map(|method| method.name.as_str()).collect();
    for getter in GRANT_FREE_GETTERS {
        assert!(names.contains(getter), "stale allowlist entry {getter}");
    }
    for Method {
        name,
        signature,
        body,
        ..
    } in &methods
    {
        if GRANT_FREE_GETTERS.contains(&name.as_str()) {
            continue;
        }
        let body = normalize(body);
        // The raw store sees only the repository, project or namespace the grant names: a
        // resource the caller passed in reaches it only after being rebound from the grant.
        for param in resource_parameters(signature) {
            let uses = raw_store_uses_of_request_value(&body, param);
            assert!(
                uses.is_empty(),
                "{name} passes its {param} argument to the raw store instead of the granted \
                 value: {uses:?}"
            );
        }
        assert!(
            !writes_without_write_permission(signature, &body),
            "{name} writes to the raw store behind no write permission: {:?}",
            store_writes(&body)
        );
        assert!(
            !grant_is_dropped(&body),
            "{name} asks for a grant and drops it without reading its target"
        );
        let first_self = body.find("self.");
        if signature.contains("grant: Granted<") {
            // Consumes a decision made by the caller: it must read its target from the grant
            // before it uses anything else of `self`.
            let used = body.find("granted_repo_in(&grant)").unwrap_or_else(|| {
                panic!("{name} takes a grant but never reads its target");
            });
            assert!(
                first_self.is_none_or(|at| used < at),
                "{name} uses self before reading its grant"
            );
            continue;
        }
        let at = first_self.unwrap_or_else(|| panic!("{name} never authorizes"));
        let helper: String = body[at + "self.".len()..]
            .chars()
            .take_while(|c| c.is_alphanumeric() || *c == '_')
            .collect();
        assert!(
            GRANT_HELPERS.contains(&helper.as_str()),
            "{name} must ask for a grant (one of {GRANT_HELPERS:?}) before anything else of \
             self, found self.{helper}"
        );
    }
}

/// The non-test sources under `auth/`, concatenated: an `impl AuthorizedStore` block in a child
/// module sees the private store field too, so every file is read.
fn auth_sources() -> String {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut files = Vec::new();
    rust_files(&root.join("auth"), &mut files);
    files.sort();
    let mut out = String::new();
    for path in files {
        let relative = path
            .strip_prefix(&root)
            .expect("under src")
            .to_string_lossy()
            .replace('\\', "/");
        if is_test_file(&relative) {
            continue;
        }
        out.push_str(&std::fs::read_to_string(&path).expect("read source"));
        out.push('\n');
    }
    out
}

fn rust_files(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(dir).expect("read source dir") {
        let path = entry.expect("dir entry").path();
        if path.is_dir() {
            rust_files(&path, out);
        } else if path.extension().is_some_and(|ext| ext == "rs") {
            out.push(path);
        }
    }
}

fn is_test_file(relative: &str) -> bool {
    relative.contains("/tests/")
        || relative.ends_with("tests.rs")
        || relative.ends_with("_tests.rs")
        || relative.starts_with("tests/")
}

#[test]
fn the_raw_store_is_named_only_behind_the_authorization_boundary() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut files = Vec::new();
    rust_files(&root, &mut files);
    let mut naming = BTreeSet::new();
    for path in files {
        let relative = path
            .strip_prefix(&root)
            .expect("under src")
            .to_string_lossy()
            .replace('\\', "/");
        if relative.starts_with("auth/") || relative.starts_with("store/") {
            continue;
        }
        if is_test_file(&relative) {
            continue;
        }
        let source = std::fs::read_to_string(&path).expect("read source");
        let names_it = source
            .lines()
            .filter(|line| !line.trim_start().starts_with("//"))
            .any(|line| line.contains("CompositeStore"));
        if names_it {
            naming.insert(relative);
        }
    }
    let allowed: BTreeSet<String> = RAW_STORE_FILES
        .iter()
        .map(|(file, _)| (*file).to_string())
        .collect();
    let unexpected: Vec<_> = naming.difference(&allowed).collect();
    assert!(
        unexpected.is_empty(),
        "CompositeStore named outside the boundary in {unexpected:?}: go through \
         AuthorizedStore, RepoContext or ProjectObjects instead"
    );
    let stale: Vec<_> = allowed.difference(&naming).collect();
    assert!(stale.is_empty(), "stale allowlist entries {stale:?}");
}

/// Whether `signature` (one function signature) returns anything that names the raw store:
/// a reference, an `Arc`, or any type built around it.
fn returns_raw_store(signature: &str) -> bool {
    signature
        .split_once("->")
        .is_some_and(|(_, ret)| ret.contains("CompositeStore"))
}

#[test]
fn no_function_outside_the_boundary_hands_out_the_raw_store() {
    assert!(returns_raw_store(
        "fn store(&self) -> &Arc<CompositeStore> {"
    ));
    assert!(returns_raw_store(
        "fn s(&self) -> &crate::store::CompositeStore {"
    ));
    assert!(!returns_raw_store("fn s(&self) -> &ProjectObjects {"));

    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut files = Vec::new();
    rust_files(&root, &mut files);
    let mut offenders = Vec::new();
    for path in files {
        let relative = path
            .strip_prefix(&root)
            .expect("under src")
            .to_string_lossy()
            .replace('\\', "/");
        if relative.starts_with("auth/")
            || relative.starts_with("store/")
            || is_test_file(&relative)
        {
            continue;
        }
        let source = std::fs::read_to_string(&path).expect("read source");
        let lines: Vec<&str> = source.lines().collect();
        let mut i = 0;
        while i < lines.len() {
            let trimmed = lines[i].trim_start();
            let is_fn = trimmed.starts_with("fn ")
                || trimmed.contains(" fn ") && !trimmed.starts_with("//");
            if !is_fn {
                i += 1;
                continue;
            }
            // Test-only accessors may expose the store to tests.
            let test_only = i > 0 && lines[i - 1].trim() == "#[cfg(test)]";
            let start = i;
            let mut signature = String::new();
            while i < lines.len() {
                signature.push_str(lines[i]);
                signature.push(' ');
                if lines[i].contains('{') || lines[i].trim_end().ends_with(';') {
                    break;
                }
                i += 1;
            }
            if !test_only && returns_raw_store(&signature) {
                offenders.push(format!("{relative}:{}", start + 1));
            }
            i += 1;
        }
    }
    assert!(
        offenders.is_empty(),
        "functions outside auth/ and store/ return the raw store: {offenders:?}"
    );
}

/// The bodies of the `impl` blocks in `source` whose header line satisfies `header`, normalized.
fn impl_blocks(source: &str, header: impl Fn(&str) -> bool) -> Vec<String> {
    let mut blocks = Vec::new();
    let mut current: Option<String> = None;
    for line in source_lines(source) {
        if current.is_none() {
            if line.starts_with("impl") && header(&line) {
                current = Some(String::new());
            }
        } else if line == "}" {
            blocks.extend(current.take().map(|block| normalize(&block)));
        } else if let Some(block) = current.as_mut() {
            block.push_str(&line);
            block.push('\n');
        }
    }
    blocks
}

/// Whether an `impl` header line is for a `RepoContext` that a read grant can build: any but
/// `RepoContext<WriteAccess>`, whatever its type parameter is called.
fn read_capable_context(line: &str) -> bool {
    line.contains("RepoContext<") && !line.contains("RepoContext<WriteAccess>")
}

#[test]
fn read_capable_repo_contexts_make_no_raw_store_write() {
    let generic = read_capable_context;
    // The check itself: a write in a generic block is seen, one in the write block is not.
    let fixture = "impl<A: AccessMode> RepoContext<A> {\n    fn f(&self) {\n        self.store\n            .put_view(a, b)\n    }\n}\nimpl RepoContext<WriteAccess> {\n    fn g(&self) { self.store.put_tree(a) }\n}\n";
    let writes: Vec<String> = impl_blocks(fixture, generic)
        .iter()
        .flat_map(|block| store_writes(block))
        .collect();
    assert_eq!(writes, ["put_view"]);
    let renamed = "impl<M: AccessMode> RepoContext<M> {\n    fn f(&self) {\n        self.store.delete_workspace(a, b)\n    }\n}\n";
    let writes: Vec<String> = impl_blocks(renamed, generic)
        .iter()
        .flat_map(|block| store_writes(block))
        .collect();
    assert_eq!(writes, ["delete_workspace"]);

    let source = std::fs::read_to_string(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("src/workspace_actions/engine.rs"),
    )
    .expect("read engine.rs");
    let blocks = impl_blocks(&source, generic);
    assert!(!blocks.is_empty(), "no generic RepoContext impl found");
    let writes: Vec<String> = blocks
        .iter()
        .flat_map(|block| store_writes(block))
        .collect();
    assert!(
        writes.is_empty(),
        "a RepoContext that a read grant builds could write: {writes:?}; move the write to \
         `impl RepoContext<WriteAccess>`"
    );
}

#[test]
fn no_public_function_in_auth_hands_out_the_raw_store() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut files = Vec::new();
    rust_files(&root.join("auth"), &mut files);
    let mut offenders = Vec::new();
    for path in files {
        let relative = path
            .strip_prefix(&root)
            .expect("under src")
            .to_string_lossy()
            .replace('\\', "/");
        if is_test_file(&relative) {
            continue;
        }
        let source = std::fs::read_to_string(&path).expect("read source");
        let lines: Vec<&str> = source.lines().collect();
        let mut i = 0;
        while i < lines.len() {
            let trimmed = lines[i].trim_start();
            let public_fn = trimmed.starts_with("pub") && trimmed.contains("fn ");
            if !public_fn || lines[i.saturating_sub(1)].trim() == "#[cfg(test)]" {
                i += 1;
                continue;
            }
            let start = i;
            let mut signature = String::new();
            while i < lines.len() {
                signature.push_str(lines[i]);
                signature.push(' ');
                if lines[i].contains('{') || lines[i].trim_end().ends_with(';') {
                    break;
                }
                i += 1;
            }
            if returns_raw_store(&signature) {
                offenders.push(format!("{relative}:{}", start + 1));
            }
            i += 1;
        }
    }
    assert!(
        offenders.is_empty(),
        "public functions in auth/ return the raw store, which would let any caller of the \
         factory or a grant reach it: {offenders:?}"
    );
}

#[test]
fn repository_access_is_unpacked_only_by_repo_context() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut files = Vec::new();
    rust_files(&root, &mut files);
    let mut unpacking = BTreeSet::new();
    for path in files {
        let relative = path
            .strip_prefix(&root)
            .expect("under src")
            .to_string_lossy()
            .replace('\\', "/");
        if relative.starts_with("auth/") || is_test_file(&relative) {
            continue;
        }
        let source = std::fs::read_to_string(&path).expect("read source");
        if source.contains("into_parts(") || source.contains("RepoAccessParts") {
            unpacking.insert(relative);
        }
    }
    assert_eq!(
        unpacking,
        BTreeSet::from(["workspace_actions/engine.rs".to_string()]),
        "only RepoContext::new may unpack a RepoAccess and its raw store"
    );
}
