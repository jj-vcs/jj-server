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

pub mod clone;
pub mod daemon;
pub mod export_git;
pub mod import_git;
pub mod init;
pub(crate) mod scheme_hint;
pub mod workspace;

use jj_cli::command_error::{CommandError, user_error};

/// A user error for a failed step: an authentication refusal anywhere in `err` is printed
/// classified (the server's or the local message, and the hint), never as a status `Debug`
/// dump with its metadata; any other error keeps its `Debug` form.
pub(crate) fn server_error(
    context: &str,
    err: impl Into<Box<dyn std::error::Error + Send + Sync>>,
) -> CommandError {
    let err = err.into();
    refusal(context, err.as_ref())
        .unwrap_or_else(|| with_scheme_hint(user_error(format!("{context}: {err:?}")), &*err))
}

/// [`server_error`] for the steps that print any other error with `Display`.
pub(crate) fn server_error_display(
    context: &str,
    err: impl Into<Box<dyn std::error::Error + Send + Sync>>,
) -> CommandError {
    let err = err.into();
    refusal(context, err.as_ref())
        .unwrap_or_else(|| with_scheme_hint(user_error(format!("{context}: {err}")), &*err))
}

/// `shown` with a hint when `err` came from a server that moved between plaintext and TLS.
fn with_scheme_hint(
    mut shown: CommandError,
    err: &(dyn std::error::Error + 'static),
) -> CommandError {
    if let Some(hint) = scheme_hint::for_error(err) {
        shown.add_hint(hint);
    }
    shown
}

fn refusal(context: &str, err: &(dyn std::error::Error + 'static)) -> Option<CommandError> {
    jj_server_lib::util::find_auth_diagnosis_deep(err)
        .map(|diagnosis| user_error(format!("{context}: {diagnosis}")))
}

/// `err` as a user error printing only the classified refusal, when it carries one; the jj
/// commands (`jj log` and the rest) otherwise print a status's `Display`, metadata included.
/// Any other error is kept, with a hint when the server moved between plaintext and TLS.
pub(crate) fn classify_auth_refusal(err: CommandError) -> CommandError {
    match jj_server_lib::util::find_auth_diagnosis_deep(&*err.error) {
        Some(diagnosis) => user_error(diagnosis.to_string()),
        // An error made by `server_error` holds text only, and has its hint already.
        None => {
            let hint = scheme_hint::for_error(&*err.error);
            hint.into_iter().fold(err, CommandError::hinted)
        }
    }
}

#[cfg(test)]
mod tests {
    use jj_lib::backend::BackendInitError;
    use jj_lib::op_heads_store::OpHeadsStoreError;
    use jj_lib::store_factories::RepoInitError;
    use jj_server_client_auth::{AuthError, LOCAL_FAILURE_HEADER, LocalFailure};
    use jj_server_common::{AUTH_REASON_HEADER, AUTH_REASON_NOT_ADMITTED};
    use tonic::metadata::MetadataMap;
    use tonic::{Code, Status};

    use super::*;

    /// The text jj prints for `err`: its message and every source's.
    fn printed(err: &CommandError) -> String {
        std::iter::successors(
            Some(&*err.error as &(dyn std::error::Error + 'static)),
            |e| e.source(),
        )
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("\n")
    }

    fn not_admitted() -> Status {
        let mut metadata = MetadataMap::new();
        metadata.insert(
            AUTH_REASON_HEADER,
            AUTH_REASON_NOT_ADMITTED.parse().unwrap(),
        );
        Status::with_metadata(
            Code::PermissionDenied,
            "alice@example.com is not admitted to this server",
            metadata,
        )
    }

    fn unbound() -> Status {
        AuthError::new(
            LocalFailure::Unbound,
            "no credential is bound to http://jj.example:8080; add it to credentials.toml",
        )
        .to_status()
    }

    fn assert_classified(text: &str, message: &str) {
        assert!(text.contains(message), "{text}");
        assert!(!text.contains("MetadataMap"), "{text}");
        assert!(!text.contains(LOCAL_FAILURE_HEADER), "{text}");
        assert!(!text.contains(AUTH_REASON_HEADER), "{text}");
    }

    /// `jj server init`: a refusal inside the backend's transparent init error is printed as
    /// its message, not as the `Debug` of the status.
    #[test]
    fn init_prints_a_refusal_classified() {
        for status in [not_admitted(), unbound()] {
            let message = status.message().to_string();
            let err = server_error(
                "Failed to initialize workspace",
                RepoInitError::Backend(BackendInitError(Box::new(status))),
            );
            let text = printed(&err);
            assert!(
                text.starts_with("Failed to initialize workspace: "),
                "{text}"
            );
            assert_classified(&text, &message);
        }
    }

    /// `jj log` and other jj commands: an op-heads read refused by the server becomes a user
    /// error with the refusal's message, not an internal error printing the status.
    #[test]
    fn jj_commands_print_a_refusal_classified() {
        for status in [not_admitted(), unbound()] {
            let message = status.message().to_string();
            let err = classify_auth_refusal(CommandError::from(OpHeadsStoreError::Read(Box::new(
                status,
            ))));
            assert_classified(&printed(&err), &message);
        }
        // Anything else is left as it was.
        let other = CommandError::from(OpHeadsStoreError::Read(Box::new(Status::unavailable(
            "down",
        ))));
        let text = printed(&classify_auth_refusal(other));
        assert!(
            text.contains("Unexpected error from operation heads store"),
            "{text}"
        );
    }
}
