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

use std::path::PathBuf;

use clap::error::ErrorKind;
use clap::{ArgAction, Args, Parser, Subcommand};

/// Exact supported command set required on unsupported-command error output.
pub const SUPPORTED_COMMANDS: &[&str] = &[
    "status",
    "diff",
    "log",
    "show",
    "describe",
    "commit",
    "new",
    "edit",
    "rebase",
    "squash",
    "abandon",
    "restore",
    "bookmark set",
    "op log",
    "server init",
    "server test",
    "server materialize",
];

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GlobalOptions {
    pub repository: Option<PathBuf>,
    pub no_pager: bool,
    pub color: Option<String>,
    pub quiet: bool,
    pub ignore_working_copy: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WriteSpec {
    Describe {
        revision: String,
        message: String,
    },
    Commit {
        message: String,
        raw_paths: Vec<String>,
    },
    New {
        parent_revisions: Vec<String>,
        message: String,
        no_edit: bool,
    },
    Edit {
        revision: String,
    },
    Rebase {
        sources: Vec<String>,
        revisions: Vec<String>,
        destinations: Vec<String>,
        insert_after: Vec<String>,
        insert_before: Vec<String>,
        skip_emptied: bool,
    },
    Squash {
        sources: Vec<String>,
        destination: String,
        message: String,
        keep_emptied: bool,
        raw_paths: Vec<String>,
    },
    Abandon {
        revisions: Vec<String>,
    },
    Restore {
        from_revision: String,
        into_revision: String,
        raw_paths: Vec<String>,
    },
    BookmarkSet {
        name: String,
        revision: String,
        allow_backwards: bool,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParsedCommand {
    DisplayText(String),
    Server {
        args: Vec<String>,
    },
    Query {
        command: String,
        flag_args: Vec<String>,
        raw_paths: Vec<String>,
    },
    Write(WriteSpec),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CliUsageError {
    pub message: String,
}

impl std::fmt::Display for CliUsageError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

pub fn unsupported_command_message(cmd: &str) -> String {
    format!(
        "Error: Unsupported command `{cmd}` in jj-server.\nSupported commands: {}",
        SUPPORTED_COMMANDS.join(", ")
    )
}

fn interactive_rejected_message(flag: &str) -> String {
    format!(
        "Error: Interactive or editor flag `{flag}` is not supported in jj-server \
(no pagers, editors, or interactive prompts)."
    )
}

#[derive(Debug, Parser)]
#[command(
    name = "jj",
    about = "Lightweight jj-server CLI (jj-lite, agent-first, non-interactive)",
    disable_help_subcommand = true
)]
struct RawCli {
    #[arg(
        short = 'R',
        long = "repository",
        global = true,
        overrides_with = "repository",
        value_name = "DIR"
    )]
    repository: Option<PathBuf>,

    #[arg(long = "no-pager", global = true, action = ArgAction::SetTrue)]
    no_pager: bool,

    #[arg(
        long = "color",
        global = true,
        overrides_with = "color",
        value_name = "WHEN"
    )]
    color: Option<String>,

    #[arg(
        short = 'q',
        long = "quiet",
        global = true,
        action = ArgAction::SetTrue
    )]
    quiet: bool,

    #[arg(
        long = "ignore-working-copy",
        global = true,
        action = ArgAction::SetTrue
    )]
    ignore_working_copy: bool,

    #[arg(
        short = 'i',
        long = "interactive",
        global = true,
        hide = true,
        action = ArgAction::SetTrue
    )]
    interactive: bool,

    #[arg(
        long = "editor",
        global = true,
        hide = true,
        num_args = 0..=1,
        default_missing_value = ""
    )]
    editor: Option<String>,

    #[arg(
        long = "tool",
        global = true,
        hide = true,
        num_args = 0..=1,
        default_missing_value = ""
    )]
    tool: Option<String>,

    #[command(subcommand)]
    command: Option<RawTopCommand>,
}

#[derive(Debug, Subcommand)]
enum RawTopCommand {
    /// Show high-level repo status.
    #[command(visible_alias = "st")]
    Status(StatusArgs),
    /// Compare file contents between two commits.
    Diff(DiffArgs),
    /// Show revision history.
    Log(LogArgs),
    /// Show commit description and changes in a revision.
    Show(ShowArgs),
    /// Commands for working with the operation log.
    Op(OpArgs),
    /// Update the change description.
    Describe(DescribeArgs),
    /// Update the description and create a new change on top.
    Commit(CommitArgs),
    /// Create a new, empty change.
    New(NewArgs),
    /// Sets the specified revision as the working-copy revision.
    Edit(EditArgs),
    /// Move revisions to a different parent.
    Rebase(RebaseArgs),
    /// Move changes from a revision into another revision.
    Squash(SquashArgs),
    /// Abandon a revision.
    Abandon(AbandonArgs),
    /// Restore paths from another revision.
    Restore(RestoreArgs),
    /// Manage bookmarks.
    Bookmark(BookmarkArgs),
    /// jj-server workspace, build, and materialization commands.
    Server(ServerArgs),
    #[command(external_subcommand)]
    Other(Vec<String>),
}

#[derive(Debug, Args)]
struct StatusArgs {
    #[arg(value_name = "PATHS")]
    paths: Vec<String>,
}

#[derive(Debug, Args)]
struct DiffArgs {
    #[arg(long = "name-only", action = ArgAction::SetTrue)]
    name_only: bool,
    #[arg(short = 'r', long = "revision", visible_alias = "revisions")]
    revision: Option<String>,
    #[arg(short = 'f', long = "from")]
    from: Option<String>,
    #[arg(short = 't', long = "to")]
    to: Option<String>,
    #[arg(long = "stat", action = ArgAction::SetTrue)]
    stat: bool,
    #[arg(short = 's', long = "summary", action = ArgAction::SetTrue)]
    summary: bool,
    #[arg(long = "git", action = ArgAction::SetTrue)]
    git: bool,
    #[arg(value_name = "PATHS")]
    paths: Vec<String>,
}

#[derive(Debug, Args)]
struct LogArgs {
    #[arg(short = 'r', long = "revisions", visible_alias = "revision")]
    revisions: Vec<String>,
    #[arg(short = 'n', long = "limit")]
    limit: Option<usize>,
    #[arg(short = 'G', long = "no-graph", action = ArgAction::SetTrue)]
    no_graph: bool,
    #[arg(short = 'T', long = "template")]
    template: Option<String>,
    #[arg(value_name = "PATHS")]
    paths: Vec<String>,
}

#[derive(Debug, Args)]
struct ShowArgs {
    #[arg(value_name = "REVISION")]
    positional_rev: Option<String>,
    #[arg(short = 'r', long = "revision")]
    flag_rev: Option<String>,
    #[arg(long = "name-only", action = ArgAction::SetTrue)]
    name_only: bool,
    #[arg(long = "stat", action = ArgAction::SetTrue)]
    stat: bool,
    #[arg(short = 's', long = "summary", action = ArgAction::SetTrue)]
    summary: bool,
    #[arg(long = "git", action = ArgAction::SetTrue)]
    git: bool,
    #[arg(short = 'T', long = "template")]
    template: Option<String>,
}

#[derive(Debug, Args)]
struct OpArgs {
    #[command(subcommand)]
    command: Option<RawOpSubcommand>,
}

#[derive(Debug, Subcommand)]
enum RawOpSubcommand {
    /// Show the operation log.
    Log(OpLogArgs),
    #[command(external_subcommand)]
    Other(Vec<String>),
}

#[derive(Debug, Args)]
struct OpLogArgs {
    #[arg(short = 'n', long = "limit")]
    limit: Option<usize>,
    #[arg(short = 'G', long = "no-graph", action = ArgAction::SetTrue)]
    no_graph: bool,
    #[arg(short = 'T', long = "template")]
    template: Option<String>,
}

#[derive(Debug, Args)]
struct DescribeArgs {
    #[arg(value_name = "REVISION")]
    positional_rev: Option<String>,
    #[arg(short = 'r', long = "revision")]
    flag_rev: Option<String>,
    #[arg(short = 'm', long = "message", action = ArgAction::Append)]
    messages: Vec<String>,
}

#[derive(Debug, Args)]
struct CommitArgs {
    #[arg(short = 'm', long = "message", action = ArgAction::Append)]
    messages: Vec<String>,
    #[arg(value_name = "PATHS")]
    paths: Vec<String>,
}

#[derive(Debug, Args)]
struct NewArgs {
    #[arg(short = 'r', long = "revisions", visible_alias = "revision")]
    flag_revs: Vec<String>,
    #[arg(short = 'm', long = "message", action = ArgAction::Append)]
    messages: Vec<String>,
    #[arg(long = "no-edit", action = ArgAction::SetTrue)]
    no_edit: bool,
    #[arg(value_name = "REVISIONS")]
    positional_revs: Vec<String>,
}

#[derive(Debug, Args)]
struct EditArgs {
    #[arg(value_name = "REVISION")]
    positional_rev: Option<String>,
    #[arg(short = 'r', long = "revision")]
    flag_rev: Option<String>,
}

#[derive(Debug, Args)]
struct RebaseArgs {
    #[arg(short = 's', long = "source")]
    sources: Vec<String>,
    #[arg(short = 'r', long = "revisions", visible_alias = "revision")]
    revisions: Vec<String>,
    #[arg(short = 'd', long = "destination", visible_alias = "onto")]
    destinations: Vec<String>,
    #[arg(short = 'A', long = "insert-after", visible_alias = "after")]
    insert_after: Vec<String>,
    #[arg(short = 'B', long = "insert-before", visible_alias = "before")]
    insert_before: Vec<String>,
    #[arg(long = "skip-emptied", action = ArgAction::SetTrue)]
    skip_emptied: bool,
}

#[derive(Debug, Args)]
struct SquashArgs {
    #[arg(short = 'r', long = "from", visible_alias = "revision")]
    sources: Vec<String>,
    #[arg(
        short = 't',
        long = "into",
        visible_alias = "to",
        visible_alias = "destination"
    )]
    into: Option<String>,
    #[arg(short = 'm', long = "message", action = ArgAction::Append)]
    messages: Vec<String>,
    #[arg(short = 'u', long = "use-destination-message", action = ArgAction::SetTrue)]
    use_destination_message: bool,
    #[arg(short = 'k', long = "keep-emptied", action = ArgAction::SetTrue)]
    keep_emptied: bool,
    #[arg(value_name = "PATHS")]
    paths: Vec<String>,
}

#[derive(Debug, Args)]
struct AbandonArgs {
    #[arg(short = 'r', long = "revisions", visible_alias = "revision")]
    flag_revs: Vec<String>,
    #[arg(value_name = "REVISIONS")]
    positional_revs: Vec<String>,
}

#[derive(Debug, Args)]
struct RestoreArgs {
    #[arg(short = 'f', long = "from")]
    from: Option<String>,
    #[arg(short = 't', long = "into", visible_alias = "to")]
    into: Option<String>,
    #[arg(value_name = "PATHS")]
    paths: Vec<String>,
}

#[derive(Debug, Args)]
struct BookmarkArgs {
    #[command(subcommand)]
    command: Option<RawBookmarkSubcommand>,
}

#[derive(Debug, Subcommand)]
enum RawBookmarkSubcommand {
    /// Create or update a bookmark to point to a certain commit.
    Set(BookmarkSetArgs),
    #[command(external_subcommand)]
    Other(Vec<String>),
}

#[derive(Debug, Args)]
struct BookmarkSetArgs {
    #[arg(value_name = "NAME")]
    name: Option<String>,
    #[arg(short = 'r', long = "revision", visible_alias = "to")]
    revision: Option<String>,
    #[arg(short = 'B', long = "allow-backwards", action = ArgAction::SetTrue)]
    allow_backwards: bool,
}

#[derive(Debug, Args)]
struct ServerArgs {
    #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
    args: Vec<String>,
}

fn find_forbidden_flag(tokens: &[String]) -> Option<String> {
    for tok in tokens {
        if tok == "--" {
            break;
        }
        if tok == "-i" || tok == "--interactive" {
            return Some(tok.clone());
        }
        if tok == "--editor" || tok.starts_with("--editor=") {
            return Some("--editor".to_string());
        }
        if tok == "--tool" || tok.starts_with("--tool=") {
            return Some("--tool".to_string());
        }
    }
    None
}

/// Extracts any trailing global options passed after `jj server ...` while preserving
/// subcommand flags and arguments for `ServerSubcommands::execute`.
fn strip_globals_from_server_args(
    raw: &[String],
    globals: &mut GlobalOptions,
) -> Result<Vec<String>, CliUsageError> {
    let mut out = Vec::with_capacity(raw.len());
    let mut i = 0;
    let mut after_dd = false;

    while i < raw.len() {
        let tok = &raw[i];
        if after_dd {
            out.push(tok.clone());
            i += 1;
            continue;
        }
        if tok == "--" {
            after_dd = true;
            out.push(tok.clone());
            i += 1;
            continue;
        }
        if tok == "-i" || tok == "--interactive" {
            return Err(CliUsageError {
                message: interactive_rejected_message(tok),
            });
        }
        if tok == "--editor" || tok.starts_with("--editor=") {
            return Err(CliUsageError {
                message: interactive_rejected_message("--editor"),
            });
        }
        if tok == "--tool" || tok.starts_with("--tool=") {
            return Err(CliUsageError {
                message: interactive_rejected_message("--tool"),
            });
        }
        if tok == "-R" || tok == "--repository" {
            let Some(val) = raw.get(i + 1) else {
                return Err(CliUsageError {
                    message: format!("Error: `{tok}` requires a directory path."),
                });
            };
            globals.repository = Some(PathBuf::from(val));
            i += 2;
            continue;
        }
        if let Some(val) = tok.strip_prefix("--repository=") {
            globals.repository = Some(PathBuf::from(val));
            i += 1;
            continue;
        }
        if let Some(val) = tok.strip_prefix("-R") {
            if !val.is_empty() {
                globals.repository = Some(PathBuf::from(val.strip_prefix('=').unwrap_or(val)));
                i += 1;
                continue;
            }
        }
        if tok == "--no-pager" {
            globals.no_pager = true;
            i += 1;
            continue;
        }
        if tok == "--quiet" || tok == "-q" {
            globals.quiet = true;
            i += 1;
            continue;
        }
        if tok == "--ignore-working-copy" {
            globals.ignore_working_copy = true;
            i += 1;
            continue;
        }
        if tok == "--color" {
            let Some(val) = raw.get(i + 1) else {
                return Err(CliUsageError {
                    message: "Error: `--color` requires a value (always, never, auto).".into(),
                });
            };
            globals.color = Some(val.clone());
            i += 2;
            continue;
        }
        if let Some(val) = tok.strip_prefix("--color=") {
            globals.color = Some(val.to_string());
            i += 1;
            continue;
        }

        out.push(tok.clone());
        i += 1;
    }
    Ok(out)
}

pub fn parse_cli_args(args: &[String]) -> Result<(GlobalOptions, ParsedCommand), CliUsageError> {
    let mut argv = Vec::with_capacity(args.len() + 1);
    argv.push("jj".to_string());
    argv.extend_from_slice(args);

    let raw = match RawCli::try_parse_from(&argv) {
        Ok(parsed) => parsed,
        Err(err) => {
            return match err.kind() {
                ErrorKind::DisplayHelp | ErrorKind::DisplayVersion => Ok((
                    GlobalOptions::default(),
                    ParsedCommand::DisplayText(err.to_string()),
                )),
                _ => {
                    if let Some(flag) = find_forbidden_flag(args) {
                        Err(CliUsageError {
                            message: interactive_rejected_message(&flag),
                        })
                    } else {
                        Err(CliUsageError {
                            message: err.to_string().trim_end().to_string(),
                        })
                    }
                }
            };
        }
    };

    if raw.interactive {
        return Err(CliUsageError {
            message: interactive_rejected_message("-i/--interactive"),
        });
    }
    if raw.editor.is_some() {
        return Err(CliUsageError {
            message: interactive_rejected_message("--editor"),
        });
    }
    if raw.tool.is_some() {
        return Err(CliUsageError {
            message: interactive_rejected_message("--tool"),
        });
    }

    let mut globals = GlobalOptions {
        repository: raw.repository,
        no_pager: raw.no_pager,
        color: raw.color,
        quiet: raw.quiet,
        ignore_working_copy: raw.ignore_working_copy,
    };

    let Some(cmd) = raw.command else {
        return Err(CliUsageError {
            message: format!(
                "Error: A subcommand is required.\nSupported commands: {}",
                SUPPORTED_COMMANDS.join(", ")
            ),
        });
    };

    let parsed = match cmd {
        RawTopCommand::Server(c) => {
            let sub_args = strip_globals_from_server_args(&c.args, &mut globals)?;
            ParsedCommand::Server { args: sub_args }
        }

        RawTopCommand::Status(s) => ParsedCommand::Query {
            command: "status".to_string(),
            flag_args: Vec::new(),
            raw_paths: s.paths,
        },

        RawTopCommand::Diff(d) => {
            if d.revision.is_some() && (d.from.is_some() || d.to.is_some()) {
                return Err(CliUsageError {
                    message:
                        "Error: `jj diff` cannot combine `-r/--revision` with `--from`/`--to`."
                            .into(),
                });
            }
            let mut flag_args = Vec::new();
            if d.name_only {
                flag_args.push("--name-only".to_string());
            }
            if d.stat {
                flag_args.push("--stat".to_string());
            }
            if d.summary {
                flag_args.push("--summary".to_string());
            }
            if d.git {
                flag_args.push("--git".to_string());
            }
            if let Some(rev) = d.revision {
                flag_args.push("-r".to_string());
                flag_args.push(rev);
            }
            if let Some(from) = d.from {
                flag_args.push("--from".to_string());
                flag_args.push(from);
            }
            if let Some(to) = d.to {
                flag_args.push("--to".to_string());
                flag_args.push(to);
            }
            ParsedCommand::Query {
                command: "diff".to_string(),
                flag_args,
                raw_paths: d.paths,
            }
        }

        RawTopCommand::Log(l) => {
            let mut flag_args = Vec::new();
            for rev in l.revisions {
                flag_args.push("-r".to_string());
                flag_args.push(rev);
            }
            if let Some(limit) = l.limit {
                flag_args.push("-n".to_string());
                flag_args.push(limit.to_string());
            }
            if l.no_graph {
                flag_args.push("--no-graph".to_string());
            }
            if let Some(tmpl) = l.template {
                flag_args.push("-T".to_string());
                flag_args.push(tmpl);
            }
            ParsedCommand::Query {
                command: "log".to_string(),
                flag_args,
                raw_paths: l.paths,
            }
        }

        RawTopCommand::Show(s) => {
            if s.positional_rev.is_some() && s.flag_rev.is_some() {
                return Err(CliUsageError {
                    message:
                        "Error: `jj show` cannot specify both positional `[revision]` and `-r`."
                            .into(),
                });
            }
            let rev = s.flag_rev.or(s.positional_rev);
            let mut flag_args = Vec::new();
            let has_extra_flags =
                s.name_only || s.stat || s.summary || s.git || s.template.is_some();
            if let Some(r) = rev {
                flag_args.push(r);
            } else if has_extra_flags {
                flag_args.push("@".to_string());
            }
            if s.name_only {
                flag_args.push("--name-only".to_string());
            }
            if s.stat {
                flag_args.push("--stat".to_string());
            }
            if s.summary {
                flag_args.push("--summary".to_string());
            }
            if s.git {
                flag_args.push("--git".to_string());
            }
            if let Some(tmpl) = s.template {
                flag_args.push("-T".to_string());
                flag_args.push(tmpl);
            }
            ParsedCommand::Query {
                command: "show".to_string(),
                flag_args,
                raw_paths: Vec::new(),
            }
        }

        RawTopCommand::Op(op) => match op.command {
            Some(RawOpSubcommand::Log(l)) => {
                let mut flag_args = Vec::new();
                if let Some(limit) = l.limit {
                    flag_args.push("-n".to_string());
                    flag_args.push(limit.to_string());
                }
                if l.no_graph {
                    flag_args.push("--no-graph".to_string());
                }
                if let Some(tmpl) = l.template {
                    flag_args.push("-T".to_string());
                    flag_args.push(tmpl);
                }
                ParsedCommand::Query {
                    command: "op log".to_string(),
                    flag_args,
                    raw_paths: Vec::new(),
                }
            }
            Some(RawOpSubcommand::Other(other)) => {
                if let Some(flag) = find_forbidden_flag(&other) {
                    return Err(CliUsageError {
                        message: interactive_rejected_message(&flag),
                    });
                }
                let sub = other.first().map(String::as_str).unwrap_or("");
                let full = if sub.is_empty() {
                    "op".to_string()
                } else {
                    format!("op {sub}")
                };
                return Err(CliUsageError {
                    message: unsupported_command_message(&full),
                });
            }
            None => {
                return Err(CliUsageError {
                    message: unsupported_command_message("op"),
                });
            }
        },

        RawTopCommand::Describe(d) => {
            if d.messages.is_empty() {
                return Err(CliUsageError {
                    message: "Error: `jj describe` requires `-m <message>` \
(interactive editors are disabled in jj-server)."
                        .into(),
                });
            }
            if d.positional_rev.is_some() && d.flag_rev.is_some() {
                return Err(CliUsageError {
                    message:
                        "Error: `jj describe` cannot specify both positional `[revision]` and `-r`."
                            .into(),
                });
            }
            let revision = d
                .flag_rev
                .or(d.positional_rev)
                .unwrap_or_else(|| "@".to_string());
            ParsedCommand::Write(WriteSpec::Describe {
                revision,
                message: d.messages.join("\n\n"),
            })
        }

        RawTopCommand::Commit(c) => {
            if c.messages.is_empty() {
                return Err(CliUsageError {
                    message: "Error: `jj commit` requires `-m <message>` \
(interactive editors are disabled in jj-server)."
                        .into(),
                });
            }
            ParsedCommand::Write(WriteSpec::Commit {
                message: c.messages.join("\n\n"),
                raw_paths: c.paths,
            })
        }

        RawTopCommand::New(n) => {
            let mut revs = n.flag_revs;
            revs.extend(n.positional_revs);
            if revs.is_empty() {
                revs.push("@".to_string());
            }
            ParsedCommand::Write(WriteSpec::New {
                parent_revisions: revs,
                message: n.messages.join("\n\n"),
                no_edit: n.no_edit,
            })
        }

        RawTopCommand::Edit(e) => {
            if e.positional_rev.is_some() && e.flag_rev.is_some() {
                return Err(CliUsageError {
                    message:
                        "Error: `jj edit` cannot specify both positional `<revision>` and `-r`."
                            .into(),
                });
            }
            let Some(revision) = e.flag_rev.or(e.positional_rev) else {
                return Err(CliUsageError {
                    message: "Error: `jj edit` requires a `<revision>` argument.".into(),
                });
            };
            ParsedCommand::Write(WriteSpec::Edit { revision })
        }

        RawTopCommand::Rebase(r) => {
            if !r.sources.is_empty() && !r.revisions.is_empty() {
                return Err(CliUsageError {
                    message:
                        "Error: `jj rebase` cannot specify both `-s/--source` and `-r/--revisions`."
                            .into(),
                });
            }
            if r.destinations.is_empty() && r.insert_after.is_empty() && r.insert_before.is_empty()
            {
                return Err(CliUsageError {
                    message: "Error: `jj rebase` requires `-d/--destination`, \
`-A/--insert-after`, or `-B/--insert-before`."
                        .into(),
                });
            }
            ParsedCommand::Write(WriteSpec::Rebase {
                sources: r.sources,
                revisions: r.revisions,
                destinations: r.destinations,
                insert_after: r.insert_after,
                insert_before: r.insert_before,
                skip_emptied: r.skip_emptied,
            })
        }

        RawTopCommand::Squash(s) => {
            if s.use_destination_message && !s.messages.is_empty() {
                return Err(CliUsageError {
                    message: "Error: `jj squash` cannot combine `-m/--message` with \
`-u/--use-destination-message`."
                        .into(),
                });
            }
            let sources = if s.sources.is_empty() {
                vec!["@".to_string()]
            } else {
                s.sources
            };
            let destination = s.into.unwrap_or_else(|| "@-".to_string());
            ParsedCommand::Write(WriteSpec::Squash {
                sources,
                destination,
                message: s.messages.join("\n\n"),
                keep_emptied: s.keep_emptied,
                raw_paths: s.paths,
            })
        }

        RawTopCommand::Abandon(a) => {
            let mut revisions = a.flag_revs;
            revisions.extend(a.positional_revs);
            if revisions.is_empty() {
                revisions.push("@".to_string());
            }
            ParsedCommand::Write(WriteSpec::Abandon { revisions })
        }

        RawTopCommand::Restore(r) => ParsedCommand::Write(WriteSpec::Restore {
            from_revision: r.from.unwrap_or_else(|| "@-".to_string()),
            into_revision: r.into.unwrap_or_else(|| "@".to_string()),
            raw_paths: r.paths,
        }),

        RawTopCommand::Bookmark(b) => match b.command {
            Some(RawBookmarkSubcommand::Set(set)) => {
                let Some(name) = set.name else {
                    return Err(CliUsageError {
                        message: "Error: `jj bookmark set` requires a `<name>` argument.".into(),
                    });
                };
                ParsedCommand::Write(WriteSpec::BookmarkSet {
                    name,
                    revision: set.revision.unwrap_or_else(|| "@".to_string()),
                    allow_backwards: set.allow_backwards,
                })
            }
            Some(RawBookmarkSubcommand::Other(other)) => {
                if let Some(flag) = find_forbidden_flag(&other) {
                    return Err(CliUsageError {
                        message: interactive_rejected_message(&flag),
                    });
                }
                let sub = other.first().map(String::as_str).unwrap_or("");
                let full = if sub.is_empty() {
                    "bookmark".to_string()
                } else {
                    format!("bookmark {sub}")
                };
                return Err(CliUsageError {
                    message: unsupported_command_message(&full),
                });
            }
            None => {
                return Err(CliUsageError {
                    message: unsupported_command_message("bookmark"),
                });
            }
        },

        RawTopCommand::Other(other) => {
            if let Some(flag) = find_forbidden_flag(&other) {
                return Err(CliUsageError {
                    message: interactive_rejected_message(&flag),
                });
            }
            let top = other.first().map(String::as_str).unwrap_or("<unknown>");
            return Err(CliUsageError {
                message: unsupported_command_message(top),
            });
        }
    };

    Ok((globals, parsed))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn s(items: &[&str]) -> Vec<String> {
        items.iter().map(|x| (*x).to_string()).collect()
    }

    #[test]
    fn globals_accepted_before_and_after_subcommands() {
        let (g1, cmd1) =
            parse_cli_args(&s(&["-R", "/tmp/ws", "--no-pager", "st", "--color=never"])).unwrap();
        assert_eq!(g1.repository, Some(PathBuf::from("/tmp/ws")));
        assert!(g1.no_pager);
        assert_eq!(g1.color.as_deref(), Some("never"));
        assert_eq!(
            cmd1,
            ParsedCommand::Query {
                command: "status".into(),
                flag_args: vec![],
                raw_paths: vec![]
            }
        );

        let (g2, cmd2) = parse_cli_args(&s(&[
            "server",
            "test",
            "-R",
            "/tmp/ws2",
            "--quiet",
            "--ignore-working-copy",
            "@-",
            "//shop/...",
        ]))
        .unwrap();
        assert_eq!(g2.repository, Some(PathBuf::from("/tmp/ws2")));
        assert!(g2.quiet);
        assert!(g2.ignore_working_copy);
        assert_eq!(
            cmd2,
            ParsedCommand::Server {
                args: s(&["test", "@-", "//shop/..."])
            }
        );
    }

    #[test]
    fn interactive_editor_and_tool_flags_rejected() {
        for bad in [
            &["commit", "-i"][..],
            &["squash", "--interactive"][..],
            &["-i", "status"][..],
            &["describe", "--editor"][..],
            &["describe", "--editor=vim", "-m", "hi"][..],
            &["diff", "--tool", "meld"][..],
            &["split", "-i"][..],
        ] {
            let err = parse_cli_args(&s(bad)).expect_err("must reject interactive flag");
            assert!(
                err.message
                    .contains("no pagers, editors, or interactive prompts"),
                "unexpected message: {}",
                err.message
            );
        }
    }

    #[test]
    fn unsupported_commands_list_full_supported_set() {
        for bad in [
            &["git", "push"][..],
            &["split"][..],
            &["op", "undo"][..],
            &["bookmark", "list"][..],
        ] {
            let err = parse_cli_args(&s(bad)).expect_err("must reject unsupported command");
            for expected in SUPPORTED_COMMANDS {
                assert!(
                    err.message.contains(expected),
                    "missing {expected} in {}",
                    err.message
                );
            }
        }
    }

    #[test]
    fn describe_and_commit_require_m_and_join_multiple_messages() {
        assert!(parse_cli_args(&s(&["describe"])).is_err());
        assert!(parse_cli_args(&s(&["commit"])).is_err());

        let (_, cmd) =
            parse_cli_args(&s(&["describe", "@-", "-m", "title", "-m", "body"])).unwrap();
        assert_eq!(
            cmd,
            ParsedCommand::Write(WriteSpec::Describe {
                revision: "@-".into(),
                message: "title\n\nbody".into(),
            })
        );
    }
}
