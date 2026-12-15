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

//! Standalone Jujutsu client backed by jj-server gRPC stores (`BackendService`,
//! `OpStoreService`, `StoreExt`, and optional per-node `jj-cache`).

#![allow(clippy::result_large_err)]

pub mod backend;
pub mod cache_client;
pub mod config;
pub mod op_heads_store;
pub mod op_store;
pub mod vfs_working_copy;

use std::collections::HashSet;
use std::fs;
use std::path::Path;
use std::sync::Arc;

use anyhow::{bail, Context, Result};
use jjserver_proto::jjserver::v1::{EnsureRepositoryRequest, ObjectFormat as ProtoObjectFormat};
use jjserver_proto::commit_store::backend::RegisterRepositoryRequest;
use jj_lib::backend::CommitId;
use jj_lib::object_id::{ObjectId as _, PrefixResolution};
use jj_lib::ref_name::{RefName, WorkspaceNameBuf};
use jj_lib::repo::{ReadonlyRepo, Repo as _, StoreFactories};
use jj_lib::settings::UserSettings;
use jj_lib::signing::Signer;
use jj_lib::working_copy::WorkingCopyFactory as _;
use jj_lib::workspace::{default_working_copy_factory, WorkingCopyFactories, Workspace};
use jj_lib::workspace_store::{SimpleWorkspaceStore, WorkspaceStore as _};
use tonic::Code;

use crate::backend::JjServerBackend;
use crate::config::{
    reject_jj_lite_workspace_marker, run_on_tokio, JjServerRpcClients, JjRepoConfig,
    ObjectHashFormat, JJSERVER_STORE_TYPE,
};
use crate::op_heads_store::JjServerOpHeadsStore;
use crate::op_store::JjServerOpStore;
use crate::vfs_working_copy::{JjServerVfsWorkingCopyFactory, JJSERVER_VFS_WC_TYPE};

/// Registers the `jjserver` custom `Backend`, `OpStore`, and `OpHeadsStore` factories for
/// `CliRunner::init().add_store_factories(...)`.
pub fn create_store_factories() -> StoreFactories {
    let mut factories = StoreFactories::empty();
    factories.add_backend(
        JJSERVER_STORE_TYPE,
        Box::new(|settings, store_path| Ok(Box::new(JjServerBackend::load(settings, store_path)?))),
    );
    factories.add_op_store(
        JJSERVER_STORE_TYPE,
        Box::new(|settings, store_path, root_data| {
            Ok(Box::new(JjServerOpStore::load(settings, store_path, root_data)?))
        }),
    );
    factories.add_op_heads_store(
        JJSERVER_STORE_TYPE,
        Box::new(|settings, store_path| {
            Ok(Box::new(JjServerOpHeadsStore::load(settings, store_path)?))
        }),
    );
    factories
}

/// Registers the `"jjserver-vfs"` custom `WorkingCopyFactory` for
/// `CliRunner::init().add_working_copy_factories(...)`.
pub fn create_working_copy_factories() -> WorkingCopyFactories {
    let mut factories = WorkingCopyFactories::new();
    factories.insert(
        JJSERVER_VFS_WC_TYPE.to_owned(),
        Box::new(JjServerVfsWorkingCopyFactory::new(None)),
    );
    factories
}

/// Ensures `(project_id, repo_id)` exists on `jj-server` without creating a `jj-lite` `cc_wc_state`
/// row, returning the authoritative `ObjectHashFormat` reported by the server.
pub async fn ensure_remote_repository(cfg: &JjRepoConfig) -> Result<ObjectHashFormat> {
    cfg.validate()?;
    let rpc = JjServerRpcClients::from_config(cfg)?;
    let project_id = cfg.project_id.clone();
    let repo_id = cfg.repo_id.clone();
    let fallback_format = cfg.object_format;

    let res = run_on_tokio(async move {
        rpc.retry_transient(|| {
            let mut cli = rpc.store_ext();
            let req = EnsureRepositoryRequest {
                project_id: project_id.clone(),
                repo_id: repo_id.clone(),
            };
            async move { cli.ensure_repository(req).await.map(|r| r.into_inner()) }
        })
        .await
    })
    .await;

    match res {
        Ok(resp) => {
            let proto_fmt = ProtoObjectFormat::try_from(resp.object_format)
                .unwrap_or(ProtoObjectFormat::Unspecified);
            Ok(ObjectHashFormat::from_proto(proto_fmt, fallback_format))
        }
        Err(status) if status.code() == Code::Unimplemented && cfg.project_id == "default" => {
            // Backward-compatible fallback for older servers hosting only `BackendService` on
            // the `"default"` project.
            let rpc = JjServerRpcClients::from_config(cfg)?;
            let repo_name = cfg.repo_id.clone();
            run_on_tokio(async move {
                rpc.retry_transient(|| {
                    let mut cli = rpc.backend();
                    let req = RegisterRepositoryRequest { name: Some(repo_name.clone()) };
                    async move { cli.register_repository(req).await.map(|r| r.into_inner()) }
                })
                .await
            })
            .await
            .context("BackendService.RegisterRepository fallback failed")?;
            Ok(fallback_format)
        }
        Err(status) => Err(anyhow::Error::new(status)).with_context(|| {
            format!("StoreExt.EnsureRepository({}/{})", cfg.project_id, cfg.repo_id)
        }),
    }
}

/// Initializes a local `jj` workspace at `workspace_root` with
/// `.jj/repo/{store,op_store,op_heads}/type` = `"jjserver"`, loads the live remote head (preserving
/// any existing commits/operations written by `jj-lite` or other `jj` workspaces), and
/// checks out a fresh working-copy commit onto `base_commit_hex` (or `main` / single head / root).
pub async fn init_jj_workspace(
    settings: &UserSettings,
    workspace_root: &Path,
    cfg: JjRepoConfig,
    workspace_name: WorkspaceNameBuf,
    base_commit_hex: Option<&str>,
    skip_ensure_repo: bool,
) -> Result<(Workspace, Arc<ReadonlyRepo>)> {
    init_jj_workspace_with_vfs(
        settings,
        workspace_root,
        cfg,
        workspace_name,
        base_commit_hex,
        skip_ensure_repo,
        None,
        &[],
    )
    .await
}

/// Initializes a `jj` workspace backed either by the default local-disk working copy
/// (`vfs_socket = None`) or by `JjServerVfsWorkingCopy` (`vfs_socket = Some(socket_path)`),
/// skipping full-tree disk materialization and invoking `jj-vfs` `SwapBase` in O(1).
///
/// Any `extra_head_hexes` are resolved and indexed via `tx.repo_mut().add_head(...)` inside the
/// initial transaction (without checking them out), making additional branch tips immediately
/// addressable for multi-parent commands such as `jj new <p1> <p2> ... <pN>`.
#[allow(clippy::too_many_arguments)]
pub async fn init_jj_workspace_with_vfs(
    settings: &UserSettings,
    workspace_root: &Path,
    mut cfg: JjRepoConfig,
    workspace_name: WorkspaceNameBuf,
    base_commit_hex: Option<&str>,
    skip_ensure_repo: bool,
    vfs_socket: Option<&Path>,
    extra_head_hexes: &[String],
) -> Result<(Workspace, Arc<ReadonlyRepo>)> {
    reject_jj_lite_workspace_marker(workspace_root)?;
    cfg.validate()?;

    fs::create_dir_all(workspace_root)
        .with_context(|| format!("create workspace directory {}", workspace_root.display()))?;
    let jj_dir = workspace_root.join(".jj");
    if jj_dir.exists() {
        bail!("destination repo ({}) already exists", jj_dir.display());
    }

    if !skip_ensure_repo {
        cfg.object_format = ensure_remote_repository(&cfg).await?;
    }

    fs::create_dir(&jj_dir).with_context(|| format!("create {}", jj_dir.display()))?;
    let setup_result: Result<(Workspace, Arc<ReadonlyRepo>)> = async {
        let repo_dir = jj_dir.join("repo");
        fs::create_dir(&repo_dir).with_context(|| format!("create {}", repo_dir.display()))?;

        let signer = Signer::from_settings(settings).context("initialize commit signer")?;
        let cfg_backend = cfg.clone();
        let cfg_op_store = cfg.clone();
        let cfg_op_heads = cfg.clone();

        let init_repo = ReadonlyRepo::init(
            settings,
            &repo_dir,
            &|s, p| Ok(Box::new(JjServerBackend::init(s, p, &cfg_backend)?)),
            signer,
            &|s, p, root_data| Ok(Box::new(JjServerOpStore::init(s, p, root_data, &cfg_op_store)?)),
            &|s, p, root_op_id| {
                Ok(Box::new(JjServerOpHeadsStore::init(s, p, root_op_id, &cfg_op_heads)?))
            },
            ReadonlyRepo::default_index_store_initializer(),
            ReadonlyRepo::default_submodule_store_initializer(),
        )
        .await
        .context("initialize jjserver ReadonlyRepo")?;

        // Load live remote op head(s) so existing `jj-lite`/`jj` operations are preserved and any
        // multi-head state is reconciled cleanly rather than forking from root_operation.
        let repo = init_repo
            .loader()
            .load_at_head()
            .await
            .context("load live repository state at head")?;

        let (base_commit, add_foreign_head) =
            resolve_initial_base_commit(&repo, &cfg, base_commit_hex).await?;
        let extra_head_commits =
            resolve_extra_head_commits(&repo, &cfg, base_commit.id(), extra_head_hexes).await?;

        let working_copy_state_path = jj_dir.join("working_copy");
        fs::create_dir(&working_copy_state_path)
            .with_context(|| format!("create {}", working_copy_state_path.display()))?;

        let mut tx = repo.start_transaction();
        if add_foreign_head {
            tx.repo_mut().add_head(&base_commit).await.context("index base commit")?;
        }
        for extra_commit in &extra_head_commits {
            if !tx.repo().view().heads().contains(extra_commit.id()) {
                tx.repo_mut().add_head(extra_commit).await.with_context(|| {
                    format!("index --extra-head commit {}", extra_commit.id().hex())
                })?;
            }
        }
        let wc_commit = tx
            .repo_mut()
            .check_out(workspace_name.clone(), &base_commit)
            .await
            .context("check out initial workspace commit")?;
        let repo = tx
            .commit(format!("add workspace '{}'", workspace_name.as_symbol()))
            .await
            .context("publish initial workspace operation")?;

        let working_copy = if let Some(sock) = vfs_socket {
            let vfs_factory = JjServerVfsWorkingCopyFactory::new(Some(sock.to_path_buf()));
            vfs_factory
                .init_working_copy(
                    repo.store().clone(),
                    workspace_root.to_path_buf(),
                    working_copy_state_path.clone(),
                    repo.op_id().clone(),
                    workspace_name,
                    repo.settings(),
                )
                .context("initialize jjserver-vfs working copy")?
        } else {
            let wc_factory = default_working_copy_factory();
            wc_factory
                .init_working_copy(
                    repo.store().clone(),
                    workspace_root.to_path_buf(),
                    working_copy_state_path.clone(),
                    repo.op_id().clone(),
                    workspace_name,
                    repo.settings(),
                )
                .context("initialize local working copy")?
        };
        let wc_type_path = working_copy_state_path.join("type");
        fs::write(&wc_type_path, working_copy.name())
            .with_context(|| format!("write {}", wc_type_path.display()))?;

        let canonical_repo_dir = fs::canonicalize(&repo_dir)
            .with_context(|| format!("canonicalize {}", repo_dir.display()))?;
        let mut workspace =
            Workspace::new(workspace_root, canonical_repo_dir, working_copy, repo.loader().clone())
                .context("construct Workspace")?;

        // For jjserver-vfs, always issue SwapBase (O(1), zero full-tree disk materialization);
        // for local working copy, materialize the base commit tree onto disk.
        if vfs_socket.is_some() || base_commit.id() != repo.store().root_commit_id() {
            workspace
                .check_out(repo.op_id().clone(), None, &wc_commit)
                .await
                .context("check out initial base commit tree into working copy")?;
        }

        let workspace_store =
            SimpleWorkspaceStore::load(&repo_dir).context("load SimpleWorkspaceStore")?;
        workspace_store
            .add(workspace.workspace_name(), workspace.workspace_root())
            .context("record workspace path")?;

        Ok((workspace, repo))
    }
    .await;

    if setup_result.is_err() {
        let _ = fs::remove_dir_all(&jj_dir);
    }
    setup_result
}

async fn resolve_commit_hex_or_prefix(
    repo: &Arc<ReadonlyRepo>,
    cfg: &JjRepoConfig,
    flag_name: &str,
    raw_hex: &str,
) -> Result<jj_lib::commit::Commit> {
    let expected_hex_len = cfg.object_format.id_len() * 2;
    let commit_id = if raw_hex.len() == expected_hex_len {
        let bytes = hex::decode(raw_hex)
            .with_context(|| format!("invalid hex {flag_name} commit id {raw_hex:?}"))?;
        CommitId::from_bytes(&bytes)
    } else {
        let backend = JjServerBackend::from_config(cfg)?;
        match backend
            .resolve_commit_prefix(raw_hex)
            .await
            .with_context(|| format!("resolve {flag_name} prefix"))?
        {
            PrefixResolution::SingleMatch(id) => id,
            PrefixResolution::AmbiguousMatch => {
                bail!("{flag_name} commit prefix {raw_hex:?} is ambiguous")
            }
            PrefixResolution::NoMatch => {
                bail!("{flag_name} commit prefix {raw_hex:?} not found in project {:?}", cfg.project_id)
            }
        }
    };
    repo.store()
        .get_commit_async(&commit_id)
        .await
        .with_context(|| format!("read {flag_name} commit {raw_hex}"))
}

async fn resolve_extra_head_commits(
    repo: &Arc<ReadonlyRepo>,
    cfg: &JjRepoConfig,
    base_commit_id: &CommitId,
    extra_head_hexes: &[String],
) -> Result<Vec<jj_lib::commit::Commit>> {
    let mut seen = HashSet::new();
    seen.insert(base_commit_id.clone());
    seen.insert(repo.store().root_commit_id().clone());
    let mut commits = Vec::new();
    for raw in extra_head_hexes {
        for token in raw.split(',').map(str::trim).filter(|s| !s.is_empty()) {
            let commit = resolve_commit_hex_or_prefix(repo, cfg, "--extra-head", token).await?;
            if seen.insert(commit.id().clone()) {
                commits.push(commit);
            }
        }
    }
    Ok(commits)
}

async fn resolve_initial_base_commit(
    repo: &Arc<ReadonlyRepo>,
    cfg: &JjRepoConfig,
    base_commit_hex: Option<&str>,
) -> Result<(jj_lib::commit::Commit, bool)> {
    if let Some(raw_hex) = base_commit_hex.map(str::trim).filter(|s| !s.is_empty()) {
        let commit = resolve_commit_hex_or_prefix(repo, cfg, "--base", raw_hex).await?;
        let is_foreign = !repo.view().heads().contains(commit.id());
        return Ok((commit, is_foreign));
    }

    if let Some(main_id) = repo.view().get_local_bookmark(RefName::new("main")).as_normal() {
        let commit =
            repo.store().get_commit_async(main_id).await.context("read main bookmark commit")?;
        return Ok((commit, false));
    }

    if repo.view().heads().len() == 1 {
        if let Some(head_id) = repo.view().heads().iter().next() {
            let commit = repo
                .store()
                .get_commit_async(head_id)
                .await
                .context("read single repository head commit")?;
            return Ok((commit, false));
        }
    }

    Ok((repo.store().root_commit(), false))
}
