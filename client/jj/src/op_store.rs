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

//! Custom `jj-lib` `OpStore` implementation calling `OpStoreService` and
//! `StoreExt::ResolveOperationPrefix`.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt::{Debug, Formatter};
use std::path::Path;
use std::time::SystemTime;

use async_trait::async_trait;
use jjserver_proto::jjserver::v1::{
    resolve_operation_prefix_response, ResolveOperationPrefixRequest,
};
use jjserver_proto::commit_store::op_store::{
    CommitPredecessors, Operation as ProtoOperation, OperationMetadata as ProtoOperationMetadata,
    ReadOperationRequest, ReadViewRequest, RefTarget as ProtoRefTarget, RefTargetTerm,
    RemoteRef as ProtoRemoteRef, View as ProtoView, WriteOperationRequest, WriteViewRequest,
};
use jj_lib::backend::{CommitId, MillisSinceEpoch, Timestamp};
use jj_lib::object_id::{HexPrefix, ObjectId as _, PrefixResolution};
use jj_lib::op_store::{
    OpStore, OpStoreError, OpStoreResult, Operation as JjOperation, OperationId,
    OperationMetadata as JjOperationMetadata, RefTarget as JjRefTarget, RemoteRef as JjRemoteRef,
    RemoteRefState, RemoteView, RootOperationData, TimestampRange, View as JjView, ViewId,
};
use jj_lib::ref_name::{RefNameBuf, RemoteNameBuf, WorkspaceNameBuf};
use jj_lib::settings::UserSettings;
use tonic::{Code, Status};

use crate::config::{
    run_on_tokio, JjServerRpcClients, JjRepoConfig, JJSERVER_STORE_TYPE, OPERATION_ID_LENGTH,
    ROOT_OPERATION_ID_BYTES, ROOT_VIEW_ID_BYTES, VIEW_ID_LENGTH,
};

pub struct JjServerOpStore {
    project_id: String,
    repo_id: String,
    root_commit_id: CommitId,
    root_op_id: OperationId,
    rpc: JjServerRpcClients,
}

impl Debug for JjServerOpStore {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("JjServerOpStore")
            .field("project_id", &self.project_id)
            .field("repo_id", &self.repo_id)
            .finish()
    }
}

impl JjServerOpStore {
    pub fn from_config(
        cfg: &JjRepoConfig,
        root_data: RootOperationData,
    ) -> anyhow::Result<Self> {
        cfg.validate()?;
        let rpc = JjServerRpcClients::from_config(cfg)?;
        Ok(Self {
            project_id: cfg.project_id.clone(),
            repo_id: cfg.repo_id.clone(),
            root_commit_id: root_data.root_commit_id,
            root_op_id: OperationId::from_bytes(&ROOT_OPERATION_ID_BYTES),
            rpc,
        })
    }

    pub fn init(
        _settings: &UserSettings,
        _store_path: &Path,
        root_data: RootOperationData,
        cfg: &JjRepoConfig,
    ) -> Result<Self, jj_lib::backend::BackendInitError> {
        Self::from_config(cfg, root_data)
            .map_err(|e| jj_lib::backend::BackendInitError(e.into_boxed_dyn_error()))
    }

    pub fn load(
        _settings: &UserSettings,
        store_path: &Path,
        root_data: RootOperationData,
    ) -> Result<Self, jj_lib::backend::BackendLoadError> {
        let cfg = JjRepoConfig::load_for_store_dir(store_path)
            .map_err(|e| jj_lib::backend::BackendLoadError(e.into_boxed_dyn_error()))?;
        Self::from_config(&cfg, root_data)
            .map_err(|e| jj_lib::backend::BackendLoadError(e.into_boxed_dyn_error()))
    }

    fn map_read_status(status: Status, object_type: &str, hash: String) -> OpStoreError {
        if status.code() == Code::NotFound {
            OpStoreError::ObjectNotFound {
                object_type: object_type.to_string(),
                hash,
                source: Box::new(status),
            }
        } else {
            OpStoreError::ReadObject {
                object_type: object_type.to_string(),
                hash,
                source: Box::new(status),
            }
        }
    }
}

pub fn ref_target_to_proto(target: &JjRefTarget) -> ProtoRefTarget {
    let removes = target
        .removed_ids()
        .map(|id| RefTargetTerm { commit_id: id.as_bytes().to_vec() })
        .collect();
    let adds =
        target.added_ids().map(|id| RefTargetTerm { commit_id: id.as_bytes().to_vec() }).collect();
    ProtoRefTarget { removes, adds }
}

pub fn ref_target_from_proto(target: &ProtoRefTarget) -> JjRefTarget {
    let removed = target.removes.iter().map(|t| CommitId::from_bytes(&t.commit_id));
    let added = target.adds.iter().map(|t| CommitId::from_bytes(&t.commit_id));
    JjRefTarget::from_legacy_form(removed, added)
}

pub fn jj_operation_to_proto(op: &JjOperation) -> ProtoOperation {
    let metadata = ProtoOperationMetadata {
        start_time_millis: op.metadata.time.start.timestamp.0,
        end_time_millis: op.metadata.time.end.timestamp.0,
        description: op.metadata.description.clone(),
        hostname: op.metadata.hostname.clone(),
        username: op.metadata.username.clone(),
        is_snapshot: op.metadata.is_snapshot,
        workspace_name: op.metadata.workspace_name.as_ref().map(|w| w.as_str().to_string()),
        attributes: op.metadata.attributes.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
    };
    let commit_predecessors = match &op.commit_predecessors {
        Some(map) => map
            .iter()
            .map(|(k, v)| CommitPredecessors {
                commit_id: k.as_bytes().to_vec(),
                predecessor_ids: v.iter().map(|id| id.as_bytes().to_vec()).collect(),
            })
            .collect(),
        None => Vec::new(),
    };
    ProtoOperation {
        view_id: op.view_id.as_bytes().to_vec(),
        parents: op.parents.iter().map(|p| p.as_bytes().to_vec()).collect(),
        metadata: Some(metadata),
        commit_predecessors,
        commit_predecessors_set: op.commit_predecessors.is_some(),
    }
}

pub fn jj_operation_from_proto(mut op: ProtoOperation) -> JjOperation {
    let meta = op.metadata.take().unwrap_or_default();
    let start = Timestamp { timestamp: MillisSinceEpoch(meta.start_time_millis), tz_offset: 0 };
    let end = Timestamp { timestamp: MillisSinceEpoch(meta.end_time_millis), tz_offset: 0 };
    let metadata = JjOperationMetadata {
        time: TimestampRange { start, end },
        description: meta.description,
        hostname: meta.hostname,
        username: meta.username,
        is_snapshot: meta.is_snapshot,
        workspace_name: meta.workspace_name.map(WorkspaceNameBuf::from),
        attributes: meta.attributes.into_iter().collect(),
    };
    let commit_predecessors = if op.commit_predecessors_set {
        let mut map = BTreeMap::new();
        for p in op.commit_predecessors {
            let k = CommitId::from_bytes(&p.commit_id);
            let v = p.predecessor_ids.iter().map(|id| CommitId::from_bytes(id)).collect();
            map.insert(k, v);
        }
        Some(map)
    } else {
        None
    };
    JjOperation {
        view_id: ViewId::from_bytes(&op.view_id),
        parents: op.parents.iter().map(|p| OperationId::from_bytes(p)).collect(),
        metadata,
        commit_predecessors,
    }
}

pub fn jj_view_to_proto(view: &JjView) -> ProtoView {
    let head_ids = view.head_ids.iter().map(|id| id.as_bytes().to_vec()).collect();
    let wc_commit_ids = view
        .wc_commit_ids
        .iter()
        .map(|(k, v)| (k.as_str().to_string(), v.as_bytes().to_vec()))
        .collect();
    let local_bookmarks = view
        .local_bookmarks
        .iter()
        .map(|(k, v)| (k.as_str().to_string(), ref_target_to_proto(v)))
        .collect();
    let mut remote_bookmarks = HashMap::new();
    for (remote_name, remote_view) in &view.remote_views {
        for (bookmark_name, remote_ref) in &remote_view.bookmarks {
            let key = format!("{}@{}", bookmark_name.as_str(), remote_name.as_str());
            remote_bookmarks.insert(
                key,
                ProtoRemoteRef {
                    target: Some(ref_target_to_proto(&remote_ref.target)),
                    is_tracked: remote_ref.state == RemoteRefState::Tracked,
                },
            );
        }
    }
    ProtoView { head_ids, wc_commit_ids, local_bookmarks, remote_bookmarks }
}

pub fn jj_view_from_proto(view: ProtoView) -> JjView {
    let head_ids = view.head_ids.iter().map(|id| CommitId::from_bytes(id)).collect::<HashSet<_>>();
    let wc_commit_ids = view
        .wc_commit_ids
        .into_iter()
        .map(|(k, v)| (WorkspaceNameBuf::from(k), CommitId::from_bytes(&v)))
        .collect();
    let local_bookmarks = view
        .local_bookmarks
        .iter()
        .map(|(k, v)| (RefNameBuf::from(k.as_str()), ref_target_from_proto(v)))
        .collect();
    let mut remote_views: BTreeMap<RemoteNameBuf, RemoteView> = BTreeMap::new();
    for (key, remote_ref_proto) in &view.remote_bookmarks {
        let remote_ref = JjRemoteRef {
            target: remote_ref_proto
                .target
                .as_ref()
                .map(ref_target_from_proto)
                .unwrap_or_else(JjRefTarget::absent),
            state: if remote_ref_proto.is_tracked {
                RemoteRefState::Tracked
            } else {
                RemoteRefState::New
            },
        };
        if let Some((b_str, r_str)) = key.rsplit_once('@') {
            remote_views
                .entry(RemoteNameBuf::from(r_str))
                .or_default()
                .bookmarks
                .insert(RefNameBuf::from(b_str), remote_ref);
        }
    }
    JjView {
        head_ids,
        wc_commit_ids,
        local_bookmarks,
        local_tags: BTreeMap::new(),
        remote_views,
        git_refs: BTreeMap::new(),
        git_head: JjRefTarget::absent(),
    }
}

#[async_trait]
impl OpStore for JjServerOpStore {
    fn name(&self) -> &str {
        JJSERVER_STORE_TYPE
    }

    fn root_operation_id(&self) -> &OperationId {
        &self.root_op_id
    }

    async fn read_view(&self, id: &ViewId) -> OpStoreResult<JjView> {
        if id.as_bytes() == ROOT_VIEW_ID_BYTES {
            let mut head_ids = HashSet::new();
            head_ids.insert(self.root_commit_id.clone());
            return Ok(JjView {
                head_ids,
                wc_commit_ids: BTreeMap::new(),
                local_bookmarks: BTreeMap::new(),
                local_tags: BTreeMap::new(),
                remote_views: BTreeMap::new(),
                git_refs: BTreeMap::new(),
                git_head: JjRefTarget::absent(),
            });
        }

        let rpc = self.rpc.clone();
        let repo_id = self.repo_id.clone();
        let view_id = id.as_bytes().to_vec();
        let resp = run_on_tokio(async move {
            rpc.retry_transient(|| {
                let mut cli = rpc.op_store();
                let req = ReadViewRequest { repo_id: repo_id.clone(), view_id: view_id.clone() };
                async move { cli.read_view(req).await.map(|r| r.into_inner()) }
            })
            .await
        })
        .await
        .map_err(|s| Self::map_read_status(s, "view", id.hex()))?;

        let view = resp.view.ok_or_else(|| OpStoreError::ReadObject {
            object_type: "view".to_string(),
            hash: id.hex(),
            source: "OpStoreService.ReadView returned empty view".into(),
        })?;
        Ok(jj_view_from_proto(view))
    }

    async fn write_view(&self, contents: &JjView) -> OpStoreResult<ViewId> {
        let proto = jj_view_to_proto(contents);
        let rpc = self.rpc.clone();
        let repo_id = self.repo_id.clone();
        let resp = run_on_tokio(async move {
            rpc.retry_transient(|| {
                let mut cli = rpc.op_store();
                let req = WriteViewRequest { repo_id: repo_id.clone(), view: Some(proto.clone()) };
                async move { cli.write_view(req).await.map(|r| r.into_inner()) }
            })
            .await
        })
        .await
        .map_err(|e| OpStoreError::WriteObject { object_type: "view", source: Box::new(e) })?;

        if resp.view_id.len() != VIEW_ID_LENGTH {
            return Err(OpStoreError::WriteObject {
                object_type: "view",
                source: format!(
                    "server returned view_id len {}, expected {VIEW_ID_LENGTH}",
                    resp.view_id.len()
                )
                .into(),
            });
        }
        Ok(ViewId::from_bytes(&resp.view_id))
    }

    async fn read_operation(&self, id: &OperationId) -> OpStoreResult<JjOperation> {
        if id.as_bytes() == ROOT_OPERATION_ID_BYTES {
            let root_op = ProtoOperation {
                view_id: ROOT_VIEW_ID_BYTES.to_vec(),
                parents: Vec::new(),
                metadata: Some(ProtoOperationMetadata {
                    start_time_millis: 0,
                    end_time_millis: 0,
                    description: "root()".to_string(),
                    is_snapshot: false,
                    workspace_name: None,
                    hostname: String::new(),
                    username: String::new(),
                    attributes: HashMap::new(),
                }),
                commit_predecessors: Vec::new(),
                commit_predecessors_set: true,
            };
            return Ok(jj_operation_from_proto(root_op));
        }

        let rpc = self.rpc.clone();
        let repo_id = self.repo_id.clone();
        let operation_id = id.as_bytes().to_vec();
        let resp = run_on_tokio(async move {
            rpc.retry_transient(|| {
                let mut cli = rpc.op_store();
                let req = ReadOperationRequest {
                    repo_id: repo_id.clone(),
                    operation_id: operation_id.clone(),
                };
                async move { cli.read_operation(req).await.map(|r| r.into_inner()) }
            })
            .await
        })
        .await
        .map_err(|s| Self::map_read_status(s, "operation", id.hex()))?;

        let op = resp.operation.ok_or_else(|| OpStoreError::ReadObject {
            object_type: "operation".to_string(),
            hash: id.hex(),
            source: "OpStoreService.ReadOperation returned empty operation".into(),
        })?;
        Ok(jj_operation_from_proto(op))
    }

    async fn write_operation(&self, contents: &JjOperation) -> OpStoreResult<OperationId> {
        let proto = jj_operation_to_proto(contents);
        let rpc = self.rpc.clone();
        let repo_id = self.repo_id.clone();
        let resp = run_on_tokio(async move {
            rpc.retry_transient(|| {
                let mut cli = rpc.op_store();
                let req = WriteOperationRequest {
                    repo_id: repo_id.clone(),
                    operation: Some(proto.clone()),
                };
                async move { cli.write_operation(req).await.map(|r| r.into_inner()) }
            })
            .await
        })
        .await
        .map_err(|e| OpStoreError::WriteObject { object_type: "operation", source: Box::new(e) })?;

        if resp.operation_id.len() != OPERATION_ID_LENGTH {
            return Err(OpStoreError::WriteObject {
                object_type: "operation",
                source: format!(
                    "server returned operation_id len {}, expected {OPERATION_ID_LENGTH}",
                    resp.operation_id.len()
                )
                .into(),
            });
        }
        Ok(OperationId::from_bytes(&resp.operation_id))
    }

    async fn resolve_operation_id_prefix(
        &self,
        prefix: &HexPrefix,
    ) -> OpStoreResult<PrefixResolution<OperationId>> {
        let prefix_hex = prefix.hex();
        if prefix_hex.is_empty() || prefix_hex.len() > OPERATION_ID_LENGTH * 2 {
            return Ok(PrefixResolution::NoMatch);
        }

        let rpc = self.rpc.clone();
        let project_id = self.project_id.clone();
        let repo_id = self.repo_id.clone();
        let res = run_on_tokio(async move {
            rpc.retry_transient(|| {
                let mut cli = rpc.store_ext();
                let req = ResolveOperationPrefixRequest {
                    project_id: project_id.clone(),
                    repo_id: repo_id.clone(),
                    prefix_hex: prefix_hex.clone(),
                };
                async move { cli.resolve_operation_prefix(req).await.map(|r| r.into_inner()) }
            })
            .await
        })
        .await;

        match res {
            Ok(resp) => match resp.resolution {
                Some(resolve_operation_prefix_response::Resolution::OperationId(bytes)) => {
                    if bytes.len() != OPERATION_ID_LENGTH {
                        return Err(OpStoreError::Other(
                            format!(
                                "ResolveOperationPrefix returned len {}, expected \
                                 {OPERATION_ID_LENGTH}",
                                bytes.len()
                            )
                            .into(),
                        ));
                    }
                    Ok(PrefixResolution::SingleMatch(OperationId::from_bytes(&bytes)))
                }
                Some(resolve_operation_prefix_response::Resolution::Ambiguous(true)) => {
                    Ok(PrefixResolution::AmbiguousMatch)
                }
                _ => Ok(PrefixResolution::NoMatch),
            },
            Err(status) if status.code() == Code::Unimplemented => {
                if prefix.matches(&self.root_op_id) {
                    Ok(PrefixResolution::SingleMatch(self.root_op_id.clone()))
                } else {
                    Ok(PrefixResolution::NoMatch)
                }
            }
            Err(status) => Err(OpStoreError::Other(Box::new(status))),
        }
    }

    async fn gc(&self, _head_ids: &[OperationId], _keep_newer: SystemTime) -> OpStoreResult<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn view_and_operation_proto_roundtrip_preserves_bookmarks_and_predecessors() {
        let c1 = CommitId::from_bytes(&[0x11; 20]);
        let c2 = CommitId::from_bytes(&[0x22; 20]);
        let mut head_ids = HashSet::new();
        head_ids.insert(c1.clone());
        let mut wc_commit_ids = BTreeMap::new();
        wc_commit_ids.insert(WorkspaceNameBuf::from("default"), c1.clone());
        let mut local_bookmarks = BTreeMap::new();
        local_bookmarks.insert(RefNameBuf::from("main"), JjRefTarget::normal(c1.clone()));
        let mut remote_views = BTreeMap::new();
        let mut rv = RemoteView::default();
        rv.bookmarks.insert(
            RefNameBuf::from("main"),
            JjRemoteRef { target: JjRefTarget::normal(c2.clone()), state: RemoteRefState::Tracked },
        );
        remote_views.insert(RemoteNameBuf::from("origin"), rv);

        let view = JjView {
            head_ids,
            wc_commit_ids,
            local_bookmarks,
            local_tags: BTreeMap::new(),
            remote_views,
            git_refs: BTreeMap::new(),
            git_head: JjRefTarget::absent(),
        };
        let rt_view = jj_view_from_proto(jj_view_to_proto(&view));
        assert_eq!(rt_view.head_ids, view.head_ids);
        assert_eq!(rt_view.wc_commit_ids, view.wc_commit_ids);
        assert_eq!(rt_view.local_bookmarks, view.local_bookmarks);
        assert_eq!(rt_view.remote_views, view.remote_views);

        let mut preds = BTreeMap::new();
        preds.insert(c2.clone(), vec![c1]);
        let op = JjOperation {
            view_id: ViewId::from_bytes(&[0xaa; 16]),
            parents: vec![OperationId::from_bytes(&[0x00; 16])],
            metadata: JjOperationMetadata {
                time: TimestampRange {
                    start: Timestamp { timestamp: MillisSinceEpoch(1000), tz_offset: 0 },
                    end: Timestamp { timestamp: MillisSinceEpoch(2000), tz_offset: 0 },
                },
                description: "commit".into(),
                hostname: "agent-1".into(),
                username: "actor".into(),
                is_snapshot: false,
                workspace_name: Some(WorkspaceNameBuf::from("default")),
                attributes: BTreeMap::from([("k".into(), "v".into())]),
            },
            commit_predecessors: Some(preds),
        };
        let rt_op = jj_operation_from_proto(jj_operation_to_proto(&op));
        assert_eq!(rt_op.view_id, op.view_id);
        assert_eq!(rt_op.parents, op.parents);
        assert_eq!(rt_op.commit_predecessors, op.commit_predecessors);
        assert_eq!(rt_op.metadata.description, "commit");
    }
}
