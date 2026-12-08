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

//! Publishing an operation together with a workspace record.
//!
//! # Authority and Crash-Safety Ordering
//! [`publish_operation_with_workspace`] sends one `PublishOperation` with `workspace` set: the
//! server publishes the operation and moves the workspace's record in one transaction, or does
//! neither. There is no window in which the record names an unpublished operation, or the
//! operation is published without its record. Staged writes (the commits and trees the record
//! and the view name) are flushed first, as for any publish.
//!
//! # Concurrency and Merge Invariants
//! The record moves only from `expected_operation_id`; a record another client moved returns
//! [`WorkspacePublish::Moved`] and publishes nothing. A retry after an unknown outcome never
//! publishes twice; if the record moved on since, it returns
//! [`WorkspacePublish::PublishedRecordMoved`]: the operation is published, the record elsewhere.
//!
//! # Cross-Process and RPC Boundaries
//! RPCs run on [`crate::util::run_on_tokio`]'s shared runtime. A server that ignores
//! `workspace` (one that predates it) returns no record, which is an error: the record didn't
//! move, although the operation may have been published.

use jj_lib::object_id::ObjectId as _;
use jj_lib::operation::Operation;
use jj_server_common::op_store::{PublishOperationRequest, WorkspaceUpdate};
use jj_server_common::workspace::WorkspaceState;

use crate::op_store::{operation_to_proto, view_to_proto};
use crate::util::{JjServerConfig, connect_op_store_client, run_on_tokio};
use crate::write_batcher::get_shared_write_batcher;

/// The outcome of [`publish_operation_with_workspace`].
#[derive(Clone, Debug, PartialEq)]
pub enum WorkspacePublish {
    /// The operation is published and the record moved.
    Published {
        /// The operation heads after the publish.
        current_op_head_ids: Vec<Vec<u8>>,
        /// The record as the server stored it (normalized).
        workspace: WorkspaceState,
    },
    /// The record wasn't at `expected_operation_id` (`ABORTED`): nothing was published.
    Moved,
    /// The operation was published already (by any client, typically an earlier attempt whose
    /// outcome the caller didn't see) and the record check failed (`ALREADY_EXISTS`): this call
    /// changed nothing, but the operation is in the log.
    PublishedRecordMoved,
}

/// Publishes `operation`, which must be written (its view too), and moves `workspace`'s record
/// to it in the same server transaction, from `expected_operation_id` (empty: the record must
/// not exist yet). `workspace.operation_id` must be `operation`'s id; an empty
/// `workspace.commit_id` is taken from the view's working-copy commit for the workspace.
/// The calls to the server (the flush of staged writes and the publish) must finish within
/// `timeout`; after it, the outcome is unknown and a retry is safe.
pub async fn publish_operation_with_workspace(
    config: &JjServerConfig,
    operation: &Operation,
    workspace: WorkspaceState,
    expected_operation_id: Vec<u8>,
    timeout: std::time::Duration,
) -> Result<WorkspacePublish, Box<dyn std::error::Error + Send + Sync>> {
    let view = view_to_proto(operation.view().await?.store_view())?;
    let operation_proto = operation_to_proto(operation.store_operation());
    let operation_id = operation.id().as_bytes().to_vec();
    let old_op_head_ids: Vec<Vec<u8>> = operation
        .parent_ids()
        .iter()
        .map(|id| id.as_bytes().to_vec())
        .collect();
    let config = config.clone();
    run_on_tokio(async move {
        let deadline = tokio::time::Instant::now() + timeout;
        tokio::time::timeout_at(deadline, async move {
            if let Some(batcher) = get_shared_write_batcher(
                &config.server_url,
                config.effective_project_id(),
                &config.repo_id,
            ) && batcher.has_pending_writes()
            {
                batcher.flush_all().await?;
            }
            let mut client = connect_op_store_client(config.server_url.clone()).await?;
            let mut request = tonic::Request::new(PublishOperationRequest {
                repo_id: config.repo_id.clone(),
                view: Some(view),
                operation: Some(operation_proto),
                old_op_head_ids,
                workspace: Some(WorkspaceUpdate {
                    workspace: Some(workspace),
                    expected_operation_id,
                }),
            });
            // The server bounds its storage calls by the time left (they get its default
            // deadline otherwise), and jj-server-daemon passes it on upstream.
            request.set_timeout(deadline.saturating_duration_since(tokio::time::Instant::now()));
            let response = match client.publish_operation(request).await {
                Ok(response) => response.into_inner(),
                Err(status) if status.code() == tonic::Code::Aborted => {
                    return Ok(WorkspacePublish::Moved);
                }
                Err(status) if status.code() == tonic::Code::AlreadyExists => {
                    return Ok(WorkspacePublish::PublishedRecordMoved);
                }
                // The deadline ran out: the server answers `DEADLINE_EXCEEDED` (a little
                // before it), or tonic gives up on the client with `CANCELLED`.
                Err(status)
                    if matches!(
                        status.code(),
                        tonic::Code::DeadlineExceeded | tonic::Code::Cancelled
                    ) =>
                {
                    return Err(timed_out(timeout).into());
                }
                Err(status) => return Err(status.into()),
            };
            if response.operation_id != operation_id {
                return Err(format!(
                    "PublishOperation returned operation {} for operation {}",
                    hex::encode(&response.operation_id),
                    hex::encode(&operation_id)
                )
                .into());
            }
            let Some(workspace) = response.workspace else {
                return Err(
                    "the server ignored PublishOperation's workspace: it predates moving a \
                        workspace record with the operation; the record didn't move"
                        .into(),
                );
            };
            Ok(WorkspacePublish::Published {
                current_op_head_ids: response.current_op_head_ids,
                workspace,
            })
        })
        .await
        .map_err(|_| timed_out(timeout))?
    })
    .await
}

fn timed_out(timeout: std::time::Duration) -> String {
    format!("PublishOperation didn't finish within {timeout:?}")
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use jj_lib::config::{ConfigLayer, ConfigSource, StackedConfig};
    use jj_lib::ref_name::WorkspaceName;
    use jj_lib::settings::UserSettings;
    use jj_lib::workspace::Workspace;
    use jj_server_common::op_store::op_store_service_server::{
        OpStoreService, OpStoreServiceServer,
    };
    use jj_server_common::op_store::*;
    use tonic::{Request, Response, Status};

    use super::*;
    use crate::util::run_async;

    /// How the mock server answers `PublishOperation`.
    #[derive(Clone)]
    enum Answer {
        /// OK, echoing the request's record.
        Echo,
        /// OK without a record, as a server that ignores `workspace`.
        NoEcho,
        /// OK, but for another operation.
        WrongOperation,
        /// This status.
        Status(tonic::Code),
        /// Never.
        Hang,
        /// As `Echo` when the request carries a `grpc-timeout`, else `INVALID_ARGUMENT`.
        EchoWithDeadline,
    }

    struct MockServer(Answer);

    #[tonic::async_trait]
    impl OpStoreService for MockServer {
        async fn read_operation(
            &self,
            _: Request<ReadOperationRequest>,
        ) -> Result<Response<ReadOperationResponse>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn write_operation(
            &self,
            _: Request<WriteOperationRequest>,
        ) -> Result<Response<WriteOperationResponse>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn read_view(
            &self,
            _: Request<ReadViewRequest>,
        ) -> Result<Response<ReadViewResponse>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn write_view(
            &self,
            _: Request<WriteViewRequest>,
        ) -> Result<Response<WriteViewResponse>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn get_op_heads(
            &self,
            _: Request<GetOpHeadsRequest>,
        ) -> Result<Response<GetOpHeadsResponse>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn update_op_heads(
            &self,
            _: Request<UpdateOpHeadsRequest>,
        ) -> Result<Response<UpdateOpHeadsResponse>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn reconcile_op_heads(
            &self,
            _: Request<ReconcileOpHeadsRequest>,
        ) -> Result<Response<ReconcileOpHeadsResponse>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn resolve_operation_prefix(
            &self,
            _: Request<ResolveOperationPrefixRequest>,
        ) -> Result<Response<ResolveOperationPrefixResponse>, Status> {
            Err(Status::unimplemented("unused"))
        }
        async fn publish_operation(
            &self,
            request: Request<PublishOperationRequest>,
        ) -> Result<Response<PublishOperationResponse>, Status> {
            let has_deadline = request.metadata().contains_key("grpc-timeout");
            let request = request.into_inner();
            let operation_id = hash_operation_id(&request);
            let workspace = request.workspace.and_then(|update| update.workspace);
            match &self.0 {
                Answer::EchoWithDeadline => {
                    if !has_deadline {
                        return Err(Status::invalid_argument("no grpc-timeout"));
                    }
                    Ok(Response::new(PublishOperationResponse {
                        view_id: Vec::new(),
                        operation_id,
                        current_op_head_ids: Vec::new(),
                        workspace,
                    }))
                }
                Answer::Echo => Ok(Response::new(PublishOperationResponse {
                    view_id: Vec::new(),
                    operation_id,
                    current_op_head_ids: Vec::new(),
                    workspace,
                })),
                Answer::NoEcho => Ok(Response::new(PublishOperationResponse {
                    view_id: Vec::new(),
                    operation_id,
                    current_op_head_ids: Vec::new(),
                    workspace: None,
                })),
                Answer::WrongOperation => Ok(Response::new(PublishOperationResponse {
                    view_id: Vec::new(),
                    operation_id: vec![0x99; 16],
                    current_op_head_ids: Vec::new(),
                    workspace,
                })),
                Answer::Status(code) => Err(Status::new(*code, "mock")),
                Answer::Hang => {
                    std::future::pending::<()>().await;
                    unreachable!()
                }
            }
        }
    }

    /// The id the client expects back: the one it put in the record.
    fn hash_operation_id(request: &PublishOperationRequest) -> Vec<u8> {
        request
            .workspace
            .as_ref()
            .and_then(|update| update.workspace.as_ref())
            .map(|ws| ws.operation_id.clone())
            .unwrap_or_default()
    }

    fn serve(answer: Answer) -> String {
        run_async(|| async move {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
            let addr = listener.local_addr()?;
            let incoming =
                tonic::transport::server::TcpIncoming::from_listener(listener, true, None)
                    .map_err(|e| format!("incoming error: {e}"))?;
            tokio::spawn(
                tonic::transport::Server::builder()
                    .add_service(OpStoreServiceServer::new(MockServer(answer)))
                    .serve_with_incoming(incoming),
            );
            Ok(format!("http://{addr}"))
        })
        .unwrap()
    }

    /// Publishes a local repository's operation to a mock server answering `answer`.
    fn publish(answer: Answer) -> Result<WorkspacePublish, String> {
        let temp_dir = tempfile::tempdir().unwrap();
        let mut config = StackedConfig::with_defaults();
        config.add_layer(
            ConfigLayer::parse(
                ConfigSource::User,
                "user.name = \"Test\"\nuser.email = \"test@example.com\"\n",
            )
            .unwrap(),
        );
        let settings = UserSettings::from_config_and_home_dir(config, None).unwrap();
        let (_workspace, repo) = futures::executor::block_on(Workspace::init_internal_git(
            &settings,
            temp_dir.path(),
            WorkspaceName::DEFAULT,
            jj_lib_gix_hash::Kind::Sha1,
        ))
        .unwrap();
        let config = JjServerConfig {
            server_url: serve(answer),
            repo_id: "repo".to_owned(),
            project_id: None,
        };
        #[allow(deprecated)]
        let workspace = WorkspaceState {
            repo_id: "repo".to_owned(),
            workspace_name: "default".to_owned(),
            operation_id: repo.op_id().as_bytes().to_vec(),
            ..Default::default()
        };
        futures::executor::block_on(publish_operation_with_workspace(
            &config,
            repo.operation(),
            workspace,
            Vec::new(),
            Duration::from_millis(500),
        ))
        .map_err(|err| err.to_string())
    }

    #[test]
    fn test_published() {
        assert!(matches!(
            publish(Answer::Echo),
            Ok(WorkspacePublish::Published { .. })
        ));
    }

    #[test]
    fn test_aborted_is_moved() {
        assert_eq!(
            publish(Answer::Status(tonic::Code::Aborted)),
            Ok(WorkspacePublish::Moved)
        );
    }

    #[test]
    fn test_already_exists_is_published_record_moved() {
        assert_eq!(
            publish(Answer::Status(tonic::Code::AlreadyExists)),
            Ok(WorkspacePublish::PublishedRecordMoved)
        );
    }

    #[test]
    fn test_a_server_that_ignores_the_workspace_is_an_error() {
        let err = publish(Answer::NoEcho).unwrap_err();
        assert!(err.contains("ignored"), "{err}");
    }

    #[test]
    fn test_another_operation_is_an_error() {
        let err = publish(Answer::WrongOperation).unwrap_err();
        assert!(err.contains("returned operation"), "{err}");
    }

    #[test]
    fn test_other_errors_are_errors() {
        assert!(publish(Answer::Status(tonic::Code::FailedPrecondition)).is_err());
    }

    #[test]
    fn test_the_request_carries_a_deadline() {
        assert!(matches!(
            publish(Answer::EchoWithDeadline),
            Ok(WorkspacePublish::Published { .. })
        ));
    }

    /// jj-server answers `DEADLINE_EXCEEDED` a little before the client's deadline.
    #[test]
    fn test_deadline_exceeded_from_the_server_is_a_timeout() {
        let err = publish(Answer::Status(tonic::Code::DeadlineExceeded)).unwrap_err();
        assert!(err.contains("didn't finish within"), "{err}");
    }

    #[test]
    fn test_a_server_that_never_answers_times_out() {
        let err = publish(Answer::Hang).unwrap_err();
        assert!(err.contains("didn't finish within"), "{err}");
    }
}
