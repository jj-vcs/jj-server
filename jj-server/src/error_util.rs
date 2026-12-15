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

use thiserror::Error;

#[derive(Debug, Error)]
pub enum StoreError {
    #[error("not found: {0}")]
    NotFound(String),

    #[error("invalid argument: {0}")]
    InvalidArgument(String),

    #[error("failed precondition: {0}")]
    FailedPrecondition(String),

    #[error("already exists: {0}")]
    AlreadyExists(String),

    #[error("resource exhausted: {0}")]
    ResourceExhausted(String),

    #[error("permission denied: {0}")]
    PermissionDenied(String),

    #[error("unauthenticated: {0}")]
    Unauthenticated(String),

    #[error("deadline exceeded: {0}")]
    DeadlineExceeded(String),

    #[error("serialization conflict (SQLSTATE 40001): {0}")]
    SerializationConflict(String),

    #[error("internal storage error: {0}")]
    Internal(String),
}

pub type StoreResult<T> = Result<T, StoreError>;

impl From<StoreError> for tonic::Status {
    fn from(err: StoreError) -> Self {
        match err {
            StoreError::NotFound(msg) => tonic::Status::not_found(msg),
            StoreError::InvalidArgument(msg) => tonic::Status::invalid_argument(msg),
            StoreError::FailedPrecondition(msg) => tonic::Status::failed_precondition(msg),
            StoreError::AlreadyExists(msg) => tonic::Status::already_exists(msg),
            StoreError::ResourceExhausted(msg) => tonic::Status::resource_exhausted(msg),
            StoreError::PermissionDenied(msg) => tonic::Status::permission_denied(msg),
            StoreError::Unauthenticated(msg) => tonic::Status::unauthenticated(msg),
            StoreError::DeadlineExceeded(msg) => tonic::Status::deadline_exceeded(msg),
            StoreError::SerializationConflict(msg) => tonic::Status::aborted(msg),
            StoreError::Internal(msg) => tonic::Status::internal(msg),
        }
    }
}
