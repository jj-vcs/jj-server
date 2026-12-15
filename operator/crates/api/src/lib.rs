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

//! Kubernetes Custom Resource Definition (CRD) types for `jjserver.io/v1alpha1`.

pub mod common;
pub mod jjmeta;
pub mod jjrepository;
pub mod jjserver;
pub mod jjvfs;

pub use common::{
    parse_quantity_bytes, DatabaseDriver, DatabaseSpec, LocalObjectReference, ObjectFormat,
    ObjectStoreBackend, ObjectStoreSpec, SecretKeySelector, CONDITION_TYPE_DEGRADED,
    CONDITION_TYPE_PROGRESSING, CONDITION_TYPE_READY, GROUP, VERSION,
};
pub use jjmeta::{JjMeta, JjMetaSpec, JjMetaStatus};
pub use jjrepository::{
    JjRepository, JjRepositorySpec, JjRepositoryStatus, RepositoryBuildSpec, RepositorySeedSpec,
};
pub use jjserver::{
    ActorJwtSpec, AuthSpec, BazelCasSpec, JjServer, JjServerSpec, JjServerStatus, ObjectCacheSpec,
    WorkspacesSpec,
};
pub use jjvfs::{JjVfs, JjVfsMode, JjVfsSpec, JjVfsStatus};
