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

//! Server origin normalization, credential file parsing and local error reporting.
//!
//! Only user-owned configuration can bind a credential to an origin. Parsing validates
//! the binding without loading tokens or making network requests.

pub mod credentials;
pub mod dial;
pub mod error;
pub mod origin;

pub use credentials::{CredentialEntry, CredentialsFile, SourceSpec, default_credentials_path};
pub use error::{AuthError, LOCAL_FAILURE_HEADER, LocalFailure};
pub use origin::{Origin, OriginError};
