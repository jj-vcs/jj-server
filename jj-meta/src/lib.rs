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

//! Pure-Rust provenance metadata gRPC service (`jjserver.v1.Provenance`) for `jj-server`.

#![allow(clippy::result_large_err)]

#[allow(clippy::all, dead_code)]
pub mod spanner_proto {
    pub mod google {
        pub mod rpc {
            tonic::include_proto!("google.rpc");
        }
        pub mod longrunning {
            tonic::include_proto!("google.longrunning");
        }
        pub mod spanner {
            pub mod v1 {
                tonic::include_proto!("google.spanner.v1");
            }
            pub mod admin {
                pub mod database {
                    pub mod v1 {
                        tonic::include_proto!("google.spanner.admin.database.v1");
                    }
                }
            }
        }
    }
}

pub mod auth;
pub mod config;
pub mod migrations;
pub mod payload;
pub mod server;
pub mod store;

pub use server::run;
