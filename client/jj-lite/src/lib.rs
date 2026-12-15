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

//! Lightweight jj-server CLI library (jj-lite; strictly zero `jj-lib` dependency).

use std::future::Future;
use std::path::Path;
use std::pin::Pin;

use anyhow::Result;

pub mod commands;
pub mod rpc;
pub mod server;

/// Interface trait coordinating `jj server` subcommands with the top-level CLI dispatcher.
pub trait ServerSubcommands: Send + Sync {
    fn execute<'a>(
        &'a self,
        args: &'a [String],
        cwd: &'a Path,
    ) -> Pin<Box<dyn Future<Output = Result<i32>> + Send + 'a>>;
}
