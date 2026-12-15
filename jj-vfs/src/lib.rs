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

//! Pure-Rust zero-copy in-sandbox FUSE virtual filesystem for jj-server (`jj-vfs`).

pub mod cli;
pub mod control;
pub mod fuse_loop;
pub mod fuse_proto;
pub mod ignore;
pub mod journal;
pub mod overlay;
pub mod rpc;
pub mod runner;
pub mod uploader;
pub mod userns;
