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

use std::env;
use std::path::{Path, PathBuf};
use std::process::Command;

fn ensure_protoc() -> Result<(), Box<dyn std::error::Error>> {
    if env::var_os("PROTOC").is_some() {
        return Ok(());
    }
    let on_path = Command::new("protoc")
        .arg("--version")
        .output()
        .map(|out| out.status.success())
        .unwrap_or(false);
    if on_path {
        return Ok(());
    }
    if let Some(home) = env::var_os("HOME") {
        let candidate = PathBuf::from(home).join(".local/bin/protoc");
        if candidate.is_file() {
            env::set_var("PROTOC", candidate);
            return Ok(());
        }
    }
    Err("protoc binary not found on PATH or $HOME/.local/bin/protoc; set PROTOC".into())
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let proto_root = Path::new("..");
    let mut protos = vec![
        "../commit_store/backend.proto",
        "../commit_store/op_store.proto",
        "../jjserver/v1/workspaces.proto",
        "../jjserver/v1/store_ext.proto",
        "../jjserver/v1/admin.proto",
        "../jjserver/v1/provenance.proto",
    ];

    let build_proto = proto_root.join("jjserver/build/v1/builds.proto");
    println!("cargo:rerun-if-changed=../jjserver/build/v1/builds.proto");
    if build_proto.is_file() {
        protos.push("../jjserver/build/v1/builds.proto");
    }

    for p in &protos {
        println!("cargo:rerun-if-changed={p}");
    }

    ensure_protoc()?;
    tonic_build::configure().compile_protos(&protos, &[proto_root])?;
    Ok(())
}
