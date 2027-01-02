// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! End-to-end checks that real jj commands still work against a server that enforces the
//! op-head update rule: concurrent operations and their automatic merge, `jj op abandon`
//! (single and ranged) and `jj op integrate`.

use testutils::TestWorkspace;

fn jj(ws: &TestWorkspace, args: &[&str]) -> String {
    let out = ws.jj_cmd().args(args).output().unwrap();
    assert!(
        out.status.success(),
        "jj {args:?} failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).into_owned()
}

fn op_log(ws: &TestWorkspace) -> Vec<String> {
    jj(
        ws,
        &[
            "op",
            "log",
            "--no-graph",
            "-T",
            "id.short(16) ++ \" \" ++ description ++ \"\\n\"",
        ],
    )
    .lines()
    .map(str::to_string)
    .collect()
}

async fn workspace_with_described_commits() -> TestWorkspace {
    let ws = TestWorkspace::init().await;
    for n in 1..=4 {
        jj(&ws, &["describe", "-m", &format!("step {n}")]);
        jj(&ws, &["new"]);
    }
    ws
}

#[tokio::test]
async fn test_concurrent_operations_are_merged_without_losing_either() {
    let ws = workspace_with_described_commits().await;
    let log = op_log(&ws);
    let base = log[2].split(' ').next().unwrap().to_string();
    // A second client that is still at an older operation writes concurrently.
    jj(
        &ws,
        &["--at-op", &base, "describe", "-m", "from the other client"],
    );
    // Any later command merges the divergent heads.
    let merged = op_log(&ws).join("\n");
    assert!(
        merged.contains("reconcile divergent operations"),
        "{merged}"
    );
    assert!(merged.contains("describe commit"), "{merged}");
    // And once merged, the log is linear again.
    let again = op_log(&ws);
    assert!(
        again[0].contains("reconcile divergent operations"),
        "{again:?}"
    );
}

#[tokio::test]
async fn test_op_abandon_single_and_range_work_against_the_server() {
    let ws = workspace_with_described_commits().await;
    let before = op_log(&ws);
    let victim = before[4].split(' ').next().unwrap().to_string();
    jj(&ws, &["op", "abandon", &victim]);
    let after_single = op_log(&ws);
    assert_eq!(after_single.len(), before.len() - 1, "{after_single:?}");
    assert!(!after_single.iter().any(|l| l.starts_with(&victim)));

    let from = after_single[5].split(' ').next().unwrap().to_string();
    let to = after_single[3].split(' ').next().unwrap().to_string();
    jj(&ws, &["op", "abandon", &format!("{from}..{to}")]);
    let after_range = op_log(&ws);
    assert!(after_range.len() < after_single.len(), "{after_range:?}");
    // The repository is still usable.
    jj(&ws, &["describe", "-m", "after abandon"]);
}

#[tokio::test]
async fn test_op_integrate_of_logged_operation_works_against_the_server() {
    let ws = workspace_with_described_commits().await;
    let before = op_log(&ws);
    let old = before[3].split(' ').next().unwrap().to_string();
    jj(&ws, &["op", "integrate", &old]);
    let after = op_log(&ws);
    assert_eq!(after.len(), before.len(), "{after:?}");
    jj(&ws, &["describe", "-m", "after integrate"]);
}
