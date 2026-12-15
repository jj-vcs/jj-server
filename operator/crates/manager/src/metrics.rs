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

use std::sync::atomic::{AtomicU64, Ordering};

/// In-process Prometheus metrics exposed on `/metrics`.
#[derive(Debug, Default)]
pub struct OperatorMetrics {
    jjserver_ok: AtomicU64,
    jjserver_err: AtomicU64,
    jjmeta_ok: AtomicU64,
    jjmeta_err: AtomicU64,
    jjrepository_ok: AtomicU64,
    jjrepository_err: AtomicU64,
    jjvfs_ok: AtomicU64,
    jjvfs_err: AtomicU64,
    leader_elected: AtomicU64,
}

impl OperatorMetrics {
    pub fn record_reconcile(&self, controller: &str, ok: bool) {
        let counter = match (controller, ok) {
            ("jjserver", true) => &self.jjserver_ok,
            ("jjserver", false) => &self.jjserver_err,
            ("jjmeta", true) => &self.jjmeta_ok,
            ("jjmeta", false) => &self.jjmeta_err,
            ("jjrepository", true) => &self.jjrepository_ok,
            ("jjrepository", false) => &self.jjrepository_err,
            ("jjvfs", true) => &self.jjvfs_ok,
            ("jjvfs", false) => &self.jjvfs_err,
            _ => return,
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }

    pub fn set_leader_elected(&self, elected: bool) {
        self.leader_elected
            .store(u64::from(elected), Ordering::Relaxed);
    }

    /// Renders metrics in standard Prometheus text exposition format v0.0.4.
    pub fn render_prometheus(&self) -> String {
        let rows = [
            (
                "jjserver",
                self.jjserver_ok.load(Ordering::Relaxed),
                self.jjserver_err.load(Ordering::Relaxed),
            ),
            (
                "jjmeta",
                self.jjmeta_ok.load(Ordering::Relaxed),
                self.jjmeta_err.load(Ordering::Relaxed),
            ),
            (
                "jjrepository",
                self.jjrepository_ok.load(Ordering::Relaxed),
                self.jjrepository_err.load(Ordering::Relaxed),
            ),
            (
                "jjvfs",
                self.jjvfs_ok.load(Ordering::Relaxed),
                self.jjvfs_err.load(Ordering::Relaxed),
            ),
        ];

        let mut out = String::from(
            "# HELP jj_server_operator_reconcile_total Total reconciliations by controller and result.\n\
             # TYPE jj_server_operator_reconcile_total counter\n",
        );
        for (ctrl, ok, err) in rows {
            out.push_str(&format!(
                "jj_server_operator_reconcile_total{{controller=\"{ctrl}\",result=\"ok\"}} {ok}\n"
            ));
            out.push_str(&format!(
                "jj_server_operator_reconcile_total{{controller=\"{ctrl}\",result=\"error\"}} {err}\n"
            ));
        }

        out.push_str(
            "# HELP jj_server_operator_reconcile_errors_total Total reconciliation errors by controller.\n\
             # TYPE jj_server_operator_reconcile_errors_total counter\n",
        );
        for (ctrl, _, err) in rows {
            out.push_str(&format!(
                "jj_server_operator_reconcile_errors_total{{controller=\"{ctrl}\"}} {err}\n"
            ));
        }

        let leader = self.leader_elected.load(Ordering::Relaxed);
        out.push_str(
            "# HELP jj_server_operator_leader_elected Whether this replica currently holds the leader Lease.\n\
             # TYPE jj_server_operator_leader_elected gauge\n",
        );
        out.push_str(&format!("jj_server_operator_leader_elected {leader}\n"));
        out
    }
}
