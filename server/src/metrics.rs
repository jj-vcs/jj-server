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

//! Server observability primitives: lock-free counters, latency histograms, Tonic
//! instrumentation middleware, and the HTTP/h2c listener for unauthenticated `/healthz`,
//! `/readyz`, `/statz`, `/perfz` (plus loopback-only `POST /perfz/reset`), and Prometheus
//! `/metrics`, with optional merged routes such as authenticated `jj_server.v1.Admin` gRPC.
//!
//! # Concurrency and Merge Invariants
//! Counters and sliding-window commit-rate buckets update via lock-free atomics; the
//! `prometheus_client` latency histogram takes a short mutex per observation, so a scrape never
//! sees its buckets, sum, and count out of step. `/metrics` reads values that other components own,
//! and sums of disjoint counters, at scrape time (`ScrapeTimeMetrics`), the same way as `/statz`.
//! Percentile sampling uses a fixed 4,096-entry ring buffer and active workspace tracking a bounded
//! key set, so memory stays O(1) under load; `/perfz` snapshots drop the phase lock before sorting
//! and swap the map in O(1) on reset. `/readyz` coalesces concurrent probes behind a singleflight
//! gate with a brief result TTL, so unauthenticated bursts run at most one bounded backend ping at
//! a time without exhausting DB pools.
//!
//! # Cross-Process and RPC Boundaries
//! [`MetricsLayer`] measures authenticated gRPC calls on the five JJ Server services
//! (`BackendService`, `OpStoreService`, `WorkspaceService`, `jj_server.v1.Workspaces`, and
//! `jj_server.v1.Admin`), excluding `/grpc.health.v1.Health/*` probes, unknown paths, and
//! `UNAUTHENTICATED` rejections (`grpc-status: 16`). `/readyz` propagates its timeout into
//! [`crate::resilience::with_rpc_deadline`] and returns static `"ok\n"` (`200`) or
//! `"not ready\n"` (`503`), logging backend errors internally without echoing them over HTTP.
//! [`bind_and_serve_metrics`] and its variants bind TCP before returning, enable `TCP_NODELAY`,
//! and serve HTTP/1.1 + h2c with bounded streams and [`GRPC_HTTP2_MAX_HEADER_LIST_SIZE`].

use std::collections::{BTreeMap, HashMap, HashSet};
use std::future::Future;
use std::net::SocketAddr;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use axum::extract::State;
use axum::routing::{get, post};
use axum::{Json, Router};
use futures::FutureExt as _;
use futures::future::{BoxFuture, Either};
use prometheus_client::collector::Collector;
use prometheus_client::encoding::{DescriptorEncoder, EncodeMetric, prometheus_text};
use prometheus_client::metrics::MetricType;
use prometheus_client::metrics::counter::{ConstCounter, Counter};
use prometheus_client::metrics::gauge::{ConstGauge, Gauge};
use prometheus_client::metrics::histogram::Histogram;
use prometheus_client::registry::Registry;
use serde::{Deserialize, Serialize};
use tokio::sync::watch;
use tower::{Layer, Service};

use crate::reconcile_op_heads::ReconcileKillSwitch;
use crate::store::ReplicationStats;

/// Maximum HTTP/2 header-list size (64 KiB) accepted on both the main gRPC listener and the
/// `--metrics-listen` HTTP/h2c listener, accommodating 16 KiB auth tokens plus gRPC metadata.
pub const GRPC_HTTP2_MAX_HEADER_LIST_SIZE: u32 = 64 * 1024;

const METRICS_HTTP2_MAX_CONCURRENT_STREAMS: u32 = 256;
const COMMIT_RATE_WINDOW_SECS: usize = 10;
const COMMIT_BUCKET_COUNT_MASK: u64 = (1 << 24) - 1;
const LATENCY_WINDOW_CAPACITY: usize = 4_096;
const MAX_TRACKED_WORKSPACES: usize = 100_000;
const GRPC_STATUS_UNAUTHENTICATED: &[u8] = b"16";
const RECORDED_GRPC_SERVICE_PREFIXES: [&str; 5] = [
    "/jj_server.backend.BackendService/",
    "/jj_server.op_store.OpStoreService/",
    "/jj_server.workspace.WorkspaceService/",
    "/jj_server.v1.Workspaces/",
    "/jj_server.v1.Admin/",
];

const HISTOGRAM_BOUNDS_SECS: [f64; 12] = [
    0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0,
];

/// JSON payload returned by `GET /statz`.
///
/// Field notes:
/// - `active_workspaces`: best-effort count of distinct workspaces observed by this server
///   instance since startup (not a global database count across replicas or restarts).
/// - `cas_mirror_dropped_total`: reserved compatibility field exported alongside
///   `jj_server_cas_mirror_dropped_total` in `/metrics`; remains `0` until async CAS mirror drop
///   tracking is wired.
/// - `db_tx_retries_total`: cumulative metadata database transaction retries for
///   Spanner and PostgreSQL metadata stores (SQLite relies on `PRAGMA busy_timeout`
///   internally and reports `0`); exported as `jj_server_sql_tx_retries_total` in
///   Prometheus for dashboard/scraper compatibility.
/// - `reconcile_kill_switch_bypass_total`: subset of `reconcile_client_fallback_total` caused by
///   per-repository `Bypass` mode (so `reconcile_op_heads_total` remains
///   `merged + reconcile_client_fallback_total`, and organic fallbacks equal
///   `reconcile_client_fallback_total - reconcile_kill_switch_bypass_total`).
/// - `reconcile_kill_switch_quarantine_total`: cumulative `FAILED_PRECONDITION` rejections from
///   per-repository `Quarantine` mode across `ReconcileOpHeads`, `UpdateOpHeads`, and
///   `PublishOperation`; does not increment `reconcile_op_heads_total`.
/// - `reconcile_kill_switch_bypass_repos` / `reconcile_kill_switch_quarantine_repos`: current
///   count of repositories configured in each kill-switch override mode.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct StatzSnapshot {
    pub total_commits: i64,
    pub commits_per_second: f64,
    pub active_workspaces: i64,
    pub rpc_p50_ms: f64,
    pub rpc_p95_ms: f64,
    pub cas_mirror_dropped_total: i64,
    pub db_tx_retries_total: u64,
    pub reconcile_op_heads_total: u64,
    pub reconcile_client_fallback_total: u64,
    #[serde(default)]
    pub reconcile_kill_switch_bypass_total: u64,
    #[serde(default)]
    pub reconcile_kill_switch_quarantine_total: u64,
    #[serde(default)]
    pub reconcile_kill_switch_bypass_repos: u64,
    #[serde(default)]
    pub reconcile_kill_switch_quarantine_repos: u64,
    pub blob_cache_hits: u64,
    pub blob_cache_misses: u64,
    #[serde(default)]
    pub blob_local_hits: u64,
    #[serde(default)]
    pub blob_local_corruption_total: u64,
    #[serde(default)]
    pub blob_origin_fallbacks_total: u64,
    #[serde(default)]
    pub blob_read_repairs_completed_total: u64,
    #[serde(default)]
    pub blob_read_repairs_deduplicated_total: u64,
    #[serde(default)]
    pub blob_visibility_lag_retries_total: u64,
    #[serde(default)]
    pub blob_singleflight_coalesced_total: u64,
    #[serde(default)]
    pub panics_total: u64,
}

#[derive(Clone, Copy, Debug, Default)]
struct ReplicationStatsSnapshot {
    cache_hits: u64,
    cache_misses: u64,
    local_hits: u64,
    local_corruption: u64,
    origin_fallbacks: u64,
    read_repairs_completed: u64,
    read_repairs_deduplicated: u64,
    visibility_lag_retries: u64,
    singleflight_coalesced: u64,
}

/// Per-phase latency summary returned by `GET /perfz` and loopback `POST /perfz/reset`.
/// `count`, `total_ms`, `mean_ms`, and `max_ms` are cumulative since the last reset, while
/// `p50_ms`, `p95_ms`, and `p99_ms` cover the most recent 4,096 samples in the ring buffer.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct PhaseSummary {
    pub count: u64,
    pub total_ms: f64,
    pub mean_ms: f64,
    pub p50_ms: f64,
    pub p95_ms: f64,
    pub p99_ms: f64,
    pub max_ms: f64,
}

#[derive(Default)]
struct PhaseWindow {
    count: u64,
    total_ms: f64,
    max_ms: f64,
    ring: LatencyRing,
}

impl PhaseWindow {
    fn record(&mut self, ms: f64) {
        self.count += 1;
        self.total_ms += ms;
        if ms > self.max_ms {
            self.max_ms = ms;
        }
        self.ring.record(ms);
    }

    fn snapshot_raw(&self) -> (u64, f64, f64, Vec<f64>) {
        (
            self.count,
            self.total_ms,
            self.max_ms,
            self.ring.snapshot_samples(),
        )
    }

    fn into_raw(self) -> (u64, f64, f64, Vec<f64>) {
        (
            self.count,
            self.total_ms,
            self.max_ms,
            self.ring.into_samples(),
        )
    }
}

fn summarize_phase(count: u64, total_ms: f64, max_ms: f64, mut samples: Vec<f64>) -> PhaseSummary {
    samples.sort_by(f64::total_cmp);
    let p50_ms = nearest_rank_percentile(&samples, 0.50);
    let p95_ms = nearest_rank_percentile(&samples, 0.95);
    let p99_ms = nearest_rank_percentile(&samples, 0.99);
    let mean_ms = if count > 0 {
        total_ms / count as f64
    } else {
        0.0
    };
    PhaseSummary {
        count,
        total_ms,
        mean_ms,
        p50_ms,
        p95_ms,
        p99_ms,
        max_ms,
    }
}

#[derive(Default)]
struct LatencyRing {
    samples_ms: Vec<f64>,
    next_idx: usize,
}

impl LatencyRing {
    fn record(&mut self, ms: f64) {
        if self.samples_ms.len() < LATENCY_WINDOW_CAPACITY {
            self.samples_ms.push(ms);
        } else {
            self.samples_ms[self.next_idx] = ms;
            self.next_idx = (self.next_idx + 1) % LATENCY_WINDOW_CAPACITY;
        }
    }

    fn snapshot_samples(&self) -> Vec<f64> {
        self.samples_ms.clone()
    }

    fn into_samples(self) -> Vec<f64> {
        self.samples_ms
    }
}

fn compute_percentiles(mut sorted: Vec<f64>) -> (f64, f64) {
    if sorted.is_empty() {
        return (0.0, 0.0);
    }
    sorted.sort_by(f64::total_cmp);
    (
        nearest_rank_percentile(&sorted, 0.50),
        nearest_rank_percentile(&sorted, 0.95),
    )
}

fn nearest_rank_percentile(sorted: &[f64], quantile: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = ((sorted.len() as f64 * quantile).ceil() as usize)
        .saturating_sub(1)
        .min(sorted.len() - 1);
    sorted[idx]
}

#[derive(Default)]
struct ActiveWorkspaceTracker {
    // Nested `repo_id -> workspace_name` maps allow zero-allocation `&str` lookups on
    // steady-state `UpdateWorkspace` and `DeleteWorkspace` calls.
    by_repo: HashMap<String, HashSet<String>>,
    total: usize,
}

impl ActiveWorkspaceTracker {
    fn upsert(&mut self, repo_id: &str, workspace_name: &str) -> i64 {
        if let Some(workspaces) = self.by_repo.get_mut(repo_id) {
            if !workspaces.contains(workspace_name) && self.total < MAX_TRACKED_WORKSPACES {
                workspaces.insert(workspace_name.to_string());
                self.total += 1;
            }
        } else if self.total < MAX_TRACKED_WORKSPACES {
            let mut workspaces = HashSet::new();
            workspaces.insert(workspace_name.to_string());
            self.by_repo.insert(repo_id.to_string(), workspaces);
            self.total += 1;
        }
        self.total as i64
    }

    fn remove_workspace(&mut self, repo_id: &str, workspace_name: &str) -> i64 {
        if let Some(workspaces) = self.by_repo.get_mut(repo_id) {
            if workspaces.remove(workspace_name) {
                self.total = self.total.saturating_sub(1);
            }
            if workspaces.is_empty() {
                self.by_repo.remove(repo_id);
            }
        }
        self.total as i64
    }

    fn remove_repo(&mut self, repo_id: &str) -> i64 {
        if let Some(removed_workspaces) = self.by_repo.remove(repo_id) {
            self.total = self.total.saturating_sub(removed_workspaces.len());
        }
        self.total as i64
    }
}

struct ServerMetricsInner {
    start_instant: Instant,
    // Each bucket packs `(elapsed_sec_1based << 24) | (count & 0x00FF_FFFF)` so a single
    // CAS updates both timestamp epoch and count without tearing across second boundaries.
    commit_buckets: [AtomicU64; COMMIT_RATE_WINDOW_SECS],
    workspace_tracker: Mutex<ActiveWorkspaceTracker>,
    latency_ring: Mutex<LatencyRing>,
    phases: Mutex<HashMap<&'static str, PhaseWindow>>,
    commits: Counter,
    active_workspaces: Gauge,
    rpc_duration: Histogram,
    panics: Counter,
    scrape_time: Arc<ScrapeTimeState>,
    /// Renders `/metrics`: the metrics above, then [`ScrapeTimeMetrics`].
    registry: Registry,
}

/// Counters that `/metrics` reads at scrape time, through [`ScrapeTimeMetrics`], rather than
/// holding as `prometheus_client` metrics: values owned by other components (the metadata stores'
/// retry counter, `ReplicationStats`, the kill switch) and reconcile outcomes that are reported
/// as sums of disjoint counters. `/statz` reads the same values through [`Self::read`].
#[derive(Default)]
struct ScrapeTimeState {
    db_tx_retries_total: Arc<AtomicU64>,
    reconcile_merged_total: AtomicU64,
    // Disjoint from `reconcile_kill_switch_bypass_total` so snapshots and Prometheus scrapes
    // derive `client_fallback = organic + bypass` without torn-scrape inversions.
    reconcile_organic_client_fallback_total: AtomicU64,
    reconcile_kill_switch_bypass_total: AtomicU64,
    reconcile_kill_switch_quarantine_total: AtomicU64,
    reconcile_kill_switch: Mutex<Option<ReconcileKillSwitch>>,
    replication_stats: Mutex<Option<Arc<ReplicationStats>>>,
}

/// One reading of [`ScrapeTimeState`].
struct ScrapeTimeReading {
    db_tx_retries_total: u64,
    reconcile_merged_total: u64,
    reconcile_client_fallback_total: u64,
    reconcile_kill_switch_bypass_total: u64,
    reconcile_kill_switch_quarantine_total: u64,
    reconcile_kill_switch_bypass_repos: u64,
    reconcile_kill_switch_quarantine_repos: u64,
    repl: ReplicationStatsSnapshot,
}

impl ScrapeTimeState {
    fn read(&self) -> ScrapeTimeReading {
        let reconcile_organic_fallback = self
            .reconcile_organic_client_fallback_total
            .load(Ordering::Relaxed);
        let reconcile_kill_switch_bypass_total = self
            .reconcile_kill_switch_bypass_total
            .load(Ordering::Relaxed);
        let (reconcile_kill_switch_bypass_repos, reconcile_kill_switch_quarantine_repos) =
            self.reconcile_kill_switch_counts();
        ScrapeTimeReading {
            db_tx_retries_total: self.db_tx_retries_total.load(Ordering::Relaxed),
            reconcile_merged_total: self.reconcile_merged_total.load(Ordering::Relaxed),
            reconcile_client_fallback_total: reconcile_organic_fallback
                .saturating_add(reconcile_kill_switch_bypass_total),
            reconcile_kill_switch_bypass_total,
            reconcile_kill_switch_quarantine_total: self
                .reconcile_kill_switch_quarantine_total
                .load(Ordering::Relaxed),
            reconcile_kill_switch_bypass_repos,
            reconcile_kill_switch_quarantine_repos,
            repl: self.replication_stats_snapshot(),
        }
    }

    fn replication_stats_snapshot(&self) -> ReplicationStatsSnapshot {
        if let Some(stats) = self
            .replication_stats
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
        {
            ReplicationStatsSnapshot {
                cache_hits: stats.cache_hits.load(Ordering::Relaxed),
                cache_misses: stats.cache_misses.load(Ordering::Relaxed),
                local_hits: stats.local_hits.load(Ordering::Relaxed),
                local_corruption: stats.local_corruption.load(Ordering::Relaxed),
                origin_fallbacks: stats.origin_fallbacks.load(Ordering::Relaxed),
                read_repairs_completed: stats.read_repairs_completed.load(Ordering::Relaxed),
                read_repairs_deduplicated: stats.read_repairs_deduplicated.load(Ordering::Relaxed),
                visibility_lag_retries: stats.visibility_lag_retries.load(Ordering::Relaxed),
                singleflight_coalesced: stats.singleflight_coalesced.load(Ordering::Relaxed),
            }
        } else {
            ReplicationStatsSnapshot::default()
        }
    }

    fn reconcile_kill_switch_counts(&self) -> (u64, u64) {
        let kill_switch = self
            .reconcile_kill_switch
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        if let Some(ks) = kill_switch {
            let (bypass, quarantine) = ks.counts();
            (bypass as u64, quarantine as u64)
        } else {
            (0, 0)
        }
    }
}

/// Encodes [`ScrapeTimeState`] into `/metrics` on each scrape.
struct ScrapeTimeMetrics(Arc<ScrapeTimeState>);

impl std::fmt::Debug for ScrapeTimeMetrics {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ScrapeTimeMetrics")
    }
}

impl Collector for ScrapeTimeMetrics {
    fn encode(&self, mut encoder: DescriptorEncoder) -> std::fmt::Result {
        let r = self.0.read();
        encode_counter(
            &mut encoder,
            "jj_server_cas_mirror_dropped",
            "Reserved counter for dropped async CAS mirror operations (currently always 0).",
            0,
        )?;
        encode_counter(
            &mut encoder,
            "jj_server_sql_tx_retries",
            "Total number of Spanner and PostgreSQL metadata transaction retries (SQLite relies on PRAGMA busy_timeout internally and reports 0; metric name retained for dashboard compatibility).",
            r.db_tx_retries_total,
        )?;
        encode_labeled_counter(
            &mut encoder,
            "jj_server_reconcile_op_heads",
            "Total number of ReconcileOpHeads outcomes.",
            "outcome",
            &[
                ("merged", r.reconcile_merged_total),
                ("client_fallback", r.reconcile_client_fallback_total),
            ],
        )?;
        encode_counter(
            &mut encoder,
            "jj_server_reconcile_kill_switch_bypass",
            "Total number of ReconcileOpHeads calls bypassed by the per-repo kill switch (subset of client_fallback).",
            r.reconcile_kill_switch_bypass_total,
        )?;
        encode_counter(
            &mut encoder,
            "jj_server_reconcile_kill_switch_quarantine",
            "Total number of ReconcileOpHeads, UpdateOpHeads, and PublishOperation calls rejected with FAILED_PRECONDITION by the per-repo quarantine kill switch.",
            r.reconcile_kill_switch_quarantine_total,
        )?;
        encode_labeled_gauge(
            &mut encoder,
            "jj_server_reconcile_kill_switch_active_repos",
            "Current number of repositories overridden by the per-repo reconciliation kill switch.",
            "mode",
            &[
                ("bypass", r.reconcile_kill_switch_bypass_repos),
                ("quarantine", r.reconcile_kill_switch_quarantine_repos),
            ],
        )?;
        let repl = &r.repl;
        encode_labeled_counter(
            &mut encoder,
            "jj_server_blob_cache_requests",
            "Total number of cacheable server blob cache lookups.",
            "result",
            &[("hit", repl.cache_hits), ("miss", repl.cache_misses)],
        )?;
        encode_counter(
            &mut encoder,
            "jj_server_blob_local_hits",
            "Total number of replicated blob reads served from the local blob store.",
            repl.local_hits,
        )?;
        encode_counter(
            &mut encoder,
            "jj_server_blob_local_corruption",
            "Total number of corrupted or size-mismatched local blob payloads detected during replicated reads.",
            repl.local_corruption,
        )?;
        encode_counter(
            &mut encoder,
            "jj_server_blob_origin_fallbacks",
            "Total number of replicated blob reads served via peer/origin fallback.",
            repl.origin_fallbacks,
        )?;
        encode_labeled_counter(
            &mut encoder,
            "jj_server_blob_read_repairs",
            "Total number of replicated blob read-repair outcomes.",
            "outcome",
            &[
                ("completed", repl.read_repairs_completed),
                ("deduplicated", repl.read_repairs_deduplicated),
            ],
        )?;
        encode_counter(
            &mut encoder,
            "jj_server_blob_visibility_lag_retries",
            "Total number of replication visibility-lag retry sleeps.",
            repl.visibility_lag_retries,
        )?;
        encode_counter(
            &mut encoder,
            "jj_server_blob_singleflight_coalesced",
            "Total number of concurrent blob fetches coalesced via singleflight.",
            repl.singleflight_coalesced,
        )
    }
}

/// Encodes a counter without labels. `prometheus_client` appends `_total` to `name`.
fn encode_counter(
    encoder: &mut DescriptorEncoder,
    name: &str,
    help: &str,
    value: u64,
) -> std::fmt::Result {
    let counter = ConstCounter::new(value);
    counter.encode(encoder.encode_descriptor(name, help, None, counter.metric_type())?)
}

/// Encodes a counter family with one series per `(label value, count)` of `label`.
fn encode_labeled_counter(
    encoder: &mut DescriptorEncoder,
    name: &str,
    help: &str,
    label: &str,
    series: &[(&str, u64)],
) -> std::fmt::Result {
    let mut family = encoder.encode_descriptor(name, help, None, MetricType::Counter)?;
    for &(value, count) in series {
        ConstCounter::new(count).encode(family.encode_family(&[(label, value)])?)?;
    }
    Ok(())
}

/// Like [`encode_labeled_counter`], for a gauge.
fn encode_labeled_gauge(
    encoder: &mut DescriptorEncoder,
    name: &str,
    help: &str,
    label: &str,
    series: &[(&str, u64)],
) -> std::fmt::Result {
    let mut family = encoder.encode_descriptor(name, help, None, MetricType::Gauge)?;
    for &(value, current) in series {
        ConstGauge::new(current).encode(family.encode_family(&[(label, value)])?)?;
    }
    Ok(())
}

/// Shared, cheaply clonable telemetry sink attached to gRPC services, stores, and the
/// HTTP observability endpoints.
#[derive(Clone)]
pub struct ServerMetrics {
    inner: Arc<ServerMetricsInner>,
}

impl Default for ServerMetrics {
    fn default() -> Self {
        Self::new()
    }
}

impl ServerMetrics {
    pub fn new() -> Self {
        let commits = Counter::default();
        let active_workspaces = Gauge::default();
        let rpc_duration = Histogram::new(HISTOGRAM_BOUNDS_SECS);
        let panics = Counter::default();
        let scrape_time = Arc::new(ScrapeTimeState::default());
        // The registry adds `_total` to counter names and a period to each help text.
        let mut registry = Registry::default();
        registry.register(
            "jj_server_commits",
            "Total number of commits written via WriteCommit",
            commits.clone(),
        );
        registry.register(
            "jj_server_active_workspaces",
            "Best-effort count of active workspaces observed by this server instance since startup",
            active_workspaces.clone(),
        );
        registry.register(
            "jj_server_rpc_duration_seconds",
            "Authenticated JJ Server gRPC request latency in seconds (time-to-headers for streaming RPCs; excludes health probes, unknown paths, and UNAUTHENTICATED rejections)",
            rpc_duration.clone(),
        );
        registry.register(
            "jj_server_panics",
            "Total number of caught panics in gRPC request handlers",
            panics.clone(),
        );
        registry.register_collector(Box::new(ScrapeTimeMetrics(Arc::clone(&scrape_time))));
        Self {
            inner: Arc::new(ServerMetricsInner {
                start_instant: Instant::now(),
                commit_buckets: std::array::from_fn(|_| AtomicU64::new(0)),
                workspace_tracker: Mutex::new(ActiveWorkspaceTracker::default()),
                latency_ring: Mutex::new(LatencyRing::default()),
                phases: Mutex::new(HashMap::new()),
                commits,
                active_workspaces,
                rpc_duration,
                panics,
                scrape_time,
                registry,
            }),
        }
    }

    /// Records a single phase duration (in milliseconds) for `GET /perfz`.
    pub fn record_phase(&self, phase: &'static str, duration: Duration) {
        let ms = duration.as_secs_f64() * 1_000.0;
        let mut phases = self.inner.phases.lock().unwrap_or_else(|e| e.into_inner());
        phases.entry(phase).or_default().record(ms);
    }

    /// Returns per-phase latency summaries for `GET /perfz`, optionally clearing recorded
    /// samples when `reset` is true. Drops the phases mutex before sorting latency rings, and
    /// swaps the map out in O(1) on reset so ring buffers are not cloned under the lock.
    pub fn snapshot_phases(&self, reset: bool) -> BTreeMap<String, PhaseSummary> {
        if reset {
            let taken = {
                let mut phases = self.inner.phases.lock().unwrap_or_else(|e| e.into_inner());
                std::mem::take(&mut *phases)
            };
            return taken
                .into_iter()
                .map(|(k, v)| {
                    let (count, total_ms, max_ms, samples) = v.into_raw();
                    (
                        k.to_string(),
                        summarize_phase(count, total_ms, max_ms, samples),
                    )
                })
                .collect();
        }
        let raw: Vec<(&'static str, u64, f64, f64, Vec<f64>)> = {
            let phases = self.inner.phases.lock().unwrap_or_else(|e| e.into_inner());
            phases
                .iter()
                .map(|(k, v)| {
                    let (count, total_ms, max_ms, samples) = v.snapshot_raw();
                    (*k, count, total_ms, max_ms, samples)
                })
                .collect()
        };
        raw.into_iter()
            .map(|(k, count, total_ms, max_ms, samples)| {
                (
                    k.to_string(),
                    summarize_phase(count, total_ms, max_ms, samples),
                )
            })
            .collect()
    }

    /// Returns a shared handle to the database transaction retry counter so Spanner
    /// and PostgreSQL metadata stores can increment it directly (SQLite relies on
    /// `PRAGMA busy_timeout` internally and reports `0`).
    pub fn db_tx_retries_counter(&self) -> Arc<AtomicU64> {
        Arc::clone(&self.inner.scrape_time.db_tx_retries_total)
    }

    /// Connects a `ReplicatedBlobStore`'s live `ReplicationStats` so blob cache and
    /// replication counters appear automatically in `/statz` and `/metrics`.
    pub fn attach_replication_stats(&self, stats: Arc<ReplicationStats>) {
        *self
            .inner
            .scrape_time
            .replication_stats
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(stats);
    }

    /// Connects the server's [`ReconcileKillSwitch`] so active bypass and quarantine repository
    /// counts appear automatically in `/statz` and `/metrics`.
    pub fn attach_reconcile_kill_switch(&self, kill_switch: ReconcileKillSwitch) {
        *self
            .inner
            .scrape_time
            .reconcile_kill_switch
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(kill_switch);
    }

    pub fn record_commit(&self) {
        self.record_commit_at(self.inner.start_instant.elapsed().as_secs());
    }

    fn record_commit_at(&self, elapsed_secs: u64) {
        self.inner.commits.inc();
        let stamp = elapsed_secs.saturating_add(1);
        let slot = &self.inner.commit_buckets[(stamp % (COMMIT_RATE_WINDOW_SECS as u64)) as usize];
        let mut cur = slot.load(Ordering::Relaxed);
        loop {
            let cur_stamp = cur >> 24;
            let cur_count = cur & COMMIT_BUCKET_COUNT_MASK;
            let next = if cur_stamp == stamp {
                (stamp << 24) | cur_count.saturating_add(1).min(COMMIT_BUCKET_COUNT_MASK)
            } else if cur_stamp < stamp {
                (stamp << 24) | 1
            } else {
                break;
            };
            match slot.compare_exchange_weak(cur, next, Ordering::Relaxed, Ordering::Relaxed) {
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }
    }

    fn commits_per_second_at(&self, elapsed_secs: u64) -> f64 {
        let now_stamp = elapsed_secs.saturating_add(1);
        let min_stamp = now_stamp
            .saturating_sub((COMMIT_RATE_WINDOW_SECS as u64) - 1)
            .max(1);
        let mut sum = 0u64;
        for slot in &self.inner.commit_buckets {
            let val = slot.load(Ordering::Relaxed);
            let stamp = val >> 24;
            if stamp >= min_stamp && stamp <= now_stamp {
                sum = sum.saturating_add(val & COMMIT_BUCKET_COUNT_MASK);
            }
        }
        sum as f64 / COMMIT_RATE_WINDOW_SECS as f64
    }

    pub fn record_workspace_upsert(&self, repo_id: &str, workspace_name: &str) {
        let mut tracker = self
            .inner
            .workspace_tracker
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        self.inner
            .active_workspaces
            .set(tracker.upsert(repo_id, workspace_name));
    }

    pub fn record_workspace_deleted(&self, repo_id: &str, workspace_name: &str) {
        let mut tracker = self
            .inner
            .workspace_tracker
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        self.inner
            .active_workspaces
            .set(tracker.remove_workspace(repo_id, workspace_name));
    }

    pub fn record_repository_deleted(&self, repo_id: &str) {
        let mut tracker = self
            .inner
            .workspace_tracker
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        self.inner
            .active_workspaces
            .set(tracker.remove_repo(repo_id));
    }

    /// Records a normal `ReconcileOpHeads` outcome (merged when `client_resolution_required` is
    /// `false`, or organic client fallback when `true`). For kill-switch bypass outcomes, call
    /// [`ServerMetrics::record_reconcile_kill_switch_bypass`] instead.
    pub fn record_reconcile_op_heads(&self, client_resolution_required: bool) {
        let state = &self.inner.scrape_time;
        if client_resolution_required {
            state
                .reconcile_organic_client_fallback_total
                .fetch_add(1, Ordering::Relaxed);
        } else {
            state.reconcile_merged_total.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Records a complete `ReconcileOpHeads` outcome bypassed by the per-repository kill switch.
    ///
    /// Automatically counts toward `reconcile_kill_switch_bypass_total`,
    /// `reconcile_client_fallback_total`, and `reconcile_op_heads_total` without a separate
    /// [`ServerMetrics::record_reconcile_op_heads`] call.
    pub fn record_reconcile_kill_switch_bypass(&self) {
        self.inner
            .scrape_time
            .reconcile_kill_switch_bypass_total
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_reconcile_kill_switch_quarantine(&self) {
        self.inner
            .scrape_time
            .reconcile_kill_switch_quarantine_total
            .fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_panic(&self) {
        self.inner.panics.inc();
    }

    pub fn record_rpc_duration(&self, duration: Duration) {
        let secs = duration.as_secs_f64();
        self.inner.rpc_duration.observe(secs);
        self.inner
            .latency_ring
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .record(secs * 1000.0);
    }

    pub fn snapshot(&self) -> StatzSnapshot {
        let elapsed_secs = self.inner.start_instant.elapsed().as_secs();
        let samples = self
            .inner
            .latency_ring
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .snapshot_samples();
        let (rpc_p50_ms, rpc_p95_ms) = compute_percentiles(samples);
        let r = self.inner.scrape_time.read();
        StatzSnapshot {
            total_commits: i64::try_from(self.inner.commits.get()).unwrap_or(i64::MAX),
            commits_per_second: self.commits_per_second_at(elapsed_secs),
            active_workspaces: self.inner.active_workspaces.get(),
            rpc_p50_ms,
            rpc_p95_ms,
            cas_mirror_dropped_total: 0,
            db_tx_retries_total: r.db_tx_retries_total,
            reconcile_op_heads_total: r
                .reconcile_merged_total
                .saturating_add(r.reconcile_client_fallback_total),
            reconcile_client_fallback_total: r.reconcile_client_fallback_total,
            reconcile_kill_switch_bypass_total: r.reconcile_kill_switch_bypass_total,
            reconcile_kill_switch_quarantine_total: r.reconcile_kill_switch_quarantine_total,
            reconcile_kill_switch_bypass_repos: r.reconcile_kill_switch_bypass_repos,
            reconcile_kill_switch_quarantine_repos: r.reconcile_kill_switch_quarantine_repos,
            blob_cache_hits: r.repl.cache_hits,
            blob_cache_misses: r.repl.cache_misses,
            blob_local_hits: r.repl.local_hits,
            blob_local_corruption_total: r.repl.local_corruption,
            blob_origin_fallbacks_total: r.repl.origin_fallbacks,
            blob_read_repairs_completed_total: r.repl.read_repairs_completed,
            blob_read_repairs_deduplicated_total: r.repl.read_repairs_deduplicated,
            blob_visibility_lag_retries_total: r.repl.visibility_lag_retries,
            blob_singleflight_coalesced_total: r.repl.singleflight_coalesced,
            panics_total: self.inner.panics.get(),
        }
    }

    /// Renders metrics in Prometheus 0.0.4 text exposition format.
    ///
    /// Metric names retain `jj_server_cas_mirror_dropped_total` (reserved compatibility counter,
    /// currently `0` until async CAS mirror drop tracking is wired) and
    /// `jj_server_sql_tx_retries_total` (retained for dashboard/scraper compatibility;
    /// counts Spanner and PostgreSQL metadata transaction retries, while SQLite relies on
    /// `PRAGMA busy_timeout` internally and reports `0`). Streaming RPC durations in
    /// `jj_server_rpc_duration_seconds` measure time-to-response-headers.
    pub fn render_prometheus(&self) -> String {
        let mut out = String::with_capacity(4096);
        prometheus_text::encode(&mut out, &self.inner.registry)
            .expect("encoding metrics into a String does not fail");
        out
    }
}

/// Tower layer that records per-RPC durations into [`ServerMetrics`] only for the
/// authenticated JJ Server services (`/jj_server.backend.BackendService/*`,
/// `/jj_server.op_store.OpStoreService/*`, `/jj_server.workspace.WorkspaceService/*`),
/// skipping gRPC health check probes, unknown gRPC/HTTP paths that bypass per-service auth,
/// and `UNAUTHENTICATED` rejections (`grpc-status: 16`) so readiness polling or
/// unauthenticated request floods cannot skew latency percentiles. For server-streaming RPCs
/// (such as `ReadFile`), the recorded duration covers time until response headers are returned
/// rather than full stream transfer.
#[derive(Clone)]
pub struct MetricsLayer {
    metrics: ServerMetrics,
}

impl MetricsLayer {
    pub fn new(metrics: ServerMetrics) -> Self {
        Self { metrics }
    }
}

impl<S> Layer<S> for MetricsLayer {
    type Service = MetricsService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        MetricsService {
            inner,
            metrics: self.metrics.clone(),
        }
    }
}

#[derive(Clone)]
pub struct MetricsService<S> {
    inner: S,
    metrics: ServerMetrics,
}

struct RpcDurationGuard {
    metrics: ServerMetrics,
    started: Instant,
    armed: bool,
}

impl RpcDurationGuard {
    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for RpcDurationGuard {
    fn drop(&mut self) {
        if self.armed {
            self.metrics.record_rpc_duration(self.started.elapsed());
        }
    }
}

impl<S, ReqBody, ResBody> Service<http::Request<ReqBody>> for MetricsService<S>
where
    S: Service<http::Request<ReqBody>, Response = http::Response<ResBody>>,
    S::Future: Send + 'static,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = BoxFuture<'static, Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, req: http::Request<ReqBody>) -> Self::Future {
        let path = req.uri().path();
        // Match Tonic's `/{service}/*rest` catch-all routes (which require a non-empty method
        // suffix) so trailing-slash roots that bypass `InterceptedService` auth are not recorded.
        let should_record = RECORDED_GRPC_SERVICE_PREFIXES.iter().any(|prefix| {
            path.strip_prefix(prefix)
                .is_some_and(|method| !method.is_empty())
        });
        let mut guard = should_record.then(|| RpcDurationGuard {
            metrics: self.metrics.clone(),
            started: Instant::now(),
            armed: true,
        });
        let fut = self.inner.call(req);
        Box::pin(async move {
            let res = fut.await;
            if let Ok(ref response) = res
                && response
                    .headers()
                    .get("grpc-status")
                    .is_some_and(|v| v.as_bytes() == GRPC_STATUS_UNAUTHENTICATED)
                && let Some(g) = guard.as_mut()
            {
                g.disarm();
            }
            res
        })
    }
}

/// Tower layer that restricts a gRPC route on a mixed HTTP/1.1 + h2c listener to
/// HTTP/2 `POST` requests with an `application/grpc` (or `application/grpc+<subtype>`)
/// `Content-Type` header.
///
/// Rejects non-HTTP/2 requests with `426 Upgrade Required` (`Upgrade: h2c`), non-`POST`
/// requests with `405 Method Not Allowed` (`Allow: POST`), and non-gRPC media types with
/// `415 Unsupported Media Type` before reaching auth, metrics, or the gRPC service.
#[derive(Clone, Copy, Debug, Default)]
pub struct Http2GrpcOnlyLayer;

impl<S> Layer<S> for Http2GrpcOnlyLayer {
    type Service = Http2GrpcOnlyService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        Http2GrpcOnlyService { inner }
    }
}

/// `tower::Service` produced by [`Http2GrpcOnlyLayer`].
#[derive(Clone, Debug)]
pub struct Http2GrpcOnlyService<S> {
    inner: S,
}

fn is_http_token_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric()
        || matches!(
            b,
            b'!' | b'#'
                | b'$'
                | b'%'
                | b'&'
                | b'\''
                | b'*'
                | b'+'
                | b'-'
                | b'.'
                | b'^'
                | b'_'
                | b'`'
                | b'|'
                | b'~'
        )
}

fn is_valid_grpc_content_type(headers: &http::HeaderMap) -> bool {
    let mut values = headers.get_all(http::header::CONTENT_TYPE).iter();
    let (Some(value), None) = (values.next(), values.next()) else {
        return false;
    };
    let Ok(raw) = value.to_str() else {
        return false;
    };
    let media_type = raw.split(';').next().unwrap_or("").trim();
    if media_type.eq_ignore_ascii_case("application/grpc") {
        return true;
    }
    const PREFIX: &[u8] = b"application/grpc+";
    let Some((prefix, suffix)) = media_type.as_bytes().split_at_checked(PREFIX.len()) else {
        return false;
    };
    prefix.eq_ignore_ascii_case(PREFIX)
        && !suffix.is_empty()
        && suffix.iter().copied().all(is_http_token_byte)
}

fn empty_http_response(
    status: http::StatusCode,
    header: Option<(http::header::HeaderName, http::header::HeaderValue)>,
) -> http::Response<tonic::body::BoxBody> {
    let mut resp = http::Response::new(tonic::body::empty_body());
    *resp.status_mut() = status;
    if let Some((name, value)) = header {
        resp.headers_mut().insert(name, value);
    }
    resp
}

impl<S, ReqBody> Service<http::Request<ReqBody>> for Http2GrpcOnlyService<S>
where
    S: Service<http::Request<ReqBody>, Response = http::Response<tonic::body::BoxBody>>,
{
    type Response = http::Response<tonic::body::BoxBody>;
    type Error = S::Error;
    type Future = Either<std::future::Ready<Result<Self::Response, Self::Error>>, S::Future>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, req: http::Request<ReqBody>) -> Self::Future {
        if req.version() != http::Version::HTTP_2 {
            return Either::Left(std::future::ready(Ok(empty_http_response(
                http::StatusCode::UPGRADE_REQUIRED,
                Some((
                    http::header::UPGRADE,
                    http::header::HeaderValue::from_static("h2c"),
                )),
            ))));
        }
        if req.method() != http::Method::POST {
            return Either::Left(std::future::ready(Ok(empty_http_response(
                http::StatusCode::METHOD_NOT_ALLOWED,
                Some((
                    http::header::ALLOW,
                    http::header::HeaderValue::from_static("POST"),
                )),
            ))));
        }
        if !is_valid_grpc_content_type(req.headers()) {
            return Either::Left(std::future::ready(Ok(empty_http_response(
                http::StatusCode::UNSUPPORTED_MEDIA_TYPE,
                None,
            ))));
        }
        Either::Right(self.inner.call(req))
    }
}

/// Default timeout applied to each `GET /readyz` backend readiness probe.
pub const DEFAULT_READINESS_TIMEOUT: Duration = Duration::from_secs(5);

/// Default brief result cache TTL for `GET /readyz` so sequential unauthenticated floods on
/// non-loopback `--metrics-listen` cannot amplify metadata-store QPS.
pub const DEFAULT_READINESS_CACHE_TTL: Duration = Duration::from_millis(250);

/// Async readiness check callback returning `Ok(())` when the server is ready to serve traffic
/// or `Err(reason)` (logged internally, never echoed to HTTP clients) when not ready.
pub type ReadinessCheckFn = Arc<dyn Fn() -> BoxFuture<'static, Result<(), String>> + Send + Sync>;

struct InFlightReadiness {
    generation: u64,
    rx: watch::Receiver<Option<bool>>,
    #[cfg(test)]
    waiters: Arc<std::sync::atomic::AtomicUsize>,
}

#[derive(Default)]
struct ReadinessState {
    in_flight: Option<InFlightReadiness>,
    last_result: Option<(bool, Instant)>,
}

struct ReadinessProbeInner {
    check: ReadinessCheckFn,
    timeout: Duration,
    cache_ttl: Duration,
    state: Mutex<ReadinessState>,
    next_generation: AtomicU64,
}

struct ClearInFlightGuard {
    inner: Arc<ReadinessProbeInner>,
    generation: u64,
    tx: watch::Sender<Option<bool>>,
    completed: bool,
}

impl ClearInFlightGuard {
    fn complete(mut self, ready: bool) {
        self.completed = true;
        {
            let mut state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
            if state
                .in_flight
                .as_ref()
                .is_some_and(|slot| slot.generation == self.generation)
            {
                state.in_flight = None;
            }
            if !self.inner.cache_ttl.is_zero() {
                state.last_result = Some((ready, Instant::now()));
            }
        }
        let _ = self.tx.send(Some(ready));
    }
}

impl Drop for ClearInFlightGuard {
    fn drop(&mut self) {
        if self.completed {
            return;
        }
        {
            let mut state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
            if state
                .in_flight
                .as_ref()
                .is_some_and(|slot| slot.generation == self.generation)
            {
                state.in_flight = None;
            }
        }
        let _ = self.tx.send(Some(false));
    }
}

/// Singleflight-coalesced, deadline-bounded readiness probe backing `GET /readyz`.
///
/// At most one backend check executes at a time process-wide; concurrent callers share the
/// in-flight result, and an optional brief `cache_ttl` (default 250ms) caps sequential probe
/// QPS. Each check runs inside [`crate::resilience::with_rpc_deadline`] and
/// [`tokio::time::timeout`] so database pools and Spanner queries cancel cleanly on timeout.
#[derive(Clone)]
pub struct ReadinessProbe {
    inner: Arc<ReadinessProbeInner>,
}

impl ReadinessProbe {
    /// Creates a readiness probe with [`DEFAULT_READINESS_TIMEOUT`] (5s) and
    /// [`DEFAULT_READINESS_CACHE_TTL`] (250ms).
    pub fn new<F, Fut>(check: F) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), String>> + Send + 'static,
    {
        Self::from_parts(
            Arc::new(move || Box::pin(check())),
            DEFAULT_READINESS_TIMEOUT,
            DEFAULT_READINESS_CACHE_TTL,
        )
    }

    fn from_parts(check: ReadinessCheckFn, timeout: Duration, cache_ttl: Duration) -> Self {
        Self {
            inner: Arc::new(ReadinessProbeInner {
                check,
                timeout,
                cache_ttl,
                state: Mutex::new(ReadinessState::default()),
                next_generation: AtomicU64::new(1),
            }),
        }
    }

    /// Overrides the per-probe timeout propagated to both `tokio::time::timeout` and
    /// [`crate::resilience::with_rpc_deadline`].
    pub fn with_timeout(self, timeout: Duration) -> Self {
        Self::from_parts(Arc::clone(&self.inner.check), timeout, self.inner.cache_ttl)
    }

    /// Overrides the brief result cache TTL (`Duration::ZERO` disables caching while keeping
    /// concurrent singleflight coalescing active).
    pub fn with_cache_ttl(self, cache_ttl: Duration) -> Self {
        Self::from_parts(Arc::clone(&self.inner.check), self.inner.timeout, cache_ttl)
    }

    /// Runs or joins the singleflight readiness probe, returning `true` when ready.
    pub async fn check(&self) -> bool {
        let mut rx = {
            let mut state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
            if !self.inner.cache_ttl.is_zero()
                && let Some((cached, recorded_at)) = state.last_result
                && recorded_at.elapsed() < self.inner.cache_ttl
            {
                return cached;
            }
            if let Some(in_flight) = &state.in_flight {
                #[cfg(test)]
                in_flight.waiters.fetch_add(1, Ordering::SeqCst);
                in_flight.rx.clone()
            } else {
                let generation = self.inner.next_generation.fetch_add(1, Ordering::Relaxed);
                let (tx, rx) = watch::channel(None);
                state.in_flight = Some(InFlightReadiness {
                    generation,
                    rx: rx.clone(),
                    #[cfg(test)]
                    waiters: Arc::new(std::sync::atomic::AtomicUsize::new(1)),
                });
                drop(state);

                let inner = Arc::clone(&self.inner);
                let guard = ClearInFlightGuard {
                    inner: Arc::clone(&inner),
                    generation,
                    tx,
                    completed: false,
                };
                tokio::spawn(async move {
                    let check = Arc::clone(&inner.check);
                    let timeout = inner.timeout;
                    let deadline = Instant::now().checked_add(timeout);
                    let probe_fut =
                        crate::resilience::with_rpc_deadline(
                            deadline,
                            async move { (check)().await },
                        );
                    let ready = match tokio::time::timeout(
                        timeout,
                        AssertUnwindSafe(probe_fut).catch_unwind(),
                    )
                    .await
                    {
                        Ok(Ok(Ok(()))) => true,
                        Ok(Ok(Err(err))) => {
                            tracing::warn!(error = %err, "Readiness probe failed");
                            false
                        }
                        Ok(Err(payload)) => {
                            let summary = crate::resilience::extract_panic_summary(&*payload);
                            tracing::error!(
                                panic_summary = %summary,
                                "Readiness probe panicked"
                            );
                            false
                        }
                        Err(_elapsed) => {
                            tracing::warn!(
                                timeout_ms = timeout.as_millis() as u64,
                                "Readiness probe timed out"
                            );
                            false
                        }
                    };
                    guard.complete(ready);
                });
                rx
            }
        };

        match rx.wait_for(Option::is_some).await {
            Ok(val) => val.unwrap_or(false),
            Err(_) => false,
        }
    }

    #[cfg(test)]
    fn in_flight_waiters(&self) -> usize {
        let state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
        state
            .in_flight
            .as_ref()
            .map_or(0, |slot| slot.waiters.load(Ordering::SeqCst))
    }
}

#[derive(Clone)]
struct ObservabilityState {
    metrics: ServerMetrics,
    readiness: Option<ReadinessProbe>,
}

async fn healthz_handler() -> ([(http::header::HeaderName, &'static str); 1], &'static str) {
    (
        [(http::header::CONTENT_TYPE, "text/plain; charset=utf-8")],
        "ok\n",
    )
}

async fn readyz_handler(
    State(state): State<ObservabilityState>,
) -> (
    http::StatusCode,
    [(http::header::HeaderName, &'static str); 1],
    &'static str,
) {
    let ready = match &state.readiness {
        Some(probe) => probe.check().await,
        None => false,
    };
    if ready {
        (
            http::StatusCode::OK,
            [(http::header::CONTENT_TYPE, "text/plain; charset=utf-8")],
            "ok\n",
        )
    } else {
        (
            http::StatusCode::SERVICE_UNAVAILABLE,
            [(http::header::CONTENT_TYPE, "text/plain; charset=utf-8")],
            "not ready\n",
        )
    }
}

async fn statz_handler(State(state): State<ObservabilityState>) -> Json<StatzSnapshot> {
    Json(state.metrics.snapshot())
}

async fn perfz_handler(
    State(state): State<ObservabilityState>,
) -> Json<BTreeMap<String, PhaseSummary>> {
    Json(state.metrics.snapshot_phases(false))
}

async fn perfz_reset_handler(
    State(state): State<ObservabilityState>,
) -> Json<BTreeMap<String, PhaseSummary>> {
    Json(state.metrics.snapshot_phases(true))
}

async fn metrics_handler(
    State(state): State<ObservabilityState>,
) -> ([(http::header::HeaderName, &'static str); 1], String) {
    (
        [(http::header::CONTENT_TYPE, prometheus_text::CONTENT_TYPE)],
        state.metrics.render_prometheus(),
    )
}

/// Builds the unauthenticated observability `axum::Router` exposing `/healthz`, `/readyz`,
/// `/statz`, `/perfz` (read-only), `/metrics`, and (when `allow_perfz_reset` is true, i.e.
/// loopback binds) `POST /perfz/reset`.
///
/// When `readiness` is `None`, `/readyz` fails closed (`503 not ready\n`).
pub fn metrics_router_with_readiness(
    metrics: ServerMetrics,
    allow_perfz_reset: bool,
    readiness: Option<ReadinessProbe>,
) -> Router {
    let mut router = Router::new()
        .route("/healthz", get(healthz_handler))
        .route("/readyz", get(readyz_handler))
        .route("/statz", get(statz_handler))
        .route("/perfz", get(perfz_handler))
        .route("/metrics", get(metrics_handler));
    if allow_perfz_reset {
        router = router.route("/perfz/reset", post(perfz_reset_handler));
    }
    router.with_state(ObservabilityState { metrics, readiness })
}

/// Builds the unauthenticated observability `axum::Router` exposing `/healthz`, `/readyz`,
/// `/statz`, `/perfz` (read-only), `/metrics`, and (when `allow_perfz_reset` is true, i.e.
/// loopback binds) `POST /perfz/reset`.
///
/// Leaves readiness unwired so `/readyz` fails closed (`503 not ready\n`); use
/// [`metrics_router_with_readiness`] to attach a [`ReadinessProbe`].
pub fn metrics_router_with_reset(metrics: ServerMetrics, allow_perfz_reset: bool) -> Router {
    metrics_router_with_readiness(metrics, allow_perfz_reset, None)
}

/// Builds the unauthenticated read-only observability `axum::Router` (`POST /perfz/reset`
/// disabled and `/readyz` failing closed with `503 not ready\n` by default so callers fail
/// closed until explicitly configured).
pub fn metrics_router(metrics: ServerMetrics) -> Router {
    metrics_router_with_readiness(metrics, false, None)
}

/// Binds the observability HTTP/h2c listener synchronously before spawning the server task,
/// failing fast on port-in-use errors and returning the bound address (supporting port `0`)
/// together with the server task handle for graceful shutdown draining. Non-loopback binds stay
/// strictly read-only (`POST /perfz/reset` is mounted only on loopback), and `/readyz` fails
/// closed (`503 not ready\n`) unless a [`ReadinessProbe`] is wired via
/// [`bind_and_serve_metrics_with_readiness`].
pub async fn bind_and_serve_metrics<F>(
    addr: SocketAddr,
    metrics: ServerMetrics,
    shutdown: F,
) -> std::io::Result<(SocketAddr, tokio::task::JoinHandle<()>)>
where
    F: Future<Output = ()> + Send + 'static,
{
    bind_and_serve_metrics_with_readiness(addr, metrics, None, None, shutdown).await
}

/// Like [`bind_and_serve_metrics`], optionally merging an additional `axum::Router` (for example
/// an authenticated gRPC `jj_server.v1.Admin` route on the same HTTP/1.1+h2c admin port).
/// `/readyz` fails closed (`503 not ready\n`) unless wired via
/// [`bind_and_serve_metrics_with_readiness`].
pub async fn bind_and_serve_metrics_with_router<F>(
    addr: SocketAddr,
    metrics: ServerMetrics,
    extra_router: Option<Router>,
    shutdown: F,
) -> std::io::Result<(SocketAddr, tokio::task::JoinHandle<()>)>
where
    F: Future<Output = ()> + Send + 'static,
{
    bind_and_serve_metrics_with_readiness(addr, metrics, None, extra_router, shutdown).await
}

/// Like [`bind_and_serve_metrics_with_router`], additionally wiring an optional
/// [`ReadinessProbe`] into `GET /readyz` (`None` fails closed with `503 not ready\n`).
pub async fn bind_and_serve_metrics_with_readiness<F>(
    addr: SocketAddr,
    metrics: ServerMetrics,
    readiness: Option<ReadinessProbe>,
    extra_router: Option<Router>,
    shutdown: F,
) -> std::io::Result<(SocketAddr, tokio::task::JoinHandle<()>)>
where
    F: Future<Output = ()> + Send + 'static,
{
    let listener = tokio::net::TcpListener::bind(addr).await?;
    let local_addr = listener.local_addr()?;
    let mut app = metrics_router_with_readiness(metrics, local_addr.ip().is_loopback(), readiness);
    if let Some(extra) = extra_router {
        app = app.merge(extra);
    }
    // `Server::builder().tcp_nodelay(true)` is ignored by `serve_with_incoming_shutdown`,
    // so enable TCP_NODELAY on every accepted socket here. Serving through Tonic with
    // `accept_http1(true)` preserves HTTP/1.1 observability routes while matching the main
    // gRPC listener's HTTP/2 header-list cap and bounding concurrent HTTP/2 streams.
    let incoming = tokio_stream::StreamExt::map(
        tokio_stream::wrappers::TcpListenerStream::new(listener),
        |res| {
            res.inspect(|stream| {
                let _ = stream.set_nodelay(true);
            })
        },
    );
    let handle = tokio::spawn(async move {
        if let Err(err) = tonic::transport::Server::builder()
            .accept_http1(true)
            .max_concurrent_streams(Some(METRICS_HTTP2_MAX_CONCURRENT_STREAMS))
            .http2_max_header_list_size(GRPC_HTTP2_MAX_HEADER_LIST_SIZE)
            .add_routes(tonic::service::Routes::from(app))
            .serve_with_incoming_shutdown(incoming, shutdown)
            .await
        {
            tracing::warn!("Observability HTTP server exited with error: {err}");
        }
    });
    Ok((local_addr, handle))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sliding_window_commit_rate_expires_old_buckets() {
        let metrics = ServerMetrics::new();
        for _ in 0..5 {
            metrics.record_commit_at(0);
        }
        for _ in 0..15 {
            metrics.record_commit_at(5);
        }
        assert_eq!(metrics.snapshot().total_commits, 20);
        assert!((metrics.commits_per_second_at(5) - 2.0).abs() < 1e-9);
        // At t = 12s, bucket t=0 (12s old) has fallen outside the 10-second window [3..=12].
        assert!((metrics.commits_per_second_at(12) - 1.5).abs() < 1e-9);
        // At t = 20s, all earlier buckets have expired.
        assert_eq!(metrics.commits_per_second_at(20), 0.0);
    }

    #[test]
    fn active_workspaces_tracks_idempotent_upserts_deletes_and_repo_deletion() {
        let metrics = ServerMetrics::new();
        metrics.record_workspace_upsert("repo-a", "default");
        metrics.record_workspace_upsert("repo-a", "default");
        assert_eq!(metrics.snapshot().active_workspaces, 1);

        metrics.record_workspace_upsert("repo-a", "ws-2");
        metrics.record_workspace_upsert("repo-b", "default");
        assert_eq!(metrics.snapshot().active_workspaces, 3);

        metrics.record_workspace_deleted("repo-a", "default");
        metrics.record_workspace_deleted("repo-a", "nonexistent");
        assert_eq!(metrics.snapshot().active_workspaces, 2);

        metrics.record_repository_deleted("repo-a");
        assert_eq!(metrics.snapshot().active_workspaces, 1);

        metrics.record_repository_deleted("repo-b");
        metrics.record_repository_deleted("repo-b");
        assert_eq!(metrics.snapshot().active_workspaces, 0);
    }

    #[test]
    fn rpc_percentiles_and_prometheus_histogram_remain_consistent() {
        let metrics = ServerMetrics::new();
        for ms in 1..=100u64 {
            metrics.record_rpc_duration(Duration::from_millis(ms));
        }
        let snap = metrics.snapshot();
        assert!((snap.rpc_p50_ms - 50.0).abs() < 1e-6);
        assert!((snap.rpc_p95_ms - 95.0).abs() < 1e-6);

        let prom = metrics.render_prometheus();
        assert!(prom.contains("jj_server_rpc_duration_seconds_count 100\n"));
        assert!(prom.contains("jj_server_rpc_duration_seconds_bucket{le=\"+Inf\"} 100\n"));
        assert!(prom.contains("jj_server_rpc_duration_seconds_bucket{le=\"0.05\"} 50\n"));
        assert!(prom.contains("jj_server_rpc_duration_seconds_bucket{le=\"0.1\"} 100\n"));
        let sum: f64 = prom
            .lines()
            .find_map(|line| line.strip_prefix("jj_server_rpc_duration_seconds_sum "))
            .unwrap()
            .parse()
            .unwrap();
        assert!((sum - 5.05).abs() < 1e-9, "sum {sum}");
    }

    #[test]
    fn rpc_duration_drop_guard_records_cancelled_calls() {
        let metrics = ServerMetrics::new();
        {
            let _guard = RpcDurationGuard {
                metrics: metrics.clone(),
                started: Instant::now(),
                armed: true,
            };
        }
        let prom = metrics.render_prometheus();
        assert!(prom.contains("jj_server_rpc_duration_seconds_count 1\n"));
    }

    #[tokio::test]
    async fn metrics_layer_skips_unauthenticated_rejections_and_health_probes() {
        #[derive(Clone)]
        struct StubGrpcService;

        impl Service<http::Request<()>> for StubGrpcService {
            type Response = http::Response<()>;
            type Error = std::convert::Infallible;
            type Future = BoxFuture<'static, Result<Self::Response, Self::Error>>;

            fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
                Poll::Ready(Ok(()))
            }

            fn call(&mut self, req: http::Request<()>) -> Self::Future {
                let path = req.uri().path().to_string();
                Box::pin(async move {
                    let mut resp = http::Response::builder().status(200);
                    if path.ends_with("/Unauth") {
                        resp = resp.header("grpc-status", "16");
                    } else if path.ends_with("/NotFound") {
                        resp = resp.header("grpc-status", "5");
                    } else {
                        resp = resp.header("grpc-status", "0");
                    }
                    Ok(resp.body(()).unwrap())
                })
            }
        }

        let metrics = ServerMetrics::new();
        let mut svc = MetricsLayer::new(metrics.clone()).layer(StubGrpcService);

        for uri in [
            "/grpc.health.v1.Health/Check",
            "/",
            "/unknown.Service/Probe",
            "/grpc.reflection.v1.ServerReflection/ServerReflectionInfo",
            "/jj_server.backend.BackendService/",
            "/jj_server.op_store.OpStoreService/",
            "/jj_server.workspace.WorkspaceService/",
            "/jj_server.backend.BackendService/Unauth",
            "/jj_server.op_store.OpStoreService/Unauth",
            "/jj_server.workspace.WorkspaceService/Unauth",
        ] {
            let req = http::Request::builder().uri(uri).body(()).unwrap();
            svc.call(req).await.unwrap();
        }
        assert!(
            metrics
                .render_prometheus()
                .contains("jj_server_rpc_duration_seconds_count 0\n"),
            "health probes, unknown paths, and UNAUTHENTICATED responses must not be recorded"
        );

        for uri in [
            "/jj_server.backend.BackendService/Ok",
            "/jj_server.op_store.OpStoreService/NotFound",
            "/jj_server.workspace.WorkspaceService/Ok",
        ] {
            let req = http::Request::builder().uri(uri).body(()).unwrap();
            svc.call(req).await.unwrap();
        }
        assert!(
            metrics
                .render_prometheus()
                .contains("jj_server_rpc_duration_seconds_count 3\n"),
            "authenticated JJ Server service responses must be recorded"
        );
    }

    #[test]
    fn replication_stats_counters_appear_in_statz_and_prometheus() {
        let metrics = ServerMetrics::new();

        // Unattached metrics expose zeroed replication counters with stable schemas.
        let zero_snap = metrics.snapshot();
        assert_eq!(zero_snap.blob_local_hits, 0);
        assert_eq!(zero_snap.blob_local_corruption_total, 0);
        assert_eq!(zero_snap.blob_origin_fallbacks_total, 0);
        assert_eq!(zero_snap.blob_read_repairs_completed_total, 0);
        assert_eq!(zero_snap.blob_read_repairs_deduplicated_total, 0);
        assert_eq!(zero_snap.blob_visibility_lag_retries_total, 0);
        assert_eq!(zero_snap.blob_singleflight_coalesced_total, 0);

        let stats = Arc::new(ReplicationStats::default());
        stats.cache_hits.store(11, Ordering::Relaxed);
        stats.cache_misses.store(3, Ordering::Relaxed);
        stats.local_hits.store(7, Ordering::Relaxed);
        stats.local_corruption.store(2, Ordering::Relaxed);
        stats.origin_fallbacks.store(5, Ordering::Relaxed);
        stats.read_repairs_completed.store(4, Ordering::Relaxed);
        stats.read_repairs_deduplicated.store(6, Ordering::Relaxed);
        stats.visibility_lag_retries.store(8, Ordering::Relaxed);
        stats.singleflight_coalesced.store(9, Ordering::Relaxed);
        metrics.attach_replication_stats(stats);

        let snap = metrics.snapshot();
        assert_eq!(snap.blob_cache_hits, 11);
        assert_eq!(snap.blob_cache_misses, 3);
        assert_eq!(snap.blob_local_hits, 7);
        assert_eq!(snap.blob_local_corruption_total, 2);
        assert_eq!(snap.blob_origin_fallbacks_total, 5);
        assert_eq!(snap.blob_read_repairs_completed_total, 4);
        assert_eq!(snap.blob_read_repairs_deduplicated_total, 6);
        assert_eq!(snap.blob_visibility_lag_retries_total, 8);
        assert_eq!(snap.blob_singleflight_coalesced_total, 9);

        let prom = metrics.render_prometheus();
        for expected in [
            "jj_server_blob_cache_requests_total{result=\"hit\"} 11\n",
            "jj_server_blob_cache_requests_total{result=\"miss\"} 3\n",
            "jj_server_blob_local_hits_total 7\n",
            "jj_server_blob_local_corruption_total 2\n",
            "jj_server_blob_origin_fallbacks_total 5\n",
            "jj_server_blob_read_repairs_total{outcome=\"completed\"} 4\n",
            "jj_server_blob_read_repairs_total{outcome=\"deduplicated\"} 6\n",
            "jj_server_blob_visibility_lag_retries_total 8\n",
            "jj_server_blob_singleflight_coalesced_total 9\n",
        ] {
            assert!(prom.contains(expected), "missing {expected:?} in:\n{prom}");
        }
        assert!(
            prom.contains(
                "# HELP jj_server_sql_tx_retries_total Total number of Spanner and PostgreSQL metadata transaction retries (SQLite relies on PRAGMA busy_timeout internally and reports 0; metric name retained for dashboard compatibility).\n"
            ),
            "unexpected db_tx_retries HELP text in:\n{prom}"
        );
    }

    #[test]
    fn reconcile_kill_switch_metrics_and_active_counts_track_live_updates() {
        use crate::reconcile_op_heads::ReconcileRepoMode;

        let metrics = ServerMetrics::new();
        let initial = metrics.snapshot();
        assert_eq!(initial.reconcile_kill_switch_bypass_total, 0);
        assert_eq!(initial.reconcile_kill_switch_quarantine_total, 0);
        assert_eq!(initial.reconcile_kill_switch_bypass_repos, 0);
        assert_eq!(initial.reconcile_kill_switch_quarantine_repos, 0);

        let ks =
            ReconcileKillSwitch::try_from_repo_lists(["repo-b1", "repo-b2"], ["repo-q1"]).unwrap();
        metrics.attach_reconcile_kill_switch(ks.clone());

        // Record one organic client fallback and one kill-switch bypass; the two disjoint
        // counters sum cleanly into `reconcile_client_fallback_total` and
        // `reconcile_op_heads_total`.
        metrics.record_reconcile_op_heads(true);
        metrics.record_reconcile_kill_switch_bypass();
        metrics.record_reconcile_kill_switch_quarantine();
        metrics.record_reconcile_kill_switch_quarantine();

        let snap = metrics.snapshot();
        assert_eq!(snap.reconcile_op_heads_total, 2);
        assert_eq!(snap.reconcile_client_fallback_total, 2);
        assert_eq!(snap.reconcile_kill_switch_bypass_total, 1);
        assert_eq!(snap.reconcile_kill_switch_quarantine_total, 2);
        assert_eq!(snap.reconcile_kill_switch_bypass_repos, 2);
        assert_eq!(snap.reconcile_kill_switch_quarantine_repos, 1);

        let prom = metrics.render_prometheus();
        assert!(prom.contains("jj_server_reconcile_op_heads_total{outcome=\"merged\"} 0\n"));
        assert!(
            prom.contains("jj_server_reconcile_op_heads_total{outcome=\"client_fallback\"} 2\n")
        );
        assert!(prom.contains("jj_server_reconcile_kill_switch_bypass_total 1\n"));
        assert!(prom.contains("jj_server_reconcile_kill_switch_quarantine_total 2\n"));
        assert!(prom.contains("jj_server_reconcile_kill_switch_active_repos{mode=\"bypass\"} 2\n"));
        assert!(
            prom.contains("jj_server_reconcile_kill_switch_active_repos{mode=\"quarantine\"} 1\n")
        );
        assert!(
            !prom.contains("\n\n"),
            "Prometheus exposition must not contain blank lines"
        );

        // Live runtime `set_mode` mutations appear immediately in both `/statz` and `/metrics`.
        ks.set_mode("repo-b1", ReconcileRepoMode::Quarantine)
            .unwrap();
        ks.set_mode("repo-b2", ReconcileRepoMode::Normal).unwrap();
        let updated = metrics.snapshot();
        assert_eq!(updated.reconcile_kill_switch_bypass_repos, 0);
        assert_eq!(updated.reconcile_kill_switch_quarantine_repos, 2);

        let updated_prom = metrics.render_prometheus();
        assert!(
            updated_prom
                .contains("jj_server_reconcile_kill_switch_active_repos{mode=\"bypass\"} 0\n")
        );
        assert!(
            updated_prom
                .contains("jj_server_reconcile_kill_switch_active_repos{mode=\"quarantine\"} 2\n")
        );

        // Legacy `/statz` JSON without the kill-switch fields deserializes cleanly via serde(default).
        let legacy_json = r#"{
            "total_commits": 4,
            "commits_per_second": 0.5,
            "active_workspaces": 1,
            "rpc_p50_ms": 1.0,
            "rpc_p95_ms": 2.0,
            "cas_mirror_dropped_total": 0,
            "db_tx_retries_total": 0,
            "reconcile_op_heads_total": 3,
            "reconcile_client_fallback_total": 1,
            "blob_cache_hits": 2,
            "blob_cache_misses": 1
        }"#;
        let decoded: StatzSnapshot = serde_json::from_str(legacy_json).unwrap();
        assert_eq!(decoded.reconcile_kill_switch_bypass_total, 0);
        assert_eq!(decoded.reconcile_kill_switch_quarantine_total, 0);
        assert_eq!(decoded.reconcile_kill_switch_bypass_repos, 0);
        assert_eq!(decoded.reconcile_kill_switch_quarantine_repos, 0);
    }

    /// The whole `/metrics` body of a fresh server, so a `prometheus_client` upgrade cannot change
    /// names, help texts, label or bucket formatting unnoticed. Before the move to
    /// `prometheus_client` the body had the same lines in another family order, with the
    /// histogram sum in whole microseconds and six decimals (a zero sum was `0.000000`).
    #[test]
    fn fresh_server_prometheus_body_is_stable() {
        let expected = r#"# HELP jj_server_commits_total Total number of commits written via WriteCommit.
# TYPE jj_server_commits_total counter
jj_server_commits_total 0
# HELP jj_server_active_workspaces Best-effort count of active workspaces observed by this server instance since startup.
# TYPE jj_server_active_workspaces gauge
jj_server_active_workspaces 0
# HELP jj_server_rpc_duration_seconds Authenticated JJ Server gRPC request latency in seconds (time-to-headers for streaming RPCs; excludes health probes, unknown paths, and UNAUTHENTICATED rejections).
# TYPE jj_server_rpc_duration_seconds histogram
jj_server_rpc_duration_seconds_bucket{le="0.001"} 0
jj_server_rpc_duration_seconds_bucket{le="0.005"} 0
jj_server_rpc_duration_seconds_bucket{le="0.01"} 0
jj_server_rpc_duration_seconds_bucket{le="0.025"} 0
jj_server_rpc_duration_seconds_bucket{le="0.05"} 0
jj_server_rpc_duration_seconds_bucket{le="0.1"} 0
jj_server_rpc_duration_seconds_bucket{le="0.25"} 0
jj_server_rpc_duration_seconds_bucket{le="0.5"} 0
jj_server_rpc_duration_seconds_bucket{le="1"} 0
jj_server_rpc_duration_seconds_bucket{le="2.5"} 0
jj_server_rpc_duration_seconds_bucket{le="5"} 0
jj_server_rpc_duration_seconds_bucket{le="10"} 0
jj_server_rpc_duration_seconds_bucket{le="+Inf"} 0
jj_server_rpc_duration_seconds_sum 0.0
jj_server_rpc_duration_seconds_count 0
# HELP jj_server_panics_total Total number of caught panics in gRPC request handlers.
# TYPE jj_server_panics_total counter
jj_server_panics_total 0
# HELP jj_server_cas_mirror_dropped_total Reserved counter for dropped async CAS mirror operations (currently always 0).
# TYPE jj_server_cas_mirror_dropped_total counter
jj_server_cas_mirror_dropped_total 0
# HELP jj_server_sql_tx_retries_total Total number of Spanner and PostgreSQL metadata transaction retries (SQLite relies on PRAGMA busy_timeout internally and reports 0; metric name retained for dashboard compatibility).
# TYPE jj_server_sql_tx_retries_total counter
jj_server_sql_tx_retries_total 0
# HELP jj_server_reconcile_op_heads_total Total number of ReconcileOpHeads outcomes.
# TYPE jj_server_reconcile_op_heads_total counter
jj_server_reconcile_op_heads_total{outcome="merged"} 0
jj_server_reconcile_op_heads_total{outcome="client_fallback"} 0
# HELP jj_server_reconcile_kill_switch_bypass_total Total number of ReconcileOpHeads calls bypassed by the per-repo kill switch (subset of client_fallback).
# TYPE jj_server_reconcile_kill_switch_bypass_total counter
jj_server_reconcile_kill_switch_bypass_total 0
# HELP jj_server_reconcile_kill_switch_quarantine_total Total number of ReconcileOpHeads, UpdateOpHeads, and PublishOperation calls rejected with FAILED_PRECONDITION by the per-repo quarantine kill switch.
# TYPE jj_server_reconcile_kill_switch_quarantine_total counter
jj_server_reconcile_kill_switch_quarantine_total 0
# HELP jj_server_reconcile_kill_switch_active_repos Current number of repositories overridden by the per-repo reconciliation kill switch.
# TYPE jj_server_reconcile_kill_switch_active_repos gauge
jj_server_reconcile_kill_switch_active_repos{mode="bypass"} 0
jj_server_reconcile_kill_switch_active_repos{mode="quarantine"} 0
# HELP jj_server_blob_cache_requests_total Total number of cacheable server blob cache lookups.
# TYPE jj_server_blob_cache_requests_total counter
jj_server_blob_cache_requests_total{result="hit"} 0
jj_server_blob_cache_requests_total{result="miss"} 0
# HELP jj_server_blob_local_hits_total Total number of replicated blob reads served from the local blob store.
# TYPE jj_server_blob_local_hits_total counter
jj_server_blob_local_hits_total 0
# HELP jj_server_blob_local_corruption_total Total number of corrupted or size-mismatched local blob payloads detected during replicated reads.
# TYPE jj_server_blob_local_corruption_total counter
jj_server_blob_local_corruption_total 0
# HELP jj_server_blob_origin_fallbacks_total Total number of replicated blob reads served via peer/origin fallback.
# TYPE jj_server_blob_origin_fallbacks_total counter
jj_server_blob_origin_fallbacks_total 0
# HELP jj_server_blob_read_repairs_total Total number of replicated blob read-repair outcomes.
# TYPE jj_server_blob_read_repairs_total counter
jj_server_blob_read_repairs_total{outcome="completed"} 0
jj_server_blob_read_repairs_total{outcome="deduplicated"} 0
# HELP jj_server_blob_visibility_lag_retries_total Total number of replication visibility-lag retry sleeps.
# TYPE jj_server_blob_visibility_lag_retries_total counter
jj_server_blob_visibility_lag_retries_total 0
# HELP jj_server_blob_singleflight_coalesced_total Total number of concurrent blob fetches coalesced via singleflight.
# TYPE jj_server_blob_singleflight_coalesced_total counter
jj_server_blob_singleflight_coalesced_total 0
"#;
        assert_eq!(ServerMetrics::new().render_prometheus(), expected);
    }

    #[test]
    fn record_panic_updates_statz_and_prometheus() {
        let metrics = ServerMetrics::new();
        assert_eq!(metrics.snapshot().panics_total, 0);
        assert!(
            metrics
                .render_prometheus()
                .contains("jj_server_panics_total 0\n")
        );

        metrics.record_panic();
        metrics.record_panic();
        assert_eq!(metrics.snapshot().panics_total, 2);
        assert!(
            metrics
                .render_prometheus()
                .contains("jj_server_panics_total 2\n")
        );
    }

    #[tokio::test]
    async fn perfz_get_is_read_only_and_post_reset_clears_phases() {
        use tower::ServiceExt as _;

        let metrics = ServerMetrics::new();

        // Empty snapshot returns `{}` with no NaN or panic.
        let readonly_app = metrics_router(metrics.clone());
        let empty_resp = readonly_app
            .clone()
            .oneshot(
                http::Request::builder()
                    .uri("/perfz")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(empty_resp.status(), http::StatusCode::OK);
        let empty_body = axum::body::to_bytes(empty_resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let empty_snap: BTreeMap<String, PhaseSummary> =
            serde_json::from_slice(&empty_body).unwrap();
        assert!(empty_snap.is_empty());

        metrics.record_phase("alpha", Duration::from_millis(10));
        metrics.record_phase("alpha", Duration::from_millis(30));

        // Default `metrics_router` fails closed: POST /perfz/reset is not mounted (404).
        let default_post = readonly_app
            .oneshot(
                http::Request::builder()
                    .method(http::Method::POST)
                    .uri("/perfz/reset")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(default_post.status(), http::StatusCode::NOT_FOUND);

        let app = metrics_router_with_reset(metrics.clone(), true);
        // Even with `?reset=true`, GET /perfz must not mutate state.
        let get_resp = app
            .clone()
            .oneshot(
                http::Request::builder()
                    .uri("/perfz?reset=true")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(get_resp.status(), http::StatusCode::OK);
        let body = axum::body::to_bytes(get_resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let snap: BTreeMap<String, PhaseSummary> = serde_json::from_slice(&body).unwrap();
        assert_eq!(snap["alpha"].count, 2);
        assert_eq!(snap["alpha"].total_ms, 40.0);
        assert_eq!(snap["alpha"].mean_ms, 20.0);
        assert_eq!(snap["alpha"].p50_ms, 10.0);
        assert_eq!(snap["alpha"].p95_ms, 30.0);
        assert_eq!(snap["alpha"].p99_ms, 30.0);
        assert_eq!(snap["alpha"].max_ms, 30.0);

        // GET /perfz/reset is rejected with 405 Method Not Allowed when mounted.
        let get_reset_resp = app
            .clone()
            .oneshot(
                http::Request::builder()
                    .uri("/perfz/reset")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            get_reset_resp.status(),
            http::StatusCode::METHOD_NOT_ALLOWED
        );

        // Samples remain intact after GET and rejected non-loopback POST.
        assert_eq!(metrics.snapshot_phases(false)["alpha"].count, 2);

        // POST /perfz/reset returns the snapshot and clears recorded windows.
        let post_resp = app
            .oneshot(
                http::Request::builder()
                    .method(http::Method::POST)
                    .uri("/perfz/reset")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(post_resp.status(), http::StatusCode::OK);
        let post_body = axum::body::to_bytes(post_resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let reset_snap: BTreeMap<String, PhaseSummary> =
            serde_json::from_slice(&post_body).unwrap();
        assert_eq!(reset_snap, snap);
        assert!(metrics.snapshot_phases(false).is_empty());

        // Exercise Duration::ZERO and LatencyRing wrap-around (> LATENCY_WINDOW_CAPACITY samples):
        // cumulative count/total/max retain all samples while percentiles reflect the recent ring.
        metrics.record_phase("wrap", Duration::from_millis(500));
        for _ in 0..LATENCY_WINDOW_CAPACITY {
            metrics.record_phase("wrap", Duration::ZERO);
        }
        let wrap_snap = metrics.snapshot_phases(false);
        assert_eq!(wrap_snap["wrap"].count, LATENCY_WINDOW_CAPACITY as u64 + 1);
        assert_eq!(wrap_snap["wrap"].max_ms, 500.0);
        assert_eq!(wrap_snap["wrap"].total_ms, 500.0);
        assert_eq!(wrap_snap["wrap"].p50_ms, 0.0);
        assert_eq!(wrap_snap["wrap"].p99_ms, 0.0);
    }

    async fn send_http_request(addr: SocketAddr, method: &str, path: &str) -> (u16, String) {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        let mut stream = tokio::net::TcpStream::connect(addr)
            .await
            .expect("connect to observability listener");
        let req = if method == "GET" {
            format!("{method} {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n")
        } else {
            format!(
                "{method} {path} HTTP/1.1\r\nHost: {addr}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            )
        };
        stream.write_all(req.as_bytes()).await.unwrap();
        let mut raw = Vec::new();
        stream.read_to_end(&mut raw).await.unwrap();
        let text = String::from_utf8(raw).expect("HTTP response should be valid UTF-8");
        let (head, body) = text
            .split_once("\r\n\r\n")
            .expect("HTTP response must contain header/body separator");
        let status: u16 = head
            .lines()
            .next()
            .expect("status line")
            .split_whitespace()
            .nth(1)
            .expect("status code")
            .parse()
            .expect("numeric status code");
        (status, body.to_string())
    }

    #[tokio::test]
    async fn bind_and_serve_metrics_mounts_perfz_reset_only_on_loopback() {
        // Non-loopback bind (0.0.0.0:0) keeps POST /perfz/reset unmounted (404) while GET /perfz works.
        let non_loopback_metrics = ServerMetrics::new();
        non_loopback_metrics.record_phase("alpha", Duration::from_millis(12));
        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
        let (bound_addr, handle) = bind_and_serve_metrics(
            "0.0.0.0:0".parse().unwrap(),
            non_loopback_metrics.clone(),
            async move {
                let _ = shutdown_rx.await;
            },
        )
        .await
        .unwrap();
        assert!(!bound_addr.ip().is_loopback());
        let connect_addr = SocketAddr::from(([127, 0, 0, 1], bound_addr.port()));

        let (get_status, _) = send_http_request(connect_addr, "GET", "/perfz").await;
        assert_eq!(get_status, 200);
        let (post_status, _) = send_http_request(connect_addr, "POST", "/perfz/reset").await;
        assert_eq!(post_status, 404);
        assert_eq!(
            non_loopback_metrics.snapshot_phases(false)["alpha"].count,
            1
        );

        let _ = shutdown_tx.send(());
        handle.await.unwrap();

        // Loopback bind (127.0.0.1:0) mounts POST /perfz/reset (200) and clears recorded phases.
        let loopback_metrics = ServerMetrics::new();
        loopback_metrics.record_phase("alpha", Duration::from_millis(12));
        let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
        let (bound_addr, handle) = bind_and_serve_metrics(
            "127.0.0.1:0".parse().unwrap(),
            loopback_metrics.clone(),
            async move {
                let _ = shutdown_rx.await;
            },
        )
        .await
        .unwrap();
        assert!(bound_addr.ip().is_loopback());

        let (post_status, post_body) = send_http_request(bound_addr, "POST", "/perfz/reset").await;
        assert_eq!(post_status, 200);
        let reset_snap: BTreeMap<String, PhaseSummary> = serde_json::from_str(&post_body).unwrap();
        assert_eq!(reset_snap["alpha"].count, 1);
        assert!(loopback_metrics.snapshot_phases(false).is_empty());

        let _ = shutdown_tx.send(());
        handle.await.unwrap();
    }

    #[tokio::test]
    async fn http2_grpc_only_layer_enforces_version_method_and_content_type() {
        use std::sync::atomic::AtomicUsize;
        use tower::ServiceExt as _;

        #[derive(Clone)]
        struct CountingOkService(Arc<AtomicUsize>);

        impl Service<http::Request<()>> for CountingOkService {
            type Response = http::Response<tonic::body::BoxBody>;
            type Error = std::convert::Infallible;
            type Future = std::future::Ready<Result<Self::Response, Self::Error>>;

            fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
                Poll::Ready(Ok(()))
            }

            fn call(&mut self, _req: http::Request<()>) -> Self::Future {
                self.0.fetch_add(1, Ordering::SeqCst);
                std::future::ready(Ok(http::Response::new(tonic::body::empty_body())))
            }
        }

        let calls = Arc::new(AtomicUsize::new(0));
        let svc = Http2GrpcOnlyLayer.layer(CountingOkService(Arc::clone(&calls)));

        // HTTP/1.1 is always rejected with 426 Upgrade Required.
        for (method, ct) in [
            (http::Method::POST, "application/grpc"),
            (http::Method::POST, "text/plain"),
            (http::Method::GET, "application/grpc"),
        ] {
            let req = http::Request::builder()
                .version(http::Version::HTTP_11)
                .method(method)
                .uri("/jj_server.v1.Admin/RegisterProject")
                .header(http::header::CONTENT_TYPE, ct)
                .body(())
                .unwrap();
            let resp = svc.clone().oneshot(req).await.unwrap();
            assert_eq!(resp.status(), http::StatusCode::UPGRADE_REQUIRED);
            assert_eq!(resp.headers().get(http::header::UPGRADE).unwrap(), "h2c");
        }

        // HTTP/2 non-POST is rejected with 405 Method Not Allowed.
        for method in [http::Method::GET, http::Method::PUT, http::Method::OPTIONS] {
            let req = http::Request::builder()
                .version(http::Version::HTTP_2)
                .method(method)
                .uri("/jj_server.v1.Admin/GetStats")
                .header(http::header::CONTENT_TYPE, "application/grpc")
                .body(())
                .unwrap();
            let resp = svc.clone().oneshot(req).await.unwrap();
            assert_eq!(resp.status(), http::StatusCode::METHOD_NOT_ALLOWED);
            assert_eq!(resp.headers().get(http::header::ALLOW).unwrap(), "POST");
        }

        // HTTP/2 POST without a valid application/grpc media type is rejected with 415.
        let missing_ct = http::Request::builder()
            .version(http::Version::HTTP_2)
            .method(http::Method::POST)
            .uri("/jj_server.v1.Admin/RegisterProject")
            .body(())
            .unwrap();
        assert_eq!(
            svc.clone().oneshot(missing_ct).await.unwrap().status(),
            http::StatusCode::UNSUPPORTED_MEDIA_TYPE
        );

        for bad_ct in [
            "text/plain",
            "text/plain; charset=utf-8",
            "application/grpc-web",
            "application/grpc+",
            "application/grpc+ ",
            "application/grpc+proto, text/plain",
            "application/grpc+a/b",
        ] {
            let req = http::Request::builder()
                .version(http::Version::HTTP_2)
                .method(http::Method::POST)
                .uri("/jj_server.v1.Admin/RegisterProject")
                .header(http::header::CONTENT_TYPE, bad_ct)
                .body(())
                .unwrap();
            assert_eq!(
                svc.clone().oneshot(req).await.unwrap().status(),
                http::StatusCode::UNSUPPORTED_MEDIA_TYPE,
                "expected 415 for Content-Type: {bad_ct:?}"
            );
        }

        // Duplicate Content-Type headers are rejected even when one is application/grpc.
        let dup_ct = http::Request::builder()
            .version(http::Version::HTTP_2)
            .method(http::Method::POST)
            .uri("/jj_server.v1.Admin/RegisterProject")
            .header(http::header::CONTENT_TYPE, "application/grpc")
            .header(http::header::CONTENT_TYPE, "text/plain")
            .body(())
            .unwrap();
        assert_eq!(
            svc.clone().oneshot(dup_ct).await.unwrap().status(),
            http::StatusCode::UNSUPPORTED_MEDIA_TYPE
        );

        assert_eq!(
            calls.load(Ordering::SeqCst),
            0,
            "rejected requests must never reach inner service"
        );

        // Valid HTTP/2 POST with application/grpc or application/grpc+<subtype> passes through.
        for good_ct in [
            "application/grpc",
            "application/grpc+proto",
            "Application/gRPC+proto; charset=utf-8",
            "application/grpc; charset=utf-8",
        ] {
            let req = http::Request::builder()
                .version(http::Version::HTTP_2)
                .method(http::Method::POST)
                .uri("/jj_server.v1.Admin/RegisterProject")
                .header(http::header::CONTENT_TYPE, good_ct)
                .body(())
                .unwrap();
            assert_eq!(
                svc.clone().oneshot(req).await.unwrap().status(),
                http::StatusCode::OK,
                "expected 200 for Content-Type: {good_ct:?}"
            );
        }
        assert_eq!(calls.load(Ordering::SeqCst), 4);
    }

    #[tokio::test]
    async fn readyz_returns_ok_and_503_without_leaking_backend_errors() {
        use std::sync::atomic::AtomicBool;
        use tower::ServiceExt as _;

        let metrics = ServerMetrics::new();

        // Default router without an explicit readiness probe fails closed with 503 on /readyz.
        let default_app = metrics_router(metrics.clone());
        let default_resp = default_app
            .oneshot(
                http::Request::builder()
                    .uri("/readyz")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(default_resp.status(), http::StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            default_resp.headers().get(http::header::CONTENT_TYPE),
            Some(&http::HeaderValue::from_static("text/plain; charset=utf-8"))
        );
        let default_body = axum::body::to_bytes(default_resp.into_body(), usize::MAX)
            .await
            .unwrap();
        assert_eq!(default_body.as_ref(), b"not ready\n");

        let healthy = Arc::new(AtomicBool::new(true));
        let healthy_probe = Arc::clone(&healthy);
        let probe = ReadinessProbe::new(move || {
            let is_healthy = healthy_probe.load(Ordering::SeqCst);
            async move {
                if is_healthy {
                    Ok(())
                } else {
                    Err(
                        "postgres://admin:super-secret-pass@db.internal:5432/tenant-alpha: connection refused"
                            .to_string(),
                    )
                }
            }
        })
        .with_cache_ttl(Duration::ZERO);
        let app = metrics_router_with_readiness(metrics, false, Some(probe));

        // Ready -> 200 ok\n.
        let ok_resp = app
            .clone()
            .oneshot(
                http::Request::builder()
                    .uri("/readyz")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(ok_resp.status(), http::StatusCode::OK);
        assert_eq!(
            ok_resp.headers().get(http::header::CONTENT_TYPE),
            Some(&http::HeaderValue::from_static("text/plain; charset=utf-8"))
        );
        let ok_body = axum::body::to_bytes(ok_resp.into_body(), usize::MAX)
            .await
            .unwrap();
        assert_eq!(ok_body.as_ref(), b"ok\n");

        // Backend failure -> /readyz returns 503 not ready\n without leaking error details,
        // while /healthz remains 200 ok\n.
        healthy.store(false, Ordering::SeqCst);
        let err_resp = app
            .clone()
            .oneshot(
                http::Request::builder()
                    .uri("/readyz")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(err_resp.status(), http::StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            err_resp.headers().get(http::header::CONTENT_TYPE),
            Some(&http::HeaderValue::from_static("text/plain; charset=utf-8"))
        );
        let err_body = axum::body::to_bytes(err_resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let err_text = std::str::from_utf8(&err_body).unwrap();
        assert_eq!(err_text, "not ready\n");
        assert!(!err_text.contains("super-secret-pass"));
        assert!(!err_text.contains("postgres://"));
        assert!(!err_text.contains("tenant-alpha"));

        let health_resp = app
            .clone()
            .oneshot(
                http::Request::builder()
                    .uri("/healthz")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(health_resp.status(), http::StatusCode::OK);
        let health_body = axum::body::to_bytes(health_resp.into_body(), usize::MAX)
            .await
            .unwrap();
        assert_eq!(health_body.as_ref(), b"ok\n");

        // Recovery -> immediately 200 ok\n again.
        healthy.store(true, Ordering::SeqCst);
        let recovered_resp = app
            .oneshot(
                http::Request::builder()
                    .uri("/readyz")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(recovered_resp.status(), http::StatusCode::OK);
        let recovered_body = axum::body::to_bytes(recovered_resp.into_body(), usize::MAX)
            .await
            .unwrap();
        assert_eq!(recovered_body.as_ref(), b"ok\n");
    }

    #[tokio::test]
    async fn readyz_times_out_and_propagates_rpc_deadline() {
        use tower::ServiceExt as _;

        let observed_deadline = Arc::new(Mutex::new(None::<Option<Duration>>));
        let observed_probe = Arc::clone(&observed_deadline);
        let probe_timeout = Duration::from_millis(50);
        let probe = ReadinessProbe::new(move || {
            let observed = Arc::clone(&observed_probe);
            async move {
                *observed.lock().unwrap() = Some(crate::resilience::remaining_rpc_deadline());
                std::future::pending::<Result<(), String>>().await
            }
        })
        .with_timeout(probe_timeout)
        .with_cache_ttl(Duration::ZERO);
        let app = metrics_router_with_readiness(ServerMetrics::new(), false, Some(probe));

        let started = Instant::now();
        let resp = app
            .oneshot(
                http::Request::builder()
                    .uri("/readyz")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let elapsed = started.elapsed();

        assert_eq!(resp.status(), http::StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            resp.headers().get(http::header::CONTENT_TYPE),
            Some(&http::HeaderValue::from_static("text/plain; charset=utf-8"))
        );
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        assert_eq!(body.as_ref(), b"not ready\n");
        assert!(
            elapsed < Duration::from_secs(2),
            "hanging /readyz probe should fail near 50ms timeout, took {elapsed:?}"
        );

        let recorded = observed_deadline
            .lock()
            .unwrap()
            .expect("probe callback should have been invoked");
        let remaining = recorded.expect("remaining_rpc_deadline() must be set inside probe");
        assert!(
            remaining > Duration::ZERO && remaining <= probe_timeout,
            "expected remaining_rpc_deadline in (0, {probe_timeout:?}], got {remaining:?}"
        );
    }

    #[tokio::test]
    async fn readyz_coalesces_concurrent_requests_via_singleflight() {
        use std::sync::atomic::{AtomicBool, AtomicUsize};
        use tokio::sync::Notify;
        use tower::ServiceExt as _;

        let invocations = Arc::new(AtomicUsize::new(0));
        let should_succeed = Arc::new(AtomicBool::new(true));
        let started = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());

        let invocations_probe = Arc::clone(&invocations);
        let should_succeed_probe = Arc::clone(&should_succeed);
        let started_probe = Arc::clone(&started);
        let release_probe = Arc::clone(&release);
        let probe = ReadinessProbe::new(move || {
            let invocations = Arc::clone(&invocations_probe);
            let should_succeed = Arc::clone(&should_succeed_probe);
            let started = Arc::clone(&started_probe);
            let release = Arc::clone(&release_probe);
            async move {
                invocations.fetch_add(1, Ordering::SeqCst);
                started.notify_one();
                release.notified().await;
                if should_succeed.load(Ordering::SeqCst) {
                    Ok(())
                } else {
                    Err("backend unavailable".to_string())
                }
            }
        })
        .with_cache_ttl(Duration::ZERO);
        let app = metrics_router_with_readiness(ServerMetrics::new(), false, Some(probe.clone()));

        // Fire 16 concurrent /readyz requests; all 16 must share one probe invocation.
        let mut handles = Vec::with_capacity(16);
        for _ in 0..16 {
            let app = app.clone();
            handles.push(tokio::spawn(async move {
                let resp = app
                    .oneshot(
                        http::Request::builder()
                            .uri("/readyz")
                            .body(axum::body::Body::empty())
                            .unwrap(),
                    )
                    .await
                    .unwrap();
                let status = resp.status();
                let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
                    .await
                    .unwrap();
                (status, body)
            }));
        }

        tokio::time::timeout(Duration::from_secs(5), started.notified())
            .await
            .expect("timed out waiting for singleflight readiness probe to start");
        let wait_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while probe.in_flight_waiters() < 16 {
            assert!(
                tokio::time::Instant::now() < wait_deadline,
                "timed out waiting for all 16 concurrent /readyz callers to join singleflight (saw {})",
                probe.in_flight_waiters()
            );
            tokio::task::yield_now().await;
        }
        assert_eq!(invocations.load(Ordering::SeqCst), 1);
        release.notify_one();

        for h in handles {
            let (status, body) = h.await.unwrap();
            assert_eq!(status, http::StatusCode::OK);
            assert_eq!(body.as_ref(), b"ok\n");
        }
        assert_eq!(invocations.load(Ordering::SeqCst), 1);

        // Repeat with failure + cancelling the first caller while followers are attached:
        // synchronize on `first_caller` starting the probe before spawning `follower_caller`
        // so `first_caller` is deterministically the leader whose abort must not break followers.
        should_succeed.store(false, Ordering::SeqCst);
        let first_caller = tokio::spawn({
            let app = app.clone();
            async move {
                app.oneshot(
                    http::Request::builder()
                        .uri("/readyz")
                        .body(axum::body::Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap()
            }
        });
        tokio::time::timeout(Duration::from_secs(5), started.notified())
            .await
            .expect("timed out waiting for leader readiness probe to start");
        assert_eq!(probe.in_flight_waiters(), 1);
        assert_eq!(invocations.load(Ordering::SeqCst), 2);

        let follower_caller = tokio::spawn({
            let app = app.clone();
            async move {
                let resp = app
                    .oneshot(
                        http::Request::builder()
                            .uri("/readyz")
                            .body(axum::body::Body::empty())
                            .unwrap(),
                    )
                    .await
                    .unwrap();
                let status = resp.status();
                let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
                    .await
                    .unwrap();
                (status, body)
            }
        });

        let wait_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        while probe.in_flight_waiters() < 2 {
            assert!(tokio::time::Instant::now() < wait_deadline);
            tokio::task::yield_now().await;
        }
        first_caller.abort();
        let _ = first_caller.await;
        release.notify_one();

        let (follower_status, follower_body) = follower_caller.await.unwrap();
        assert_eq!(follower_status, http::StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(follower_body.as_ref(), b"not ready\n");
        assert_eq!(invocations.load(Ordering::SeqCst), 2);
        assert_eq!(probe.in_flight_waiters(), 0);
    }

    #[tokio::test]
    async fn readyz_caches_result_for_configured_ttl() {
        use std::sync::atomic::{AtomicBool, AtomicUsize};
        use tower::ServiceExt as _;

        // Long TTL verifies immediate sequential callers receive the cached outcome without
        // re-invoking the probe, regardless of test-runner scheduling jitter.
        let invocations = Arc::new(AtomicUsize::new(0));
        let healthy = Arc::new(AtomicBool::new(true));
        let inv_probe = Arc::clone(&invocations);
        let healthy_probe = Arc::clone(&healthy);
        let long_ttl_probe = ReadinessProbe::new(move || {
            let inv = Arc::clone(&inv_probe);
            let is_healthy = healthy_probe.load(Ordering::SeqCst);
            async move {
                inv.fetch_add(1, Ordering::SeqCst);
                if is_healthy {
                    Ok(())
                } else {
                    Err("down".to_string())
                }
            }
        })
        .with_cache_ttl(Duration::from_secs(60));
        let long_app =
            metrics_router_with_readiness(ServerMetrics::new(), false, Some(long_ttl_probe));

        let resp1 = long_app
            .clone()
            .oneshot(
                http::Request::builder()
                    .uri("/readyz")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp1.status(), http::StatusCode::OK);
        assert_eq!(invocations.load(Ordering::SeqCst), 1);

        healthy.store(false, Ordering::SeqCst);
        let resp2 = long_app
            .oneshot(
                http::Request::builder()
                    .uri("/readyz")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp2.status(), http::StatusCode::OK);
        assert_eq!(invocations.load(Ordering::SeqCst), 1);

        // Negative caching on backend errors: a 503 failure is cached for the TTL window to
        // prevent probe amplification during a DB outage.
        let neg_invocations = Arc::new(AtomicUsize::new(0));
        let neg_healthy = Arc::new(AtomicBool::new(false));
        let neg_inv_probe = Arc::clone(&neg_invocations);
        let neg_healthy_probe = Arc::clone(&neg_healthy);
        let neg_ttl_probe = ReadinessProbe::new(move || {
            let inv = Arc::clone(&neg_inv_probe);
            let is_healthy = neg_healthy_probe.load(Ordering::SeqCst);
            async move {
                inv.fetch_add(1, Ordering::SeqCst);
                if is_healthy {
                    Ok(())
                } else {
                    Err("down".to_string())
                }
            }
        })
        .with_cache_ttl(Duration::from_secs(60));
        let neg_app =
            metrics_router_with_readiness(ServerMetrics::new(), false, Some(neg_ttl_probe));

        let neg_resp1 = neg_app
            .clone()
            .oneshot(
                http::Request::builder()
                    .uri("/readyz")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(neg_resp1.status(), http::StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(neg_invocations.load(Ordering::SeqCst), 1);

        neg_healthy.store(true, Ordering::SeqCst);
        let neg_resp2 = neg_app
            .oneshot(
                http::Request::builder()
                    .uri("/readyz")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(neg_resp2.status(), http::StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(neg_invocations.load(Ordering::SeqCst), 1);

        // Negative caching on probe timeouts: timed-out 503s are also cached for the TTL window.
        let timeout_invocations = Arc::new(AtomicUsize::new(0));
        let should_hang = Arc::new(AtomicBool::new(true));
        let timeout_inv_probe = Arc::clone(&timeout_invocations);
        let should_hang_probe = Arc::clone(&should_hang);
        let timeout_ttl_probe = ReadinessProbe::new(move || {
            let inv = Arc::clone(&timeout_inv_probe);
            let hang = should_hang_probe.load(Ordering::SeqCst);
            async move {
                inv.fetch_add(1, Ordering::SeqCst);
                if hang {
                    std::future::pending::<Result<(), String>>().await
                } else {
                    Ok(())
                }
            }
        })
        .with_timeout(Duration::from_millis(30))
        .with_cache_ttl(Duration::from_secs(60));
        let timeout_app =
            metrics_router_with_readiness(ServerMetrics::new(), false, Some(timeout_ttl_probe));

        let timeout_resp1 = timeout_app
            .clone()
            .oneshot(
                http::Request::builder()
                    .uri("/readyz")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            timeout_resp1.status(),
            http::StatusCode::SERVICE_UNAVAILABLE
        );
        assert_eq!(timeout_invocations.load(Ordering::SeqCst), 1);

        should_hang.store(false, Ordering::SeqCst);
        let timeout_resp2 = timeout_app
            .oneshot(
                http::Request::builder()
                    .uri("/readyz")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            timeout_resp2.status(),
            http::StatusCode::SERVICE_UNAVAILABLE
        );
        assert_eq!(timeout_invocations.load(Ordering::SeqCst), 1);

        // Short TTL verifies expiry re-probes and observes both degradation and recovery.
        let exp_invocations = Arc::new(AtomicUsize::new(0));
        let exp_healthy = Arc::new(AtomicBool::new(true));
        let exp_inv_probe = Arc::clone(&exp_invocations);
        let exp_healthy_probe = Arc::clone(&exp_healthy);
        let short_ttl_probe = ReadinessProbe::new(move || {
            let inv = Arc::clone(&exp_inv_probe);
            let is_healthy = exp_healthy_probe.load(Ordering::SeqCst);
            async move {
                inv.fetch_add(1, Ordering::SeqCst);
                if is_healthy {
                    Ok(())
                } else {
                    Err("down".to_string())
                }
            }
        })
        .with_cache_ttl(Duration::from_millis(25));
        let short_app =
            metrics_router_with_readiness(ServerMetrics::new(), false, Some(short_ttl_probe));

        let resp3 = short_app
            .clone()
            .oneshot(
                http::Request::builder()
                    .uri("/readyz")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp3.status(), http::StatusCode::OK);
        assert_eq!(exp_invocations.load(Ordering::SeqCst), 1);

        exp_healthy.store(false, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(40)).await;
        let resp4 = short_app
            .clone()
            .oneshot(
                http::Request::builder()
                    .uri("/readyz")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp4.status(), http::StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(exp_invocations.load(Ordering::SeqCst), 2);

        exp_healthy.store(true, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(40)).await;
        let resp5 = short_app
            .oneshot(
                http::Request::builder()
                    .uri("/readyz")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp5.status(), http::StatusCode::OK);
        assert_eq!(exp_invocations.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn readyz_recovers_from_panicking_probe() {
        use std::sync::atomic::AtomicUsize;
        use tower::ServiceExt as _;

        let calls = Arc::new(AtomicUsize::new(0));
        let calls_probe = Arc::clone(&calls);
        let probe = ReadinessProbe::new(move || {
            let n = calls_probe.fetch_add(1, Ordering::SeqCst);
            async move {
                if n == 0 {
                    panic!("injected probe panic");
                }
                Ok(())
            }
        })
        .with_cache_ttl(Duration::ZERO);
        let app = metrics_router_with_readiness(ServerMetrics::new(), false, Some(probe));

        let resp1 = app
            .clone()
            .oneshot(
                http::Request::builder()
                    .uri("/readyz")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp1.status(), http::StatusCode::SERVICE_UNAVAILABLE);
        let body1 = axum::body::to_bytes(resp1.into_body(), usize::MAX)
            .await
            .unwrap();
        assert_eq!(body1.as_ref(), b"not ready\n");

        let resp2 = app
            .oneshot(
                http::Request::builder()
                    .uri("/readyz")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp2.status(), http::StatusCode::OK);
        let body2 = axum::body::to_bytes(resp2.into_body(), usize::MAX)
            .await
            .unwrap();
        assert_eq!(body2.as_ref(), b"ok\n");
    }
}
