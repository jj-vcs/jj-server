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

use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};

use opentelemetry::metrics::{Counter, Gauge, Histogram, MeterProvider as _};
use opentelemetry::KeyValue;
use opentelemetry_sdk::metrics::data::ResourceMetrics;
use opentelemetry_sdk::metrics::reader::MetricReader;
use opentelemetry_sdk::metrics::{
    InstrumentKind, ManualReader, MetricResult, Pipeline, SdkMeterProvider, Temporality,
};
use opentelemetry_sdk::Resource;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};

pub const METRIC_RPC_DURATION_SECONDS: &str = "jjserver_rpc_duration_seconds";
pub const METRIC_RUN_ACTIONS_DURATION_SECONDS: &str = "jjserver_run_actions_duration_seconds";
pub const METRIC_SNAPSHOT_PATHS: &str = "jjserver_snapshot_paths";
pub const METRIC_WC_PENDING_BYTES: &str = "jjserver_wc_pending_bytes";
pub const METRIC_COMMITS_TOTAL: &str = "jjserver_commits_total";
pub const METRIC_SQL_TX_RETRIES_TOTAL: &str = "jjserver_sql_tx_retries_total";
pub const METRIC_CAS_MIRROR_LAG_SECONDS: &str = "jjserver_cas_mirror_lag_seconds";
pub const METRIC_CAS_MIRROR_DROPPED_TOTAL: &str = "jjserver_cas_mirror_dropped_total";
pub const METRIC_TREE_READS_TOTAL: &str = "jjserver_tree_reads_total";
pub const METRIC_BLOB_READS_TOTAL: &str = "jjserver_blob_reads_total";
pub const METRIC_BLOB_BYTES_SERVED_TOTAL: &str = "jjserver_blob_bytes_served_total";
pub const METRIC_SPANNER_GQL_DURATION_SECONDS: &str = "jjserver_spanner_gql_duration_seconds";
pub const METRIC_SPANNER_GQL_QUERIES_TOTAL: &str = "jjserver_spanner_gql_queries_total";
pub const METRIC_SPANNER_GQL_ERRORS_TOTAL: &str = "jjserver_spanner_gql_errors_total";

pub const ALL_OTEL_METRIC_NAMES: [&str; 14] = [
    METRIC_RPC_DURATION_SECONDS,
    METRIC_RUN_ACTIONS_DURATION_SECONDS,
    METRIC_SNAPSHOT_PATHS,
    METRIC_WC_PENDING_BYTES,
    METRIC_COMMITS_TOTAL,
    METRIC_SQL_TX_RETRIES_TOTAL,
    METRIC_CAS_MIRROR_LAG_SECONDS,
    METRIC_CAS_MIRROR_DROPPED_TOTAL,
    METRIC_TREE_READS_TOTAL,
    METRIC_BLOB_READS_TOTAL,
    METRIC_BLOB_BYTES_SERVED_TOTAL,
    METRIC_SPANNER_GQL_DURATION_SECONDS,
    METRIC_SPANNER_GQL_QUERIES_TOTAL,
    METRIC_SPANNER_GQL_ERRORS_TOTAL,
];

#[derive(Clone)]
struct SharedManualReader {
    inner: Arc<ManualReader>,
}

impl SharedManualReader {
    fn new() -> Self {
        Self {
            inner: Arc::new(ManualReader::builder().build()),
        }
    }
}

impl fmt::Debug for SharedManualReader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SharedManualReader")
    }
}

impl MetricReader for SharedManualReader {
    fn register_pipeline(&self, pipeline: Weak<Pipeline>) {
        self.inner.register_pipeline(pipeline);
    }

    fn collect(&self, rm: &mut ResourceMetrics) -> MetricResult<()> {
        self.inner.collect(rm)
    }

    fn force_flush(&self) -> MetricResult<()> {
        self.inner.force_flush()
    }

    fn shutdown(&self) -> MetricResult<()> {
        self.inner.shutdown()
    }

    fn temporality(&self, kind: InstrumentKind) -> Temporality {
        self.inner.temporality(kind)
    }
}

pub fn is_action_rpc_method(method: &str) -> bool {
    matches!(
        method,
        "/jjserver.v1.Workspaces/RunActions" | "/jjserver.v1.Workspaces/WriteChanges"
    )
}

fn sliding_window_percentiles(
    guard: &mut VecDeque<(Instant, f64)>,
    now: Instant,
    window: Duration,
) -> (f64, f64) {
    let cutoff = now.checked_sub(window).unwrap_or(now);
    while guard.front().is_some_and(|(t, _)| *t < cutoff) {
        guard.pop_front();
    }
    if guard.is_empty() {
        return (0.0, 0.0);
    }
    let mut samples: Vec<f64> = guard.iter().map(|(_, v)| *v).collect();
    samples.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let p50_idx = ((samples.len() - 1) * 50) / 100;
    let p95_idx = ((samples.len() - 1) * 95) / 100;
    (samples[p50_idx], samples[p95_idx])
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct StatsSnapshot {
    pub total_commits: i64,
    pub commits_per_second: f64,
    pub logical_commits_total: u64,
    pub logical_commits_per_second: f64,
    pub db_commit_rows_total: u64,
    pub db_commit_rows_per_second: f64,
    pub active_workspaces: i64,
    pub rpc_p50_ms: f64,
    pub rpc_p95_ms: f64,
    pub all_rpc_p50_ms: f64,
    pub all_rpc_p95_ms: f64,
    pub cas_mirror_dropped_total: i64,
    pub tree_reads_total: u64,
    pub blob_reads_total: u64,
    pub blob_bytes_served_total: u64,
}

#[derive(Clone, Copy, Debug, Default)]
struct LazyReadCounts {
    tree_reads: u64,
    blob_reads: u64,
    blob_bytes_served: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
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
struct PhaseBucket {
    count: u64,
    total_ms: f64,
    samples_ms: VecDeque<f64>,
}

pub struct MetricsRegistry {
    meter_provider: SdkMeterProvider,
    manual_reader: SharedManualReader,
    rpc_duration_seconds: Histogram<f64>,
    run_actions_duration_seconds: Histogram<f64>,
    snapshot_paths: Histogram<u64>,
    wc_pending_bytes: Gauge<i64>,
    commits_total: Counter<u64>,
    sql_tx_retries_total: Counter<u64>,
    cas_mirror_lag_seconds: Histogram<f64>,
    cas_mirror_dropped_counter: Counter<u64>,
    tree_reads_counter: Counter<u64>,
    blob_reads_counter: Counter<u64>,
    blob_bytes_served_counter: Counter<u64>,
    spanner_gql_duration_seconds: Histogram<f64>,
    spanner_gql_queries_counter: Counter<u64>,
    spanner_gql_errors_counter: Counter<u64>,

    total_commits_atomic: AtomicI64,
    logical_commits_total: AtomicU64,
    cas_dropped_atomic: AtomicU64,
    tree_reads_atomic: AtomicU64,
    blob_reads_atomic: AtomicU64,
    blob_bytes_served_atomic: AtomicU64,
    spanner_gql_queries_atomic: AtomicU64,
    spanner_gql_errors_atomic: AtomicU64,
    project_lazy_reads: Mutex<BTreeMap<String, LazyReadCounts>>,
    project_db_commit_rows_total: Mutex<BTreeMap<String, u64>>,
    project_logical_commits_total: Mutex<BTreeMap<String, u64>>,
    project_logical_commit_timestamps: Mutex<BTreeMap<String, VecDeque<Instant>>>,
    commit_timestamps: Mutex<VecDeque<(Instant, String)>>,
    logical_commit_timestamps: Mutex<VecDeque<Instant>>,
    rpc_latencies_ms: Mutex<VecDeque<(Instant, f64)>>,
    action_rpc_latencies_ms: Mutex<VecDeque<(Instant, f64)>>,
    spanner_gql_latencies_ms: Mutex<VecDeque<(Instant, f64)>>,
    phase_buckets: Mutex<BTreeMap<&'static str, PhaseBucket>>,
}

impl Default for MetricsRegistry {
    fn default() -> Self {
        Self::create_with_builder(SdkMeterProvider::builder())
    }
}

impl MetricsRegistry {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub fn with_reader<R: MetricReader>(extra_reader: R) -> Arc<Self> {
        let builder = SdkMeterProvider::builder().with_reader(extra_reader);
        Arc::new(Self::create_with_builder(builder))
    }

    fn create_with_builder(builder: opentelemetry_sdk::metrics::MeterProviderBuilder) -> Self {
        let manual_reader = SharedManualReader::new();
        let meter_provider = builder.with_reader(manual_reader.clone()).build();
        let meter = meter_provider.meter("jjserver.jj_server");

        let rpc_duration_seconds = meter
            .f64_histogram(METRIC_RPC_DURATION_SECONDS)
            .with_unit("s")
            .with_description("gRPC and HTTP request latency in seconds")
            .build();
        let run_actions_duration_seconds = meter
            .f64_histogram(METRIC_RUN_ACTIONS_DURATION_SECONDS)
            .with_unit("s")
            .with_description("Duration of individual jj-lib actions inside RunActions")
            .build();
        let snapshot_paths = meter
            .u64_histogram(METRIC_SNAPSHOT_PATHS)
            .with_description("Number of changed paths snapshotted per workspace snapshot")
            .build();
        let wc_pending_bytes = meter
            .i64_gauge(METRIC_WC_PENDING_BYTES)
            .with_unit("By")
            .with_description("Un-snapshotted bytes buffered in workspace change list")
            .build();
        let commits_total = meter
            .u64_counter(METRIC_COMMITS_TOTAL)
            .with_description("Total commits written per project")
            .build();
        let sql_tx_retries_total = meter
            .u64_counter(METRIC_SQL_TX_RETRIES_TOTAL)
            .with_description("Total SQL transaction retries on SQLSTATE 40001")
            .build();
        let cas_mirror_lag_seconds = meter
            .f64_histogram(METRIC_CAS_MIRROR_LAG_SECONDS)
            .with_unit("s")
            .with_description("Lag from blob enqueue to bazel-build CAS upload completion")
            .build();
        let cas_mirror_dropped_counter = meter
            .u64_counter(METRIC_CAS_MIRROR_DROPPED_TOTAL)
            .with_description("Blobs dropped when the bounded CAS mirror queue is full")
            .build();
        let tree_reads_counter = meter
            .u64_counter(METRIC_TREE_READS_TOTAL)
            .with_description("Total Workspaces.ReadTree RPCs served")
            .build();
        let blob_reads_counter = meter
            .u64_counter(METRIC_BLOB_READS_TOTAL)
            .with_description("Total Workspaces.ReadBlob RPCs served")
            .build();
        let blob_bytes_served_counter = meter
            .u64_counter(METRIC_BLOB_BYTES_SERVED_TOTAL)
            .with_unit("By")
            .with_description("Total raw blob bytes streamed by Workspaces.ReadBlob")
            .build();
        let spanner_gql_duration_seconds = meter
            .f64_histogram(METRIC_SPANNER_GQL_DURATION_SECONDS)
            .with_unit("s")
            .with_description("Spanner Graph ISO GQL query execution latency in seconds")
            .build();
        let spanner_gql_queries_counter = meter
            .u64_counter(METRIC_SPANNER_GQL_QUERIES_TOTAL)
            .with_description("Total Spanner Graph ISO GQL queries executed")
            .build();
        let spanner_gql_errors_counter = meter
            .u64_counter(METRIC_SPANNER_GQL_ERRORS_TOTAL)
            .with_description("Total Spanner Graph ISO GQL queries returning an error")
            .build();

        Self {
            meter_provider,
            manual_reader,
            rpc_duration_seconds,
            run_actions_duration_seconds,
            snapshot_paths,
            wc_pending_bytes,
            commits_total,
            sql_tx_retries_total,
            cas_mirror_lag_seconds,
            cas_mirror_dropped_counter,
            tree_reads_counter,
            blob_reads_counter,
            blob_bytes_served_counter,
            spanner_gql_duration_seconds,
            spanner_gql_queries_counter,
            spanner_gql_errors_counter,
            total_commits_atomic: AtomicI64::new(0),
            logical_commits_total: AtomicU64::new(0),
            cas_dropped_atomic: AtomicU64::new(0),
            tree_reads_atomic: AtomicU64::new(0),
            blob_reads_atomic: AtomicU64::new(0),
            blob_bytes_served_atomic: AtomicU64::new(0),
            spanner_gql_queries_atomic: AtomicU64::new(0),
            spanner_gql_errors_atomic: AtomicU64::new(0),
            project_lazy_reads: Mutex::new(BTreeMap::new()),
            project_db_commit_rows_total: Mutex::new(BTreeMap::new()),
            project_logical_commits_total: Mutex::new(BTreeMap::new()),
            project_logical_commit_timestamps: Mutex::new(BTreeMap::new()),
            commit_timestamps: Mutex::new(VecDeque::with_capacity(4096)),
            logical_commit_timestamps: Mutex::new(VecDeque::with_capacity(4096)),
            rpc_latencies_ms: Mutex::new(VecDeque::with_capacity(4096)),
            action_rpc_latencies_ms: Mutex::new(VecDeque::with_capacity(4096)),
            spanner_gql_latencies_ms: Mutex::new(VecDeque::with_capacity(4096)),
            phase_buckets: Mutex::new(BTreeMap::new()),
        }
    }

    pub fn meter_provider(&self) -> &SdkMeterProvider {
        &self.meter_provider
    }

    /// Collects a snapshot of all registered OpenTelemetry metrics on demand.
    pub fn collect_otel_metrics(&self) -> MetricResult<ResourceMetrics> {
        let mut rm = ResourceMetrics {
            resource: Resource::empty(),
            scope_metrics: Vec::new(),
        };
        self.manual_reader.collect(&mut rm)?;
        Ok(rm)
    }

    pub fn record_rpc_duration(&self, method: &str, duration: Duration) {
        self.record_rpc_duration_inner(method, duration, true);
    }

    pub fn record_auth_rejected_rpc_duration(&self, method: &str, duration: Duration) {
        self.record_rpc_duration_inner(method, duration, false);
    }

    fn record_rpc_duration_inner(
        &self,
        method: &str,
        duration: Duration,
        include_in_action_latencies: bool,
    ) {
        let secs = duration.as_secs_f64();
        self.rpc_duration_seconds
            .record(secs, &[KeyValue::new("method", method.to_string())]);
        let ms = secs * 1000.0;
        let now = Instant::now();
        let cutoff = now.checked_sub(Duration::from_secs(60)).unwrap_or(now);
        {
            let mut guard = self.rpc_latencies_ms.lock();
            guard.push_back((now, ms));
            while guard.len() > 8192 || guard.front().is_some_and(|(t, _)| *t < cutoff) {
                guard.pop_front();
            }
        }
        if include_in_action_latencies && is_action_rpc_method(method) {
            let mut guard = self.action_rpc_latencies_ms.lock();
            guard.push_back((now, ms));
            while guard.len() > 8192 || guard.front().is_some_and(|(t, _)| *t < cutoff) {
                guard.pop_front();
            }
        }
    }

    pub fn record_action_duration(&self, action: &str, duration: Duration) {
        self.run_actions_duration_seconds.record(
            duration.as_secs_f64(),
            &[KeyValue::new("action", action.to_string())],
        );
    }

    pub fn record_snapshot_paths(&self, count: u64) {
        self.snapshot_paths.record(count, &[]);
    }

    pub fn record_wc_pending_bytes(&self, bytes: i64) {
        self.wc_pending_bytes.record(bytes, &[]);
    }

    pub fn record_commit(&self, project_id: &str) {
        self.commits_total
            .add(1, &[KeyValue::new("project", project_id.to_string())]);
        self.total_commits_atomic.fetch_add(1, Ordering::Relaxed);
        if !project_id.is_empty() {
            let mut totals = self.project_db_commit_rows_total.lock();
            *totals.entry(project_id.to_string()).or_insert(0) += 1;
        }
        let now = Instant::now();
        let mut guard = self.commit_timestamps.lock();
        guard.push_back((now, project_id.to_string()));
        let cutoff = now.checked_sub(Duration::from_secs(10)).unwrap_or(now);
        while guard.front().is_some_and(|(t, _)| *t < cutoff) {
            guard.pop_front();
        }
    }

    pub fn record_logical_commit(&self, project_id: &str) {
        self.logical_commits_total.fetch_add(1, Ordering::Relaxed);
        let now = Instant::now();
        let cutoff = now.checked_sub(Duration::from_secs(10)).unwrap_or(now);
        {
            let mut guard = self.logical_commit_timestamps.lock();
            guard.push_back(now);
            while guard.front().is_some_and(|t| *t < cutoff) {
                guard.pop_front();
            }
        }
        if !project_id.is_empty() {
            {
                let mut totals = self.project_logical_commits_total.lock();
                *totals.entry(project_id.to_string()).or_insert(0) += 1;
            }
            {
                let mut per_proj = self.project_logical_commit_timestamps.lock();
                let deque = per_proj.entry(project_id.to_string()).or_default();
                deque.push_back(now);
                while deque.front().is_some_and(|t| *t < cutoff) {
                    deque.pop_front();
                }
            }
        }
    }

    pub fn record_sql_tx_retry(&self) {
        self.sql_tx_retries_total.add(1, &[]);
    }

    pub fn record_cas_mirror_lag(&self, lag: Duration) {
        self.cas_mirror_lag_seconds.record(lag.as_secs_f64(), &[]);
    }

    pub fn record_cas_mirror_dropped(&self, count: u64) {
        self.cas_mirror_dropped_counter.add(count, &[]);
        self.cas_dropped_atomic.fetch_add(count, Ordering::Relaxed);
    }

    pub fn cas_mirror_dropped_total(&self) -> i64 {
        self.cas_dropped_atomic.load(Ordering::Relaxed) as i64
    }

    pub fn record_tree_read(&self, project_id: &str) {
        self.tree_reads_counter
            .add(1, &[KeyValue::new("project", project_id.to_string())]);
        self.tree_reads_atomic.fetch_add(1, Ordering::Relaxed);
        let mut guard = self.project_lazy_reads.lock();
        guard.entry(project_id.to_string()).or_default().tree_reads += 1;
    }

    pub fn record_blob_read(&self, project_id: &str) {
        self.blob_reads_counter
            .add(1, &[KeyValue::new("project", project_id.to_string())]);
        self.blob_reads_atomic.fetch_add(1, Ordering::Relaxed);
        let mut guard = self.project_lazy_reads.lock();
        guard.entry(project_id.to_string()).or_default().blob_reads += 1;
    }

    pub fn record_blob_bytes_served(&self, project_id: &str, bytes: u64) {
        self.blob_bytes_served_counter
            .add(bytes, &[KeyValue::new("project", project_id.to_string())]);
        self.blob_bytes_served_atomic
            .fetch_add(bytes, Ordering::Relaxed);
        let mut guard = self.project_lazy_reads.lock();
        guard
            .entry(project_id.to_string())
            .or_default()
            .blob_bytes_served += bytes;
    }

    pub fn tree_reads_total(&self) -> u64 {
        self.tree_reads_atomic.load(Ordering::Relaxed)
    }

    pub fn blob_reads_total(&self) -> u64 {
        self.blob_reads_atomic.load(Ordering::Relaxed)
    }

    pub fn blob_bytes_served_total(&self) -> u64 {
        self.blob_bytes_served_atomic.load(Ordering::Relaxed)
    }

    pub fn record_spanner_gql_query(&self, query: &str, duration: Duration, ok: bool) {
        let secs = duration.as_secs_f64();
        let attrs = [KeyValue::new("query", query.to_string())];
        self.spanner_gql_duration_seconds.record(secs, &attrs);
        self.spanner_gql_queries_counter.add(1, &attrs);
        self.spanner_gql_queries_atomic
            .fetch_add(1, Ordering::Relaxed);
        if !ok {
            self.spanner_gql_errors_counter.add(1, &attrs);
            self.spanner_gql_errors_atomic
                .fetch_add(1, Ordering::Relaxed);
        }
        let ms = secs * 1000.0;
        let now = Instant::now();
        let mut guard = self.spanner_gql_latencies_ms.lock();
        guard.push_back((now, ms));
        let cutoff = now.checked_sub(Duration::from_secs(60)).unwrap_or(now);
        while guard.len() > 8192 || guard.front().is_some_and(|(t, _)| *t < cutoff) {
            guard.pop_front();
        }
    }

    pub fn spanner_gql_queries_total(&self) -> u64 {
        self.spanner_gql_queries_atomic.load(Ordering::Relaxed)
    }

    pub fn spanner_gql_errors_total(&self) -> u64 {
        self.spanner_gql_errors_atomic.load(Ordering::Relaxed)
    }

    pub fn spanner_gql_latency_percentiles_ms(&self) -> (f64, f64) {
        let now = Instant::now();
        let mut guard = self.spanner_gql_latencies_ms.lock();
        sliding_window_percentiles(&mut guard, now, Duration::from_secs(60))
    }

    pub fn record_phase(&self, phase: &'static str, duration: Duration) {
        let ms = duration.as_secs_f64() * 1000.0;
        let mut guard = self.phase_buckets.lock();
        let bucket = guard.entry(phase).or_default();
        bucket.count += 1;
        bucket.total_ms += ms;
        if bucket.samples_ms.len() >= 4096 {
            bucket.samples_ms.pop_front();
        }
        bucket.samples_ms.push_back(ms);
    }

    pub fn snapshot_phases(&self, reset: bool) -> BTreeMap<String, PhaseSummary> {
        let mut guard = self.phase_buckets.lock();
        let mut out = BTreeMap::new();
        for (&name, bucket) in guard.iter() {
            if bucket.count == 0 {
                continue;
            }
            let mut sorted: Vec<f64> = bucket.samples_ms.iter().copied().collect();
            sorted.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
            let n = sorted.len();
            let p50 = sorted[((n - 1) * 50) / 100];
            let p95 = sorted[((n - 1) * 95) / 100];
            let p99 = sorted[((n - 1) * 99) / 100];
            let max = sorted[n - 1];
            out.insert(
                name.to_string(),
                PhaseSummary {
                    count: bucket.count,
                    total_ms: (bucket.total_ms * 100.0).round() / 100.0,
                    mean_ms: ((bucket.total_ms / bucket.count as f64) * 1000.0).round() / 1000.0,
                    p50_ms: (p50 * 1000.0).round() / 1000.0,
                    p95_ms: (p95 * 1000.0).round() / 1000.0,
                    p99_ms: (p99 * 1000.0).round() / 1000.0,
                    max_ms: (max * 1000.0).round() / 1000.0,
                },
            );
        }
        if reset {
            guard.clear();
        }
        out
    }

    pub fn snapshot_stats(
        &self,
        total_commits_override: Option<i64>,
        active_workspaces: i64,
    ) -> StatsSnapshot {
        self.snapshot_stats_for_project(None, total_commits_override, active_workspaces)
    }

    pub fn snapshot_stats_for_project(
        &self,
        project_id: Option<&str>,
        total_commits_override: Option<i64>,
        active_workspaces: i64,
    ) -> StatsSnapshot {
        let now = Instant::now();
        let db_commit_rows_per_second = {
            let mut guard = self.commit_timestamps.lock();
            let cutoff = now.checked_sub(Duration::from_secs(10)).unwrap_or(now);
            while guard.front().is_some_and(|(t, _)| *t < cutoff) {
                guard.pop_front();
            }
            let matching_count = match project_id {
                Some(pid) if !pid.is_empty() => guard.iter().filter(|(_, p)| p == pid).count(),
                _ => guard.len(),
            };
            matching_count as f64 / 10.0
        };

        let (logical_commits_total, logical_commits_per_second) = match project_id {
            Some(pid) if !pid.is_empty() => {
                let total = self
                    .project_logical_commits_total
                    .lock()
                    .get(pid)
                    .copied()
                    .unwrap_or(0);
                let count = {
                    let mut per_proj = self.project_logical_commit_timestamps.lock();
                    if let Some(deque) = per_proj.get_mut(pid) {
                        let cutoff = now.checked_sub(Duration::from_secs(10)).unwrap_or(now);
                        while deque.front().is_some_and(|t| *t < cutoff) {
                            deque.pop_front();
                        }
                        deque.len()
                    } else {
                        0
                    }
                };
                (total, count as f64 / 10.0)
            }
            _ => {
                let total = self.logical_commits_total.load(Ordering::Relaxed);
                let count = {
                    let mut guard = self.logical_commit_timestamps.lock();
                    let cutoff = now.checked_sub(Duration::from_secs(10)).unwrap_or(now);
                    while guard.front().is_some_and(|t| *t < cutoff) {
                        guard.pop_front();
                    }
                    guard.len()
                };
                (total, count as f64 / 10.0)
            }
        };

        let (rpc_p50_ms, rpc_p95_ms) = {
            let mut guard = self.action_rpc_latencies_ms.lock();
            sliding_window_percentiles(&mut guard, now, Duration::from_secs(60))
        };

        let (all_rpc_p50_ms, all_rpc_p95_ms) = {
            let mut guard = self.rpc_latencies_ms.lock();
            sliding_window_percentiles(&mut guard, now, Duration::from_secs(60))
        };

        let lazy = match project_id {
            Some(pid) if !pid.is_empty() => self
                .project_lazy_reads
                .lock()
                .get(pid)
                .copied()
                .unwrap_or_default(),
            _ => LazyReadCounts {
                tree_reads: self.tree_reads_total(),
                blob_reads: self.blob_reads_total(),
                blob_bytes_served: self.blob_bytes_served_total(),
            },
        };

        let total_commits = total_commits_override.unwrap_or_else(|| match project_id {
            Some(pid) if !pid.is_empty() => self
                .project_db_commit_rows_total
                .lock()
                .get(pid)
                .copied()
                .unwrap_or(0) as i64,
            _ => self.total_commits_atomic.load(Ordering::Relaxed),
        });
        let db_commit_rows_total = total_commits.max(0) as u64;

        StatsSnapshot {
            total_commits,
            commits_per_second: logical_commits_per_second,
            logical_commits_total,
            logical_commits_per_second,
            db_commit_rows_total,
            db_commit_rows_per_second,
            active_workspaces,
            rpc_p50_ms,
            rpc_p95_ms,
            all_rpc_p50_ms,
            all_rpc_p95_ms,
            cas_mirror_dropped_total: self.cas_mirror_dropped_total(),
            tree_reads_total: lazy.tree_reads,
            blob_reads_total: lazy.blob_reads,
            blob_bytes_served_total: lazy.blob_bytes_served,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use async_trait::async_trait;
    use opentelemetry_sdk::metrics::data::{Gauge as OtelGauge, Histogram as OtelHistogram, Sum};
    use opentelemetry_sdk::metrics::exporter::PushMetricExporter;
    use opentelemetry_sdk::metrics::PeriodicReader;

    use super::*;

    #[derive(Clone, Default)]
    struct CapturingMetricExporter {
        exported_names: Arc<Mutex<BTreeSet<String>>>,
        exported_attrs: Arc<Mutex<BTreeMap<String, Vec<Vec<KeyValue>>>>>,
    }

    impl CapturingMetricExporter {
        fn record_resource_metrics(&self, rm: &ResourceMetrics) {
            let mut names = self.exported_names.lock();
            let mut attrs = self.exported_attrs.lock();
            for scope in &rm.scope_metrics {
                for metric in &scope.metrics {
                    let name = metric.name.to_string();
                    names.insert(name.clone());

                    let dp_attrs = if let Some(h) =
                        metric.data.as_any().downcast_ref::<OtelHistogram<f64>>()
                    {
                        h.data_points
                            .iter()
                            .map(|dp| dp.attributes.clone())
                            .collect()
                    } else if let Some(h) =
                        metric.data.as_any().downcast_ref::<OtelHistogram<u64>>()
                    {
                        h.data_points
                            .iter()
                            .map(|dp| dp.attributes.clone())
                            .collect()
                    } else if let Some(g) = metric.data.as_any().downcast_ref::<OtelGauge<i64>>() {
                        g.data_points
                            .iter()
                            .map(|dp| dp.attributes.clone())
                            .collect()
                    } else if let Some(s) = metric.data.as_any().downcast_ref::<Sum<u64>>() {
                        s.data_points
                            .iter()
                            .map(|dp| dp.attributes.clone())
                            .collect()
                    } else {
                        Vec::new()
                    };
                    attrs.insert(name, dp_attrs);
                }
            }
        }
    }

    #[async_trait]
    impl PushMetricExporter for CapturingMetricExporter {
        async fn export(&self, metrics: &mut ResourceMetrics) -> MetricResult<()> {
            self.record_resource_metrics(metrics);
            Ok(())
        }

        async fn force_flush(&self) -> MetricResult<()> {
            Ok(())
        }

        fn shutdown(&self) -> MetricResult<()> {
            Ok(())
        }

        fn temporality(&self) -> Temporality {
            Temporality::Cumulative
        }
    }

    fn exercise_all_metrics(registry: &MetricsRegistry) {
        registry.record_rpc_duration(
            "/jjserver.v1.Workspaces/RunActions",
            Duration::from_millis(12),
        );
        registry.record_action_duration("commit", Duration::from_millis(4));
        registry.record_snapshot_paths(9);
        registry.record_wc_pending_bytes(32_768);
        registry.record_commit("demo-workload");
        registry.record_sql_tx_retry();
        registry.record_cas_mirror_lag(Duration::from_millis(18));
        registry.record_cas_mirror_dropped(3);
        registry.record_tree_read("demo-workload");
        registry.record_blob_read("demo-workload");
        registry.record_blob_bytes_served("demo-workload", 4096);
        registry.record_spanner_gql_query("commit_ancestors", Duration::from_millis(7), true);
        registry.record_spanner_gql_query("commit_ancestors", Duration::from_millis(11), false);
    }

    // PeriodicReader::force_flush blocks the calling thread until the background export task
    // (spawned on the Tokio runtime) responds, so the runtime needs a separate worker thread.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn otel_periodic_reader_exports_all_required_metrics_and_labels() {
        let exporter = CapturingMetricExporter::default();
        let periodic_reader =
            PeriodicReader::builder(exporter.clone(), opentelemetry_sdk::runtime::Tokio)
                .with_interval(Duration::from_secs(60))
                .build();
        let registry = MetricsRegistry::with_reader(periodic_reader);

        exercise_all_metrics(&registry);

        registry
            .meter_provider()
            .force_flush()
            .expect("force_flush PeriodicReader");

        let names = exporter.exported_names.lock().clone();
        for expected in ALL_OTEL_METRIC_NAMES {
            assert!(
                names.contains(expected),
                "missing exported OTel metric {expected:?}; exported: {names:?}"
            );
        }
        assert_eq!(names.len(), ALL_OTEL_METRIC_NAMES.len());

        let attrs = exporter.exported_attrs.lock().clone();
        assert_eq!(
            attrs[METRIC_RPC_DURATION_SECONDS],
            vec![vec![KeyValue::new(
                "method",
                "/jjserver.v1.Workspaces/RunActions"
            )]]
        );
        assert_eq!(
            attrs[METRIC_RUN_ACTIONS_DURATION_SECONDS],
            vec![vec![KeyValue::new("action", "commit")]]
        );
        assert_eq!(
            attrs[METRIC_COMMITS_TOTAL],
            vec![vec![KeyValue::new("project", "demo-workload")]]
        );
        assert_eq!(attrs[METRIC_SNAPSHOT_PATHS], vec![Vec::<KeyValue>::new()]);
        assert_eq!(attrs[METRIC_WC_PENDING_BYTES], vec![Vec::<KeyValue>::new()]);
        assert_eq!(
            attrs[METRIC_SQL_TX_RETRIES_TOTAL],
            vec![Vec::<KeyValue>::new()]
        );
        assert_eq!(
            attrs[METRIC_CAS_MIRROR_LAG_SECONDS],
            vec![Vec::<KeyValue>::new()]
        );
        assert_eq!(
            attrs[METRIC_CAS_MIRROR_DROPPED_TOTAL],
            vec![Vec::<KeyValue>::new()]
        );
        assert_eq!(
            attrs[METRIC_TREE_READS_TOTAL],
            vec![vec![KeyValue::new("project", "demo-workload")]]
        );
        assert_eq!(
            attrs[METRIC_BLOB_READS_TOTAL],
            vec![vec![KeyValue::new("project", "demo-workload")]]
        );
        assert_eq!(
            attrs[METRIC_BLOB_BYTES_SERVED_TOTAL],
            vec![vec![KeyValue::new("project", "demo-workload")]]
        );
        assert_eq!(
            attrs[METRIC_SPANNER_GQL_DURATION_SECONDS],
            vec![vec![KeyValue::new("query", "commit_ancestors")]]
        );
        assert_eq!(
            attrs[METRIC_SPANNER_GQL_QUERIES_TOTAL],
            vec![vec![KeyValue::new("query", "commit_ancestors")]]
        );
        assert_eq!(
            attrs[METRIC_SPANNER_GQL_ERRORS_TOTAL],
            vec![vec![KeyValue::new("query", "commit_ancestors")]]
        );

        let _ = registry.meter_provider().shutdown();
    }

    #[test]
    fn default_registry_manual_reader_collects_all_metrics_and_values() {
        let registry = MetricsRegistry::new();
        exercise_all_metrics(&registry);

        let rm = registry
            .collect_otel_metrics()
            .expect("collect_otel_metrics");
        let mut by_name = BTreeMap::new();
        for scope in &rm.scope_metrics {
            assert_eq!(scope.scope.name(), "jjserver.jj_server");
            for m in &scope.metrics {
                by_name.insert(m.name.to_string(), m);
            }
        }
        for expected in ALL_OTEL_METRIC_NAMES {
            assert!(
                by_name.contains_key(expected),
                "default MetricsRegistry missing {expected}"
            );
        }

        let pending_gauge = by_name[METRIC_WC_PENDING_BYTES]
            .data
            .as_any()
            .downcast_ref::<OtelGauge<i64>>()
            .expect("i64 gauge");
        assert_eq!(pending_gauge.data_points[0].value, 32_768);

        let dropped_sum = by_name[METRIC_CAS_MIRROR_DROPPED_TOTAL]
            .data
            .as_any()
            .downcast_ref::<Sum<u64>>()
            .expect("u64 counter sum");
        assert_eq!(dropped_sum.data_points[0].value, 3);

        let commits_sum = by_name[METRIC_COMMITS_TOTAL]
            .data
            .as_any()
            .downcast_ref::<Sum<u64>>()
            .expect("u64 counter sum");
        assert_eq!(commits_sum.data_points[0].value, 1);
        assert_eq!(
            commits_sum.data_points[0].attributes,
            vec![KeyValue::new("project", "demo-workload")]
        );

        let tree_reads_sum = by_name[METRIC_TREE_READS_TOTAL]
            .data
            .as_any()
            .downcast_ref::<Sum<u64>>()
            .expect("tree reads u64 counter");
        assert_eq!(tree_reads_sum.data_points[0].value, 1);

        let blob_reads_sum = by_name[METRIC_BLOB_READS_TOTAL]
            .data
            .as_any()
            .downcast_ref::<Sum<u64>>()
            .expect("blob reads u64 counter");
        assert_eq!(blob_reads_sum.data_points[0].value, 1);

        let blob_bytes_sum = by_name[METRIC_BLOB_BYTES_SERVED_TOTAL]
            .data
            .as_any()
            .downcast_ref::<Sum<u64>>()
            .expect("blob bytes u64 counter");
        assert_eq!(blob_bytes_sum.data_points[0].value, 4096);

        let gql_queries_sum = by_name[METRIC_SPANNER_GQL_QUERIES_TOTAL]
            .data
            .as_any()
            .downcast_ref::<Sum<u64>>()
            .expect("spanner gql queries u64 counter");
        assert_eq!(gql_queries_sum.data_points[0].value, 2);

        let gql_errors_sum = by_name[METRIC_SPANNER_GQL_ERRORS_TOTAL]
            .data
            .as_any()
            .downcast_ref::<Sum<u64>>()
            .expect("spanner gql errors u64 counter");
        assert_eq!(gql_errors_sum.data_points[0].value, 1);
    }

    #[test]
    fn spanner_gql_metrics_track_counts_errors_and_percentiles() {
        let registry = MetricsRegistry::new();
        for ms in 1..=20 {
            registry.record_spanner_gql_query(
                "reachable_operations",
                Duration::from_millis(ms),
                ms % 5 != 0,
            );
        }
        assert_eq!(registry.spanner_gql_queries_total(), 20);
        assert_eq!(registry.spanner_gql_errors_total(), 4);
        let (p50, p95) = registry.spanner_gql_latency_percentiles_ms();
        assert!((p50 - 10.0).abs() < 1e-6);
        assert!((p95 - 19.0).abs() < 1e-6);
    }

    #[test]
    fn snapshot_stats_computes_sliding_window_rate_and_percentiles() {
        let registry = MetricsRegistry::new();
        for i in 1..=20 {
            registry.record_rpc_duration("/jjserver.v1.Workspaces/Query", Duration::from_millis(i));
        }
        // Auth-rejected RunActions must not pollute action latency percentiles.
        registry.record_auth_rejected_rpc_duration(
            "/jjserver.v1.Workspaces/RunActions",
            Duration::from_millis(1),
        );
        // Authenticated RunActions / WriteChanges populate rpc_p50_ms / rpc_p95_ms.
        for ms in [30u64, 40, 50, 60, 70] {
            let method = if ms % 20 == 0 {
                "/jjserver.v1.Workspaces/WriteChanges"
            } else {
                "/jjserver.v1.Workspaces/RunActions"
            };
            registry.record_rpc_duration(method, Duration::from_millis(ms));
        }
        for _ in 0..5 {
            registry.record_commit("proj-a");
        }
        for _ in 0..3 {
            registry.record_commit("proj-b");
        }
        for _ in 0..2 {
            registry.record_logical_commit("proj-a");
        }
        registry.record_logical_commit("proj-b");
        registry.record_cas_mirror_dropped(4);
        registry.record_tree_read("proj-a");
        registry.record_tree_read("proj-a");
        registry.record_tree_read("proj-b");
        registry.record_blob_read("proj-a");
        registry.record_blob_bytes_served("proj-a", 1234);

        let all = registry.snapshot_stats(None, 7);
        assert_eq!(all.total_commits, 8);
        assert_eq!(all.db_commit_rows_total, 8);
        assert!((all.db_commit_rows_per_second - 0.8).abs() < 1e-9);
        assert_eq!(all.logical_commits_total, 3);
        assert!((all.logical_commits_per_second - 0.3).abs() < 1e-9);
        assert!((all.commits_per_second - 0.3).abs() < 1e-9);
        assert_eq!(all.active_workspaces, 7);
        assert!((all.rpc_p50_ms - 50.0).abs() < 1e-6);
        assert!((all.rpc_p95_ms - 60.0).abs() < 1e-6);
        assert!(all.all_rpc_p50_ms > 0.0 && all.all_rpc_p50_ms < all.rpc_p50_ms);
        assert!(all.all_rpc_p95_ms >= all.all_rpc_p50_ms);
        assert_eq!(all.cas_mirror_dropped_total, 4);
        assert_eq!(all.tree_reads_total, 3);
        assert_eq!(all.blob_reads_total, 1);
        assert_eq!(all.blob_bytes_served_total, 1234);

        let proj_a = registry.snapshot_stats_for_project(Some("proj-a"), Some(5), 2);
        assert_eq!(proj_a.total_commits, 5);
        assert_eq!(proj_a.db_commit_rows_total, 5);
        assert!((proj_a.db_commit_rows_per_second - 0.5).abs() < 1e-9);
        assert_eq!(proj_a.logical_commits_total, 2);
        assert!((proj_a.logical_commits_per_second - 0.2).abs() < 1e-9);
        assert!((proj_a.commits_per_second - 0.2).abs() < 1e-9);
        assert_eq!(proj_a.active_workspaces, 2);
        assert_eq!(proj_a.tree_reads_total, 2);
        assert_eq!(proj_a.blob_reads_total, 1);
        assert_eq!(proj_a.blob_bytes_served_total, 1234);

        let proj_b = registry.snapshot_stats_for_project(Some("proj-b"), Some(3), 0);
        assert_eq!(proj_b.logical_commits_total, 1);
        assert!((proj_b.commits_per_second - 0.1).abs() < 1e-9);
        assert_eq!(proj_b.tree_reads_total, 1);
        assert_eq!(proj_b.blob_reads_total, 0);
        assert_eq!(proj_b.blob_bytes_served_total, 0);
    }
}
