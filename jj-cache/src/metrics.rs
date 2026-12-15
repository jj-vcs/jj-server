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

use serde::{Deserialize, Serialize};

#[derive(Default)]
pub struct CacheMetrics {
    pub tree_requests_total: AtomicU64,
    pub blob_requests_total: AtomicU64,
    pub mem_hits: AtomicU64,
    pub disk_hits: AtomicU64,
    pub cache_misses: AtomicU64,
    pub upstream_tree_fetches: AtomicU64,
    pub upstream_blob_fetches: AtomicU64,
    pub singleflight_coalesced: AtomicU64,
    pub auth_checks_upstream: AtomicU64,
    pub auth_cache_hits: AtomicU64,
    pub auth_denied: AtomicU64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CacheStatsSnapshot {
    pub tree_requests_total: u64,
    pub blob_requests_total: u64,
    pub mem_hits: u64,
    pub disk_hits: u64,
    pub cache_misses: u64,
    pub upstream_tree_fetches: u64,
    pub upstream_blob_fetches: u64,
    pub singleflight_coalesced: u64,
    pub auth_checks_upstream: u64,
    pub auth_cache_hits: u64,
    pub auth_denied: u64,
    pub mem_used_bytes: u64,
    pub mem_evictions: u64,
    pub disk_used_bytes: u64,
    pub disk_evictions: u64,
}

impl CacheMetrics {
    pub fn snapshot(
        &self,
        mem_used_bytes: u64,
        mem_evictions: u64,
        disk_used_bytes: u64,
        disk_evictions: u64,
    ) -> CacheStatsSnapshot {
        CacheStatsSnapshot {
            tree_requests_total: self.tree_requests_total.load(Ordering::Relaxed),
            blob_requests_total: self.blob_requests_total.load(Ordering::Relaxed),
            mem_hits: self.mem_hits.load(Ordering::Relaxed),
            disk_hits: self.disk_hits.load(Ordering::Relaxed),
            cache_misses: self.cache_misses.load(Ordering::Relaxed),
            upstream_tree_fetches: self.upstream_tree_fetches.load(Ordering::Relaxed),
            upstream_blob_fetches: self.upstream_blob_fetches.load(Ordering::Relaxed),
            singleflight_coalesced: self.singleflight_coalesced.load(Ordering::Relaxed),
            auth_checks_upstream: self.auth_checks_upstream.load(Ordering::Relaxed),
            auth_cache_hits: self.auth_cache_hits.load(Ordering::Relaxed),
            auth_denied: self.auth_denied.load(Ordering::Relaxed),
            mem_used_bytes,
            mem_evictions,
            disk_used_bytes,
            disk_evictions,
        }
    }
}
