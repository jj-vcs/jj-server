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

use std::collections::HashMap;
use std::future::Future;
use std::hash::Hash;
use std::sync::Arc;

use parking_lot::Mutex;
use tokio::sync::watch;

type FlightOutcome<V> = Result<V, (tonic::Code, String)>;
type FlightSender<V> = watch::Sender<Option<FlightOutcome<V>>>;

/// Cancellation-safe singleflight coordinator that coalesces duplicate concurrent
/// in-flight upstream fetches for the same key into a single upstream request.
///
/// The leader fetch runs on a spawned task so cancelling one caller does not abort
/// or hang other coalesced waiters sharing the flight.
pub struct SingleFlight<K, V> {
    inflight: Arc<Mutex<HashMap<K, Arc<FlightSender<V>>>>>,
}

impl<K, V> Default for SingleFlight<K, V>
where
    K: Eq + Hash + Clone + Send + Sync + 'static,
    V: Clone + Send + Sync + 'static,
{
    fn default() -> Self {
        Self::new()
    }
}

impl<K, V> SingleFlight<K, V>
where
    K: Eq + Hash + Clone + Send + Sync + 'static,
    V: Clone + Send + Sync + 'static,
{
    pub fn new() -> Self {
        Self { inflight: Arc::new(Mutex::new(HashMap::new())) }
    }

    /// Executes `fetch` at most once among concurrent callers sharing `key`.
    ///
    /// Returns `(value, coalesced)` where `coalesced == true` indicates this caller
    /// joined an existing in-flight request instead of issuing a duplicate upstream fetch.
    pub async fn execute<F, Fut>(&self, key: K, fetch: F) -> Result<(V, bool), tonic::Status>
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = Result<V, tonic::Status>> + Send + 'static,
    {
        let (mut rx, coalesced) = {
            let mut map = self.inflight.lock();
            if let Some(existing) = map.get(&key) {
                (existing.subscribe(), true)
            } else {
                let (tx, rx) = watch::channel(None);
                let tx = Arc::new(tx);
                map.insert(key.clone(), tx.clone());
                drop(map);

                let inflight = self.inflight.clone();
                let key_cl = key.clone();
                tokio::spawn(async move {
                    struct CleanupGuard<K: Eq + Hash, V> {
                        inflight: Arc<Mutex<HashMap<K, Arc<FlightSender<V>>>>>,
                        key: Option<K>,
                        tx: Arc<FlightSender<V>>,
                        completed: bool,
                    }
                    impl<K: Eq + Hash, V> Drop for CleanupGuard<K, V> {
                        fn drop(&mut self) {
                            if let Some(k) = self.key.take() {
                                let mut map = self.inflight.lock();
                                if let Some(cur) = map.get(&k) {
                                    if Arc::ptr_eq(cur, &self.tx) {
                                        map.remove(&k);
                                    }
                                }
                            }
                            if !self.completed {
                                let _ = self.tx.send(Some(Err((
                                    tonic::Code::Internal,
                                    "singleflight leader aborted unexpectedly".to_string(),
                                ))));
                            }
                        }
                    }

                    let mut guard = CleanupGuard {
                        inflight,
                        key: Some(key_cl),
                        tx: tx.clone(),
                        completed: false,
                    };

                    let outcome: FlightOutcome<V> = match fetch().await {
                        Ok(val) => Ok(val),
                        Err(status) => Err((status.code(), status.message().to_string())),
                    };

                    // Remove from inflight BEFORE broadcasting so any caller waking up and
                    // retrying (e.g. after a transient error) starts a fresh flight cleanly.
                    if let Some(k) = guard.key.take() {
                        let mut map = guard.inflight.lock();
                        if let Some(cur) = map.get(&k) {
                            if Arc::ptr_eq(cur, &tx) {
                                map.remove(&k);
                            }
                        }
                    }
                    guard.completed = true;
                    let _ = tx.send(Some(outcome));
                });

                (rx, false)
            }
        };

        loop {
            if let Some(outcome) = rx.borrow().as_ref().cloned() {
                return match outcome {
                    Ok(v) => Ok((v, coalesced)),
                    Err((code, msg)) => Err(tonic::Status::new(code, msg)),
                };
            }
            if rx.changed().await.is_err() {
                return Err(tonic::Status::internal("singleflight channel closed without result"));
            }
        }
    }
}
