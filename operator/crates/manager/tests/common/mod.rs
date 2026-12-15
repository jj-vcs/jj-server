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

#![allow(dead_code)]

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use k8s_openapi::chrono::Utc;
use kube::{Client, Config, Resource};
use serde::Serialize;
use serde_json::{json, Value};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

type StoreKey = (String, String, String, String);

#[derive(Default)]
struct StoreInner {
    objects: BTreeMap<StoreKey, Value>,
    next_rv: u64,
    next_uid: u64,
    injected_failures: HashMap<String, (u16, String)>,
}

impl StoreInner {
    fn alloc_rv(&mut self) -> String {
        self.next_rv += 1;
        self.next_rv.to_string()
    }

    fn alloc_uid(&mut self) -> String {
        self.next_uid += 1;
        format!("fake-uid-{}", self.next_uid)
    }
}

/// In-memory Kubernetes HTTP API server backed by `axum` for offline controller and Lease tests.
pub struct FakeK8sServer {
    store: Arc<Mutex<StoreInner>>,
    base_url: String,
    handle: JoinHandle<()>,
}

impl Drop for FakeK8sServer {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

impl FakeK8sServer {
    pub async fn start() -> Self {
        let store = Arc::new(Mutex::new(StoreInner::default()));
        let app = Router::new()
            .route(
                "/api/v1/namespaces/:ns/:resource",
                get(core_list).post(core_create),
            )
            .route(
                "/api/v1/namespaces/:ns/:resource/:name",
                get(core_get)
                    .put(core_replace)
                    .patch(core_patch)
                    .delete(core_delete),
            )
            .route(
                "/api/v1/namespaces/:ns/:resource/:name/status",
                get(core_get)
                    .put(core_replace_status)
                    .patch(core_patch_status),
            )
            .route(
                "/apis/:group/:version/namespaces/:ns/:resource",
                get(group_list).post(group_create),
            )
            .route(
                "/apis/:group/:version/namespaces/:ns/:resource/:name",
                get(group_get)
                    .put(group_replace)
                    .patch(group_patch)
                    .delete(group_delete),
            )
            .route(
                "/apis/:group/:version/namespaces/:ns/:resource/:name/status",
                get(group_get)
                    .put(group_replace_status)
                    .patch(group_patch_status),
            )
            .with_state(Arc::clone(&store));

        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind fake k8s listener");
        let addr = listener.local_addr().expect("fake k8s local_addr");
        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        Self {
            store,
            base_url: format!("http://{addr}"),
            handle,
        }
    }

    pub fn client(&self) -> Client {
        let uri: http::Uri = self.base_url.parse().expect("valid fake k8s uri");
        let cfg = Config::new(uri);
        Client::try_from(cfg).expect("build kube client for fake k8s")
    }

    /// Pre-populates an object directly into the in-memory API store (assigning UID and RV if absent).
    pub fn seed<K>(&self, obj: &K)
    where
        K: Resource<DynamicType = ()> + Serialize,
    {
        let group = K::group(&());
        let version = K::version(&());
        let api_prefix = if group.is_empty() {
            version.into_owned()
        } else {
            format!("{group}/{version}")
        };
        let plural = K::plural(&()).into_owned();
        let ns = obj
            .meta()
            .namespace
            .clone()
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "default".to_string());
        let name = obj
            .meta()
            .name
            .clone()
            .expect("seeded object must have metadata.name");

        let mut val = serde_json::to_value(obj).expect("serialize seeded object");
        let mut inner = self.store.lock().unwrap();
        let rv = inner.alloc_rv();
        let uid = inner.alloc_uid();
        normalize_stored_object(&mut val, &api_prefix, &plural, &ns, &name, &uid, &rv);
        inner.objects.insert((api_prefix, ns, plural, name), val);
    }

    /// Injects a single-shot error returned on the next mutating request for `resource` plural name.
    pub fn fail_next_write(&self, resource: &str, code: u16, message: &str) {
        self.store
            .lock()
            .unwrap()
            .injected_failures
            .insert(resource.to_string(), (code, message.to_string()));
    }
}

fn k8s_error(code: u16, reason: &str, message: impl Into<String>) -> Response {
    let status = StatusCode::from_u16(code).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let body = json!({
        "kind": "Status",
        "apiVersion": "v1",
        "metadata": {},
        "status": "Failure",
        "message": message.into(),
        "reason": reason,
        "code": code,
    });
    (status, Json(body)).into_response()
}

fn kind_for_resource(resource: &str) -> &'static str {
    match resource {
        "configmaps" => "ConfigMap",
        "services" => "Service",
        "pods" => "Pod",
        "deployments" => "Deployment",
        "jobs" => "Job",
        "cronjobs" => "CronJob",
        "poddisruptionbudgets" => "PodDisruptionBudget",
        "networkpolicies" => "NetworkPolicy",
        "leases" => "Lease",
        "jjservers" => "JjServer",
        "jjmetas" => "JjMeta",
        "jjrepositories" => "JjRepository",
        "jjvfses" => "JjVfs",
        _ => "Unknown",
    }
}

fn normalize_stored_object(
    val: &mut Value,
    api_prefix: &str,
    resource: &str,
    ns: &str,
    name: &str,
    default_uid: &str,
    rv: &str,
) {
    if let Some(obj) = val.as_object_mut() {
        obj.entry("apiVersion")
            .or_insert_with(|| Value::String(api_prefix.to_string()));
        obj.entry("kind")
            .or_insert_with(|| Value::String(kind_for_resource(resource).to_string()));
        let meta = obj
            .entry("metadata")
            .or_insert_with(|| json!({}))
            .as_object_mut()
            .expect("metadata must be object");
        meta.insert("name".to_string(), Value::String(name.to_string()));
        meta.insert("namespace".to_string(), Value::String(ns.to_string()));
        meta.insert("resourceVersion".to_string(), Value::String(rv.to_string()));
        let needs_uid = meta
            .get("uid")
            .and_then(Value::as_str)
            .unwrap_or("")
            .is_empty();
        if needs_uid {
            meta.insert("uid".to_string(), Value::String(default_uid.to_string()));
        }
    }
}

fn matches_label_selector(obj: &Value, selector: &str) -> bool {
    let trimmed = selector.trim();
    if trimmed.is_empty() {
        return true;
    }
    let labels = obj
        .get("metadata")
        .and_then(|m| m.get("labels"))
        .and_then(Value::as_object);
    for expr in trimmed.split(',') {
        let Some((k, v)) = expr.split_once('=') else {
            continue;
        };
        let got = labels.and_then(|m| m.get(k.trim())).and_then(Value::as_str);
        if got != Some(v.trim()) {
            return false;
        }
    }
    true
}

fn apply_merge_patch(target: &mut Value, patch: &Value) {
    if let Value::Object(patch_map) = patch {
        if !target.is_object() {
            *target = Value::Object(serde_json::Map::new());
        }
        let target_map = target.as_object_mut().unwrap();
        for (k, v) in patch_map {
            if v.is_null() {
                target_map.remove(k);
            } else if v.is_object() {
                let entry = target_map
                    .entry(k.clone())
                    .or_insert_with(|| Value::Object(serde_json::Map::new()));
                apply_merge_patch(entry, v);
            } else {
                target_map.insert(k.clone(), v.clone());
            }
        }
    } else {
        *target = patch.clone();
    }
}

fn has_non_empty_finalizers(obj: &Value) -> bool {
    obj.get("metadata")
        .and_then(|m| m.get("finalizers"))
        .and_then(Value::as_array)
        .is_some_and(|arr| !arr.is_empty())
}

fn has_deletion_timestamp(obj: &Value) -> bool {
    obj.get("metadata")
        .and_then(|m| m.get("deletionTimestamp"))
        .and_then(Value::as_str)
        .is_some_and(|s| !s.is_empty())
}

fn handle_list(
    store: &Arc<Mutex<StoreInner>>,
    api_prefix: String,
    ns: String,
    resource: String,
    query: HashMap<String, String>,
) -> Response {
    let inner = store.lock().unwrap();
    let label_selector = query.get("labelSelector").map(String::as_str).unwrap_or("");
    let items: Vec<Value> = inner
        .objects
        .iter()
        .filter(|((p, n, r, _), _)| *p == api_prefix && *n == ns && *r == resource)
        .filter(|(_, val)| matches_label_selector(val, label_selector))
        .map(|(_, val)| val.clone())
        .collect();
    let list_kind = format!("{}List", kind_for_resource(&resource));
    let body = json!({
        "apiVersion": api_prefix,
        "kind": list_kind,
        "metadata": {
            "resourceVersion": inner.next_rv.to_string(),
        },
        "items": items,
    });
    (StatusCode::OK, Json(body)).into_response()
}

fn handle_get(
    store: &Arc<Mutex<StoreInner>>,
    api_prefix: String,
    ns: String,
    resource: String,
    name: String,
) -> Response {
    let inner = store.lock().unwrap();
    match inner
        .objects
        .get(&(api_prefix, ns, resource.clone(), name.clone()))
    {
        Some(val) => (StatusCode::OK, Json(val.clone())).into_response(),
        None => k8s_error(404, "NotFound", format!("{resource} {name:?} not found")),
    }
}

fn handle_create(
    store: &Arc<Mutex<StoreInner>>,
    api_prefix: String,
    ns: String,
    resource: String,
    body: String,
) -> Response {
    let mut val: Value = match serde_json::from_str(&body) {
        Ok(v) => v,
        Err(err) => return k8s_error(400, "BadRequest", format!("invalid JSON: {err}")),
    };
    let name = match val
        .get("metadata")
        .and_then(|m| m.get("name"))
        .and_then(Value::as_str)
        .map(ToOwned::to_owned)
    {
        Some(n) if !n.is_empty() => n,
        _ => return k8s_error(400, "BadRequest", "metadata.name is required"),
    };

    let mut inner = store.lock().unwrap();
    if let Some((code, msg)) = inner.injected_failures.remove(&resource) {
        return k8s_error(code, "InternalError", msg);
    }
    let key = (
        api_prefix.clone(),
        ns.clone(),
        resource.clone(),
        name.clone(),
    );
    if inner.objects.contains_key(&key) {
        return k8s_error(
            409,
            "AlreadyExists",
            format!("{resource} {name:?} already exists"),
        );
    }
    let rv = inner.alloc_rv();
    let uid = inner.alloc_uid();
    normalize_stored_object(&mut val, &api_prefix, &resource, &ns, &name, &uid, &rv);
    inner.objects.insert(key, val.clone());
    (StatusCode::CREATED, Json(val)).into_response()
}

fn handle_replace(
    store: &Arc<Mutex<StoreInner>>,
    api_prefix: String,
    ns: String,
    resource: String,
    name: String,
    body: String,
) -> Response {
    let mut incoming: Value = match serde_json::from_str(&body) {
        Ok(v) => v,
        Err(err) => return k8s_error(400, "BadRequest", format!("invalid JSON: {err}")),
    };
    let mut inner = store.lock().unwrap();
    if let Some((code, msg)) = inner.injected_failures.remove(&resource) {
        return k8s_error(code, "InternalError", msg);
    }
    let key = (
        api_prefix.clone(),
        ns.clone(),
        resource.clone(),
        name.clone(),
    );
    let Some(existing) = inner.objects.get(&key).cloned() else {
        return k8s_error(404, "NotFound", format!("{resource} {name:?} not found"));
    };

    let existing_rv = existing
        .get("metadata")
        .and_then(|m| m.get("resourceVersion"))
        .and_then(Value::as_str);
    let incoming_rv = incoming
        .get("metadata")
        .and_then(|m| m.get("resourceVersion"))
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty());
    if let (Some(erv), Some(irv)) = (existing_rv, incoming_rv) {
        if erv != irv {
            return k8s_error(
                409,
                "Conflict",
                format!("resourceVersion mismatch: got {irv}, want {erv}"),
            );
        }
    }

    // Preserve status and immutable metadata fields on main resource PUT.
    if let Some(existing_status) = existing.get("status") {
        let missing_status = matches!(incoming.get("status"), None | Some(Value::Null));
        if missing_status {
            if let Some(obj) = incoming.as_object_mut() {
                obj.insert("status".to_string(), existing_status.clone());
            }
        }
    }
    if let Some(existing_uid) = existing.get("metadata").and_then(|m| m.get("uid")).cloned() {
        if let Some(meta) = incoming
            .as_object_mut()
            .and_then(|o| o.get_mut("metadata"))
            .and_then(Value::as_object_mut)
        {
            meta.insert("uid".to_string(), existing_uid);
        }
    }

    let rv = inner.alloc_rv();
    let uid = inner.alloc_uid();
    normalize_stored_object(&mut incoming, &api_prefix, &resource, &ns, &name, &uid, &rv);
    if has_deletion_timestamp(&incoming) && !has_non_empty_finalizers(&incoming) {
        inner.objects.remove(&key);
    } else {
        inner.objects.insert(key, incoming.clone());
    }
    (StatusCode::OK, Json(incoming)).into_response()
}

fn handle_patch(
    store: &Arc<Mutex<StoreInner>>,
    api_prefix: String,
    ns: String,
    resource: String,
    name: String,
    body: String,
) -> Response {
    let patch: Value = match serde_json::from_str(&body) {
        Ok(v) => v,
        Err(err) => return k8s_error(400, "BadRequest", format!("invalid JSON: {err}")),
    };
    let mut inner = store.lock().unwrap();
    if let Some((code, msg)) = inner.injected_failures.remove(&resource) {
        return k8s_error(code, "InternalError", msg);
    }
    let key = (
        api_prefix.clone(),
        ns.clone(),
        resource.clone(),
        name.clone(),
    );
    let Some(mut current) = inner.objects.get(&key).cloned() else {
        return k8s_error(404, "NotFound", format!("{resource} {name:?} not found"));
    };

    apply_merge_patch(&mut current, &patch);
    let rv = inner.alloc_rv();
    let uid = inner.alloc_uid();
    normalize_stored_object(&mut current, &api_prefix, &resource, &ns, &name, &uid, &rv);

    if has_deletion_timestamp(&current) && !has_non_empty_finalizers(&current) {
        inner.objects.remove(&key);
    } else {
        inner.objects.insert(key, current.clone());
    }
    (StatusCode::OK, Json(current)).into_response()
}

fn handle_status_update(
    store: &Arc<Mutex<StoreInner>>,
    api_prefix: String,
    ns: String,
    resource: String,
    name: String,
    body: String,
    is_patch: bool,
) -> Response {
    let incoming: Value = match serde_json::from_str(&body) {
        Ok(v) => v,
        Err(err) => return k8s_error(400, "BadRequest", format!("invalid JSON: {err}")),
    };
    let mut inner = store.lock().unwrap();
    let key = (
        api_prefix.clone(),
        ns.clone(),
        resource.clone(),
        name.clone(),
    );
    let Some(mut current) = inner.objects.get(&key).cloned() else {
        return k8s_error(404, "NotFound", format!("{resource} {name:?} not found"));
    };

    if let Some(new_status) = incoming.get("status") {
        if is_patch {
            let cur_status = current
                .as_object_mut()
                .unwrap()
                .entry("status")
                .or_insert_with(|| json!({}));
            apply_merge_patch(cur_status, new_status);
        } else {
            current
                .as_object_mut()
                .unwrap()
                .insert("status".to_string(), new_status.clone());
        }
    }

    let rv = inner.alloc_rv();
    let uid = inner.alloc_uid();
    normalize_stored_object(&mut current, &api_prefix, &resource, &ns, &name, &uid, &rv);
    inner.objects.insert(key, current.clone());
    (StatusCode::OK, Json(current)).into_response()
}

fn handle_delete(
    store: &Arc<Mutex<StoreInner>>,
    api_prefix: String,
    ns: String,
    resource: String,
    name: String,
) -> Response {
    let mut inner = store.lock().unwrap();
    let key = (
        api_prefix.clone(),
        ns.clone(),
        resource.clone(),
        name.clone(),
    );
    let Some(mut current) = inner.objects.get(&key).cloned() else {
        return k8s_error(404, "NotFound", format!("{resource} {name:?} not found"));
    };

    if has_non_empty_finalizers(&current) {
        if !has_deletion_timestamp(&current) {
            let ts = Utc::now().to_rfc3339_opts(k8s_openapi::chrono::SecondsFormat::Secs, true);
            if let Some(meta) = current
                .as_object_mut()
                .and_then(|o| o.get_mut("metadata"))
                .and_then(Value::as_object_mut)
            {
                meta.insert("deletionTimestamp".to_string(), Value::String(ts));
            }
        }
        let rv = inner.alloc_rv();
        let uid = inner.alloc_uid();
        normalize_stored_object(&mut current, &api_prefix, &resource, &ns, &name, &uid, &rv);
        inner.objects.insert(key, current.clone());
        return (StatusCode::OK, Json(current)).into_response();
    }

    inner.objects.remove(&key);
    (StatusCode::OK, Json(current)).into_response()
}

async fn core_list(
    State(store): State<Arc<Mutex<StoreInner>>>,
    Path((ns, resource)): Path<(String, String)>,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    handle_list(&store, "v1".to_string(), ns, resource, query)
}

async fn core_create(
    State(store): State<Arc<Mutex<StoreInner>>>,
    Path((ns, resource)): Path<(String, String)>,
    body: String,
) -> Response {
    handle_create(&store, "v1".to_string(), ns, resource, body)
}

async fn core_get(
    State(store): State<Arc<Mutex<StoreInner>>>,
    Path((ns, resource, name)): Path<(String, String, String)>,
) -> Response {
    handle_get(&store, "v1".to_string(), ns, resource, name)
}

async fn core_replace(
    State(store): State<Arc<Mutex<StoreInner>>>,
    Path((ns, resource, name)): Path<(String, String, String)>,
    body: String,
) -> Response {
    handle_replace(&store, "v1".to_string(), ns, resource, name, body)
}

async fn core_patch(
    State(store): State<Arc<Mutex<StoreInner>>>,
    Path((ns, resource, name)): Path<(String, String, String)>,
    body: String,
) -> Response {
    handle_patch(&store, "v1".to_string(), ns, resource, name, body)
}

async fn core_replace_status(
    State(store): State<Arc<Mutex<StoreInner>>>,
    Path((ns, resource, name)): Path<(String, String, String)>,
    body: String,
) -> Response {
    handle_status_update(&store, "v1".to_string(), ns, resource, name, body, false)
}

async fn core_patch_status(
    State(store): State<Arc<Mutex<StoreInner>>>,
    Path((ns, resource, name)): Path<(String, String, String)>,
    body: String,
) -> Response {
    handle_status_update(&store, "v1".to_string(), ns, resource, name, body, true)
}

async fn core_delete(
    State(store): State<Arc<Mutex<StoreInner>>>,
    Path((ns, resource, name)): Path<(String, String, String)>,
) -> Response {
    handle_delete(&store, "v1".to_string(), ns, resource, name)
}

async fn group_list(
    State(store): State<Arc<Mutex<StoreInner>>>,
    Path((group, version, ns, resource)): Path<(String, String, String, String)>,
    Query(query): Query<HashMap<String, String>>,
) -> Response {
    handle_list(&store, format!("{group}/{version}"), ns, resource, query)
}

async fn group_create(
    State(store): State<Arc<Mutex<StoreInner>>>,
    Path((group, version, ns, resource)): Path<(String, String, String, String)>,
    body: String,
) -> Response {
    handle_create(&store, format!("{group}/{version}"), ns, resource, body)
}

async fn group_get(
    State(store): State<Arc<Mutex<StoreInner>>>,
    Path((group, version, ns, resource, name)): Path<(String, String, String, String, String)>,
) -> Response {
    handle_get(&store, format!("{group}/{version}"), ns, resource, name)
}

async fn group_replace(
    State(store): State<Arc<Mutex<StoreInner>>>,
    Path((group, version, ns, resource, name)): Path<(String, String, String, String, String)>,
    body: String,
) -> Response {
    handle_replace(
        &store,
        format!("{group}/{version}"),
        ns,
        resource,
        name,
        body,
    )
}

async fn group_patch(
    State(store): State<Arc<Mutex<StoreInner>>>,
    Path((group, version, ns, resource, name)): Path<(String, String, String, String, String)>,
    body: String,
) -> Response {
    handle_patch(
        &store,
        format!("{group}/{version}"),
        ns,
        resource,
        name,
        body,
    )
}

async fn group_replace_status(
    State(store): State<Arc<Mutex<StoreInner>>>,
    Path((group, version, ns, resource, name)): Path<(String, String, String, String, String)>,
    body: String,
) -> Response {
    handle_status_update(
        &store,
        format!("{group}/{version}"),
        ns,
        resource,
        name,
        body,
        false,
    )
}

async fn group_patch_status(
    State(store): State<Arc<Mutex<StoreInner>>>,
    Path((group, version, ns, resource, name)): Path<(String, String, String, String, String)>,
    body: String,
) -> Response {
    handle_status_update(
        &store,
        format!("{group}/{version}"),
        ns,
        resource,
        name,
        body,
        true,
    )
}

async fn group_delete(
    State(store): State<Arc<Mutex<StoreInner>>>,
    Path((group, version, ns, resource, name)): Path<(String, String, String, String, String)>,
) -> Response {
    handle_delete(&store, format!("{group}/{version}"), ns, resource, name)
}
