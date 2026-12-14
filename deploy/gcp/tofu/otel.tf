# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# The OpenTelemetry Collector on GKE (platform "gke"); up.sh applies its Kubernetes objects
# (k8s.yaml.tmpl). It takes the spans the server, and the client VMs if there are any, send over
# OTLP/HTTP and writes them to Cloud Trace, as the PREFIX-otel account below through Workload
# Identity, so it holds no Google credential.
#
#   PREFIX-otel: writes traces to Cloud Trace (per project)

locals {
  otel_k8s_service_account = "otel-collector"
  otel_k8s_principal       = "${var.project}.svc.id.goog[${local.k8s_namespace}/${local.otel_k8s_service_account}]"
}

resource "google_service_account" "otel_collector" {
  count        = local.gke ? 1 : 0
  account_id   = "${local.p}-otel"
  display_name = "jj-server OpenTelemetry Collector (${local.p})"
  depends_on   = [google_project_service.this]
}

resource "google_project_iam_member" "otel_collector_trace_agent" {
  count   = local.gke ? 1 : 0
  project = var.project
  role    = "roles/cloudtrace.agent"
  member  = google_service_account.otel_collector[0].member
}

resource "google_service_account_iam_member" "otel_collector_workload_identity" {
  count              = local.gke ? 1 : 0
  service_account_id = google_service_account.otel_collector[0].name
  role               = "roles/iam.workloadIdentityUser"
  member             = "serviceAccount:${local.otel_k8s_principal}"
  depends_on         = [google_container_cluster.cc]
}
