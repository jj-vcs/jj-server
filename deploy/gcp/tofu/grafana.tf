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

# Grafana on GKE (platform "gke"), with the jj-server dashboard; up.sh applies its Kubernetes
# objects (k8s.yaml.tmpl). Grafana queries Managed Service for Prometheus through Google's
# Prometheus frontend proxy, a second container in its pod, which signs each query as the
# grafana account below through Workload Identity. So Grafana holds no Google credential, and
# nothing has to refresh one in it.
#
#   grafana: reads the project's metrics (Managed Service for Prometheus keeps them in Cloud
#            Monitoring, per project) and the Grafana admin password
#
# The members in token_readers may read the admin password, like the bearer token.

locals {
  grafana_k8s_service_account = "grafana"
  grafana_k8s_principal       = "${var.project}.svc.id.goog[${local.k8s_namespace}/${local.grafana_k8s_service_account}]"
}

resource "google_service_account" "grafana" {
  count        = local.gke ? 1 : 0
  account_id   = "${local.p}-grafana"
  display_name = "jj-server Grafana (${local.p})"
  depends_on   = [google_project_service.this]
}

# Cloud Monitoring grants reading per project, not per metric or namespace: Grafana sees every
# metric of the project, also those of other setups.
resource "google_project_iam_member" "grafana_monitoring_viewer" {
  count   = local.gke ? 1 : 0
  project = var.project
  role    = "roles/monitoring.viewer"
  member  = google_service_account.grafana[0].member
}

resource "google_service_account_iam_member" "grafana_workload_identity" {
  count              = local.gke ? 1 : 0
  service_account_id = google_service_account.grafana[0].name
  role               = "roles/iam.workloadIdentityUser"
  member             = "serviceAccount:${local.grafana_k8s_principal}"
  depends_on         = [google_container_cluster.cc]
}

# The password of Grafana's admin user. As with the bearer token, OpenTofu creates the secret
# only and up.sh adds the password, and GKE's Secret Manager add-on mounts it into the pod.
resource "google_secret_manager_secret" "grafana_admin" {
  count      = local.gke ? 1 : 0
  secret_id  = "${local.p}-grafana-admin"
  labels     = local.labels
  depends_on = [google_project_service.this]

  replication {
    auto {}
  }
}

resource "google_secret_manager_secret_iam_member" "grafana_admin" {
  count     = local.gke ? 1 : 0
  secret_id = google_secret_manager_secret.grafana_admin[0].id
  role      = "roles/secretmanager.secretAccessor"
  member    = google_service_account.grafana[0].member
}

resource "google_secret_manager_secret_iam_member" "grafana_admin_readers" {
  for_each = local.gke ? toset(var.token_readers) : toset([])

  secret_id = google_secret_manager_secret.grafana_admin[0].id
  role      = "roles/secretmanager.secretAccessor"
  member    = each.value
}

# The nodes have no route to the internet, only to Google APIs. This repository fetches Grafana
# from Docker Hub on the nodes' behalf and keeps a copy of each image it fetched.
resource "google_artifact_registry_repository" "docker_hub" {
  count         = local.gke ? 1 : 0
  repository_id = "${local.p}-docker-hub"
  location      = var.region
  format        = "DOCKER"
  mode          = "REMOTE_REPOSITORY"
  description   = "Docker Hub images for jj-server's Grafana (${local.p})"
  labels        = local.labels
  depends_on    = [google_project_service.this]

  remote_repository_config {
    description = "Docker Hub"
    docker_repository {
      public_repository = "DOCKER_HUB"
    }
  }
}

resource "google_artifact_registry_repository_iam_member" "node_pull_docker_hub" {
  count      = local.gke ? 1 : 0
  repository = google_artifact_registry_repository.docker_hub[0].name
  location   = var.region
  role       = "roles/artifactregistry.reader"
  member     = google_service_account.node[0].member
}
