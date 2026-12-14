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

# GKE Autopilot (platform "gke"): a regional cluster with private nodes. OpenTofu creates the
# cluster and its Google Cloud accounts and grants; up.sh applies the Kubernetes objects
# (k8s.yaml.tmpl) with kubectl, so creating the cluster never waits on a Kubernetes provider.
#
# Accounts, none with keys:
#   node:   the nodes; GKE's default node permissions, and pulling from this setup's repository
#   server: the server pods act as it through Workload Identity (Spanner, Cloud Storage, and
#           the token, which GKE's Secret Manager add-on reads as this account to mount it)
#
# Trade-offs: the control plane has a public endpoint (no authorized networks), which IAM and
# Kubernetes RBAC still guard, so kubectl works from anywhere without a bastion. Workload
# Identity names the pods' account by project, namespace and name, so a pod in another cluster
# of this project with the same namespace and Kubernetes service account would also act as the
# server; keep one cluster per prefix in a project you control.

locals {
  k8s_namespace       = local.p
  k8s_service_account = "jj-server"
  # The Workload Identity name of the server pods' Kubernetes service account.
  k8s_principal = "${var.project}.svc.id.goog[${local.k8s_namespace}/${local.k8s_service_account}]"
}

resource "google_service_account" "node" {
  count        = local.gke ? 1 : 0
  account_id   = "${local.p}-node"
  display_name = "jj-server GKE nodes (${local.p})"
  depends_on   = [google_project_service.this]
}

resource "google_project_iam_member" "node_default" {
  count   = local.gke ? 1 : 0
  project = var.project
  role    = "roles/container.defaultNodeServiceAccount"
  member  = google_service_account.node[0].member
}

# The kubelet pulls images as the node account, not as the pod's account.
resource "google_artifact_registry_repository_iam_member" "node_pull" {
  count      = local.gke ? 1 : 0
  repository = google_artifact_registry_repository.images.name
  location   = var.region
  role       = "roles/artifactregistry.reader"
  member     = google_service_account.node[0].member
}

resource "google_container_cluster" "cc" {
  count            = local.gke ? 1 : 0
  name             = local.p
  location         = var.region
  enable_autopilot = true
  resource_labels  = local.labels

  network    = google_compute_network.cc.id
  subnetwork = google_compute_subnetwork.cc.id

  ip_allocation_policy {
    cluster_secondary_range_name  = "${local.p}-pods"
    services_secondary_range_name = "${local.p}-services"
  }

  # Nodes have no public IP and reach Google APIs through Private Google Access. The control
  # plane keeps its public endpoint, so kubectl works from a workstation without a VPN.
  private_cluster_config {
    enable_private_nodes    = true
    enable_private_endpoint = false
    master_ipv4_cidr_block  = "172.16.0.0/28"
  }

  cluster_autoscaling {
    auto_provisioning_defaults {
      service_account = google_service_account.node[0].email
      oauth_scopes    = ["https://www.googleapis.com/auth/cloud-platform"]
    }
  }

  # GKE's Secret Manager add-on (driver secrets-store-gke.csi.k8s.io) mounts the token into the
  # pods, so it is never in Kubernetes or in the OpenTofu state.
  secret_manager_config {
    enabled = true
  }

  # All data is in Spanner and Cloud Storage, which protect_data guards; the cluster itself
  # holds nothing that down.sh should keep.
  deletion_protection = false

  # The internal load balancers' addresses (clients.tf): a destroy releases them only after the
  # cluster is gone. down.sh deletes the load balancers' Services before that.
  depends_on = [
    google_project_service.this,
    google_project_iam_member.node_default,
    google_artifact_registry_repository_iam_member.node_pull,
    google_compute_address.server_internal,
    google_compute_address.otel_internal,
  ]
}

# The server pods act as the server account. The cluster creates the project's Workload Identity
# pool, so the grant waits for it.
resource "google_service_account_iam_member" "server_workload_identity" {
  count              = local.gke ? 1 : 0
  service_account_id = google_service_account.server.name
  role               = "roles/iam.workloadIdentityUser"
  member             = "serviceAccount:${local.k8s_principal}"
  depends_on         = [google_container_cluster.cc]
}
