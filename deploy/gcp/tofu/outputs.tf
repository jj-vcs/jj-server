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

output "server_image" {
  description = "The image the VM runs (empty before the first build)."
  value       = var.image
}

output "vm_name" {
  value = "${local.p}-server"
}

output "platform" {
  description = "Where the server runs: vm or gke. up.sh and down.sh read it back."
  value       = var.platform
}

output "region" {
  value = var.region
}

output "zone" {
  value = var.zone
}

output "spanner_instance" {
  value = google_spanner_instance.cc.name
}

output "spanner_database" {
  value = google_spanner_database.cc.name
}

output "blob_bucket" {
  value = "gs://${google_storage_bucket.blobs.name}"
}

output "build_bucket" {
  value = "gs://${google_storage_bucket.build.name}"
}

output "image_repository" {
  description = "Artifact Registry path for server images."
  value       = "${var.region}-docker.pkg.dev/${var.project}/${google_artifact_registry_repository.images.repository_id}"
}

output "build_service_account" {
  value = google_service_account.build.email
}

output "auth_token_secret" {
  value = google_secret_manager_secret.auth_token.secret_id
}

output "tunnel_command" {
  description = "Forwards 127.0.0.1:8080 to the server through IAP (platform vm; empty on gke)."
  value       = local.vm ? "gcloud compute start-iap-tunnel ${local.p}-server 8080 --local-host-port=127.0.0.1:8080 --zone=${var.zone} --project=${var.project}" : ""
}

output "spanner_database_uri" {
  value = "projects/${var.project}/instances/${google_spanner_instance.cc.name}/databases/${google_spanner_database.cc.name}"
}

output "server_service_account" {
  value = google_service_account.server.email
}

output "cluster_name" {
  description = "The GKE cluster (platform gke), or empty."
  value       = local.gke ? google_container_cluster.cc[0].name : ""
}

output "k8s_namespace" {
  value = local.k8s_namespace
}

output "k8s_service_account" {
  value = local.k8s_service_account
}

output "kube_credentials_command" {
  description = "Points kubectl at the GKE cluster (platform gke)."
  value       = local.gke ? "gcloud container clusters get-credentials ${local.p} --region=${var.region} --project=${var.project}" : ""
}

output "port_forward_command" {
  description = "Forwards 127.0.0.1:8080 to the server on GKE (platform gke)."
  value       = local.gke ? "kubectl --context=gke_${var.project}_${var.region}_${local.p} --namespace=${local.k8s_namespace} port-forward service/jj-server 8080:8080" : ""
}

output "token_command" {
  description = "Prints the bearer token for JJ_SERVER_CLIENT_AUTH_TOKEN."
  value       = "gcloud secrets versions access latest --secret=${google_secret_manager_secret.auth_token.secret_id} --project=${var.project}"
}

output "clients" {
  description = "The client VMs (client_count): name => internal IP and the SSH command through IAP."
  value = {
    for vm in google_compute_instance.client : vm.name => {
      internal_ip = vm.network_interface[0].network_ip
      ssh_command = "gcloud compute ssh ${vm.name} --tunnel-through-iap --zone=${vm.zone} --project=${var.project}"
    }
  }
}

output "client_server_url" {
  description = "The server URL the client VMs use (JJ_SERVER_URL), or empty without client VMs."
  value       = var.client_count > 0 ? "http://${local.client_server_host}:8080" : ""
}

output "server_internal_ip" {
  description = "GKE with client VMs: the internal load balancer's reserved address, or empty."
  value       = try(google_compute_address.server_internal[0].address, "")
}

output "otel_internal_ip" {
  description = "GKE with client VMs: the OpenTelemetry Collector's internal load balancer's reserved address, or empty."
  value       = try(google_compute_address.otel_internal[0].address, "")
}

output "client_ip_range" {
  description = "The client VMs' subnet, the only source the GKE internal load balancer admits, or empty."
  value       = try(google_compute_subnetwork.client[0].ip_cidr_range, "")
}

output "grafana_service_account" {
  description = "The account Grafana's pod acts as through Workload Identity (platform gke), or empty."
  value       = local.gke ? google_service_account.grafana[0].email : ""
}

output "grafana_admin_secret" {
  description = "The Secret Manager secret with Grafana's admin password (platform gke), or empty."
  value       = local.gke ? google_secret_manager_secret.grafana_admin[0].secret_id : ""
}

output "otel_collector_service_account" {
  description = "The account the OpenTelemetry Collector's pod acts as through Workload Identity (platform gke), or empty."
  value       = local.gke ? google_service_account.otel_collector[0].email : ""
}

output "traces_url" {
  description = "Cloud Trace in the console, where the collector writes the spans (platform gke)."
  value       = local.gke ? "https://console.cloud.google.com/traces/list?project=${var.project}" : ""
}

output "docker_hub_repository" {
  description = "Docker Hub through Artifact Registry, where the nodes pull Grafana and the OpenTelemetry Collector from (platform gke), or empty."
  value       = local.gke ? "${var.region}-docker.pkg.dev/${var.project}/${google_artifact_registry_repository.docker_hub[0].repository_id}" : ""
}

output "grafana_port_forward_command" {
  description = "Forwards 127.0.0.1:3000 to Grafana on GKE (platform gke)."
  value       = local.gke ? "kubectl --context=gke_${var.project}_${var.region}_${local.p} --namespace=${local.k8s_namespace} port-forward service/grafana 3000:3000" : ""
}

output "grafana_password_command" {
  description = "Prints the password of Grafana's admin user (platform gke)."
  value       = local.gke ? "gcloud secrets versions access latest --secret=${google_secret_manager_secret.grafana_admin[0].secret_id} --project=${var.project}" : ""
}
