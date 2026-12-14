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

# Optional client VMs in the server's VPC, for running jj clients inside it: <prefix>-client-a,
# -b, ... With client_count = 0 (the default) none of this exists. Each client has no public IP
# and is reached by SSH through IAP. It sits in a subnet of its own in the server's VPC, talks to
# the server's gRPC port, reads the bearer token from Secret Manager as its own service account,
# and installs its packages through Cloud NAT, which serves the client subnet only. Its startup
# script (client-startup.sh.tftpl) prepares the VM; the jj binaries are copied onto it by hand.
#
# Where the clients reach the server:
#   vm:  the server VM's internal DNS name, port 8080, through the firewall rule below.
#   gke: an internal passthrough Network Load Balancer on a reserved address in the cluster's
#        subnet. up.sh creates it as a second Kubernetes Service (k8s.yaml.tmpl) that admits the
#        client subnet only; GKE creates that Service's firewall rules itself. A second one, on
#        another address, takes their spans to the OpenTelemetry Collector (OTLP/HTTP, 4318).

locals {
  clients = var.client_count > 0 ? 1 : 0
  # What the clients put in JJ_SERVER_URL: the server VM's internal DNS name, or on GKE the
  # internal load balancer's address.
  client_server_host = (local.gke
    ? try(google_compute_address.server_internal[0].address, "")
    : "${local.p}-server.${var.zone}.c.${var.project}.internal"
  )
  # Where the clients send spans: on GKE, the collector's internal load balancer; on a VM there
  # is no collector, and the clients export nothing.
  client_otel_host = local.gke ? try(google_compute_address.otel_internal[0].address, "") : ""
}

resource "google_service_account" "client" {
  count = local.clients

  account_id   = "${local.p}-client"
  display_name = "jj-server client VMs (${local.p})"
  depends_on   = [google_project_service.this]
}

resource "google_secret_manager_secret_iam_member" "client_token" {
  count = local.clients

  secret_id = google_secret_manager_secret.auth_token.id
  role      = "roles/secretmanager.secretAccessor"
  member    = google_service_account.client[0].member
}

resource "google_project_iam_member" "client_log_writer" {
  count = local.clients

  project = var.project
  role    = "roles/logging.logWriter"
  member  = google_service_account.client[0].member
}

# VM: the clients may reach the server's gRPC port, and nothing else on it. Both ends are matched
# by service account, which only someone allowed to act as that account can attach to a VM. On
# GKE, GKE creates the internal load balancer's rules from the Service (see below).
resource "google_compute_firewall" "client_to_server" {
  count = local.vm ? local.clients : 0

  name                    = "${local.p}-allow-client-grpc"
  network                 = google_compute_network.cc.id
  direction               = "INGRESS"
  source_service_accounts = [google_service_account.client[0].email]
  target_service_accounts = [google_service_account.server.email]

  allow {
    protocol = "tcp"
    ports    = ["8080"]
  }
}

# SSH to the clients through IAP, as for the server (network.tf).
resource "google_compute_firewall" "iap_clients" {
  count = local.clients

  name                    = "${local.p}-allow-iap-client"
  network                 = google_compute_network.cc.id
  direction               = "INGRESS"
  source_ranges           = ["35.235.240.0/20"]
  target_service_accounts = [google_service_account.client[0].email]

  allow {
    protocol = "tcp"
    ports    = ["22"]
  }
}

# The clients' own subnet, so that Cloud NAT below serves them and not the server's subnet: the
# server VM keeps having no internet access.
resource "google_compute_subnetwork" "client" {
  count = local.clients

  name                     = "${local.p}-client-subnet"
  network                  = google_compute_network.cc.id
  region                   = var.region
  ip_cidr_range            = "10.20.1.0/24"
  private_ip_google_access = true
}

# GKE: the internal load balancer's address, reserved so that it stays the same while the
# Kubernetes Service is deleted and created again, and so that OpenTofu can write it into the
# clients' startup script. GKE requires an address in the primary range of the cluster's subnet.
# The Service names it in spec.loadBalancerIP, which every GKE version supports (the
# networking.gke.io/load-balancer-ip-addresses annotation needs GKE subsetting). The address
# is released only while no load balancer uses it: up.sh --clients 0 and down.sh delete the
# Service first, and since the cluster depends on the address (gke.tf), a destroy releases it
# only after the cluster is gone.
resource "google_compute_address" "server_internal" {
  count = local.gke ? local.clients : 0

  name         = "${local.p}-server-internal"
  region       = var.region
  subnetwork   = google_compute_subnetwork.cc.id
  address_type = "INTERNAL"
  purpose      = "GCE_ENDPOINT"
  labels       = local.labels
  description  = "jj-server internal load balancer for the client VMs (${local.p})"
}

# The same for the OpenTelemetry Collector's internal load balancer, which takes the clients'
# spans (k8s.yaml.tmpl).
resource "google_compute_address" "otel_internal" {
  count = local.gke ? local.clients : 0

  name         = "${local.p}-otel-internal"
  region       = var.region
  subnetwork   = google_compute_subnetwork.cc.id
  address_type = "INTERNAL"
  purpose      = "GCE_ENDPOINT"
  labels       = local.labels
  description  = "OpenTelemetry Collector internal load balancer for the client VMs (${local.p})"
}

# Outbound internet for apt, for the client subnet only: Private Google Access covers Google
# APIs only. Nothing inbound is opened.
resource "google_compute_router" "nat" {
  count = local.clients

  name    = "${local.p}-router"
  network = google_compute_network.cc.id
  region  = var.region
}

resource "google_compute_router_nat" "nat" {
  count = local.clients

  name                               = "${local.p}-nat"
  router                             = google_compute_router.nat[0].name
  region                             = var.region
  nat_ip_allocate_option             = "AUTO_ONLY"
  source_subnetwork_ip_ranges_to_nat = "LIST_OF_SUBNETWORKS"

  subnetwork {
    name                    = google_compute_subnetwork.client[0].id
    source_ip_ranges_to_nat = ["PRIMARY_IP_RANGE"]
  }
}

# The startup script goes in the metadata key, not metadata_startup_script, so a change to it
# applies at the next boot instead of replacing the VM and the binaries copied onto it.
resource "google_compute_instance" "client" {
  count = var.client_count

  name                      = "${local.p}-client-${substr("abcdefghijklmnopqrstuvwxyz", count.index, 1)}"
  machine_type              = var.client_machine_type
  zone                      = var.zone
  labels                    = local.labels
  desired_status            = var.server_running ? "RUNNING" : "TERMINATED"
  allow_stopping_for_update = true

  boot_disk {
    initialize_params {
      image = "ubuntu-os-cloud/ubuntu-2404-lts-amd64"
      size  = var.client_disk_size_gb
      type  = "pd-balanced"
    }
  }

  network_interface {
    subnetwork = google_compute_subnetwork.client[0].id
  }

  service_account {
    email  = google_service_account.client[0].email
    scopes = ["cloud-platform"]
  }

  shielded_instance_config {
    enable_secure_boot = true
  }

  metadata = {
    enable-oslogin = "TRUE"
    startup-script = templatefile("${path.module}/client-startup.sh.tftpl", {
      project      = var.project
      token_secret = google_secret_manager_secret.auth_token.secret_id
      server_host  = local.client_server_host
      otel_host    = local.client_otel_host
    })
  }

  lifecycle {
    # A newer Ubuntu image must not replace a client.
    ignore_changes = [boot_disk[0].initialize_params[0].image]

    precondition {
      condition     = var.zone != ""
      error_message = "client VMs need a zone (up.sh sets it)."
    }
  }

  depends_on = [
    google_secret_manager_secret_iam_member.client_token,
    google_compute_router_nat.nat,
  ]
}
