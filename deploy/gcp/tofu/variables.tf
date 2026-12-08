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

variable "project" {
  description = "Google Cloud project ID. Billing must be enabled."
  type        = string
}

variable "region" {
  description = "Region for the network, Spanner instance, buckets and image repository."
  type        = string
  default     = "europe-west3"
}

variable "platform" {
  description = "Where the server runs: \"vm\" (one Compute Engine VM) or \"gke\" (a GKE Autopilot cluster). up.sh keeps the platform of an existing setup."
  type        = string
  default     = "vm"

  validation {
    condition     = contains(["vm", "gke"], var.platform)
    error_message = "platform: \"vm\" or \"gke\"."
  }
}

variable "zone" {
  description = "Zone of the server VM and the client VMs, in the region. up.sh picks one that exists and keeps it."
  type        = string
  default     = ""
}

variable "name_prefix" {
  description = "Prefix for every resource name, so several setups can share a project."
  type        = string
  default     = "jj-gcp"

  validation {
    condition     = can(regex("^[a-z][a-z0-9-]{0,19}[a-z0-9]$", var.name_prefix))
    error_message = "name_prefix: 2 to 21 characters, lowercase letters, digits and dashes, starting with a letter and not ending with a dash."
  }

  # cargo xtask up gce names its image repository jj-server; this setup would share and delete it.
  validation {
    condition     = var.name_prefix != "jj-server"
    error_message = "name_prefix: jj-server is the image repository of cargo xtask up gce; choose another prefix."
  }
}

variable "image" {
  description = "Server image in this setup's Artifact Registry repository, pinned by digest. Empty: no VM."
  type        = string
  default     = ""
}

variable "machine_type" {
  description = "Machine type of the server VM."
  type        = string
  default     = "e2-standard-2"
}

variable "server_running" {
  description = "false stops the VM (its disk stays, only the disk is billed)."
  type        = bool
  default     = true
}

variable "protect_data" {
  description = "Protects the Spanner database, its backups and the blob bucket from deletion. down.sh sets false before it deletes."
  type        = bool
  default     = true
}

variable "token_readers" {
  description = "Members that may read the bearer token, such as \"user:you@example.com\". up.sh keeps the existing ones and adds the account that runs it."
  type        = list(string)
  default     = []
}

variable "client_count" {
  description = "Client VMs in the server's VPC, on either platform: <prefix>-client-a, -b, ... 0 creates none. up.sh keeps the number of an existing setup."
  type        = number
  default     = 0

  validation {
    condition     = var.client_count >= 0 && var.client_count <= 26 && floor(var.client_count) == var.client_count
    error_message = "client_count: a whole number from 0 to 26."
  }
}

variable "client_machine_type" {
  description = "Machine type of the client VMs."
  type        = string
  default     = "e2-standard-2"
}

variable "client_disk_size_gb" {
  description = "Boot disk size of each client VM, in GB."
  type        = number
  default     = 30
}
