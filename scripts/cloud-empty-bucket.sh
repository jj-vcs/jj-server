#!/usr/bin/env bash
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

# Deletes every object in the Cloud Storage bucket $1, for the cloud workflow
# (.github/workflows/cloud.yml), whose blob tests need an empty bucket. A bucket
# that is already empty is fine.
#
#   scripts/cloud-empty-bucket.sh BUCKET
set -euo pipefail

if [[ $# != 1 || -z ${1#gs://} || ${1#gs://} == */* ]]; then
  echo "usage: $0 BUCKET (a bucket name, no path)" >&2
  exit 2
fi
bucket=${1#gs://}
# Deleting fails on a URL that matches nothing, so list first. Only "matched no
# objects" means empty: a refused read or a missing bucket fails the script.
if ! out=$(gcloud storage ls "gs://$bucket/**" 2>&1); then
  if [[ $out == *"matched no objects"* ]]; then
    echo "gs://$bucket is empty."
    exit 0
  fi
  echo "$out" >&2
  exit 1
fi
gcloud storage rm --quiet "gs://$bucket/**"
