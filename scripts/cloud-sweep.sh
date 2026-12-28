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

# Drops the cloud workflow's databases (ci-*) that a killed run left behind:
# those created more than $3 hours ago in Spanner instance $2 of project $1.
# A run takes well under an hour, so an older ci-* database belongs to no
# running test. Other databases in the instance are never touched.
#
#   scripts/cloud-sweep.sh PROJECT INSTANCE HOURS
set -euo pipefail

if [[ $# != 3 || ! $3 =~ ^[0-9]+$ ]]; then
  echo "usage: $0 PROJECT INSTANCE HOURS" >&2
  exit 2
fi
project=$1 instance=$2 hours=$3

# Only NOT_FOUND means off: a refused or failed read fails the sweep.
if ! out=$(gcloud spanner instances describe "$instance" --project "$project" --format='value(name)' 2>&1); then
  if [[ $out == *NOT_FOUND* ]]; then
    echo "::notice::the Spanner instance $instance is off: nothing to sweep"
    exit 0
  fi
  echo "$out" >&2
  exit 1
fi
# Listed first, so that a failed list stops the script (set -e).
databases=$(gcloud spanner databases list --instance "$instance" --project "$project" \
  --format='value(name,createTime)')
cutoff=$(date -u -d "$hours hours ago" +%s)
status=0
dropped=0
while read -r name created; do
  [[ -n $name ]] || continue
  database=${name##*/}
  [[ $database == ci-* ]] || continue
  (($(date -u -d "$created" +%s) < cutoff)) || continue
  echo "Dropping $database, created $created"
  if gcloud spanner databases delete "$database" --instance "$instance" --project "$project" --quiet; then
    dropped=$((dropped + 1))
  else
    status=1
  fi
done <<<"$databases"
echo "Dropped $dropped database(s)."
exit "$status"
