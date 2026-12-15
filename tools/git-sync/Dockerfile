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

# Build context: tools/git-sync/
#   docker build -f tools/git-sync/Dockerfile -t git-sync tools/git-sync
#   tests/lib/cluster_image_build.sh tools/git-sync Dockerfile \
#     us-central1-docker.pkg.dev/my-gcp-project/jj-server/git-sync:v0.1.0
FROM golang:1.26-bookworm AS builder

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download

COPY cmd/ ./cmd/
COPY internal/ ./internal/

RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 \
    go build -trimpath -ldflags="-s -w" -o /out/git-sync ./cmd/git-sync

FROM debian:bookworm-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends git ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --system --gid 10001 gitsync \
    && useradd --system --uid 10001 --gid 10001 --home-dir /tmp --no-create-home gitsync

COPY --from=builder /out/git-sync /usr/local/bin/git-sync

ENV HOME=/tmp \
    TMPDIR=/tmp

USER 10001:10001
ENTRYPOINT ["/usr/local/bin/git-sync"]
