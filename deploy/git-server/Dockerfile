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

# Build context: deploy/git-server/
#   docker build -f deploy/git-server/Dockerfile -t git-server deploy/git-server
#   tests/lib/cluster_image_build.sh deploy/git-server Dockerfile \
#     us-central1-docker.pkg.dev/my-gcp-project/jj-server/git-server:v0.1.0
FROM golang:1.26-bookworm AS builder

WORKDIR /src
COPY go.mod ./
COPY pkg/ ./pkg/
COPY cmd/ ./cmd/

RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 \
    go build -trimpath -ldflags="-s -w" -o /out/git-server ./cmd/git-server

FROM debian:bookworm-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends git ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --system --gid 10001 gitserver \
    && useradd --system --uid 10001 --gid 10001 --home-dir /tmp --no-create-home gitserver \
    && mkdir -p /var/lib/git \
    && chown 10001:10001 /var/lib/git

COPY --from=builder /out/git-server /usr/local/bin/git-server

ENV GIT_PROJECT_ROOT=/var/lib/git \
    GIT_HTTP_EXPORT_ALL=1 \
    GIT_SERVER_LISTEN=:8080 \
    HOME=/tmp \
    TMPDIR=/tmp

USER 10001:10001
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/git-server"]
