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

# Build context: repository root
#   docker build -f demo-harness/max_parallel_bench/Dockerfile -t max-parallel-bench .
FROM golang:1.26-bookworm AS builder

WORKDIR /src
COPY proto/ ./proto/
COPY demo-harness/max_parallel_bench/ ./demo-harness/max_parallel_bench/
COPY tools/git-sync/ ./tools/git-sync/

WORKDIR /src/demo-harness/max_parallel_bench
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 \
    go build -trimpath -ldflags="-s -w" -o /out/max-parallel-bench ./cmd/max_parallel_bench

WORKDIR /src/tools/git-sync
RUN go mod download && \
    CGO_ENABLED=0 GOOS=linux GOARCH=amd64 \
    go build -trimpath -ldflags="-s -w" -o /out/git-sync ./cmd/git-sync

FROM debian:bookworm-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
       ca-certificates \
       curl \
       git \
       jq \
       postgresql-client \
    && rm -rf /var/lib/apt/lists/*

COPY --from=builder /out/max-parallel-bench /usr/local/bin/max-parallel-bench
COPY --from=builder /out/git-sync /usr/local/bin/git-sync

ENV HOME=/tmp \
    TMPDIR=/tmp

USER 65532:65532
ENTRYPOINT ["/usr/local/bin/max-parallel-bench"]
