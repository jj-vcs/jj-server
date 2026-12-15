# syntax=docker/dockerfile:1
#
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

FROM rust:1-bookworm AS builder

RUN apt-get update && apt-get install -y --no-install-recommends \
    protobuf-compiler libprotobuf-dev pkg-config libssl-dev ca-certificates \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /src
COPY proto/ ./proto/
COPY jj-server/ ./jj-server/
COPY jj-cache/ ./jj-cache/

WORKDIR /src/jj-cache
RUN cargo build --release --locked --bin jj-cache

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 65532 --no-create-home jjserver

COPY --from=builder /src/jj-cache/target/release/jj-cache /usr/local/bin/jj-cache
USER 65532:65532
EXPOSE 50062
ENTRYPOINT ["/usr/local/bin/jj-cache"]
