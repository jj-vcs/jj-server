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

# Build from the repository root so ../proto/jjserver-proto resolves cleanly:
#   docker build -f operator/deploy/Dockerfile -t jj-server-operator .
FROM rust:1-bookworm AS builder

RUN apt-get update && apt-get install -y --no-install-recommends \
    musl-tools protobuf-compiler libprotobuf-dev ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && rustup target add x86_64-unknown-linux-musl

WORKDIR /src
COPY proto/ ./proto/
COPY operator/ ./operator/

WORKDIR /src/operator
ENV CC_x86_64_unknown_linux_musl=musl-gcc
RUN cargo build --release --locked --target x86_64-unknown-linux-musl --bin manager --bin jjserver-seed \
    && (! readelf -l /src/operator/target/x86_64-unknown-linux-musl/release/manager | grep -q INTERP) \
    && (! readelf -l /src/operator/target/x86_64-unknown-linux-musl/release/jjserver-seed | grep -q INTERP)

FROM gcr.io/distroless/static-debian12:nonroot
WORKDIR /
COPY --from=builder /src/operator/target/x86_64-unknown-linux-musl/release/manager /manager
COPY --from=builder /src/operator/target/x86_64-unknown-linux-musl/release/jjserver-seed /jjserver-seed
USER 65532:65532
ENTRYPOINT ["/manager"]
