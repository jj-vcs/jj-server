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

# Build from the repository root so ../proto/jjserver-proto resolves cleanly.
FROM rust:1-bookworm AS builder

RUN apt-get update && apt-get install -y --no-install-recommends \
    musl-tools protobuf-compiler libprotobuf-dev ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && rustup target add x86_64-unknown-linux-musl

WORKDIR /src
COPY proto/ ./proto/
COPY jj-meta/ ./jj-meta/

WORKDIR /src/jj-meta
ENV CC_x86_64_unknown_linux_musl=musl-gcc
RUN cargo build --release --locked --target x86_64-unknown-linux-musl --bin jj-meta \
    && (! readelf -l /src/jj-meta/target/x86_64-unknown-linux-musl/release/jj-meta | grep -q INTERP)

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=builder /src/jj-meta/target/x86_64-unknown-linux-musl/release/jj-meta /jj-meta
USER 65532:65532
EXPOSE 50053 8080
ENTRYPOINT ["/jj-meta"]
