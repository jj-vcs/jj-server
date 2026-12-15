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

FROM golang:1.24-bookworm AS build

WORKDIR /src
COPY go.mod ./
COPY cmd ./cmd
COPY pkg ./pkg
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 \
    go build -trimpath -ldflags="-s -w" -o /out/bazel-buildd ./cmd/bazel-buildd && \
    CGO_ENABLED=0 GOOS=linux GOARCH=amd64 \
    go build -trimpath -ldflags="-s -w" -o /out/jj-server-rbe-cred-helper ./cmd/jj-server-rbe-cred-helper

COPY . /ctx
RUN test -x /ctx/bin/jj && test -x /ctx/bin/jj-sync && \
    install -m 0755 /ctx/bin/jj /out/jj && \
    install -m 0755 /ctx/bin/jj-sync /out/jj-sync

FROM ubuntu:24.04

ARG BAZEL_VERSION=9.3.3
ARG BAZEL_SHA256=24f30faa845410547a4fdeaa8d083e2eb9e95438b996ca76a0102ff8ef171334

RUN DEBIAN_FRONTEND=noninteractive apt-get update \
    && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
      bash \
      ca-certificates \
      coreutils \
      curl \
      g++ \
      gcc \
      git \
      libc6-dev \
      python3 \
      xz-utils \
    && rm -rf /var/lib/apt/lists/*

RUN set -eux; \
    mkdir -p /tmp/bazel-dl; \
    cd /tmp/bazel-dl; \
    curl -fsSL -o "bazel-${BAZEL_VERSION}-linux-x86_64" \
      "https://github.com/bazelbuild/bazel/releases/download/${BAZEL_VERSION}/bazel-${BAZEL_VERSION}-linux-x86_64"; \
    curl -fsSL -o "bazel-${BAZEL_VERSION}-linux-x86_64.sha256" \
      "https://github.com/bazelbuild/bazel/releases/download/${BAZEL_VERSION}/bazel-${BAZEL_VERSION}-linux-x86_64.sha256"; \
    sha256sum -c "bazel-${BAZEL_VERSION}-linux-x86_64.sha256"; \
    printf '%s  bazel-%s-linux-x86_64\n' "${BAZEL_SHA256}" "${BAZEL_VERSION}" | sha256sum -c -; \
    install -m 0755 "bazel-${BAZEL_VERSION}-linux-x86_64" /usr/local/bin/bazel; \
    rm -rf /tmp/bazel-dl

COPY image/bcr_urls.txt /tmp/bcr_urls.txt
RUN set -eux; \
    mkdir -p /opt/bcr; \
    if [ -s /tmp/bcr_urls.txt ]; then \
      xargs -P 16 -I{} sh -c 'mkdir -p "/opt/bcr/$(dirname "{}")" && curl -fsSL "https://bcr.bazel.build/{}" -o "/opt/bcr/{}"' < /tmp/bcr_urls.txt; \
      python3 -c 'import glob,json,os,urllib.request; from concurrent.futures import ThreadPoolExecutor; extras=[(os.path.relpath(os.path.dirname(sp),"/opt/bcr")+f"/{k}/{rel}") for sp in glob.glob("/opt/bcr/modules/*/*/source.json") for s in [json.load(open(sp))] for k in ("patches","overlay") for rel in (s.get(k) or {})]; list(ThreadPoolExecutor(16).map(lambda r:(os.makedirs(os.path.dirname(f"/opt/bcr/{r}"),exist_ok=True),urllib.request.urlretrieve(f"https://bcr.bazel.build/{r}",f"/opt/bcr/{r}")), extras))'; \
    fi; \
    rm -f /tmp/bcr_urls.txt

COPY image/bazel.bazelrc /etc/bazel.bazelrc
RUN chown 0:0 /etc/bazel.bazelrc && chmod 0644 /etc/bazel.bazelrc
COPY --from=build /out/bazel-buildd /usr/local/bin/bazel-buildd
COPY --from=build /out/jj-server-rbe-cred-helper /usr/local/bin/jj-server-rbe-cred-helper
COPY --from=build /out/jj /usr/local/bin/jj
COPY --from=build /out/jj-sync /usr/local/bin/jj-sync

RUN mkdir -p /workspace
WORKDIR /workspace

EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/bazel-buildd"]
