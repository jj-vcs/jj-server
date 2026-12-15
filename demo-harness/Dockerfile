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

# Demo Harness Agent Image (`demo-agent-jj` / `demo-agent-jj-lite` / `demo-agent-linux`)
# Demo and benchmark test harness container image (NOT core `jj-server`).
# Multi-stage Debian 12 (Bookworm) build providing Node.js 22 LTS, Python 3.11 + pytest + PyYAML,
# static demo-subagent-mcp stdio server, static musl jj client (`jj-client`, default) + jj-lite +
# jj-sync + jj-vfs, demo-meta provenance helper, embedded demo-agentd runner, and task
# entrypoints. Zero unsigned remote scripts are executed during build or runtime.

ARG NODE_IMAGE=node:22-bookworm-slim

FROM ${NODE_IMAGE} AS staged-binaries
ARG DEMO_HARNESS_DIR=.
ARG STAGED_BIN_DIR=${DEMO_HARNESS_DIR}/staged/bin
ARG REQUIRE_JJ_CLIENT=1
ARG REQUIRE_JJ_VFS=1
COPY ${STAGED_BIN_DIR}/ /staged-bin/
RUN test -x /staged-bin/jj-lite \
    && test -x /staged-bin/jj-sync \
    && test -x /staged-bin/demo-meta \
    && test -x /staged-bin/demo-agentd \
    && test -x /staged-bin/demo-subagent-mcp \
    && if [ "${REQUIRE_JJ_CLIENT}" = "1" ]; then test -x /staged-bin/jj-client; fi \
    && if [ "${REQUIRE_JJ_VFS}" = "1" ]; then test -x /staged-bin/jj-vfs; fi \
    && mkdir -p /staged-opt \
    && touch /staged-opt/.keep \
    && if [ -x /staged-bin/jj-vfs ]; then cp -a /staged-bin/jj-vfs /staged-opt/jj-vfs; fi \
    && if [ -x /staged-bin/jj-client ]; then cp -a /staged-bin/jj-client /staged-opt/jj-client; fi

FROM ${NODE_IMAGE}

ARG DEMO_HARNESS_DIR=.
ARG DEFAULT_CLIENT_MODE=jj
ARG DEFAULT_ACTOR_SUBAGENTS=0
ARG ENABLE_LINUX_KBUILD=0

# Install Python 3.11, pytest, PyYAML, CA certificates, and POSIX utilities
# strictly from signed Debian Bookworm repositories.
RUN export DEBIAN_FRONTEND=noninteractive \
    && apt-get update \
    && apt-get install -y --no-install-recommends \
        bash \
        ca-certificates \
        coreutils \
        curl \
        findutils \
        git \
        procps \
        python3 \
        python3.11 \
        python3-pytest \
        python3-yaml \
    && rm -rf /var/lib/apt/lists/* \
    && node --version | grep -E '^v22\.' \
    && python3.11 --version | grep -E '^Python 3\.11\.' \
    && python3 -m pytest --version \
    && python3 -c "import pytest, yaml"

# Optional Linux kernel kbuild + search toolchain for `demo-agent-linux`.
# Default ENABLE_LINUX_KBUILD=0 keeps `demo-agent-jj` untouched and lean.
# Strictly uses signed Debian Bookworm apt repositories (Kaniko-compatible, zero remote scripts).
RUN if [ "${ENABLE_LINUX_KBUILD}" = "1" ]; then \
        export DEBIAN_FRONTEND=noninteractive \
        && apt-get update \
        && apt-get install -y --no-install-recommends \
            bc \
            bison \
            clang \
            flex \
            libelf-dev \
            libssl-dev \
            lld \
            llvm \
            make \
            perl \
            ripgrep \
        && rm -rf /var/lib/apt/lists/* \
        && clang --version \
        && ld.lld --version \
        && llvm-ar --version \
        && make --version \
        && rg --version \
        && mkdir -p /opt/linux-kbuild-cache \
        && chown 1000:1000 /opt/linux-kbuild-cache \
        && chmod 0755 /opt/linux-kbuild-cache; \
    elif [ "${ENABLE_LINUX_KBUILD}" != "0" ]; then \
        echo "Unsupported ENABLE_LINUX_KBUILD=${ENABLE_LINUX_KBUILD} (expected 0 or 1)" >&2; \
        exit 2; \
    fi

# Stage static musl jj-server client binaries, demo-meta, demo-agentd, and demo-subagent-mcp.
# Standard `jj` client (default in `demo-agent-jj`) is installed at `/usr/local/bin/jj-client`;
# lightweight `jj-lite` (opt-in `demo-agent-jj-lite`) is always installed at `/usr/local/bin/jj-lite`.
# `/usr/local/bin/jj` symlinks to the default flavor and can be toggled at boot via
# `JJ_SERVER_CLIENT_MODE=jj|jj-lite` when both binaries are present.
# Uses standard COPY --from (never BuildKit-only RUN --mount) for Kaniko compatibility.
COPY --from=staged-binaries --chmod=0755 /staged-bin/jj-lite /usr/local/bin/jj-lite
COPY --from=staged-binaries --chmod=0755 /staged-bin/jj-sync /usr/local/bin/jj-sync
COPY --from=staged-binaries --chmod=0755 /staged-bin/demo-meta /usr/local/bin/demo-meta
COPY --from=staged-binaries --chmod=0755 /staged-bin/demo-agentd /usr/local/bin/demo-agentd
COPY --from=staged-binaries --chmod=0755 /staged-bin/demo-subagent-mcp /usr/local/bin/demo-subagent-mcp
COPY --from=staged-binaries /staged-opt/ /tmp/staged-opt/
RUN if [ -x /tmp/staged-opt/jj-vfs ]; then \
         install -m 0755 /tmp/staged-opt/jj-vfs /usr/local/bin/jj-vfs; \
       fi \
    && if [ -x /tmp/staged-opt/jj-client ]; then \
         install -m 0755 /tmp/staged-opt/jj-client /usr/local/bin/jj-client; \
       fi \
    && case "${DEFAULT_CLIENT_MODE}" in \
         jj-lite) ln -sfn /usr/local/bin/jj-lite /usr/local/bin/jj ;; \
         jj) test -x /usr/local/bin/jj-client && test -x /usr/local/bin/jj-vfs && ln -sfn /usr/local/bin/jj-client /usr/local/bin/jj ;; \
         *) echo "Unsupported DEFAULT_CLIENT_MODE=${DEFAULT_CLIENT_MODE} (expected jj-lite or jj)" >&2; exit 2 ;; \
       esac \
    && rm -rf /tmp/staged-opt

# Install demo harness task runners and direct-Substrate entrypoint.
COPY --chmod=0755 ${DEMO_HARNESS_DIR}/bin/demo-init /usr/local/bin/demo-init
COPY --chmod=0755 ${DEMO_HARNESS_DIR}/bin/demo-load /usr/local/bin/demo-load
COPY --chmod=0755 ${DEMO_HARNESS_DIR}/bin/demo-feature /usr/local/bin/demo-feature
COPY --chmod=0755 ${DEMO_HARNESS_DIR}/entrypoint.sh /usr/local/bin/entrypoint.sh

# Prepare workspace and sync socket directory for UID/GID 1000.
# Zero baked repository seed directories are created in this image.
RUN mkdir -p \
        /workspace \
        /run/jj-server \
    && chown 1000:1000 /workspace \
    && chmod 0777 /run/jj-server \
    && chmod 0755 \
        /usr/local/bin/jj \
        /usr/local/bin/jj-sync \
        /usr/local/bin/demo-meta \
        /usr/local/bin/demo-agentd \
        /usr/local/bin/demo-subagent-mcp \
        /usr/local/bin/demo-init \
        /usr/local/bin/demo-load \
        /usr/local/bin/demo-feature \
        /usr/local/bin/entrypoint.sh

ENV HOME=/home/node \
    JJ_SERVER_ACTOR_SUBAGENTS=${DEFAULT_ACTOR_SUBAGENTS} \
    JJ_SERVER_CLIENT_MODE=${DEFAULT_CLIENT_MODE} \
    JJ_SERVER_LINUX_KBUILD=${ENABLE_LINUX_KBUILD} \
    DEMO_AGENTD_PORT=8090 \
    WORKSPACE_DIR=/workspace \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTEST_ADDOPTS="-p no:cacheprovider" \
    CI=true \
    TERM=dumb

WORKDIR /workspace
USER 1000:1000
EXPOSE 8090
ENTRYPOINT ["/usr/local/bin/entrypoint.sh"]
