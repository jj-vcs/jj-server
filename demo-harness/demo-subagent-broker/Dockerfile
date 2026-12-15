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

# Demo and benchmark test harness subagent broker (not core jj-server).
FROM golang:1.26-bookworm AS builder

WORKDIR /src
COPY . .

RUN set -eux; \
    if [ -f demo-harness/demo-subagent-broker/go.mod ]; then \
        cd demo-harness/demo-subagent-broker; \
    elif [ -f demo-subagent-broker/go.mod ]; then \
        cd demo-subagent-broker; \
    fi; \
    CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="-s -w" -o /out/demo-subagent-broker ./cmd/broker

FROM gcr.io/distroless/static-debian12:nonroot

COPY --from=builder /out/demo-subagent-broker /usr/local/bin/demo-subagent-broker

ENV BROKER_LISTEN_ADDR=:8095 \
    ORCHESTRATOR_MODE=substrate \
    ACTOR_JWT_AUDIENCE=jj-server-subagents \
    ALLOWED_SERVICE_ACCOUNTS=jj-server-system/seed \
    SUBSTRATE_DEMO_AGENTD_PORT=8090 \
    SUBSTRATE_AGENT_ATESPACE=jj-server-agents \
    SUBSTRATE_AGENT_TEMPLATE=demo-agent-agy \
    BROKER_SERVICE_HOST=demo-subagent-broker.jj-server-system.svc.cluster.local \
    BROKER_SERVICE_PORT=8095 \
    JJ_SERVER_PORT=50051 \
    JJ_META_PORT=50053 \
    BROKER_MAX_DEPTH=1 \
    BROKER_MAX_CHILDREN_PER_PARENT=16 \
    BROKER_MAX_GLOBAL_ACTIVE=64 \
    BROKER_TEMPLATE_MEMORY_MB=1536 \
    BROKER_CHILD_TTL_SECONDS=1800 \
    LLM_ROUTE=direct-gemini \
    DEFAULT_MODEL=gemini-4-hydrogen

USER 65532:65532
EXPOSE 8095

ENTRYPOINT ["/usr/local/bin/demo-subagent-broker"]
