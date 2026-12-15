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

# Distroless seed archive image for JjRepository/demo-workload.
# Provides /seed/demo-workload.tar.gz for /jjserver-seed under UID 65532 and readOnlyRootFilesystem.
FROM debian:bookworm-slim AS packager
WORKDIR /work
COPY src/ /src/
RUN mkdir -p /seed \
    && tar --sort=name --mtime='UTC 2025-01-01' --owner=0 --group=0 --numeric-owner \
      -czf /seed/demo-workload.tar.gz -C /src . \
    && chmod 0444 /seed/demo-workload.tar.gz

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=packager --chown=65532:65532 /seed/demo-workload.tar.gz /seed/demo-workload.tar.gz
USER 65532:65532
