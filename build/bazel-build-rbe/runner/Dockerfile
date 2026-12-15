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

# bazel-build hermetic action runner base image (Spec Section 5.3 item 6 & Section 5.7).
#
# Multi-arch index: docker.io/library/ubuntu:24.04@sha256:562111b88caa79c71391c0c4d3c2114a7d5c35915c20561fd893cb1e07929e6b
# linux/amd64 manifest: docker.io/library/ubuntu@sha256:9a04f13b3f80ef056361e30868593b1cfd2279fe19e4081cb93a90bf56819d6a
#
# Ubuntu 24.04 ships /bin/bash (/usr/bin/bash), GNU coreutils, unprivileged
# nobody:nogroup (65534:65534), and zero compilers (gcc/clang absent so all
# toolchains come hermetically from Bazel). The bazel-build-runner-installer initContainer
# populates /bb/bb_runner at pod start.
#
# Deterministic build via crane mutate (see build_and_push_runner.sh) yields:
#   us-central1-docker.pkg.dev/my-gcp-project/jj-server/bazel-build-runner@sha256:76b8fd31c6cc3de3a409b1abc7188409f76931c0b9889bf90c28dd6e869f759c
FROM docker.io/library/ubuntu@sha256:9a04f13b3f80ef056361e30868593b1cfd2279fe19e4081cb93a90bf56819d6a

ENV PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin \
    LANG=C.UTF-8

WORKDIR /worker/build

USER 65534:65534

CMD ["/bin/bash"]
