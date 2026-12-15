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

# Build context: the directory staged by build_image.sh, which holds
# build/bazel-build, build/buildd, and proto at their repository paths so the
# go.mod replace directives resolve.
FROM golang:1.27-bookworm AS build
WORKDIR /src
COPY proto ./proto
COPY build/buildd ./build/buildd
COPY build/bazel-build ./build/bazel-build
WORKDIR /src/build/bazel-build
RUN go mod download
RUN CGO_ENABLED=0 GOOS=linux GOARCH=amd64 \
    go build -trimpath -ldflags="-s -w" -o /out/bazel-build ./cmd/bazel-build

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/bazel-build /usr/local/bin/bazel-build
USER 65532:65532
EXPOSE 50056 8081
ENTRYPOINT ["/usr/local/bin/bazel-build"]
