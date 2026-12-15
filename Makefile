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

SHELL := /usr/bin/env bash

.PHONY: ci ci-hygiene ci-rust ci-rust-musl ci-go ci-helm build-images

ci:
	./tools/ci.sh --all

ci-hygiene:
	./tools/ci.sh --hygiene

ci-rust:
	./tools/ci.sh --rust

ci-rust-musl:
	./tools/ci.sh --rust-musl

ci-go:
	./tools/ci.sh --go

ci-helm:
	./tools/ci.sh --helm

build-images:
	./tools/build_all_images.sh $(BUILD_IMAGES_ARGS)
