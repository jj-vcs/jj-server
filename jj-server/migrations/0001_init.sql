-- Copyright 2026 Google LLC
--
-- Licensed under the Apache License, Version 2.0 (the "License");
-- you may not use this file except in compliance with the License.
-- You may obtain a copy of the License at
--
--     https://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing, software
-- distributed under the License is distributed on an "AS IS" BASIS,
-- WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
-- See the License for the specific language governing permissions and
-- limitations under the License.

-- Portable SQL schema for jj-server (PostgreSQL 17 and Spanner PostgreSQL dialect).
-- Timestamps are supplied explicitly from Rust; repo_key and wc_key include an 8-byte SHA-256 prefix.

CREATE TABLE IF NOT EXISTS cc_projects (
    project_id TEXT PRIMARY KEY,
    object_format TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS cc_repos (
    repo_key BYTEA PRIMARY KEY,
    repo_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS cc_objects (
    project_id TEXT NOT NULL,
    object_id BYTEA NOT NULL,
    kind TEXT NOT NULL,
    git_bytes BYTEA,
    blob_key TEXT,
    size_bytes BIGINT NOT NULL,
    sha256 BYTEA,
    PRIMARY KEY (project_id, object_id)
);

CREATE TABLE IF NOT EXISTS cc_commit_extras (
    project_id TEXT NOT NULL,
    commit_id BYTEA NOT NULL,
    change_id BYTEA NOT NULL,
    data BYTEA NOT NULL,
    author_repo_id TEXT NOT NULL,
    actor_sub TEXT,
    actor_uid TEXT,
    created_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (project_id, commit_id)
);

CREATE TABLE IF NOT EXISTS cc_operations (
    repo_key BYTEA NOT NULL,
    op_id BYTEA NOT NULL,
    data BYTEA NOT NULL,
    PRIMARY KEY (repo_key, op_id)
);

CREATE TABLE IF NOT EXISTS cc_views (
    view_id BYTEA PRIMARY KEY,
    data BYTEA NOT NULL
);

CREATE TABLE IF NOT EXISTS cc_op_heads (
    repo_key BYTEA NOT NULL,
    op_id BYTEA NOT NULL,
    PRIMARY KEY (repo_key, op_id)
);

CREATE TABLE IF NOT EXISTS cc_workspaces (
    repo_key BYTEA NOT NULL,
    workspace_name TEXT NOT NULL,
    data BYTEA NOT NULL,
    PRIMARY KEY (repo_key, workspace_name)
);

CREATE TABLE IF NOT EXISTS cc_wc_state (
    wc_key BYTEA PRIMARY KEY,
    workspace_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    repo_key BYTEA NOT NULL,
    wc_commit_id BYTEA NOT NULL,
    at_op_id BYTEA NOT NULL,
    applied_seq BIGINT NOT NULL,
    owner_sub TEXT NOT NULL,
    owner_uid TEXT,
    updated_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS cc_wc_changes (
    wc_key BYTEA NOT NULL,
    path TEXT NOT NULL,
    seq BIGINT NOT NULL,
    kind TEXT NOT NULL,
    object_id BYTEA,
    PRIMARY KEY (wc_key, path)
);

CREATE INDEX IF NOT EXISTS idx_cc_repos_project
ON
  cc_repos(project_id);
