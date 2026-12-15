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

-- Portable indexed graph edge tables for jj-server (PostgreSQL 17 and Spanner PostgreSQL dialect).
-- Uses BIGINT for integer columns so both PostgreSQL 17 and Spanner PGAdapter accept the DDL verbatim.

CREATE TABLE IF NOT EXISTS cc_commit_parents (
    project_id TEXT NOT NULL,
    child_commit_id BYTEA NOT NULL,
    parent_commit_id BYTEA NOT NULL,
    parent_ord BIGINT NOT NULL,
    PRIMARY KEY (project_id, child_commit_id, parent_ord)
);

CREATE INDEX IF NOT EXISTS idx_cc_commit_parents_child
ON
  cc_commit_parents(project_id, child_commit_id);

CREATE INDEX IF NOT EXISTS idx_cc_commit_parents_parent
ON
  cc_commit_parents(project_id, parent_commit_id);

CREATE TABLE IF NOT EXISTS cc_tree_edges (
    project_id TEXT NOT NULL,
    tree_id BYTEA NOT NULL,
    entry_name TEXT NOT NULL,
    child_id BYTEA NOT NULL,
    child_kind BIGINT NOT NULL,
    PRIMARY KEY (project_id, tree_id, entry_name)
);

CREATE INDEX IF NOT EXISTS idx_cc_tree_edges_tree
ON
  cc_tree_edges(project_id, tree_id);
