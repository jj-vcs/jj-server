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

-- Portable jj-server provenance schema (PostgreSQL 17 and Spanner PostgreSQL dialect).
-- Zero DEFAULT clauses, zero sequences/serials, zero triggers, zero array types.
-- Timestamps and retention_days are always populated explicitly by jj-meta callers.

CREATE TABLE IF NOT EXISTS meta_entities (
    entity_uri TEXT PRIMARY KEY,
    kind TEXT NOT NULL,
    project_id TEXT NOT NULL,
    retention_days BIGINT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS meta_contexts (
    entity_uri TEXT NOT NULL,
    context_id TEXT NOT NULL,
    context_type TEXT NOT NULL,
    json TEXT NOT NULL,
    inline_payload BYTEA,
    payload_key TEXT,
    fingerprint TEXT NOT NULL,
    project_id TEXT NOT NULL,
    repo_id TEXT NOT NULL,
    actor_sub TEXT NOT NULL,
    actor_uid TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (entity_uri, context_id)
);

CREATE INDEX IF NOT EXISTS meta_contexts_by_fingerprint
    ON meta_contexts (entity_uri, fingerprint);

CREATE INDEX IF NOT EXISTS meta_contexts_by_type
    ON meta_contexts (entity_uri, context_type);

CREATE TABLE IF NOT EXISTS meta_associations (
    source_uri TEXT NOT NULL,
    target_uri TEXT NOT NULL,
    association_type TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (source_uri, target_uri, association_type)
);

CREATE INDEX IF NOT EXISTS meta_associations_by_target
    ON meta_associations (target_uri, association_type);
