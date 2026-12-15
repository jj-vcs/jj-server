-- SQLFORMAT:OFF
--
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

-- Native Spanner GoogleSQL + ISO GQL Property Graph schema for jj-meta
-- provenance storage (MetaProvenanceGraph).
-- Safe for idempotent application via DatabaseAdmin.UpdateDatabaseDdl.

CREATE TABLE IF NOT EXISTS MetaEntities (
  entity_uri STRING(MAX) NOT NULL,
  entity_kind STRING(MAX) NOT NULL,
  project_id STRING(MAX) NOT NULL,
  retention_days INT64 NOT NULL,
  created_at TIMESTAMP NOT NULL OPTIONS (allow_commit_timestamp = true),
) PRIMARY KEY (entity_uri);

CREATE TABLE IF NOT EXISTS MetaContexts (
  entity_uri STRING(MAX) NOT NULL,
  context_id STRING(MAX) NOT NULL,
  context_type STRING(MAX) NOT NULL,
  json STRING(MAX) NOT NULL,
  payload_uri STRING(MAX),
  inline_payload BYTES(MAX),
  fingerprint STRING(MAX) NOT NULL,
  sha256 STRING(64),
  project_id STRING(MAX) NOT NULL,
  repo_id STRING(MAX) NOT NULL,
  actor_sub STRING(MAX) NOT NULL,
  actor_uid STRING(MAX) NOT NULL,
  created_at TIMESTAMP NOT NULL OPTIONS (allow_commit_timestamp = true),
) PRIMARY KEY (entity_uri, context_id),
  INTERLEAVE IN PARENT MetaEntities ON DELETE CASCADE;

CREATE INDEX IF NOT EXISTS MetaContextsByFingerprint
  ON MetaContexts (entity_uri, fingerprint),
  INTERLEAVE IN MetaEntities;

CREATE INDEX IF NOT EXISTS MetaContextsByType
  ON MetaContexts (entity_uri, context_type),
  INTERLEAVE IN MetaEntities;

CREATE TABLE IF NOT EXISTS MetaAssociations (
  src_entity_uri STRING(MAX) NOT NULL,
  dst_entity_uri STRING(MAX) NOT NULL,
  association_type STRING(MAX) NOT NULL,
  metadata STRING(MAX),
  created_at TIMESTAMP NOT NULL OPTIONS (allow_commit_timestamp = true),
) PRIMARY KEY (src_entity_uri, dst_entity_uri, association_type);

CREATE INDEX IF NOT EXISTS MetaAssociationsByDst
  ON MetaAssociations (dst_entity_uri, association_type);

CREATE OR REPLACE PROPERTY GRAPH MetaProvenanceGraph
  NODE TABLES (
    MetaEntities
      KEY (entity_uri)
      LABEL Entity PROPERTIES (
        entity_uri,
        entity_kind,
        project_id,
        retention_days,
        created_at
      ),
    MetaContexts
      KEY (entity_uri, context_id)
      LABEL Context PROPERTIES (
        entity_uri,
        context_id,
        context_type,
        json,
        payload_uri,
        inline_payload,
        fingerprint,
        sha256,
        project_id,
        repo_id,
        actor_sub,
        actor_uid,
        created_at
      )
  )
  EDGE TABLES (
    MetaContexts AS EntityHasContext
      KEY (entity_uri, context_id)
      SOURCE KEY (entity_uri) REFERENCES MetaEntities (entity_uri)
      DESTINATION KEY (entity_uri, context_id) REFERENCES MetaContexts (entity_uri, context_id)
      LABEL HAS_CONTEXT PROPERTIES (
        entity_uri,
        context_id,
        context_type,
        created_at
      ),
    MetaAssociations
      KEY (src_entity_uri, dst_entity_uri, association_type)
      SOURCE KEY (src_entity_uri) REFERENCES MetaEntities (entity_uri)
      DESTINATION KEY (dst_entity_uri) REFERENCES MetaEntities (entity_uri)
      LABEL ASSOCIATED_WITH PROPERTIES (
        src_entity_uri,
        dst_entity_uri,
        association_type,
        metadata,
        created_at
      )
  );
