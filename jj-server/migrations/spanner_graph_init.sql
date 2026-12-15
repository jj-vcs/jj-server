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

-- Native Spanner GoogleSQL & Spanner Graph DDL for jj-server metadata.
-- Defines 7 node tables, 5 dedicated interleaved edge tables (+ 5 dual-projection
-- edges = 10 directed edges with zero reverse duplicates), 3 control-plane
-- tables excluded from the property graph, secondary indexes, and the
-- JjServerMetadataGraph property graph.

-- ---------------------------------------------------------------------------
-- 1. Node Tables (7 Domain Entities)
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS CcProjects(
  project_id STRING(MAX) NOT NULL,
  object_format STRING(32) NOT NULL,
  created_at TIMESTAMP NOT NULL)
  PRIMARY KEY(project_id);

CREATE TABLE IF NOT EXISTS CcRepos(
  repo_key BYTES(MAX) NOT NULL,
  repo_id STRING(MAX) NOT NULL,
  project_id STRING(MAX) NOT NULL,
  created_at TIMESTAMP NOT NULL)
  PRIMARY KEY(repo_key);

CREATE TABLE IF NOT EXISTS CcObjects(
  project_id STRING(MAX) NOT NULL,
  object_id BYTES(MAX) NOT NULL,
  kind STRING(32) NOT NULL,
  git_bytes BYTES(MAX),
  blob_key STRING(MAX),
  size_bytes INT64 NOT NULL,
  sha256 BYTES(32))
  PRIMARY KEY(project_id, object_id);

CREATE TABLE IF NOT EXISTS CcCommits(
  project_id STRING(MAX) NOT NULL,
  commit_id BYTES(MAX) NOT NULL,
  change_id BYTES(MAX) NOT NULL,
  root_tree_id BYTES(MAX),
  author_repo_id STRING(MAX) NOT NULL,
  actor_sub STRING(MAX),
  actor_uid STRING(MAX),
  data BYTES(MAX) NOT NULL,
  created_at TIMESTAMP NOT NULL)
  PRIMARY KEY(project_id, commit_id);

CREATE TABLE IF NOT EXISTS CcOperations(
  repo_key BYTES(MAX) NOT NULL,
  op_id BYTES(MAX) NOT NULL,
  view_id BYTES(MAX) NOT NULL,
  data BYTES(MAX) NOT NULL,
  created_at TIMESTAMP NOT NULL)
  PRIMARY KEY(repo_key, op_id);

CREATE TABLE IF NOT EXISTS CcViews(
  view_id BYTES(MAX) NOT NULL,
  data BYTES(MAX) NOT NULL)
  PRIMARY KEY(view_id);

CREATE TABLE IF NOT EXISTS CcWorkspaces(
  wc_key BYTES(MAX) NOT NULL,
  workspace_id STRING(MAX) NOT NULL,
  project_id STRING(MAX) NOT NULL,
  repo_key BYTES(MAX) NOT NULL,
  workspace_name STRING(MAX) NOT NULL,
  wc_commit_id BYTES(MAX) NOT NULL,
  at_op_id BYTES(MAX) NOT NULL,
  applied_seq INT64 NOT NULL,
  owner_sub STRING(MAX) NOT NULL,
  owner_uid STRING(MAX),
  updated_at TIMESTAMP NOT NULL)
  PRIMARY KEY(wc_key);

-- ---------------------------------------------------------------------------
-- 2. Dedicated Interleaved Edge Tables
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS CcCommitParents(
  project_id STRING(MAX) NOT NULL,
  commit_id BYTES(MAX) NOT NULL,
  parent_commit_id BYTES(MAX) NOT NULL,
  parent_order INT64 NOT NULL)
  PRIMARY KEY(project_id, commit_id, parent_commit_id),
  INTERLEAVE IN PARENT CcCommits
ON DELETE CASCADE;

CREATE TABLE IF NOT EXISTS CcCommitTrees(
  project_id STRING(MAX) NOT NULL,
  commit_id BYTES(MAX) NOT NULL,
  tree_id BYTES(MAX) NOT NULL)
  PRIMARY KEY(project_id, commit_id, tree_id),
  INTERLEAVE IN PARENT CcCommits
ON DELETE CASCADE;

CREATE TABLE IF NOT EXISTS CcTreeEntries(
  project_id STRING(MAX) NOT NULL,
  object_id BYTES(MAX) NOT NULL,
  entry_name STRING(MAX) NOT NULL,
  entry_object_id BYTES(MAX) NOT NULL,
  entry_kind STRING(32) NOT NULL,
  executable BOOL NOT NULL)
  PRIMARY KEY(project_id, object_id, entry_name),
  INTERLEAVE IN PARENT CcObjects
ON DELETE CASCADE;

CREATE TABLE IF NOT EXISTS CcOperationParents(
  repo_key BYTES(MAX) NOT NULL,
  op_id BYTES(MAX) NOT NULL,
  parent_op_id BYTES(MAX) NOT NULL,
  parent_order INT64 NOT NULL)
  PRIMARY KEY(repo_key, op_id, parent_op_id),
  INTERLEAVE IN PARENT CcOperations
ON DELETE CASCADE;

CREATE TABLE IF NOT EXISTS CcOpHeads(
  repo_key BYTES(MAX) NOT NULL,
  op_id BYTES(MAX) NOT NULL)
  PRIMARY KEY(repo_key, op_id),
  INTERLEAVE IN PARENT CcRepos
ON DELETE CASCADE;

-- ---------------------------------------------------------------------------
-- 3. Control-Plane Tables (Excluded from Property Graph)
-- ---------------------------------------------------------------------------

CREATE TABLE IF NOT EXISTS CcRepoWorkspaces(
  repo_key BYTES(MAX) NOT NULL,
  workspace_name STRING(MAX) NOT NULL,
  data BYTES(MAX) NOT NULL)
  PRIMARY KEY(repo_key, workspace_name);

CREATE TABLE IF NOT EXISTS CcWcChanges(
  wc_key BYTES(MAX) NOT NULL,
  path STRING(MAX) NOT NULL,
  seq INT64 NOT NULL,
  kind STRING(32) NOT NULL,
  object_id BYTES(MAX))
  PRIMARY KEY(wc_key, path),
  INTERLEAVE IN PARENT CcWorkspaces
ON DELETE CASCADE;

CREATE TABLE IF NOT EXISTS CcWorkspaceLocks(
  workspace_id STRING(MAX) NOT NULL,
  holder_id STRING(MAX) NOT NULL,
  expires_at TIMESTAMP NOT NULL)
  PRIMARY KEY(workspace_id);

-- ---------------------------------------------------------------------------
-- 4. Secondary Indexes
-- ---------------------------------------------------------------------------

CREATE INDEX IF NOT EXISTS IdxCcReposProject
ON
  CcRepos(project_id);

CREATE INDEX IF NOT EXISTS IdxCcWorkspacesOwnerProject
ON
  CcWorkspaces(owner_sub, project_id);

CREATE INDEX IF NOT EXISTS IdxCcWorkspacesProject
ON
  CcWorkspaces(project_id);

CREATE INDEX IF NOT EXISTS IdxCcWorkspacesRepo
ON
  CcWorkspaces(repo_key);

CREATE INDEX IF NOT EXISTS IdxCcWorkspacesWorkspaceId
ON
  CcWorkspaces(workspace_id);

-- ---------------------------------------------------------------------------
-- 5. Property Graph Definition (JjServerMetadataGraph)
-- ---------------------------------------------------------------------------

CREATE OR REPLACE
  PROPERTY
    GRAPH
      JjServerMetadataGraph
        NODE
          TABLES(
            CcProjects
              KEY(project_id)
                LABEL
                  Project
                    PROPERTIES(project_id, object_format, created_at),
            CcRepos
              KEY(repo_key)
                LABEL
                  Repo
                    PROPERTIES(repo_key, repo_id, project_id, created_at),
            CcObjects
              KEY(project_id, object_id)
                LABEL
                  GitObject
                    PROPERTIES(project_id, object_id, kind, blob_key, size_bytes, sha256),
            CcCommits
              KEY(project_id, commit_id)
                LABEL
                  Commit
                    PROPERTIES(
                      project_id,
                      commit_id,
                      change_id,
                      root_tree_id,
                      author_repo_id,
                      actor_sub,
                      actor_uid,
                      created_at),
            CcOperations
              KEY(repo_key, op_id)
                LABEL
                  Operation
                    PROPERTIES(repo_key, op_id, view_id, created_at),
            CcViews
              KEY(view_id)
                LABEL
                  View
                    PROPERTIES(view_id),
            CcWorkspaces
              KEY(wc_key)
                LABEL
                  Workspace
                    PROPERTIES(
                      wc_key,
                      workspace_id,
                      project_id,
                      repo_key,
                      workspace_name,
                      wc_commit_id,
                      at_op_id,
                      applied_seq,
                      owner_sub,
                      owner_uid,
                      updated_at))
            EDGE
              TABLES(
                CcRepos AS RepoBelongsToProject
                    KEY(repo_key)
                      SOURCE
                        KEY(repo_key)
                          REFERENCES
                            CcRepos(repo_key)
                              DESTINATION
                                KEY(project_id)
                                  REFERENCES
                                    CcProjects(project_id)
                                      LABEL BELONGS_TO_PROJECT NO PROPERTIES,
                CcCommitParents
                  KEY(project_id, commit_id, parent_commit_id)
                    SOURCE
                      KEY(project_id, commit_id)
                        REFERENCES
                          CcCommits(project_id, commit_id)
                            DESTINATION
                              KEY(project_id, parent_commit_id)
                                REFERENCES
                                  CcCommits(project_id, commit_id)
                                    LABEL
                                      PARENT_OF
                                        PROPERTIES(parent_order),
                CcCommitTrees
                  KEY(project_id, commit_id, tree_id)
                    SOURCE
                      KEY(project_id, commit_id)
                        REFERENCES
                          CcCommits(project_id, commit_id)
                            DESTINATION
                              KEY(project_id, tree_id)
                                REFERENCES
                                  CcObjects(project_id, object_id)
                                    LABEL HAS_ROOT_TREE NO PROPERTIES,
                CcTreeEntries
                  KEY(project_id, object_id, entry_name)
                    SOURCE
                      KEY(project_id, object_id)
                        REFERENCES
                          CcObjects(project_id, object_id)
                            DESTINATION
                              KEY(project_id, entry_object_id)
                                REFERENCES
                                  CcObjects(project_id, object_id)
                                    LABEL
                                      CONTAINS_ENTRY
                                        PROPERTIES(entry_name, entry_kind, executable),
                CcOperationParents
                  KEY(repo_key, op_id, parent_op_id)
                    SOURCE
                      KEY(repo_key, op_id)
                        REFERENCES
                          CcOperations(repo_key, op_id)
                            DESTINATION
                              KEY(repo_key, parent_op_id)
                                REFERENCES
                                  CcOperations(repo_key, op_id)
                                    LABEL
                                      OP_PARENT_OF
                                        PROPERTIES(parent_order),
                CcOpHeads
                  KEY(repo_key, op_id)
                    SOURCE
                      KEY(repo_key)
                        REFERENCES
                          CcRepos(repo_key)
                            DESTINATION
                              KEY(repo_key, op_id)
                                REFERENCES
                                  CcOperations(repo_key, op_id)
                                    LABEL HAS_OP_HEAD NO PROPERTIES,
                CcOperations AS OpSnapshotsView
                    KEY(repo_key, op_id)
                      SOURCE
                        KEY(repo_key, op_id)
                          REFERENCES
                            CcOperations(repo_key, op_id)
                              DESTINATION
                                KEY(view_id)
                                  REFERENCES
                                    CcViews(view_id)
                                      LABEL SNAPSHOTS_VIEW NO PROPERTIES,
                CcWorkspaces AS WorkspaceInRepo
                    KEY(wc_key)
                      SOURCE
                        KEY(wc_key)
                          REFERENCES
                            CcWorkspaces(wc_key)
                              DESTINATION
                                KEY(repo_key)
                                  REFERENCES
                                    CcRepos(repo_key)
                                      LABEL WORKSPACE_IN_REPO NO PROPERTIES,
                CcWorkspaces AS WorkspaceCheckedOutCommit
                    KEY(wc_key)
                      SOURCE
                        KEY(wc_key)
                          REFERENCES
                            CcWorkspaces(wc_key)
                              DESTINATION
                                KEY(project_id, wc_commit_id)
                                  REFERENCES
                                    CcCommits(project_id, commit_id)
                                      LABEL CHECKED_OUT_COMMIT NO PROPERTIES,
                CcWorkspaces AS WorkspaceAtOperation
                    KEY(wc_key)
                      SOURCE
                        KEY(wc_key)
                          REFERENCES
                            CcWorkspaces(wc_key)
                              DESTINATION
                                KEY(repo_key, at_op_id)
                                  REFERENCES
                                    CcOperations(repo_key, op_id)
                                      LABEL AT_OPERATION NO PROPERTIES);
