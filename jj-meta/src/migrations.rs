// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     https://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Embedded portable SQL DDL migrations for PostgreSQL 17, Spanner PGAdapter,
//! and native Spanner Graph (`MetaProvenanceGraph`).

use deadpool_postgres::Pool;

/// Current jj-meta SQL schema migration version.
pub const SCHEMA_VERSION: &str = "0001";

/// Default SQL table and index prefix for jj-meta.
pub const DEFAULT_TABLE_PREFIX: &str = "meta_";

/// Default Spanner Property Graph name for jj-meta.
pub const DEFAULT_SPANNER_GRAPH_NAME: &str = "MetaProvenanceGraph";

/// Embedded portable PostgreSQL / Spanner PGAdapter DDL.
pub const INIT_SQL: &str = include_str!("../migrations/0001_init.sql");

/// Embedded native Spanner GoogleSQL + ISO GQL Property Graph DDL.
pub const SPANNER_GRAPH_INIT_SQL: &str = include_str!("../migrations/spanner_graph_init.sql");

fn is_valid_sql_ident(s: &str) -> bool {
    let mut chars = s.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    (first.is_ascii_alphabetic() || first == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// Validates and normalizes the SQL table prefix (defaulting empty to `"meta_"`).
pub fn validate_table_prefix(table_prefix: &str) -> Result<String, String> {
    if table_prefix.is_empty() {
        return Ok(DEFAULT_TABLE_PREFIX.to_string());
    }
    if !is_valid_sql_ident(table_prefix) {
        return Err(format!(
            "invalid table prefix {table_prefix:?}: must match ^[a-zA-Z_][a-zA-Z0-9_]*$"
        ));
    }
    Ok(table_prefix.to_string())
}

/// Validates and normalizes the Spanner Property Graph name (defaulting empty to
/// `"MetaProvenanceGraph"`).
pub fn validate_graph_name(graph_name: &str) -> Result<String, String> {
    let trimmed = graph_name.trim();
    if trimmed.is_empty() {
        return Ok(DEFAULT_SPANNER_GRAPH_NAME.to_string());
    }
    if !is_valid_sql_ident(trimmed) {
        return Err(format!(
            "invalid Spanner graph name {graph_name:?}: must match ^[a-zA-Z_][a-zA-Z0-9_]*$"
        ));
    }
    Ok(trimmed.to_string())
}

/// Returns the ordered, comment-stripped portable PostgreSQL / PGAdapter DDL
/// statements with `table_prefix` substituted for `"meta_"`.
pub fn statements(table_prefix: &str) -> Result<Vec<String>, String> {
    let prefix = validate_table_prefix(table_prefix)?;
    let mut cleaned = strip_line_comments(INIT_SQL);
    if prefix != DEFAULT_TABLE_PREFIX {
        cleaned = cleaned.replace(DEFAULT_TABLE_PREFIX, &prefix);
    }
    Ok(split_statements(&cleaned))
}

/// Returns the ordered, comment-stripped GoogleSQL DDL statements for native
/// Spanner Graph with `graph_name` substituted for `MetaProvenanceGraph`.
pub fn spanner_graph_statements(graph_name: &str) -> Result<Vec<String>, String> {
    let name = validate_graph_name(graph_name)?;
    let mut cleaned = strip_line_comments(SPANNER_GRAPH_INIT_SQL);
    if name != DEFAULT_SPANNER_GRAPH_NAME {
        cleaned = cleaned.replace(DEFAULT_SPANNER_GRAPH_NAME, &name);
    }
    Ok(split_statements(&cleaned))
}

/// Executes each portable DDL statement sequentially outside any transaction over
/// the PostgreSQL simple query protocol so both PostgreSQL 17 and Spanner PGAdapter
/// accept the migration cleanly.
pub async fn apply(pool: &Pool, table_prefix: &str) -> Result<(), String> {
    let stmts = statements(table_prefix)?;
    let client = pool
        .get()
        .await
        .map_err(|e| format!("acquire connection for migrations: {e}"))?;

    for (idx, stmt) in stmts.iter().enumerate() {
        client
            .batch_execute(&format!("{stmt};"))
            .await
            .map_err(|e| {
                format!(
                    "apply migration statement {} ({}): {e}",
                    idx + 1,
                    summarize_stmt(stmt)
                )
            })?;
    }
    Ok(())
}

pub(crate) fn strip_line_comments(sql_text: &str) -> String {
    let mut kept = Vec::new();
    for line in sql_text.lines() {
        let trimmed = line.trim();
        if trimmed.starts_with("--") {
            continue;
        }
        let without_comment = match line.find("--") {
            Some(idx) => &line[..idx],
            None => line,
        };
        kept.push(without_comment);
    }
    kept.join("\n")
}

pub(crate) fn split_statements(sql_text: &str) -> Vec<String> {
    sql_text
        .split(';')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
        .collect()
}

fn summarize_stmt(stmt: &str) -> String {
    let collapsed = stmt.split_whitespace().collect::<Vec<_>>().join(" ");
    if collapsed.len() > 72 {
        format!("{}...", &collapsed[..72])
    } else {
        collapsed
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn schema_version_and_statements_portability() {
        assert_eq!(SCHEMA_VERSION, "0001");

        let stmts = statements("").expect("default statements");
        assert_eq!(stmts.len(), 6, "got statements: {stmts:?}");

        let joined_upper = stmts.join("\n").to_ascii_uppercase();
        let forbidden = [
            "DEFAULT", "SERIAL", "SEQUENCE", "TRIGGER", "[]", " INT ", " INT,", " INT4", " INTEGER",
        ];
        for tok in forbidden {
            assert!(
                !joined_upper.contains(tok),
                "portable DDL contains forbidden construct {tok:?}:\n{INIT_SQL}"
            );
        }

        let expected = [
            "CREATE TABLE IF NOT EXISTS META_ENTITIES",
            "RETENTION_DAYS BIGINT NOT NULL",
            "CREATE TABLE IF NOT EXISTS META_CONTEXTS",
            "INLINE_PAYLOAD BYTEA",
            "PRIMARY KEY (ENTITY_URI, CONTEXT_ID)",
            "CREATE INDEX IF NOT EXISTS META_CONTEXTS_BY_FINGERPRINT",
            "CREATE INDEX IF NOT EXISTS META_CONTEXTS_BY_TYPE",
            "CREATE TABLE IF NOT EXISTS META_ASSOCIATIONS",
            "PRIMARY KEY (SOURCE_URI, TARGET_URI, ASSOCIATION_TYPE)",
            "CREATE INDEX IF NOT EXISTS META_ASSOCIATIONS_BY_TARGET",
        ];
        for frag in expected {
            assert!(
                joined_upper.contains(frag),
                "DDL missing expected fragment {frag:?}:\n{joined_upper}"
            );
        }
    }

    #[test]
    fn statements_custom_prefix_and_validation() {
        let stmts = statements("alt_").expect("custom prefix");
        let joined = stmts.join("\n");
        assert!(!joined.contains("meta_entities"));
        assert!(joined.contains("alt_entities"));
        assert!(joined.contains("alt_contexts"));
        assert!(joined.contains("alt_associations"));

        for bad in [
            "bad-prefix",
            "1leading_digit",
            "meta_; DROP TABLE x;--",
            "meta.dot",
        ] {
            assert!(
                statements(bad).is_err(),
                "expected error for bad prefix {bad:?}"
            );
        }
    }

    #[test]
    fn spanner_graph_statements_default_custom_and_validation() {
        let stmts = spanner_graph_statements("").expect("default spanner graph DDL");
        assert_eq!(stmts.len(), 7);

        let joined = stmts
            .join("\n")
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ");
        let required = [
            "CREATE TABLE IF NOT EXISTS MetaEntities",
            "PRIMARY KEY (entity_uri)",
            "CREATE TABLE IF NOT EXISTS MetaContexts",
            "INTERLEAVE IN PARENT MetaEntities ON DELETE CASCADE",
            "CREATE INDEX IF NOT EXISTS MetaContextsByFingerprint",
            "CREATE INDEX IF NOT EXISTS MetaContextsByType",
            "CREATE TABLE IF NOT EXISTS MetaAssociations",
            "PRIMARY KEY (src_entity_uri, dst_entity_uri, association_type)",
            "CREATE INDEX IF NOT EXISTS MetaAssociationsByDst",
            "CREATE OR REPLACE PROPERTY GRAPH MetaProvenanceGraph",
            "LABEL Entity",
            "LABEL Context",
            "MetaContexts AS EntityHasContext",
            "LABEL HAS_CONTEXT",
            "LABEL ASSOCIATED_WITH",
            "allow_commit_timestamp = true",
        ];
        for frag in required {
            assert!(joined.contains(frag), "Spanner Graph DDL missing {frag:?}");
        }

        let custom = spanner_graph_statements("CustomMetaGraph").expect("custom graph name");
        let custom_joined = custom
            .join("\n")
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ");
        assert!(custom_joined.contains("CREATE OR REPLACE PROPERTY GRAPH CustomMetaGraph"));
        assert!(!custom_joined.contains("MetaProvenanceGraph"));

        for bad in [
            "bad-name",
            "1leading",
            "Graph; DROP TABLE MetaEntities",
            "a.b",
        ] {
            assert!(
                spanner_graph_statements(bad).is_err(),
                "expected error for bad graph name {bad:?}"
            );
        }
    }
}
