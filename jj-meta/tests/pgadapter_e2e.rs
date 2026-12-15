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

//! Portable SQL static checks and optional dual-backend (PostgreSQL 17 and
//! Cloud Spanner Emulator + PGAdapter) end-to-end provenance tests.
//!
//! When local PG17 / Spanner Emulator / PGAdapter binaries are absent (or when
//! `JJSERVER_ALLOW_MISSING_BACKENDS=1` is set), live backend suites skip cleanly
//! while static DDL portability checks always execute.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::process::Command;
use std::sync::Arc;

use jj_meta::migrations;
use jj_meta::payload::{LocalPayloadStore, PayloadStore};
use jj_meta::store::postgres::create_pg_pool;
use jj_meta::store::{Store, StoreConfig, DEFAULT_RETENTION_DAYS};
use jjserver_proto::jjserver::v1::{
    AssociationType, ContextType, CreateAssociationRequest, EntityAssociation, EntityContext,
    GetCommitProvenanceRequest, RecordEntityContextRequest,
};

fn strip_sql_comments(sql: &str) -> String {
    sql.lines()
        .map(|line| match line.find("--") {
            Some(idx) => &line[..idx],
            None => line,
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn assert_static_portable_sql(label: &str, stmts: &[String]) {
    assert!(
        !stmts.is_empty(),
        "{label}: expected non-empty SQL statements"
    );
    let forbidden_words = [
        "DEFAULT",
        "SERIAL",
        "BIGSERIAL",
        "SMALLSERIAL",
        "SEQUENCE",
        "TRIGGER",
        "ARRAY",
    ];
    for (idx, raw) in stmts.iter().enumerate() {
        let clean = strip_sql_comments(raw);
        assert!(
            !clean.contains("[]"),
            "{label} statement {idx} contains forbidden [] array syntax:\n{raw}"
        );
        let upper = clean.to_ascii_uppercase();
        for token in upper.split(|c: char| !(c.is_ascii_alphanumeric() || c == '_')) {
            if forbidden_words.contains(&token) {
                panic!("{label} statement {idx} contains forbidden SQL token {token:?}:\n{raw}");
            }
        }
    }
}

#[test]
fn static_portable_sql_invariants() {
    let meta_stmts =
        migrations::statements(migrations::DEFAULT_TABLE_PREFIX).expect("jj-meta statements");
    assert_eq!(meta_stmts.len(), 6);
    assert_static_portable_sql("jj-meta/migrations/0001_init.sql", &meta_stmts);

    let jj_server_mig =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../jj-server/migrations/0001_init.sql");
    if jj_server_mig.exists() {
        let raw = std::fs::read_to_string(&jj_server_mig).expect("read jj-server 0001_init.sql");
        let stmts: Vec<String> = strip_sql_comments(&raw)
            .split(';')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string)
            .collect();
        assert_static_portable_sql("jj-server/migrations/0001_init.sql", &stmts);
    }
}

async fn assert_catalog_portability(
    pool: &deadpool_postgres::Pool,
    table_prefix: &str,
    expected_tables: &[(&str, &[&str])],
) {
    let client = pool.get().await.expect("acquire conn");
    let rows = client
        .query(
            "SELECT table_name, column_name, data_type, column_default
             FROM information_schema.columns
             WHERE table_schema = 'public' AND table_name LIKE $1
             ORDER BY table_name, ordinal_position",
            &[&format!("{table_prefix}%")],
        )
        .await
        .expect("query information_schema.columns");

    let mut got_cols: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for row in rows {
        let table_name: String = row.get(0);
        let col_name: String = row.get(1);
        let data_type: String = row.get(2);
        let col_default: Option<String> = row.get(3);
        assert!(
            col_default.is_none(),
            "table {table_name}.{col_name} has non-NULL column_default={col_default:?}"
        );
        let upper = data_type.to_ascii_uppercase();
        assert!(
            upper != "ARRAY" && !upper.contains("[]") && !data_type.starts_with('_'),
            "table {table_name}.{col_name} uses forbidden array type {data_type:?}"
        );
        got_cols.entry(table_name).or_default().insert(col_name);
    }
    assert!(
        !got_cols.is_empty(),
        "zero columns found in information_schema for prefix {table_prefix:?}"
    );
    for (table, cols) in expected_tables {
        let actual = got_cols
            .get(*table)
            .unwrap_or_else(|| panic!("missing expected table {table:?}"));
        for col in *cols {
            assert!(
                actual.contains(*col),
                "table {table:?} missing expected column {col:?} (got {actual:?})"
            );
        }
    }
}

struct Pg17Process {
    dsn: String,
    pg_ctl: PathBuf,
    data_dir: PathBuf,
    ld_library_path: Option<String>,
    _base: tempfile::TempDir,
    _sock: tempfile::TempDir,
}

impl Drop for Pg17Process {
    fn drop(&mut self) {
        let mut cmd = Command::new(&self.pg_ctl);
        cmd.args([
            "-D",
            self.data_dir.to_str().unwrap_or_default(),
            "-m",
            "immediate",
            "-w",
            "stop",
        ])
        .env("LC_ALL", "C");
        if let Some(ref ld) = self.ld_library_path {
            cmd.env("LD_LIBRARY_PATH", ld);
        }
        let _ = cmd.status();
    }
}

fn find_pg_bins() -> Option<(PathBuf, PathBuf, Option<String>)> {
    if let Ok(dir) = std::env::var("PG17_BIN_DIR") {
        let trimmed = dir.trim();
        if !trimmed.is_empty() {
            let bin_dir = PathBuf::from(trimmed);
            let initdb = bin_dir.join("initdb");
            let pg_ctl = bin_dir.join("pg_ctl");
            if initdb.exists() && pg_ctl.exists() {
                let ld = std::env::var("PG17_LIB_DIR")
                    .ok()
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .map(|lib| match std::env::var("LD_LIBRARY_PATH") {
                        Ok(cur) if !cur.is_empty() => format!("{lib}:{cur}"),
                        _ => lib,
                    });
                return Some((initdb, pg_ctl, ld));
            }
        }
    }

    if let Ok(home) = std::env::var("HOME") {
        let bin_dir = PathBuf::from(&home)
            .join("tmp/jj_server_work/m8a/tools/pg17/usr/lib/postgresql/17/bin");
        let initdb = bin_dir.join("initdb");
        let pg_ctl = bin_dir.join("pg_ctl");
        if initdb.exists() && pg_ctl.exists() {
            let lib_dir = PathBuf::from(&home)
                .join("tmp/jj_server_work/m8a/tools/pg17/usr/lib/x86_64-linux-gnu");
            let ld = match std::env::var("LD_LIBRARY_PATH") {
                Ok(cur) if !cur.is_empty() => format!("{}:{cur}", lib_dir.display()),
                _ => lib_dir.display().to_string(),
            };
            return Some((initdb, pg_ctl, Some(ld)));
        }
    }

    for sys_dir in ["/usr/lib/postgresql/17/bin", "/usr/lib/postgresql/16/bin"] {
        let bin_dir = PathBuf::from(sys_dir);
        let initdb = bin_dir.join("initdb");
        let pg_ctl = bin_dir.join("pg_ctl");
        if initdb.exists() && pg_ctl.exists() {
            return Some((initdb, pg_ctl, None));
        }
    }

    if let Some(path_os) = std::env::var_os("PATH") {
        let mut initdb_found = None;
        let mut pg_ctl_found = None;
        for dir in std::env::split_paths(&path_os) {
            if initdb_found.is_none() {
                let cand = dir.join("initdb");
                if cand.exists() {
                    initdb_found = Some(cand);
                }
            }
            if pg_ctl_found.is_none() {
                let cand = dir.join("pg_ctl");
                if cand.exists() {
                    pg_ctl_found = Some(cand);
                }
            }
        }
        if let (Some(initdb), Some(pg_ctl)) = (initdb_found, pg_ctl_found) {
            return Some((initdb, pg_ctl, None));
        }
    }

    None
}

fn try_boot_pg17() -> Option<Pg17Process> {
    let (initdb, pg_ctl, ld_library_path) = find_pg_bins()?;

    let base = tempfile::Builder::new()
        .prefix("jjmeta-pga-pg17-")
        .tempdir()
        .ok()?;
    let data_dir = base.path().join("pgdata");
    let log_file = base.path().join("postgres.log");
    let sock = tempfile::Builder::new()
        .prefix("jjmeta-pgas-")
        .tempdir_in("/tmp")
        .ok()?;

    let mut init_cmd = Command::new(&initdb);
    init_cmd
        .args([
            "-D",
            data_dir.to_str()?,
            "-U",
            "postgres",
            "-A",
            "trust",
            "--encoding=UTF8",
            "--no-sync",
        ])
        .env("LC_ALL", "C");
    if let Some(ref ld) = ld_library_path {
        init_cmd.env("LD_LIBRARY_PATH", ld);
    }
    let init = init_cmd.output().ok()?;
    assert!(
        init.status.success(),
        "initdb failed: {}",
        String::from_utf8_lossy(&init.stderr)
    );

    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .ok()?
        .local_addr()
        .ok()?
        .port();
    let opts = format!(
        "-F -k {} -h 127.0.0.1 -p {} -c max_connections=100",
        sock.path().display(),
        port
    );
    let mut start_cmd = Command::new(&pg_ctl);
    start_cmd
        .args([
            "-D",
            data_dir.to_str()?,
            "-l",
            log_file.to_str()?,
            "-w",
            "-t",
            "20",
            "-o",
            &opts,
            "start",
        ])
        .env("LC_ALL", "C");
    if let Some(ref ld) = ld_library_path {
        start_cmd.env("LD_LIBRARY_PATH", ld);
    }
    let start = start_cmd.output().ok()?;
    assert!(
        start.status.success(),
        "pg_ctl start failed: {}",
        String::from_utf8_lossy(&start.stderr)
    );

    Some(Pg17Process {
        dsn: format!("postgres://postgres@127.0.0.1:{port}/postgres?sslmode=disable"),
        pg_ctl,
        data_dir,
        ld_library_path,
        _base: base,
        _sock: sock,
    })
}

async fn run_portable_provenance_suite(dsn: &str, max_conns: usize) {
    let pool = create_pg_pool(dsn, max_conns, |_| None).expect("create pool");
    migrations::apply(&pool, migrations::DEFAULT_TABLE_PREFIX)
        .await
        .expect("migrations apply #1");
    migrations::apply(&pool, migrations::DEFAULT_TABLE_PREFIX)
        .await
        .expect("migrations apply #2 idempotent");

    assert_catalog_portability(
        &pool,
        migrations::DEFAULT_TABLE_PREFIX,
        &[
            (
                "meta_entities",
                &[
                    "entity_uri",
                    "kind",
                    "project_id",
                    "retention_days",
                    "created_at",
                ],
            ),
            (
                "meta_contexts",
                &[
                    "entity_uri",
                    "context_id",
                    "context_type",
                    "json",
                    "inline_payload",
                    "payload_key",
                    "fingerprint",
                    "project_id",
                    "repo_id",
                    "actor_sub",
                    "actor_uid",
                    "created_at",
                ],
            ),
            (
                "meta_associations",
                &["source_uri", "target_uri", "association_type", "created_at"],
            ),
        ],
    )
    .await;

    let blob_dir = tempfile::Builder::new()
        .prefix("jjmeta-pga-blobs-")
        .tempdir()
        .unwrap();
    let payloads: Arc<dyn PayloadStore> =
        Arc::new(LocalPayloadStore::new(blob_dir.path()).unwrap());
    let store = Arc::new(
        Store::new_postgres(
            Some(pool),
            Some(payloads),
            StoreConfig {
                table_prefix: migrations::DEFAULT_TABLE_PREFIX.into(),
                retention_days: DEFAULT_RETENTION_DAYS,
                inline_threshold_bytes: 32768,
            },
        )
        .unwrap(),
    );

    // 16-worker concurrent burst with paired duplicate fingerprints + associations.
    const WORKERS: usize = 16;
    let project_id = "burst-proj";
    let shared_id = "shared-hot-commit-0001";
    let shared_uri = format!("projects/{project_id}/commits/{shared_id}");
    let shared_merge = format!("projects/{project_id}/commits/shared-merge-0001");

    let mut handles = Vec::with_capacity(WORKERS);
    for worker in 0..WORKERS {
        let st = store.clone();
        let s_uri = shared_uri.clone();
        let s_merge = shared_merge.clone();
        handles.push(tokio::spawn(async move {
            let pair_id = worker / 2;
            st.record_entity_context(
                None,
                RecordEntityContextRequest {
                    context: Some(EntityContext {
                        entity_uri: s_uri.clone(),
                        context_type: ContextType::AgentPrompt as i32,
                        json: format!(r#"{{"pair":{pair_id}}}"#),
                        payload: format!("shared-pair-payload-{pair_id:02}").into_bytes(),
                        project_id: project_id.into(),
                        repo_id: format!("burst-repo-{worker:02}"),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            )
            .await
            .unwrap();

            st.record_entity_context(
                None,
                RecordEntityContextRequest {
                    context: Some(EntityContext {
                        entity_uri: s_uri.clone(),
                        context_type: ContextType::VerifyTestResult as i32,
                        json: format!(r#"{{"worker":{worker},"passed":true}}"#),
                        payload: format!("unique-worker-result-{worker:02}").into_bytes(),
                        project_id: project_id.into(),
                        repo_id: format!("burst-repo-{worker:02}"),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            )
            .await
            .unwrap();

            st.create_association(CreateAssociationRequest {
                project_id: project_id.into(),
                association: Some(EntityAssociation {
                    source_uri: s_uri.clone(),
                    target_uri: format!("tasks/burst-task-{pair_id:02}"),
                    association_type: AssociationType::AuthoredBy as i32,
                    ..Default::default()
                }),
                ..Default::default()
            })
            .await
            .unwrap();

            st.create_association(CreateAssociationRequest {
                project_id: project_id.into(),
                association: Some(EntityAssociation {
                    source_uri: s_uri,
                    target_uri: s_merge,
                    association_type: AssociationType::MergedInto as i32,
                    ..Default::default()
                }),
                ..Default::default()
            })
            .await
            .unwrap();
        }));
    }
    for h in handles {
        h.await.expect("burst worker join");
    }

    let prov = store
        .get_commit_provenance(GetCommitProvenanceRequest {
            project_id: project_id.into(),
            commit_id: shared_id.into(),
            include_payloads: true,
        })
        .await
        .unwrap();
    assert_eq!(prov.contexts.len(), (WORKERS / 2) + WORKERS);
    assert_eq!(prov.associations.len(), (WORKERS / 2) + 1);
}

fn non_empty_env(key: &str) -> Option<String> {
    std::env::var(key)
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
}

#[tokio::test]
async fn pgadapter_and_pg17_e2e_suite() {
    let allow_missing = std::env::var("JJSERVER_ALLOW_MISSING_BACKENDS")
        .map(|v| v.trim() == "1")
        .unwrap_or(false);

    let mut ran_any_backend = false;

    if let Some(pga_dsn) = non_empty_env("TEST_PGADAPTER_DATABASE_URL") {
        run_portable_provenance_suite(&pga_dsn, 2).await;
        ran_any_backend = true;
    }

    if let Some(pg_dsn) =
        non_empty_env("TEST_DATABASE_URL").or_else(|| non_empty_env("DATABASE_URL"))
    {
        run_portable_provenance_suite(&pg_dsn, 20).await;
        ran_any_backend = true;
    } else if let Some(pg) = try_boot_pg17() {
        run_portable_provenance_suite(&pg.dsn, 20).await;
        ran_any_backend = true;
    }

    if !ran_any_backend {
        if allow_missing {
            eprintln!(
                "skipping live PG17 / Spanner PGAdapter E2E backend checks (JJSERVER_ALLOW_MISSING_BACKENDS=1)"
            );
        } else {
            panic!(
                "no live PostgreSQL or Spanner PGAdapter backend available (set TEST_DATABASE_URL, DATABASE_URL, TEST_PGADAPTER_DATABASE_URL, install PostgreSQL 16/17 binaries, or set JJSERVER_ALLOW_MISSING_BACKENDS=1)"
            );
        }
    }
}
