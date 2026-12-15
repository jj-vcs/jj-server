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

use jj_server_operator_api::JjRepository;
use k8s_openapi::api::batch::v1::{CronJob, CronJobSpec, Job, JobSpec, JobTemplateSpec};
use k8s_openapi::api::core::v1::{
    Container, EmptyDirVolumeSource, PodSpec, PodTemplateSpec, ProjectedVolumeSource,
    ServiceAccountTokenProjection, Volume, VolumeMount, VolumeProjection,
};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta;

use crate::defaults::{
    btreemap, default_container_security_context, default_pod_security_context,
    namespace_or_default, server_admin_address, server_endpoint, sha256_hex, ANNOTATION_SPEC_HASH,
    DEFAULT_OPERATOR_IMAGE, MANAGED_BY_LABEL, MANAGED_BY_VALUE, PART_OF_LABEL, PART_OF_VALUE,
};

/// Kubernetes objects reconciled for a `JjRepository` resource.
#[derive(Debug, Clone)]
pub struct JjRepositoryObjects {
    pub seed_job: Option<Job>,
    pub gc_cron_job: CronJob,
}

/// Constructs the offline seed `Job` and task-repo GC `CronJob` for `repo`.
pub fn build_jj_repository(repo: &JjRepository, operator_image: &str) -> JjRepositoryObjects {
    let repo_name = repo
        .metadata
        .name
        .as_deref()
        .unwrap_or(&repo.spec.project_id);
    let ns = namespace_or_default(repo.metadata.namespace.as_deref().unwrap_or("")).to_string();
    let op_img = if operator_image.trim().is_empty() {
        DEFAULT_OPERATOR_IMAGE
    } else {
        operator_image
    };

    let srv_endpoint = server_endpoint(&repo.spec.server_ref.name, &ns);
    let admin_addr = server_admin_address(&repo.spec.server_ref.name, &ns);
    let ttl_seconds = repo
        .spec
        .task_repo_ttl_seconds
        .filter(|&v| v > 0)
        .unwrap_or(86400);

    let seed_img = repo
        .spec
        .seed
        .as_ref()
        .and_then(|s| s.image.as_deref())
        .unwrap_or("");
    let seed_path = repo
        .spec
        .seed
        .as_ref()
        .and_then(|s| s.path.as_deref())
        .unwrap_or("");

    let seed_job = if !seed_img.is_empty() && !seed_path.is_empty() {
        let seed_job_name = format!("{repo_name}-seed");
        let spec_hash_input = format!(
            "{seed_img}|{seed_path}|{}|{}|{srv_endpoint}",
            repo.spec.project_id, repo.spec.integration_repo_id
        );
        Some(Job {
            metadata: ObjectMeta {
                name: Some(seed_job_name),
                namespace: Some(ns.clone()),
                labels: Some(btreemap([
                    ("app", "jjserver-seed"),
                    (MANAGED_BY_LABEL, MANAGED_BY_VALUE),
                    (PART_OF_LABEL, PART_OF_VALUE),
                    ("jjserver.io/jjrepository", repo_name),
                ])),
                annotations: Some(btreemap([(
                    ANNOTATION_SPEC_HASH,
                    sha256_hex(&spec_hash_input).as_str(),
                )])),
                ..Default::default()
            },
            spec: Some(JobSpec {
                backoff_limit: Some(3),
                template: PodTemplateSpec {
                    metadata: Some(ObjectMeta {
                        labels: Some(btreemap([
                            ("app", "jjserver-seed"),
                            (PART_OF_LABEL, PART_OF_VALUE),
                            ("jjserver.io/jjrepository", repo_name),
                        ])),
                        ..Default::default()
                    }),
                    spec: Some(PodSpec {
                        service_account_name: Some("seed".to_string()),
                        enable_service_links: Some(false),
                        restart_policy: Some("OnFailure".to_string()),
                        security_context: Some(default_pod_security_context()),
                        init_containers: Some(vec![Container {
                            name: "install-seed-cli".to_string(),
                            image: Some(op_img.to_string()),
                            command: Some(vec![
                                "/jjserver-seed".to_string(),
                                "--copy-self=/jjserver-bin/jjserver-seed".to_string(),
                            ]),
                            security_context: Some(default_container_security_context()),
                            volume_mounts: Some(vec![VolumeMount {
                                name: "jjserver-bin".to_string(),
                                mount_path: "/jjserver-bin".to_string(),
                                ..Default::default()
                            }]),
                            ..Default::default()
                        }]),
                        containers: vec![Container {
                            name: "seed".to_string(),
                            image: Some(seed_img.to_string()),
                            command: Some(vec!["/jjserver-bin/jjserver-seed".to_string()]),
                            args: Some(vec![
                                format!("--server={srv_endpoint}"),
                                format!("--project-id={}", repo.spec.project_id),
                                format!("--repo-id={}", repo.spec.integration_repo_id),
                                "--workspace=main".to_string(),
                                format!("--archive={seed_path}"),
                                "--token-file=/var/run/secrets/jj-server/token".to_string(),
                                "--termination-log=/dev/termination-log".to_string(),
                            ]),
                            termination_message_path: Some("/dev/termination-log".to_string()),
                            termination_message_policy: Some("File".to_string()),
                            security_context: Some(default_container_security_context()),
                            volume_mounts: Some(vec![
                                VolumeMount {
                                    name: "jjserver-bin".to_string(),
                                    mount_path: "/jjserver-bin".to_string(),
                                    read_only: Some(true),
                                    ..Default::default()
                                },
                                VolumeMount {
                                    name: "sa-token".to_string(),
                                    mount_path: "/var/run/secrets/jj-server".to_string(),
                                    read_only: Some(true),
                                    ..Default::default()
                                },
                            ]),
                            ..Default::default()
                        }],
                        volumes: Some(vec![
                            Volume {
                                name: "jjserver-bin".to_string(),
                                empty_dir: Some(EmptyDirVolumeSource::default()),
                                ..Default::default()
                            },
                            sa_token_volume(),
                        ]),
                        ..Default::default()
                    }),
                },
                ..Default::default()
            }),
            ..Default::default()
        })
    } else {
        None
    };

    let gc_name = format!("{repo_name}-gc");
    let gc_cron_job = CronJob {
        metadata: ObjectMeta {
            name: Some(gc_name),
            namespace: Some(ns),
            labels: Some(btreemap([
                ("app", "jj-server-operator"),
                ("app.kubernetes.io/component", "repo-gc"),
                (MANAGED_BY_LABEL, MANAGED_BY_VALUE),
                (PART_OF_LABEL, PART_OF_VALUE),
                ("jjserver.io/jjrepository", repo_name),
            ])),
            ..Default::default()
        },
        spec: Some(CronJobSpec {
            schedule: "*/15 * * * *".to_string(),
            concurrency_policy: Some("Forbid".to_string()),
            successful_jobs_history_limit: Some(1),
            failed_jobs_history_limit: Some(3),
            job_template: JobTemplateSpec {
                metadata: None,
                spec: Some(JobSpec {
                    backoff_limit: Some(1),
                    template: PodTemplateSpec {
                        metadata: Some(ObjectMeta {
                            labels: Some(btreemap([
                                ("app", "jj-server-operator"),
                                ("app.kubernetes.io/component", "repo-gc"),
                                (PART_OF_LABEL, PART_OF_VALUE),
                                ("jjserver.io/jjrepository", repo_name),
                            ])),
                            ..Default::default()
                        }),
                        spec: Some(PodSpec {
                            service_account_name: Some("jj-server-operator".to_string()),
                            enable_service_links: Some(false),
                            restart_policy: Some("OnFailure".to_string()),
                            security_context: Some(default_pod_security_context()),
                            containers: vec![Container {
                                name: "repo-gc".to_string(),
                                image: Some(op_img.to_string()),
                                command: Some(vec!["/jjserver-seed".to_string()]),
                                args: Some(vec![
                                    "--mode=gc-repos".to_string(),
                                    format!("--admin-addr={admin_addr}"),
                                    format!("--project-id={}", repo.spec.project_id),
                                    format!(
                                        "--integration-repo-id={}",
                                        repo.spec.integration_repo_id
                                    ),
                                    format!("--ttl-seconds={ttl_seconds}"),
                                    "--token-file=/var/run/secrets/jj-server/token".to_string(),
                                ]),
                                security_context: Some(default_container_security_context()),
                                volume_mounts: Some(vec![VolumeMount {
                                    name: "sa-token".to_string(),
                                    mount_path: "/var/run/secrets/jj-server".to_string(),
                                    read_only: Some(true),
                                    ..Default::default()
                                }]),
                                ..Default::default()
                            }],
                            volumes: Some(vec![sa_token_volume()]),
                            ..Default::default()
                        }),
                    },
                    ..Default::default()
                }),
            },
            ..Default::default()
        }),
        ..Default::default()
    };

    JjRepositoryObjects {
        seed_job,
        gc_cron_job,
    }
}

fn sa_token_volume() -> Volume {
    Volume {
        name: "sa-token".to_string(),
        projected: Some(ProjectedVolumeSource {
            default_mode: None,
            sources: Some(vec![VolumeProjection {
                service_account_token: Some(ServiceAccountTokenProjection {
                    audience: Some("jj-server".to_string()),
                    expiration_seconds: Some(3600),
                    path: "token".to_string(),
                }),
                ..Default::default()
            }]),
        }),
        ..Default::default()
    }
}
