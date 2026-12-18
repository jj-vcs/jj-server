# Global Bookmarks and Project Main Branch

## Summary

JJ Server isolates concurrent developers and coding agents by giving each one an independent lightweight Repository inside a shared Project (see [Hierarchy](hierarchy.md)). That isolation eliminates operation-log contention, yet leaves a Project without shared branch names or an authoritative default integration line.

To solve both problems without reintroducing operation-log contention, JJ Server introduces two layered Project-scoped primitives:

1. **Global Bookmarks (`GlobalBookmarks` and `GlobalBookmarkHistory`):** Named mutable pointers keyed by `(ProjectId, Name)` stored in typed relational tables outside any Repository operation log. Updates verify commit ancestry outside short write transactions, advance via compare-and-swap on a monotonic per-bookmark `version`, and append immutable audit rows keyed by `(ProjectId, Name, EntryId)` with an opaque 16-byte UUIDv4 `EntryId`.
2. **Project Default Branch (`Projects.default_bookmark`):** Each Project stores an optional default bookmark name (resolving to `main` when unset) pointing into `GlobalBookmarks`. Creating the Project default bookmark without an explicit policy attaches mainline protection defaults (`fast_forward_only`, `disallow_delete`, `reject_conflicted_commits`), binding it blocks deletion while bound, a dedicated server-side `LandCommit` RPC provides conflict-free linear stack rebasing, new `Workspaces` checkouts bootstrap onto the Project default commit, and thin-client revset evaluation injects `trunk()` and `immutable_heads()`.

| Decision | Chosen Approach | Rejected Alternatives |
| :--- | :--- | :--- |
| Main branch modeling | Configurable `Projects.default_bookmark` (defaulting to `main`) designating one row in `GlobalBookmarks`. | Dedicated `Projects.main_commit_id` column (forces a second ref model for release branches); convention-only `main` (breaks `master`/`trunk` repos and mainline guards). |
| Storage placement | Top-level `GlobalBookmarks` and `GlobalBookmarkHistory` tables outside every Repository OpLog. | Storing shared branches in a shared Repository OpLog (vulnerable to `jj undo` / `jj op restore` and OpHeads contention). |
| History primary key | `(ProjectId, Name, EntryId)` with random UUIDv4 `EntryId` and secondary unique index `(ProjectId, Name, Version DESC)`. | `(ProjectId, Name, Version)` primary key (puts a sequential counter in a primary key, violating [Hierarchy](hierarchy.md)). |
| Synced remote namespace | Reserve remote name `project` (for example, `main@project`) when projecting into `View.remote_bookmarks`. | Reusing `origin` (collides with Git `origin` remotes); using `global` (less explicit across multi-project servers). |
| High-concurrency landing | Dedicated `LandCommit` RPC doing stateless single-RPC conflict-free stack rebasing in Milestone 1, preserving the wire boundary for a future batched merge queue. | Fast-forward-only CAS forever (causes quadratic retry storms across concurrent agents). |

## Context and Constraints

In JJ Server's three-tier hierarchy, Projects own content-addressed objects (`Commits`, `Trees`, `Symlinks`, `ProjectBlobs`), Repositories isolate mutable operation logs (`OpHeads`, `Operations`, `Views`), and Workspaces track individual checkouts. Because bookmarks exist only inside per-repository `View` payloads, five workflow constraints arise across multi-agent and multi-developer projects:

* **No default checkout base:** Opening a workspace in a new Repository without an explicit `base_commit_id` starts from the virtual root commit unless an external orchestrator tracks and passes the latest integration commit out of band.
* **No shared `trunk()` or immutability boundary:** Upstream jj derives `trunk()` from remote bookmarks and feeds it into `immutable_heads()` to prevent accidental rewrites of landed history. Thin-client revset evaluation in [server/src/workspace_actions/revset_eval.rs](../../server/src/workspace_actions/revset_eval.rs) has no Project trunk anchor today.
* **Operation-log rewind hazards:** Placing a shared integration branch inside a Repository operation log lets any local `jj undo` or `jj op restore` revert the team branch or undo branch protection, violating [Access Control](access-control.md).
* **Concurrent landing retry loops:** When dozens of coding agents finish disjoint edits from the same base commit, raw pointer compare-and-swap forces losing agents into repeated fetch, rebase, and re-upload cycles.
* **GC roots and Git interop:** Deleting ephemeral agent Repositories must never orphan commits landed on `main`. Git export and a future Git Smart HTTP frontend also need an authoritative default branch for the symbolic `HEAD` reference rather than guessing between `main` and `master`.

## Decision

### Architecture Overview

Global bookmarks reside at the Project tier alongside immutable objects, outside every Repository's operation log. Any commit persisted in Repository A is addressable by a global bookmark and readable by Repository B without copying objects or merging operation logs.

<!--
Diagram styling: Mermaid flowchart TD with Light/Dark-adaptive jj palette, basis arrows, and cylinders for Project-tier storage tables (including ProjectBlobs). Edit nodes/edges when GlobalBookmarks topology changes.
-->
```mermaid
%%{init: {"themeVariables": {"fontSize": "12px"}, "flowchart": {"curve": "basis", "nodeSpacing": 20, "rankSpacing": 36, "padding": 10, "subGraphTitleMargin": {"top": 6, "bottom": 10}}}}%%
flowchart TD
    classDef focalStore fill:#4051B5,stroke:#6C7EE1,stroke-width:1.5px,color:#FFFFFF;
    classDef metaStore fill:#4C7BD924,stroke:#4C7BD9,stroke-width:1.5px;
    classDef repo fill:#E07A3824,stroke:#D9732B,stroke-width:1.5px,rx:10,ry:10;

    subgraph Project["Project Tier (Shared Namespace)"]
        ProjMeta[("Projects<br/>default_bookmark = main")]:::metaStore
        GB[("GlobalBookmarks<br/>PK: (ProjectId, Name)")]:::focalStore
        GBH[("GlobalBookmarkHistory<br/>PK: (ProjectId, Name, EntryId)")]:::metaStore
        Commits[("Immutable Objects<br/>Commits, Trees, Symlinks,<br/>ProjectBlobs")]:::metaStore
        ProjMeta -.->|"designates trunk"| GB
        GB -->|"points to"| Commits
        GB -->|"appends audit row"| GBH
    end

    RepoA("Repository A (Developer)<br/>OpLog A + @project refs"):::repo
    RepoB("Repository B (Coding Agent)<br/>OpLog B (isolated)"):::repo

    RepoA -->|"SetGlobalBookmark /<br/>LandCommit"| GB
    GB -.->|"SyncGlobalBookmarks<br/>(@project)"| RepoA
    GB -.->|"OpenWorkspace base<br/>& trunk()"| RepoB
    RepoB -->|"LandCommit<br/>(server-side rebase)"| GB

    style Project fill:#4C7BD908,stroke:#4C7BD955,stroke-width:1.5px,rx:12,ry:12
    linkStyle default stroke:#4C7BD9,stroke-width:1.5px
```

### Global Bookmarks, Versioning, and Policies

Bookmark names are validated UTF-8 reference names (1 to 255 bytes) compatible with both jj and Git reference syntax. Validation rejects bare `@`, ASCII control characters (including DEL), whitespace, leading or trailing `/`, trailing `.`, `..`, `//`, `@{`, Git ref metacharacters (`~ ^ : ? * [ \`), and any `/`-delimited path component that starts with `.` or ends with `.lock`. Git directory/file ref prefix collisions (such as `release` and `release/v1`) are handled at Git export time rather than blocked on jj global bookmarks. No global bookmark may point to the virtual `ROOT_COMMIT_ID`, regardless of `reject_conflicted_commits` or whether it is bound as the Project default.

Each row in `GlobalBookmarks` stores `commit_id`, a monotonic `version` starting at `1`, a four-flag `GlobalBookmarkPolicy`, `description` (capped at 1,024 UTF-8 bytes), server-stamped `updated_by` from verified caller credentials, and `updated_at_ms`. On [Cloud Spanner](https://cloud.google.com/spanner), `UpdatedBy` uses `STRING(1024)` so valid Kubernetes ServiceAccount subjects (up to 339 characters) are accepted. The four policy flags are:

* **`fast_forward_only`:** Requires the previous commit to be an ancestor of the new commit. While enabled, non-fast-forward moves fail with `FAILED_PRECONDITION` even when `allow_non_fast_forward` is set; an operator must relax the policy through `UpdateGlobalBookmarkPolicy` first. When disabled, fast-forward remains the default unless the caller sets `allow_non_fast_forward = true` alongside an explicit CAS precondition (`expected_version` or `expected_commit_id`), rejecting blind force pushes.
* **`disallow_delete`:** Blocks `DeleteGlobalBookmark` while enabled.
* **`reject_conflicted_commits`:** Rejects creates and moves to commits with `root_tree_id.len() != 1` (a `Merge<TreeId>` conflict); enabling it on an existing bookmark governs subsequent moves without checking its current tip.
* **`require_linear_history`:** Verifies every commit strictly in `::new_commit ~ ::old_commit` under the index walk budget, rejecting any commit in that range with more than one parent. On fast-forwards (`is_ancestor(old_commit, new_commit)`), the walk follows the single-parent chain from `new_commit` back to `old_commit`; on non-fast-forward moves or rollbacks (when `fast_forward_only` is disabled), the walk stops whenever it reaches any ancestor of `old_commit` (`::old_commit`), so rollbacks form an empty range and pass without walking historical merges below the merge base. On initial creation (no prior commit), it checks `parents.len() <= 1` on the target commit.

Every transition (`CREATE`, `UPDATE`, `POLICY_UPDATE`, `DELETE`) allocates the next strictly greater `version` and appends an immutable row to `GlobalBookmarkHistory` keyed by `(ProjectId, Name, EntryId)` where `EntryId` is a random 16-byte UUIDv4, with a unique index on `(ProjectId, Name, Version DESC)`. `POLICY_UPDATE` advances `GlobalBookmarks.version` so Phase 2 CAS detects concurrent policy tightening. `UpdateGlobalBookmarkPolicy` supports an optional `expected_version` CAS precondition, and `DeleteGlobalBookmark` supports optional `expected_version` and `expected_commit_id` CAS preconditions, guarding policy edits and deletions against concurrent updates. Recreating a deleted bookmark advances `version` past the maximum recorded history version for `(ProjectId, Name)`, keeping history versions unique and ordered across delete-and-recreate cycles. On PostgreSQL 17, `global_bookmarks.name` and `global_bookmark_history.name` use `COLLATE "C"` so paginated listing order matches UTF-8 byte order across Cloud Spanner and SQLite. `ListGlobalBookmarks` and `ListGlobalBookmarkHistory` enforce bounded `page_size` and serialized response byte caps.

### Short-Transaction Compare-and-Swap

Ancestry verification can walk thousands of commits, so holding a database write lock or Cloud Spanner read-write transaction open during graph traversal would inflate lock duration. Mutable bookmark lookups (`GetProjectMain`, `GetGlobalBookmark`, `ListGlobalBookmarks`, and Phase 1 CAS reads) use strong reads so lagging replicas never serve stale `main` tips or trigger false CAS failures. Because commits and parent links are immutable, every update executes in two phases:

1. **Read and verify outside the write transaction:** Load the current bookmark row via a strong read alongside the target commit, validate protection policies, and run a generation-pruned, budget-bounded ancestry check through `ServerIndex` ([server/src/jj_lib_adapters/index/mod.rs](../../server/src/jj_lib_adapters/index/mod.rs)).
2. **Atomic single-row CAS:** Open a short storage transaction verifying project and commit existence (write-before-publish), locking only the required rows, asserting exact `version` and `commit_id` equality with Phase 1, writing `GlobalBookmarks`, and inserting the `GlobalBookmarkHistory` row.

Each metadata backend executes Phase 2 using its native concurrency model ([Portability and Scale](portability-and-scale.md)):

* **PostgreSQL 17 (`READ COMMITTED`):** Every bookmark write locks `projects` before `global_bookmarks(project_id, name)` `FOR UPDATE` to prevent AB-BA deadlocks and never takes `FOR UPDATE` on `projects` (including `DeleteGlobalBookmark`): `SetGlobalBookmark` and `DeleteGlobalBookmark` take `FOR SHARE` on `projects` (blocking `SetProjectDefaultBookmark`'s `FOR NO KEY UPDATE` while staying compatible with concurrent bookmark writes and FK checks), and `UpdateGlobalBookmarkPolicy` takes `FOR KEY SHARE`. Create and recreate-after-delete races use `INSERT ... ON CONFLICT (project_id, name) DO NOTHING` and SQLSTATE `23505` handling on `(project_id, name, version)`: constrained CAS calls map races to `StoreError::CasConflict` (`ABORTED`), while unconstrained creates retry to converge with other backends. Serialization and deadlock failures (`40001` and `40P01`) use the standard jittered retry loop.
* **Cloud Spanner:** Short serializable `run_rw_tx` transactions over `Projects`, `GlobalBookmarks`, and `GlobalBookmarkHistory`.
* **SQLite and In-Memory:** Single `BEGIN IMMEDIATE` transactions on SQLite and mutex-guarded atomic transitions on `MemoryMetadataStore`.

### Special Treatment for Project `main`

`Projects.default_bookmark` is a nullable string column (`ALTER TABLE Projects ADD COLUMN IF NOT EXISTS DefaultBookmark STRING(256)` on Cloud Spanner, with matching additive migrations on PostgreSQL 17 and SQLite) resolving to `main` when unset, requiring zero backfill for existing projects and allowing projects to bind `master`, `trunk`, or any valid name via `SetProjectDefaultBookmark`. `SetProjectDefaultBookmark` takes a valid non-empty bookmark name (passing `"main"` restores `main`) and supports `expected_default_bookmark` CAS alongside `apply_mainline_policy`. When `apply_mainline_policy = true` and the target bookmark exists, it OR-enables `fast_forward_only`, `disallow_delete`, and `reject_conflicted_commits` (preserving `require_linear_history`), advancing `GlobalBookmarks.version` and appending a `POLICY_UPDATE` row if any flag changes without checking the current tip; if absent, it is a no-op and create-time defaults apply later.

The designated default bookmark receives five server behaviors:

1. **Automatic mainline defaults:** `SetGlobalBookmark` accepts an optional initial `GlobalBookmarkPolicy` only when creating a new bookmark; existing bookmark policies change only through `UpdateGlobalBookmarkPolicy` or `SetProjectDefaultBookmark(..., apply_mainline_policy = true)`. Creating an uninitialized `Projects.default_bookmark` via `SetGlobalBookmark` (without an explicit policy) or via `LandCommit` enables `fast_forward_only`, `disallow_delete`, and `reject_conflicted_commits`, using the Phase 2 `FOR SHARE` default-bookmark check on `projects` and re-checking `reject_conflicted_commits` (or returning `CasConflict`) if default status changed since Phase 1.
2. **Binding-level deletion guard:** `DeleteGlobalBookmark` fails with `FAILED_PRECONDITION` while the name matches the Project's effective `default_bookmark`, regardless of `disallow_delete`.
3. **Workspace bootstrapping:** `OpenWorkspace` with an empty `base_commit_id` on a new workspace resolves `Projects.default_bookmark` and creates a new empty `@` commit on top of that commit when initialized, falling back to the virtual root commit on brand-new projects.
4. **Revset `trunk()` and immutability guards:** Thin-client `Workspaces` injects `trunk()`, `builtin_immutable_heads()`, `immutable_heads()`, `immutable()`, and `mutable()` bound to the Project default bookmark commit (or `root()` when uninitialized). Because `ServerIndex` resolves any commit in the Project's `Commits` table without local index builds, `trunk()..@` works across sibling Repositories without a sync operation. Rewriting actions (`describe`, `commit`, `edit`, `rebase`, `squash`, `abandon`, `restore`) and working-copy `inline_changes` snapshotting on `RunActions` and `Query` (whenever `@` is in `::trunk()`) refuse to mutate commits in `::trunk()` with `FAILED_PRECONDITION`. `rebase` checks every rewritten commit across `sources`, `revisions`, `insert_before`, and rebased `insert_after` children against `::trunk()`, and `squash` checks both `sources` and `destination`. After landing `@` onto `main`, the client runs `new` with empty `inline_changes` before making new edits; as an intentional Milestone 1 simplification, thin-client `builtin_immutable_heads()` binds only to `trunk()` rather than `untracked_remote_bookmarks()`.
5. **Server-side landing (`LandCommit`):** Enforces the target bookmark's `GlobalBookmarkPolicy` (`reject_conflicted_commits`, `require_linear_history`) across create, fast-forward, and rebase paths, and advances the default (or target) bookmark on fast-forward. If `C == M`, `LandCommit` returns an idempotent no-op (`changed = false, rebased = false`, current `version`) without appending history; if `C` is a strict ancestor of `M`, or if `C` and `M` diverged with `rebase = false`, it fails with `FAILED_PRECONDITION` regardless of `fast_forward_only`. If the target bookmark does not exist, `LandCommit` creates it at the next monotonic version (`1` when no prior history exists, or `max_history_version + 1` after a prior delete), attaching automatic mainline protection defaults (`fast_forward_only`, `disallow_delete`, `reject_conflicted_commits`) via the same Phase 2 `FOR SHARE` default-bookmark check on `projects` when initializing `Projects.default_bookmark`.

   When `rebase = true` and the target bookmark moved ahead with disjoint edits, `LandCommit` replays the unlanded linear stack `M..C` onto current `M` in-process using `jj_lib`'s `MergedTree::merge` with `EmptyBehavior::AbandonNewlyEmpty`. The stack is capped at 64 commits, and every replayed commit in `M..C` must have `parents.len() == 1` (not just form a chain within `M..C`); non-linear stacks or stacks above 64 commits fail with `FAILED_PRECONDITION`. Replay fails immediately with `FAILED_PRECONDITION` carrying conflicting file paths on unresolved merge conflicts, and under `reject_conflicted_commits` fails immediately if any replayed commit in `M..C` has a pre-existing conflict or yields a conflicted merged tree. Under `EmptyBehavior::AbandonNewlyEmpty`, a commit that was non-empty relative to its original parent and becomes empty after rebase onto the current tip is skipped rather than written as a duplicate empty commit with a divergent `change_id`; if every commit in the stack is skipped (or for an originally empty commit whose `commit_id` is already recorded in the current tip's `predecessors`), `LandCommit` returns an idempotent no-op (`changed = false, rebased = false`, pointing at the current tip) without mutating `GlobalBookmarks`. Surviving rebased commits strip `secure_sig` and `raw_git_commit`, stamp verified caller attribution (`actor-sub` and `actor-uid`), and persist merged blobs, trees, and commits bottom-up before CAS. The 8-attempt CAS loop retries only `CasConflict` version races with jittered backoff, fails fast on `DEADLINE_EXCEEDED`, `RESOURCE_EXHAUSTED`, `FAILED_PRECONDITION`, `PERMISSION_DENIED`, and caller cancellation, and returns `ABORTED` on exhaustion.

<!--
Diagram styling: Mermaid sequenceDiagram styled with the Light/Dark-safe jj base theme matching oplog-reconciliation.md: indigo actors (#4051B5 / #6C7EE1, white text), deep navy boxes (#223052 / #4C7BD9, #EDF2FA text), and #4C7BD9 lifelines, arrows, and message labels. Wrap long labels with <br/> so width stays under 850px. Edit when LandCommit protocol changes.
-->
```mermaid
%%{init: {"theme": "base", "themeVariables": {"fontSize": "12px", "primaryColor": "#223052", "primaryBorderColor": "#4C7BD9", "primaryTextColor": "#EDF2FA", "lineColor": "#4C7BD9", "actorBkg": "#4051B5", "actorBorder": "#6C7EE1", "actorTextColor": "#FFFFFF", "actorLineColor": "#4C7BD9", "signalColor": "#4C7BD9", "signalTextColor": "#4C7BD9", "labelBoxBkgColor": "#223052", "labelBoxBorderColor": "#4C7BD9", "labelTextColor": "#EDF2FA", "loopTextColor": "#4C7BD9", "noteBkgColor": "#223052", "noteBorderColor": "#4C7BD9", "noteTextColor": "#EDF2FA", "activationBkgColor": "#223052", "activationBorderColor": "#4C7BD9", "sequenceNumberColor": "#FFFFFF"}, "sequence": {"actorMargin": 16, "width": 120, "height": 42, "boxMargin": 14, "boxTextMargin": 8, "messageMargin": 34, "diagramMarginX": 8, "diagramMarginY": 8}}}%%
sequenceDiagram
    participant Agent as Agent / CLI
    participant Svc as Bookmarks<br/>Service
    participant Idx as ServerIndex<br/>+ jj_lib
    participant DB as CompositeStore

    Agent->>Svc: LandCommit(project,<br/>commit C, rebase=true)
    loop Up to 8 CasConflict attempts
        Svc->>DB: Strong read main<br/>(M, version v)
        Svc->>Idx: is_ancestor(M, C)
        alt Fast-forward
            Svc->>DB: CAS main (M, v) -> (C, v+1)<br/>+ history row
        else Diverged and rebase=true
            Svc->>Idx: Replay linear M..C (<=64)<br/>MergedTree::merge +<br/>AbandonNewlyEmpty
            alt Conflict detected
                Svc-->>Agent: FAILED_PRECONDITION<br/>+ conflicted paths
            else All skipped or in M predecessors
                Svc-->>Agent: LandCommitResponse<br/>(M, version=v, changed=false)
            else Clean merge -> C'
                Svc->>DB: Write C', trees, blobs<br/>(verified actor attribution)
                Svc->>DB: CAS main (M, v) -> (C', v+1)<br/>+ history row
            end
        end
        alt CAS succeeded
            Svc-->>Agent: LandCommitResponse<br/>(landed, version=v+1)
        else CasConflict race
            Svc->>Svc: Jittered backoff,<br/>reload main
        end
    end
```

**Concrete scenario:** Two coding agents open workspaces in separate Repositories (`repo-a` and `repo-b`) inside Project `webapp`. Both `OpenWorkspace` calls omit `base_commit_id` and start on `main` (commit `M0`, version 1). Agent A edits `src/a.rs` and calls `LandCommit`; the server confirms `M0` is an ancestor of `A`, advances `main` to `A` (version 2), and appends an audit entry stamped with Agent A's verified identity. Agent B finishes editing `src/b.rs` based on `M0` and calls `LandCommit(rebase = true)`. The server detects `M0` is behind `A`, merges `src/b.rs` onto `A` in-process with zero conflicts, persists `B'` stamped with Agent B's identity, and advances `main` to `B'` (version 3). Neither agent rewrites the other's operation log, and any subsequent `Query` for `trunk()..@` in either Repository sees `B'` as `trunk()`.

### Access Control and Repository Sync

All `jj_server.v1.Bookmarks` handlers reach storage through [AuthorizedStoreFactory](../../server/src/auth/authorized_store.rs) and enforce `ProjectAccessPolicy`. Read-only methods (`GetProjectMain`, `GetGlobalBookmark`, `ListGlobalBookmarks`, `ListGlobalBookmarkHistory`) are registered in `is_read_only_grpc_path` ([server/src/auth/mod.rs](../../server/src/auth/mod.rs)) so `worker-for-actor` credentials can read while failing closed on every mutating RPC. Commit-scoped read tokens (`jjscs1.*`) remain denied across all `Bookmarks` RPCs.

When `--auth-enforce-actor-repo-suffix` is enabled in Milestone 1, confined `OidcActor` tokens are denied upfront with `PERMISSION_DENIED` on administrative and destructive project-bookmark mutations (`SetProjectDefaultBookmark`, `UpdateGlobalBookmarkPolicy`, `DeleteGlobalBookmark`, `SetGlobalBookmark(allow_non_fast_forward = true)`, and `SetGlobalBookmark` specifying an explicit initial `policy`). Fast-forward `SetGlobalBookmark` (`allow_non_fast_forward = false`, without an explicit `policy`) and `LandCommit` remain permitted for `OidcActor` callers under project protection policies and verified actor attribution until Milestone 2+ per-bookmark ACLs land; ordinary stale fast-forward attempts (`allow_non_fast_forward = false`) return `FAILED_PRECONDITION`.

`SyncGlobalBookmarks` verifies that `repo_id` belongs to `project_id` (`FAILED_PRECONDITION` on mismatch) and projects Project global bookmarks into the Repository's `View.remote_bookmarks`. An empty `remote_name` defaults to `"project"`; invalid remote names (containing `'@'`, `'/'`, whitespace, or control characters, exceeding the name length limit, or matching the reserved `"git"` remote `jj_lib::git::REMOTE_NAME_FOR_LOCAL_GIT_REPO`) fail with `INVALID_ARGUMENT`. Callers may pass an optional explicit `names` filter (capped per call), while unfiltered full syncs cap bookmark cardinality. Because `SyncGlobalBookmarks` mutates a Repository operation log, it requires repository-scoped write authorization, enforces OIDC actor repository-suffix checks, honors `ReconcileKillSwitch`, and snapshots `GlobalBookmarks` under the repository write lock (re-fetching on op-head CAS retries).

Newly projected remote bookmarks are written as `RemoteRefState::New` (untracked) while preserving any existing per-bookmark `RemoteRefState::Tracked` state (merging tracked updates into `View.local_bookmarks`), and synced commit targets are added to `View.head_ids` for visibility. When pruning a deleted bookmark, `SyncGlobalBookmarks` preserves `old_remote_ref.state` by writing `RemoteRef { target: RefTarget::absent(), state: old_remote_ref.state }`; if `old_remote_ref.is_tracked()`, it first merges `&RefTarget::absent()` into `View.local_bookmarks` via `merge_local_bookmark` so unmodified local bookmarks are removed (and `set_remote_bookmark` deletes the remote entry), while tracked bookmarks with local divergence retain an absent+tracked tombstone without dropping tracking.

## Current Implementation vs. Planned Evolution

### On `main` Today (Milestone 1 Baseline)

* **Per-repository bookmarks only:** Bookmarks exist only inside per-repository `View` payloads (`local_bookmarks` and `remote_bookmarks`). `Projects` has no default bookmark column, and no `GlobalBookmarks` or `GlobalBookmarkHistory` tables exist yet.
* **Workspace defaults and revsets:** `OpenWorkspace` in [server/src/workspace_actions/mod.rs](../../server/src/workspace_actions/mod.rs) defaults new workspaces without `base_commit_id` to `ROOT_COMMIT_ID`, and [server/src/workspace_actions/revset_eval.rs](../../server/src/workspace_actions/revset_eval.rs) initializes an empty `RevsetAliasesMap` without `trunk()` or `immutable_heads()`.

### Planned Implementation (Global Bookmarks Follow-Up Stack)

* **Storage and schemas:** Add `Projects.default_bookmark`, `GlobalBookmarks`, and `GlobalBookmarkHistory` across all four compiled `MetadataStore` backends (Memory, SQLite, PostgreSQL 17, Cloud Spanner) with additive migrations (including Spanner `ALTER TABLE Projects ADD COLUMN IF NOT EXISTS DefaultBookmark STRING(256)`), PostgreSQL `COLLATE "C"` bookmark names, and shared cross-backend contract tests.
* **Bookmarks gRPC service:** Add `jj_server.v1.Bookmarks` (`GetProjectMain`, `SetProjectDefaultBookmark`, `GetGlobalBookmark`, `ListGlobalBookmarks`, `SetGlobalBookmark`, `UpdateGlobalBookmarkPolicy`, `DeleteGlobalBookmark`, `ListGlobalBookmarkHistory`, `LandCommit`, `SyncGlobalBookmarks`) wired on the main gRPC port with `AuthorizedStore` checks, `OidcActor` administrative-mutation guards under `--auth-enforce-actor-repo-suffix`, bounded list caps, and `is_read_only_grpc_path` registration.
* **Workspaces integration:** Wire `OpenWorkspace` default-to-main bootstrapping, `trunk()` / `immutable_heads()` / `immutable()` / `mutable()` revset aliases, and `::trunk()` immutability guards across rewrite actions and `inline_changes` snapshotting on `RunActions` and `Query`.

### Planned Evolution (Milestone 2+)

* **High-velocity batched landing (merge queue):** At monorepo scale with hundreds of concurrent agents landing per second, place a durable per-project landing batcher behind `LandCommit` that partitions disjoint file diffs, builds one combined root-tree chain per batch, and advances `main` in one CAS transaction without changing the client RPC contract.
* **Per-bookmark write ACLs and deterministic approval gates:** Restrict who can advance `main` (for example, confining coding-agent OIDC actor tokens to `agents/<actor>/*` while requiring human reviewers or CI merge bots on `main`) and verify signed CI or review attestations before `LandCommit` advances protected bookmarks.
* **Watch streaming, CLI subcommands, and Git interop:** Add `WatchGlobalBookmarks` streaming notifications, `jj server bookmark` CLI subcommands, automatic default-bookmark capture in `jj server import-git`, reachability-based GC roots over active global bookmarks, and dynamic `HEAD` advertisement in Git export and Git Smart HTTP.

## Non-Negotiable Invariants

### DO

* Keep `GlobalBookmarks` and `GlobalBookmarkHistory` as top-level typed relational tables at the Project tier, outside every Repository's operation log and `View` (Global Bookmarks Follow-Up Stack).
* Key `GlobalBookmarkHistory` by `(ProjectId, Name, EntryId)` with an opaque 16-byte UUIDv4 `EntryId` and a unique index on `(ProjectId, Name, Version DESC)`, allocating the next strictly greater `version` on every transition (`CREATE`, `UPDATE`, `POLICY_UPDATE`, `DELETE`) and advancing `GlobalBookmarks.version` on `POLICY_UPDATE` (including `SetProjectDefaultBookmark(..., apply_mainline_policy = true)`) (Global Bookmarks Follow-Up Stack).
* Enforce write-before-publish ordering: verify the target `Commit` exists in `Commits(ProjectId, CommitId)` (and strip `secure_sig`/`raw_git_commit` while persisting merged blobs, rebased trees, and commits bottom-up in `LandCommit`) before updating `GlobalBookmarks` (Global Bookmarks Follow-Up Stack).
* Use strong reads for mutable bookmark lookups, run commit-graph ancestry walks, `require_linear_history` `::new_commit ~ ::old_commit` checks, and `LandCommit` tree merges outside database write transactions, then pin the atomic single-row DB CAS to the exact `(version, commit_id)` verified before the transaction (Global Bookmarks Follow-Up Stack).
* On PostgreSQL 17, run `READ COMMITTED` locking `projects` before `global_bookmarks(project_id, name)` `FOR UPDATE` (`FOR SHARE` on `projects` for `SetGlobalBookmark` and `DeleteGlobalBookmark`, `FOR NO KEY UPDATE` for `SetProjectDefaultBookmark`, and `FOR KEY SHARE` for `UpdateGlobalBookmarkPolicy`), `ON CONFLICT (project_id, name) DO NOTHING` plus `23505` handling on `(project_id, name, version)` (retrying unconstrained creates, mapping constrained races to `CasConflict`), `COLLATE "C"` on bookmark name columns, and `40001`/`40P01` retries; pair with short Cloud Spanner `run_rw_tx` and SQLite `BEGIN IMMEDIATE` transactions across all compiled backends with zero Cargo feature flags (Global Bookmarks Follow-Up Stack).
* Stamp `updated_by` on bookmarks and history rows and `actor-sub`/`actor-uid` on rebased `LandCommit` commits from verified server `CallerIdentity` (Global Bookmarks Follow-Up Stack).
* Route all `Bookmarks` RPCs through `AuthorizedStoreFactory`, register only read-only methods in `is_read_only_grpc_path`, keep commit-scoped tokens denied on all `Bookmarks` RPCs, and under `--auth-enforce-actor-repo-suffix` reject confined `OidcActor` calls upfront with `PERMISSION_DENIED` on `SetProjectDefaultBookmark`, `UpdateGlobalBookmarkPolicy`, `DeleteGlobalBookmark`, `SetGlobalBookmark(allow_non_fast_forward = true)`, and `SetGlobalBookmark` with an explicit `policy`, while returning `FAILED_PRECONDITION` on stale fast-forward attempts (`allow_non_fast_forward = false`) (Global Bookmarks Follow-Up Stack).
* Enforce `GlobalBookmarkPolicy` across `SetGlobalBookmark` and `LandCommit`: refuse deletion of whichever bookmark is bound as `Projects.default_bookmark`, refuse non-fast-forward updates on `fast_forward_only` bookmarks even when `allow_non_fast_forward` is set, attach mainline protection defaults via Phase 2 `FOR SHARE` when initializing `Projects.default_bookmark`, OR-enable those defaults (preserving `require_linear_history`) on existing bookmarks via `SetProjectDefaultBookmark(..., apply_mainline_policy = true)`, reject diverged `LandCommit(rebase = false)` with `FAILED_PRECONDITION` regardless of `fast_forward_only`, require `parents.len() == 1` on every replayed commit in `M..C`, fail immediately on pre-existing or merged conflicts under `reject_conflicted_commits`, and apply `EmptyBehavior::AbandonNewlyEmpty` with predecessor-based retry idempotency (Global Bookmarks Follow-Up Stack).
* Enforce `::trunk()` immutability guards across `Workspaces` rewrite actions (`rebase` and `squash` included) and `inline_changes` snapshotting on `RunActions`/`Query` (Global Bookmarks Follow-Up Stack).
* In `SyncGlobalBookmarks`, verify `repo_id` belongs to `project_id`, default empty `remote_name` to `"project"` while rejecting invalid or reserved `"git"` (`jj_lib::git::REMOTE_NAME_FOR_LOCAL_GIT_REPO`) names, snapshot `GlobalBookmarks` under the repository write lock (re-fetching on op-head CAS retries), add synced commits to `View.head_ids`, write new remote refs as `RemoteRefState::New`, and prune deleted bookmarks by preserving `old_remote_ref.state` (`RemoteRef { target: RefTarget::absent(), state: old_remote_ref.state }`, merging `&RefTarget::absent()` via `merge_local_bookmark` when `old_remote_ref.is_tracked()`) (Global Bookmarks Follow-Up Stack).
* Enforce per-bookmark write ACLs and deterministic signed approval gates outside every Repository operation log, and keep the `LandCommit` RPC wire contract stable when placing a batched merge queue behind it (Planned Evolution, Milestone 2+).

### DO NOT

* Store global bookmarks or protection policies inside any Repository operation log or `View` (Global Bookmarks Follow-Up Stack), or store per-bookmark ACLs there (Planned Evolution, Milestone 2+).
* Put sequential counters or owner usernames into primary keys of `GlobalBookmarks` or `GlobalBookmarkHistory`, or attach plain row-deletion TTLs to `GlobalBookmarkHistory` (Global Bookmarks Follow-Up Stack).
* Hold database write locks or Cloud Spanner read-write transactions open across commit-graph ancestry traversals or `BlobStore` I/O (Global Bookmarks Follow-Up Stack).
* Allow blind force pushes (non-fast-forward updates without an explicit `expected_version` or `expected_commit_id` precondition), allow any global bookmark (not only `main`, regardless of `reject_conflicted_commits`) to point to the virtual `ROOT_COMMIT_ID`, or allow creating or moving a bookmark with `reject_conflicted_commits` enabled to an unresolved conflicted commit (Global Bookmarks Follow-Up Stack).
* Take `FOR UPDATE` locks on `projects` for any bookmark write (including `DeleteGlobalBookmark`), reintroduce blanket `SERIALIZABLE` transactions on PostgreSQL, or feature-gate any metadata backend out of the default binary (Global Bookmarks Follow-Up Stack).
