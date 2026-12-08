# Global Bookmarks and Project Main Branch

## Summary

JJ Server isolates developers and agents in separate lightweight Repositories inside a shared Project ([Hierarchy](hierarchy.md)), avoiding op-log contention while leaving a Project without shared branch names or an authoritative integration line.

The planned Global Bookmarks follow-up stack (not yet on `main`) adds two Project-scoped primitives outside every Repository op log:

1. **Global Bookmarks (`GlobalBookmarks`, `GlobalBookmarkHistory`, `GlobalBookmarkReceipts`):** Top-level relational pointers keyed by `(ProjectId, Name)`. Updates will verify ancestry outside short write transactions, advance via compare-and-swap (CAS) on monotonic `version`, append UUIDv4-keyed audit rows `(ProjectId, Name, EntryId)`, and persist 7-day `LandCommit` `request_id` receipts atomically in the CAS transaction.
2. **Project Default Branch (`Projects.default_bookmark`):** Optional default bookmark (defaulting to `main`) in `GlobalBookmarks`. Creating it without an explicit policy will attach mainline defaults (`fast_forward_only`, `disallow_delete`, `reject_conflicted_commits`), binding will block deletion, `LandCommit` will rebase linear stacks (up to 64 commits, 8 CAS attempts), `OpenWorkspace` will bootstrap new workspaces onto it (keeping existing `@`), and thin-client revsets will inject `trunk()` and `immutable_heads()`.

Milestone 1 will restrict `SyncGlobalBookmarks` to `remote_name = "project"` (empty defaults to `"project"`, others fail `INVALID_ARGUMENT`) so pruning spares `@origin`/`@upstream`. Direct jj CLI users will set `revset-aliases."trunk()" = "main@project"` until Milestone 2+ adds per-bookmark ACLs, per-Repository overrides, and a landing batcher ([Considered Options and Trade-Offs](#considered-options-and-trade-offs)).

## Context and Constraints

Projects own immutable objects (`Commits`, `Trees`, `Symlinks`, `ProjectBlobs`), Repositories isolate mutable op logs (`OpHeads`, `Operations`, `Views`), and Workspaces track checkouts. Per-repository `View` bookmarks leave five gaps:

* **No default checkout base:** Creating a new workspace via `OpenWorkspace` without `base_commit_id` starts from `root()` unless an orchestrator supplies an integration commit out of band.
* **No shared `trunk()`:** Thin-client revset evaluation in [server/src/workspace_actions/revset_eval.rs](../../server/src/workspace_actions/revset_eval.rs) has no Project trunk anchor for `trunk()` and `immutable_heads()`.
* **Op-log rewind hazards:** Shared branches inside a Repository op log let `jj undo` or `jj op restore` revert `main` or branch protection ([Access Control](access-control.md)).
* **Concurrent landing loops:** Raw pointer CAS forces agents finishing disjoint edits from the same base into repeated fetch, rebase, and re-upload loops.
* **GC roots and Git interop:** Deleting ephemeral agent Repositories must not orphan `main`, and Git export or Smart HTTP needs an authoritative `HEAD` target.

## Decision

All tables, RPCs, and workspace hooks below specify the planned Milestone 1 stack (not yet on `main`).

### Architecture Overview

Global bookmarks will live at the Project tier alongside immutable objects, outside Repository op logs. Any commit in Repository A will be addressable by a global bookmark and readable from Repository B without copying objects or merging op logs.

<!--
Diagram styling: Light/Dark-adaptive jj palette flowchart TD (< 850px), basis arrows, cylinders for Project storage tables. Edit nodes/edges when GlobalBookmarks topology changes.
-->
```mermaid
%%{init: {"themeVariables": {"fontSize": "12px"}, "flowchart": {"curve": "basis", "nodeSpacing": 24, "rankSpacing": 56, "padding": 10, "subGraphTitleMargin": {"top": 6, "bottom": 12}}}}%%
flowchart TD
    classDef focalStore fill:#4051B5,stroke:#6C7EE1,stroke-width:1.5px,color:#FFFFFF;
    classDef metaStore fill:#4C7BD924,stroke:#4C7BD9,stroke-width:1.5px;
    classDef repo fill:#E07A3824,stroke:#D9732B,stroke-width:1.5px,rx:10,ry:10;

    RepoA("Repository A (Developer)<br/>OpLog A + @project refs"):::repo
    RepoB("Repository B (Coding Agent)<br/>OpLog B (isolated)"):::repo

    subgraph Project["Project Tier (Shared Namespace)"]
        GB[("GlobalBookmarks<br/>PK: (ProjectId, Name)")]:::focalStore
        ProjMeta[("Projects<br/>default_bookmark = main")]:::metaStore
        Commits[("Immutable Objects<br/>Commits, Trees, Symlinks,<br/>ProjectBlobs")]:::metaStore
        GBH[("GlobalBookmarkHistory<br/>PK: (ProjectId, Name, EntryId)")]:::metaStore
        GB -.->|"designated trunk in"| ProjMeta
        GB -->|"points to"| Commits
        GB -->|"appends audit row"| GBH
    end

    RepoA <-->|"SetGlobalBookmark / LandCommit<br/>SyncGlobalBookmarks (@project)"| GB
    RepoB <-->|"LandCommit (server-side rebase)<br/>OpenWorkspace base & trunk()"| GB

    style Project fill:#4C7BD908,stroke:#4C7BD955,stroke-width:1.5px,rx:12,ry:12
    linkStyle default stroke:#4C7BD9,stroke-width:1.5px
```

### Global Bookmarks, Versioning, and Policies

Bookmark names will be validated UTF-8 names (1 to 255 bytes) compatible with jj and Git syntax. Validation will reject exact `HEAD`, leading `-`, bare `@`, ASCII control characters including DEL, whitespace, leading/trailing `/`, trailing `.`, `..`, `//`, `@{`, Git metacharacters (`~ ^ : ? * [ \`), and `/`-delimited components starting with `.` or ending with `.lock`, matching `git_branch_ref_name` in [lib/src/git_bridge/refs.rs](../../lib/src/git_bridge/refs.rs) so every valid bookmark exports cleanly to Git. Git directory/file prefix collisions (`release` and `release/v1`) will resolve at Git export time. No global bookmark will point to `ROOT_COMMIT_ID`.

Each `GlobalBookmarks` row will store `commit_id`, monotonic `version` (starting at `1`), four-flag `GlobalBookmarkPolicy`, `description` (up to 1,024 UTF-8 bytes), server-stamped `updated_by` (`STRING(1024)` on [Cloud Spanner](https://cloud.google.com/spanner) for 339-character Kubernetes ServiceAccount subjects), and `updated_at_ms`:

* **`fast_forward_only`:** Will require the prior commit to be an ancestor of the new commit. While enabled, non-fast-forward moves will fail with `FAILED_PRECONDITION` even with `allow_non_fast_forward`; operators must relax the policy via `UpdateGlobalBookmarkPolicy` first. When disabled, fast-forward will stay the default unless `allow_non_fast_forward = true` pairs with `expected_version` or `expected_commit_id`, blocking blind force pushes.
* **`disallow_delete`:** Will block `DeleteGlobalBookmark` while enabled.
* **`reject_conflicted_commits`:** Will reject creates and moves to commits with `root_tree_id.len() != 1` (`Merge<TreeId>` conflict); enabling it on an existing bookmark will govern subsequent moves without checking its tip.
* **`require_linear_history`:** Will check every commit in `::new_commit ~ ::old_commit` under the walk budget, rejecting any commit with `parents.len() > 1`. Fast-forwards will walk single parents back to `old_commit`; non-fast-forward moves or rollbacks will stop at `::old_commit` so rollbacks pass without walking merges below the merge base. Creation will check `parents.len() <= 1`.

Every transition (`CREATE`, `UPDATE`, `POLICY_UPDATE`, `DELETE`) will advance `version` and append an immutable `GlobalBookmarkHistory` row keyed by `(ProjectId, Name, EntryId)` (16-byte UUIDv4 `EntryId`, unique `(ProjectId, Name, Version DESC)`). Advancing `version` on `POLICY_UPDATE` lets CAS catch concurrent policy tightening ([Short-Transaction Compare-and-Swap](#short-transaction-compare-and-swap)). `UpdateGlobalBookmarkPolicy` will accept optional `expected_version`, and `DeleteGlobalBookmark` optional `expected_version` and `expected_commit_id`. Recreating a deleted bookmark will advance `version` past its maximum history version. PostgreSQL 17 will use `COLLATE "C"` on `name` to match Spanner and SQLite UTF-8 order; list RPCs will cap `page_size` and response bytes.

### Short-Transaction Compare-and-Swap

Holding write locks or Spanner transactions across ancestry walks inflates lock duration. Mutable bookmark reads (`GetProjectMain`, `GetGlobalBookmark`, `ListGlobalBookmarks`, pre-write CAS) will be strong reads so lagging replicas never serve stale tips or false conflicts. `jj_server.v1.Bookmarks` will connect directly to jj-server ([Process Boundaries](process-boundaries.md)) or pass through jj-server-daemon uncached, never entering daemon L1/L2 caches. Because commits are immutable, mutations will run in two phases:

1. **Phase 1 (Read and verify outside the write transaction):** Strong-read the bookmark and target commit, validate policies, and run a generation-pruned, budget-bounded ancestry check via `ServerIndex` ([server/src/jj_lib_adapters/index/mod.rs](../../server/src/jj_lib_adapters/index/mod.rs)).
2. **Phase 2 (Atomic single-row CAS):** Open a short write transaction verifying project existence, checking or claiming `GlobalBookmarkReceipts`, locking `GlobalBookmarks` to assert Phase 1 `(version, commit_id)` equality (or absence on create), verifying target commit existence on transitions (write-before-publish), updating `GlobalBookmarks` and appending `GlobalBookmarkHistory` when changing state, and storing any receipt response. All gRPC handlers will issue constrained CAS so racing creates re-run Phase 1.

Each backend will run Phase 2 natively ([Portability and Scale](portability-and-scale.md)):

* **PostgreSQL 17 (`READ COMMITTED`):** Writes will lock `projects`, claim any `global_bookmark_receipts` row, then lock `global_bookmarks(project_id, name)` `FOR UPDATE` (preventing AB-BA deadlocks), never taking `FOR UPDATE` on `projects` (including deletes). `SetGlobalBookmark`, `LandCommit`, and `DeleteGlobalBookmark` will take `FOR SHARE` (blocking `SetProjectDefaultBookmark`'s `FOR NO KEY UPDATE`, compatible with concurrent writes and FKs); `UpdateGlobalBookmarkPolicy` will take `FOR KEY SHARE`. Bookmark create and recreate races will use `INSERT ... ON CONFLICT DO NOTHING` and SQLSTATE `23505` on `(project_id, name, version)`, mapping constrained CAS to `StoreError::CasConflict` (`ABORTED`) while unconstrained `MetadataStore` creates retry. Receipts will match [server/src/store/postgresstore/receipts.rs](../../server/src/store/postgresstore/receipts.rs): `INSERT ... ON CONFLICT (project_id, request_id) DO UPDATE ... WHERE created_at <= ... RETURNING 1` claims new or expired keys, fresh hits `SELECT` to replay or return `INVALID_ARGUMENT` (never `CasConflict`), and finalization writes `response` and prunes via `FOR UPDATE SKIP LOCKED`. Errors `40001` and `40P01` will use jittered retries.
* **Cloud Spanner:** Short serializable `run_rw_tx` transactions over `Projects`, `GlobalBookmarks`, `GlobalBookmarkHistory`, and `GlobalBookmarkReceipts`.
* **SQLite and In-Memory:** Single `BEGIN IMMEDIATE` transactions on SQLite and mutex-guarded transitions on `MemoryMetadataStore`.

### Special Treatment for Project `main`

`Projects.default_bookmark` will be a nullable column (`ALTER TABLE Projects ADD COLUMN IF NOT EXISTS DefaultBookmark STRING(256)` on Spanner, with matching additive migrations on PostgreSQL 17 and SQLite) resolving to `main` when unset. `SetProjectDefaultBookmark` will accept any valid non-empty name (`"main"` restores `main`), optional `expected_default_bookmark` CAS, and `apply_mainline_policy`. When `apply_mainline_policy = true` and the target exists, it will OR-enable `fast_forward_only`, `disallow_delete`, and `reject_conflicted_commits` while preserving `require_linear_history`, advancing `version` and appending `POLICY_UPDATE` if any flag changes without checking the tip; if absent, it will be a no-op until create-time defaults apply.

Milestone 1 uses one Project-wide default because a Project models one codebase; release-line Repositories will pass explicit `base_commit_id` and revsets until a Milestone 2+ per-Repository override lands. Existing Projects with only repository-local `main` need no backfill: new workspaces will keep bootstrapping at `root()` until global `main` is seeded via `SetGlobalBookmark` (or future `jj server import-git`).

The designated default bookmark will receive five server behaviors:

1. **Automatic mainline defaults:** `SetGlobalBookmark` will accept an optional initial policy only on create; existing policies will change only via `UpdateGlobalBookmarkPolicy` or `SetProjectDefaultBookmark(..., apply_mainline_policy = true)`. Initializing `Projects.default_bookmark` without an explicit policy or via `LandCommit` will enable `fast_forward_only`, `disallow_delete`, and `reject_conflicted_commits`, using the Phase 2 `FOR SHARE` check on `projects` and re-checking `reject_conflicted_commits` (or returning `CasConflict`) if default status changed since Phase 1.
2. **Binding-level deletion guard:** `DeleteGlobalBookmark` will fail with `FAILED_PRECONDITION` while the name matches `default_bookmark`, regardless of `disallow_delete`.
3. **Workspace bootstrapping:** Creating a new workspace with empty `base_commit_id` in `OpenWorkspace` will resolve `Projects.default_bookmark` and create an empty `@` commit on top when initialized, falling back to `root()` on unseeded Projects. Reopening an existing workspace without `base_commit_id` keeps its current `@` ([server/src/workspace_actions/mod.rs](../../server/src/workspace_actions/mod.rs)).
4. **Revset `trunk()` and immutability guards:** Thin-client `Workspaces` will inject `trunk()`, `builtin_immutable_heads()`, `immutable_heads()`, `immutable()`, and `mutable()` bound to the Project default commit (or `root()` when uninitialized). `ServerIndex` resolves any Project commit without local index builds, so `trunk()..@` will work across sibling Repositories without sync. Rewrite actions (`describe`, `commit`, `edit`, `rebase`, `squash`, `abandon`, `restore`) and `inline_changes` snapshotting on `RunActions`/`Query` when `@` is in `::trunk()` will fail `FAILED_PRECONDITION` (`rebase` checks `sources`, `revisions`, `insert_before`, and rebased `insert_after` children; `squash` checks `sources` and `destination`). After fast-forward landing `@` onto `main`, clients will run `new` with empty `inline_changes` before editing. Milestone 1 `builtin_immutable_heads()` will bind only to `trunk()`, not `untracked_remote_bookmarks()`. Because `SyncGlobalBookmarks` will write `@project` refs while `jj-cli` 0.48 `trunk()` (`cli/src/config/revsets.toml`) checks `origin`/`upstream`, direct jj CLI users will set `revset-aliases."trunk()" = "main@project"` until a Milestone 2+ `jj server` helper automates it.
5. **Server-side landing (`LandCommit`):** `LandCommit` will enforce `GlobalBookmarkPolicy` (`reject_conflicted_commits`, `require_linear_history`) across create, fast-forward, and rebase paths, writing optional `request_id` receipts atomically in Phase 2 on every `OK` outcome, including no-ops ([Retry Idempotency and Request Receipts](#retry-idempotency-and-request-receipts)). `C == M` will return an `OK` no-op (`changed = false, rebased = false`, current `version`), still persisting its Phase 2 receipt when `request_id` is set; strict ancestors of `M` or diverged commits with `rebase = false` will fail `FAILED_PRECONDITION` regardless of `fast_forward_only`. Absent bookmarks will be created at the next monotonic version (`1` or `max_history_version + 1`), attaching mainline defaults for `Projects.default_bookmark`.

   With `rebase = true` on disjoint diverged edits, `LandCommit` will replay linear stack `M..C` (capped at 64 commits, each with `parents.len() == 1`) onto `M` via `jj_lib` `MergedTree::merge` and `EmptyBehavior::AbandonNewlyEmpty`. Non-linear stacks, >64 commits, merge conflicts (returning conflicting paths), and pre-existing or merged conflicts under `reject_conflicted_commits` will fail `FAILED_PRECONDITION`. Commits whose diffs are already in `M` will be skipped; if all commits are skipped, or `M..C` is a single originally empty commit in `M.predecessors`, `LandCommit` will return an `OK` no-op (`changed = false, rebased = false`, pointing at `M`). Whenever `request_id` is set, all three `OK` no-op paths will still run Phase 2 to claim `GlobalBookmarkReceipts`, assert `(version, commit_id)` unchanged without bumping `version` or appending `GlobalBookmarkHistory` (retrying on `CasConflict` if `M` moved), and commit the `changed = false` receipt. Surviving rebased commits will strip `secure_sig`/`raw_git_commit`, stamp verified `actor-sub`/`actor-uid`, and persist blobs, trees, and commits bottom-up before Phase 2 CAS.

   `LandCommit` will retry only `CasConflict` up to 8 attempts with jittered backoff, failing fast on `DEADLINE_EXCEEDED`, `RESOURCE_EXHAUSTED`, `FAILED_PRECONDITION`, `PERMISSION_DENIED`, `INVALID_ARGUMENT`, and cancellation, and returning `ABORTED` on exhaustion. Milestone 1 targets a few landings per minute per Project (planned Milestone 2+ reachability GC will reclaim lost-race objects); high-contention fleets will move to the Milestone 2+ landing batcher. `LandCommit` will leave the lander's op log untouched, returning `landed_commit_id` (`C'`); after a rebased land, callers will call `SyncGlobalBookmarks` (or read `trunk()`), move `@` onto `C'`, and abandon local `C` to avoid divergence.

<!--
Diagram styling: Mermaid sequenceDiagram using the Light/Dark-safe jj base theme matching oplog-reconciliation.md. Wrap labels under 850px.
-->
```mermaid
%%{init: {"theme": "base", "themeVariables": {"fontSize": "12px", "primaryColor": "#223052", "primaryBorderColor": "#4C7BD9", "primaryTextColor": "#EDF2FA", "lineColor": "#4C7BD9", "actorBkg": "#4051B5", "actorBorder": "#6C7EE1", "actorTextColor": "#FFFFFF", "actorLineColor": "#4C7BD9", "signalColor": "#4C7BD9", "signalTextColor": "#4C7BD9", "labelBoxBkgColor": "#223052", "labelBoxBorderColor": "#4C7BD9", "labelTextColor": "#EDF2FA", "loopTextColor": "#4C7BD9", "noteBkgColor": "#223052", "noteBorderColor": "#4C7BD9", "noteTextColor": "#EDF2FA", "activationBkgColor": "#223052", "activationBorderColor": "#4C7BD9", "sequenceNumberColor": "#FFFFFF"}, "sequence": {"actorMargin": 16, "width": 120, "height": 42, "boxMargin": 14, "boxTextMargin": 8, "messageMargin": 34, "diagramMarginX": 8, "diagramMarginY": 8}}}%%
sequenceDiagram
    participant Agent as Agent / CLI
    participant Svc as Bookmarks<br/>Service
    participant Idx as ServerIndex<br/>+ jj_lib
    participant DB as CompositeStore

    Agent->>Svc: LandCommit(project,<br/>commit C, rebase=true,<br/>optional request_id)
    loop Up to 8 CasConflict attempts
        opt request_id set
            Svc->>DB: Strong read receipt<br/>(ProjectId, RequestId)
            alt Fresh match
                Svc-->>Agent: Stored LandCommitResponse<br/>(replayed=true)
            else Payload mismatch
                Svc-->>Agent: INVALID_ARGUMENT
            end
        end
        Svc->>DB: Strong read main<br/>(M, version v)
        Svc->>Idx: is_ancestor(M, C)
        alt C == M (no-op)
            Svc->>DB: If request_id set, claim receipt<br/>and assert (M, v) unchanged<br/>(no version or history bump)
        else Fast-forward (C != M)
            Svc->>DB: Claim receipt, CAS main<br/>(M, v) -> (C, v+1) + history
        else Diverged and rebase=true
            Svc->>Idx: Replay linear M..C (<=64)<br/>MergedTree::merge +<br/>AbandonNewlyEmpty
            alt Conflict detected
                Svc-->>Agent: FAILED_PRECONDITION<br/>+ conflicted paths
            else All skipped or empty C in M.predecessors
                Svc->>DB: If request_id set, claim receipt<br/>and assert (M, v) unchanged<br/>(no version or history bump)
            else Clean merge -> C'
                Svc->>DB: Write blobs, trees, C'<br/>(verified actor attribution)
                Svc->>DB: Claim receipt, CAS main<br/>(M, v) -> (C', v+1) + history
            end
        end
        alt Mutating CAS succeeded
            Svc-->>Agent: LandCommitResponse<br/>(landed, version=v+1)
        else No-op succeeded
            Svc-->>Agent: LandCommitResponse<br/>(M, version=v, changed=false)
        else Receipt race matched
            Svc-->>Agent: Stored LandCommitResponse<br/>(replayed=true)
        else Receipt race mismatch
            Svc-->>Agent: INVALID_ARGUMENT
        else CasConflict race
            Svc->>Svc: Jittered backoff,<br/>next attempt
        end
    end
```

**Concrete scenario (planned):** Agents A and B open new workspaces in `repo-a`/`repo-b` under `webapp` without `base_commit_id`, starting on `main` (`M0`, v1). Agent A lands `A` (v2) with a `request_id`. Agent B edits `src/b.rs` into `B` and calls `LandCommit(rebase = true, request_id = ...)`. The server rebases onto `A`, persists `B'` attributed to Agent B, advances `main` to `B'` (v3) with a receipt, and returns `B'` without touching `repo-b`'s op log. `trunk()` returns `B'` in both Repositories; Agent B syncs, moves `@` onto `B'`, and abandons `B`.

### Retry Idempotency and Request Receipts

Comparing current state cannot separate a lost-response retry from a new call after an intervening write restores the precondition ([Request Receipts for Workspace Writes](oplog-reconciliation.md#request-receipts-for-workspace-writes)). In Milestone 1, `LandCommit` will accept an optional opaque `request_id` (up to 64 bytes) in top-level `GlobalBookmarkReceipts`, keyed by `(ProjectId, RequestId)` storing `(Method, Fingerprint, Response, CreatedAt)`, with `Fingerprint` hashing normalized `(method, bookmark_name, commit_id, rebase)` like `RequestReceipts`. Before each attempt and in Phase 2 before asserting `(version, commit_id)` equality, the server will strong-read or claim `(ProjectId, RequestId)`: a fresh (< 7 days) match will replay `LandCommitResponse` (`replayed = true`) without re-rebasing or mutating `GlobalBookmarks`; a mismatch will fail `INVALID_ARGUMENT` (never `CasConflict`). Matching `RequestReceipts` in [server/src/store/postgresstore/workspaces.rs](../../server/src/store/postgresstore/workspaces.rs), every `OK` `LandCommit` with `request_id` set will persist its receipt in Phase 2, including no-ops (`C == M`, all-skipped `AbandonNewlyEmpty`, single originally empty `C` in `M.predecessors`), verifying project existence, locking `GlobalBookmarks` to assert `(version, commit_id)` unchanged without bumping `version` or appending `GlobalBookmarkHistory` (retrying on `CasConflict` if `M` moved), and committing `changed = false`. Atomic Phase 2 receipts close revert-ABA (retries after revert `R` never re-land `C`), empty-commit duplication, and key-reuse gaps, and provide Milestone 2+ batcher identity. Matching 7-day retention, Spanner will use `ROW DELETION POLICY` on `CreatedAt` (test-verified against the server constant), while PostgreSQL 17 (`FOR UPDATE SKIP LOCKED`) and SQLite will prune up to 16 expired Project receipts per receipt-writing transaction. Callers omitting `request_id` will skip Phase 2 on no-ops and rely on `AbandonNewlyEmpty` and single-commit `M.predecessors` deduplication.

Monotonic `GlobalBookmarks.version` will never repeat across updates, policy changes, or delete-recreate cycles, protecting callers pinning `expected_version` without re-reading between retries. Milestone 1 writes without `expected_version` (`SetProjectDefaultBookmark`, and unconstrained or `expected_commit_id`-only `SetGlobalBookmark`, `UpdateGlobalBookmarkPolicy`, and `DeleteGlobalBookmark`) will remain exposed to lost-response ABA until Milestone 2+ extends `GlobalBookmarkReceipts` to all `Bookmarks` RPCs.

### Access Control and Repository Sync

All `jj_server.v1.Bookmarks` handlers will reach storage through [AuthorizedStoreFactory](../../server/src/auth/authorized_store.rs) and enforce `ProjectAccessPolicy`. Read-only RPCs (`GetProjectMain`, `GetGlobalBookmark`, `ListGlobalBookmarks`, `ListGlobalBookmarkHistory`) will register in `is_read_only_grpc_path` ([server/src/auth/mod.rs](../../server/src/auth/mod.rs)) so `worker-for-actor` reads while failing closed on writes. Commit-scoped tokens (`jjscs1.*`) will stay denied across all `Bookmarks` RPCs.

Under `--auth-enforce-actor-repo-suffix` in Milestone 1, confined `OidcActor` tokens will fail `PERMISSION_DENIED` on admin and destructive writes: `SetProjectDefaultBookmark`, `UpdateGlobalBookmarkPolicy`, `DeleteGlobalBookmark`, `SetGlobalBookmark(allow_non_fast_forward = true)`, and `SetGlobalBookmark` with an explicit `policy`. Fast-forward `SetGlobalBookmark` (`allow_non_fast_forward = false`, no explicit `policy`) and `LandCommit` will stay permitted (stale fast-forwards fail `FAILED_PRECONDITION`). Confined agents can still advance `main`, an accepted Milestone 1 risk mitigated by mainline defaults, `reject_conflicted_commits`, optional `require_linear_history`, `updated_by`, and append-only `GlobalBookmarkHistory` until Milestone 2+ per-bookmark write ACLs.

`SyncGlobalBookmarks` will verify `repo_id` belongs to `project_id` (`FAILED_PRECONDITION` on mismatch) and project global bookmarks into `View.remote_bookmarks`. Milestone 1 will accept only `remote_name = "project"` (empty defaults to `"project"`; others fail `INVALID_ARGUMENT`) so pruning never removes `@origin`, `@upstream`, or their tracked local bookmarks. Callers may pass a capped `names` filter; unfiltered syncs will enforce a cardinality cap, failing closed with `FAILED_PRECONDITION`. Because it mutates a Repository op log, `SyncGlobalBookmarks` will require repo write auth, OIDC repo-suffix checks, `ReconcileKillSwitch`, and the repo write lock, loading `OpHeads` before strong-reading `GlobalBookmarks` on every CAS attempt so concurrent replicas never rewind `@project`.

Newly projected refs will start as `RemoteRefState::New` while preserving `RemoteRefState::Tracked`, merging tracked updates into `View.local_bookmarks`, and adding targets to `View.head_ids`. Pruning will remove absent `@project` entries only within `names` when filtered, writing `RemoteRef { target: RefTarget::absent(), state: old_remote_ref.state }` and merging `&RefTarget::absent()` via `merge_local_bookmark` when tracked so unmodified local bookmarks vanish while diverged ones keep an absent tracked tombstone.

## Considered Options and Trade-Offs

| Decision | Chosen Approach (Planned) | Rejected Alternatives |
| :--- | :--- | :--- |
| Storage | Top-level `GlobalBookmarks`, `GlobalBookmarkHistory`, and `GlobalBookmarkReceipts` outside Repository OpLogs. | Repository-local or shared-Repo OpLog branches (`OpHeads` contention; `jj undo`/`op restore` rewinds `main` and policies). |
| Main branch | Configurable `Projects.default_bookmark` (defaulting to `main`) into `GlobalBookmarks`. | Separate `main` table or `Projects.main_commit_id` (splits refs, policies, and history); convention-only `main`. |
| History PK | `(ProjectId, Name, EntryId)` with UUIDv4 `EntryId` and unique `(ProjectId, Name, Version DESC)`. | `(ProjectId, Name, Version)` PK (sequential counter violates [Hierarchy](hierarchy.md)). |
| Synced remote | Restrict `SyncGlobalBookmarks` to `remote_name = "project"` (`main@project`) in Milestone 1. | Reusing `origin` or arbitrary `remote_name` (pruning removes `@origin`/`@upstream`); `global` (ambiguous across Projects). |
| Landing | Stateless `LandCommit` (linear rebase, 8-attempt CAS, `request_id` receipts), preserving the Milestone 2+ RPC boundary. | Full Milestone 1 merge queue (premature queue/worker complexity); fast-forward-only CAS forever (retry storms). |

Accepted Milestone 1 trade-offs:

* **Confined agent writes on `main`:** Confined `OidcActor` tokens can advance `main` via fast-forward `SetGlobalBookmark` or `LandCommit`, mitigated by mainline defaults, `updated_by`, and append-only history until Milestone 2+ per-bookmark ACLs.
* **Direct jj CLI `trunk()`:** `SyncGlobalBookmarks` writes `@project` refs while `jj-cli` 0.48 `trunk()` checks `origin`/`upstream`; direct CLI users set `revset-aliases."trunk()" = "main@project"` until Milestone 2+.
* **Single Project-wide default:** Release-branch repositories pass explicit `base_commit_id` and revsets until a Milestone 2+ per-Repository override lands.
* **Optimistic CAS ceiling:** 8-attempt `LandCommit` targets a few landings per minute per Project (Milestone 2+ reachability GC reclaims lost-race objects); high-contention fleets move to the Milestone 2+ batcher.

## Current Implementation vs. Planned Evolution

### On `main` Today (Milestone 1 Baseline)

* **Per-repository bookmarks only:** Bookmarks live only in per-repository `View` payloads (`local_bookmarks`, `remote_bookmarks`); `Projects.default_bookmark`, `GlobalBookmarks`, `GlobalBookmarkHistory`, and `GlobalBookmarkReceipts` do not exist.
* **Workspace defaults and revsets:** `OpenWorkspace` ([server/src/workspace_actions/mod.rs](../../server/src/workspace_actions/mod.rs)) defaults omitted `base_commit_id` to `ROOT_COMMIT_ID` only for new workspaces (reopening keeps `@`); [server/src/workspace_actions/revset_eval.rs](../../server/src/workspace_actions/revset_eval.rs) uses an empty `RevsetAliasesMap`.

### Planned Implementation (Global Bookmarks Follow-Up Stack)

* **Schemas:** Add `Projects.default_bookmark`, `GlobalBookmarks`, `GlobalBookmarkHistory`, and `GlobalBookmarkReceipts` (7-day retention: Spanner `ROW DELETION POLICY`, opportunistic PG/SQLite pruning) across all four compiled backends with PostgreSQL `COLLATE "C"` and contract tests.
* **Bookmarks service:** Expose `jj_server.v1.Bookmarks` with `AuthorizedStore`, `OidcActor` admin guards, `LandCommit` `request_id` receipts and 8-attempt CAS retries, `SyncGlobalBookmarks` (`remote_name = "project"` only), bounded list caps, and `is_read_only_grpc_path`.
* **Workspaces:** Wire `OpenWorkspace` new-workspace bootstrapping, thin-client `trunk()`/`immutable_heads()`/`immutable()`/`mutable()`, and `::trunk()` guards across rewrites and `inline_changes`.

### Planned Evolution (Milestone 2+)

* **Batched landing queue:** Place a durable per-project landing batcher behind `LandCommit`, partitioning disjoint diffs and reusing `request_id` as submission identity.
* **Receipts on remaining writes:** Extend `GlobalBookmarkReceipts` (`request_id`, reusing `Method` and method-tagged `Fingerprint`) to `SetProjectDefaultBookmark`, `SetGlobalBookmark`, `UpdateGlobalBookmarkPolicy`, and `DeleteGlobalBookmark`.
* **Per-bookmark ACLs and release-line overrides:** Confine agent tokens to `agents/<actor>/*`, require human/CI authority and signed attestations on `main`, and add optional per-Repository upstream bookmark overrides.
* **Watch, CLI, and Git interop:** Add `WatchGlobalBookmarks`, `jj server bookmark` commands, a `jj server` CLI `trunk()` helper, `import-git` default capture, global-bookmark GC roots, and dynamic Git `HEAD`.

## Non-Negotiable Invariants

Items without a milestone tag apply to the planned Global Bookmarks follow-up stack.

### DO

* Store `GlobalBookmarks`, `GlobalBookmarkHistory`, and `GlobalBookmarkReceipts` in top-level Project tables outside Repository op logs and `View`.
* Key `GlobalBookmarkHistory` by `(ProjectId, Name, EntryId)` (UUIDv4 `EntryId`, unique `(ProjectId, Name, Version DESC)`), advancing `version` on every transition; validate names per `git_branch_ref_name` (rejecting `HEAD` and leading `-`).
* Enforce write-before-publish (`Commits` check), strip `secure_sig`/`raw_git_commit`, stamp verified `actor-sub`/`actor-uid`, and persist rebased objects bottom-up before Phase 2 CAS.
* Strong-read mutable bookmarks, run Phase 1 checks and `LandCommit` merges outside write transactions, pin Phase 2 CAS to Phase 1 state, retry `LandCommit` only on `CasConflict` (up to 8 attempts, jittered backoff), and leave the lander's op log untouched.
* Check optional `LandCommit` `request_id` receipts (`GlobalBookmarkReceipts(ProjectId, RequestId)` with `Method`, method-tagged `Fingerprint`, `Response`, `CreatedAt`) before each attempt and Phase 2 CAS, persisting atomically on every `OK` outcome (including `C == M`, all-skipped, and single empty `M.predecessors` no-ops by asserting `(version, commit_id)` unchanged without bumping `version`/history; 7-day retention via Spanner `ROW DELETION POLICY`, PG `FOR UPDATE SKIP LOCKED`, SQLite pruning), replaying fresh matches and rejecting mismatches (`INVALID_ARGUMENT`, never `CasConflict`).
* Compile all four backends without feature flags: PostgreSQL `READ COMMITTED` locking `projects` (`FOR SHARE`/`FOR NO KEY UPDATE`/`FOR KEY SHARE`) before receipt claims and `global_bookmarks` `FOR UPDATE`, `ON CONFLICT DO NOTHING` + `23505` for bookmark create/recreate races, `ON CONFLICT DO UPDATE ... WHERE created_at <= ...` + `FOR UPDATE SKIP LOCKED` for receipts, `COLLATE "C"`, and `40001`/`40P01` retries; Spanner `run_rw_tx`; SQLite `BEGIN IMMEDIATE`.
* Route `Bookmarks` RPCs via `AuthorizedStoreFactory`, register only read-only RPCs in `is_read_only_grpc_path`, deny `jjscs1.*`, stamp `updated_by`, and reject confined `OidcActor` admin/non-FF/explicit-policy writes (`PERMISSION_DENIED`) under `--auth-enforce-actor-repo-suffix`.
* Enforce `GlobalBookmarkPolicy` on `SetGlobalBookmark` and `LandCommit`: block deleting `default_bookmark`, enforce `fast_forward_only` and `reject_conflicted_commits`, attach mainline defaults via Phase 2 `FOR SHARE`, reject diverged `rebase = false` and non-linear or >64-commit stacks, and apply `AbandonNewlyEmpty` with single-commit `M.predecessors` no-ops.
* Bootstrap only new `OpenWorkspace` checkouts onto `Projects.default_bookmark` (keeping `@` on reopen) and enforce `::trunk()` guards across `Workspaces` rewrites (`rebase`/`squash`) and `inline_changes`.
* In `SyncGlobalBookmarks`, verify repo-to-project binding, accept only empty or `"project"` `remote_name` in Milestone 1 (`INVALID_ARGUMENT` otherwise), fail closed on cap overflow, load `OpHeads` before strong-reading `GlobalBookmarks` under the repo lock, write new refs as `RemoteRefState::New`, add targets to `View.head_ids`, and prune absent `@project` refs in scope (merging `&RefTarget::absent()` when tracked).
* Enforce per-bookmark ACLs and signed approval gates outside op logs, keeping `LandCommit` (`request_id` included) wire-compatible behind a landing batcher (Milestone 2+).

### DO NOT

* Store global bookmarks, policies, or per-bookmark ACLs (Milestone 2+) in any Repository op log or `View`.
* Put sequential counters or usernames in `GlobalBookmarks` or `GlobalBookmarkHistory` PKs, or put TTLs on `GlobalBookmarkHistory` (only ephemeral `GlobalBookmarkReceipts` uses a 7-day TTL).
* Hold write locks or Spanner transactions across ancestry walks or `BlobStore` I/O, or cache mutable tips in jj-server-daemon caches.
* Allow blind force pushes, accept `HEAD` or `-`-prefixed names, point a bookmark to `ROOT_COMMIT_ID`, or point a `reject_conflicted_commits` bookmark at a conflicted commit.
* Accept any `SyncGlobalBookmarks` `remote_name` other than empty or `"project"` in Milestone 1 (protecting `@origin`/`@upstream`), mutate the lander's op log inside `LandCommit`, or omit `GlobalBookmarkReceipts` persistence on `OK` `LandCommit` no-ops when `request_id` is set.
* Take `FOR UPDATE` on `projects` for bookmark writes (including delete), use blanket `SERIALIZABLE` on PostgreSQL, or feature-gate any metadata backend.
