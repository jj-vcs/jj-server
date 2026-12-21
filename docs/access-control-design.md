# Project and Repository Access Control Design

## Summary

**Status: draft, not agreed.** Approving the [Google Sign-In Design](google-sign-in-design.md) does not approve this page. Only the interfaces N1 to N10 ship with sign-in; roles, grants, the permission table, storage, and A0 to A7 need their own decision, which A0 records.

A Project is the unit of sharing. Everyone with Project read access can see its objects and repository state, and each Repository has its own writers, so agents share content without one agent changing another's workspace. Everything below is planned. [Authentication](decisions/authentication.md) and [Google Sign-In Design](google-sign-in-design.md) decide who can use the server; this design decides what admitted callers can do.

* **Modes:** Each Project is `open`, as every Project behaves on `main`, or `restricted`, where each action needs a grant. Restricted mode stays disabled until the [activation checklist](#activation-checklist) passes.
* **Roles:** Project `reader`, `contributor`, and `admin`; Repository `writer` and `owner`; a separate Repository `delete` permission that only a server admin grants. Server admins exist only in the admission configuration.
* **Principals:** A grant names a principal, the pair of canonical issuer and subject, or a verified email that pins to a subject on first match.
* **Evaluation:** Credential restrictions are checked first and no role lifts them; then at least one grant must allow the action.
* **Storage:** Grants live in non-versioned `MetadataStore` tables outside the op log, so `jj undo` and `jj op restore` cannot revert a revocation, as [Access Control](decisions/access-control.md#non-versioned-repository-acls) requires.

Labels S2, S4, and C4 name changes in the [Google Sign-In Design change list](google-sign-in-design.md#change-list-and-acceptance-criteria). A0 to A7 name the changes in [Rollout](#rollout), and N1 to N10 the items in [Authentication Integration](#authentication-integration).

## Project Modes

| Mode | Who Can Work Here |
| :--- | :--- |
| Open | Every admitted member can contribute and write repository state, subject to credential restrictions. Existing Projects start here. |
| Restricted | Each action needs a grant. A contributor can create a Repository but needs separate authority to change someone else's Repository. |

Opening a restricted Project expands access for every admitted member. Only a Project or server admin can do it, and the change is audited.

## Roles and Permissions

| Resource | Role | Permissions |
| :--- | :--- | :--- |
| Server | `admin` (admission configuration only) | Every grant-side permission, on every resource |
| Project | `reader` | Read immutable objects; read repository state in the Project |
| Project | `contributor` | Reader, plus write immutable objects, create Repositories, and fast-forward or land onto Project bookmarks |
| Project | `admin` | Contributor, plus manage Project grants and mode, grants and ownership of its Repositories, and delete, force-move, or change the policy of Project bookmarks |
| Repository | `writer` | Mutate that Repository: operations, views, op heads, workspaces |
| Repository | `owner` | Writer, plus manage that Repository's writers. Implicit and non-revocable while owner. |
| Repository | `delete` | Delete this Repository. Only a server admin may grant this permission. |

A Project admin can transfer ownership to themselves and therefore has effective write access throughout the Project. Owners and recorded delegators keep write access while they hold those positions. Only a server admin can issue or revoke a delete grant. Neither ownership nor its transfer confers deletion rights.

## Grant Holders

A principal is the pair (canonical issuer, subject).

| Caller | Principal | Notes |
| :--- | :--- | :--- |
| Google user | (Google issuer, numeric `sub`) | Email is an attribute |
| Google service account | (Google issuer, numeric `sub`) | Granted by subject only: a deleted and recreated account reuses its email. Admission may still admit it by email, for membership only, as [Authentication](decisions/authentication.md#authentication-admission-and-authorization) allows. |
| Agent Substrate actor | (IdP issuer, `sub`) | Actor name and space stay attributes |
| Kubernetes service account | (configured cluster identity, account) | No cluster identity means no principal and no table grant. Open question: whether the subject should be the account's UID, which distinguishes accounts recreated under the same name, is not decided. TokenReview returns the UID and the server reads it, but admission compares names only; until that changes, the reuse risk is an [accepted risk](decisions/authentication.md#accepted-risks). |
| Static token, commit-scoped token | None | Never hold a grant |

### Grant Row Kinds

| Kind | Matches | Use |
| :--- | :--- | :--- |
| `subject` | Exactly one principal | The stable form |
| `verified_email` | A Google user with that verified email and `hd` present | Operators know emails, not subjects |
| `authenticator` | Any principal admitted through one authenticator; Project roles only | Lets a Substrate Project stay shared among its actors without groups |
| `group` (later) | Through the resolver the design reserves | |

The `authenticator` kind is the one group-like grant in the first release. [Access Control](decisions/access-control.md#non-versioned-repository-acls) starts with individual grants because group grants widen the blast radius, and allows this kind because admission already bounds its set to the principals the configuration admits. Group grants that an outside directory resolves, such as Google Groups, stay later.

A verified email serves an operator who does not know the subject. It is normalized as admission normalizes it. On first match, the server records the subject in a version-checked transaction and audits the change, then refuses later matches from other subjects. Until the first match, reassignment remains a risk. Service accounts use subject grants.

A future `whoami` call will return the canonical principal. For delegated work, `on_behalf_of` comes only from verified claims. Both the human and the agent must have permission, within the token's scope.

## Project Creation

S4 enforces [the creation policy](decisions/authentication.md#project-creation) on direct and implicit paths: admins, `create_projects` on a section or a `google.users.rules` entry, and `project_creator_subjects`, with Google service accounts named by subject only. Giving every member creation rights would let the first agent to open a workspace claim a shared Project. The platform creates the Project and grants `contributor` to the actors' authenticator.

Before activation, new Projects start open. After activation, new config-mode Projects default to restricted. Legacy Projects remain open.

From A2, the creator's Project admin grant is inserted in the same transaction as the new Project when a principal exists. A caller without a principal cannot create a restricted Project. Existing Projects, including those created between S4 and A2, receive no automatic grant. Server admins assign initial grants through A3 before switching modes. Registration logs are never replayed into grants. An upgrade test covers pre-A2 rows, a new creation, and a repeated registration that leaves the original admin unchanged.

## Authorization

For each request, the server resolves the resource and checks every credential restriction. If any restriction fails, it denies the request. Otherwise it requires at least one grant from the server role, Project mode, grant tables, ownership, delegation, or a scoped commit token.

For example, a legacy worker may have the admin role and still be read-only. A Kubernetes allowlist limits where an account may work, and a listed account still needs a grant in a restricted Project.

### Caller Types and Authorization Interface

```rust
enum Caller<'a> {
    AuthDisabled,                                              // built only from the layer's config
    Identified(&'a CallerIdentity, Option<&'a CommitTokenScope>),
    System(SystemPurpose),                                     // named internal lookups only
}
enum Permission { ObjectRead, ObjectWrite, RepoStateRead, RepoStateWrite, RepoCreate, RepoDelete,
                  ProjectCreate, GrantManage, ServerStats }
enum Resource<'a> { Server, Namespace(&'a str), Project(&'a str), Repository(&'a str) }
struct AccessRequest<'a> { permission: Permission, resource: Resource<'a>, path: Option<&'a str> }

async fn authorize(caller: Caller<'_>, req: AccessRequest<'_>) -> Result<Granted, Status>;
```

* **Caller Cases:** `Caller` separates three cases. `AuthDisabled` allows, and is constructed only from the layer's configuration. A request with the layer enabled and no identity is denied. `System` is a named capability limited to binding lookups, with a test that it is used only for cache eviction.
* **Commit Tokens:** Passed in with their scope. The scope is a grant (`ObjectRead` on its Project) and a constraint (only that commit's reachable objects, enforced as on `main` in the handler, using the scope carried by `Granted`).
* **Static Tokens:** In config mode they reach only `open` Projects.
* **Unforgeable Grants:** `Granted` is typed by permission, and its constructor is private to the auth module, so a read grant cannot feed a write. Before activation, every store call takes `&Granted` and uses the `*_for_project` variants, which re-verify the binding inside the operation's transaction, and the store never resolves the namespace itself. S4 ships only part of this (N4).
* **Namespace Resolution:** A namespace string may be a Project or a Repository ID. Before activation it is resolved before the decision, for every caller; S4 resolves it only for callers under the service-account policy (N4).
* **Raw-Store Escape:** `composite_store()` is replaced by a constructor that takes a `Granted` for a Repository and returns a `RepoContext` whose store type carries the access level; its fields become private.

The first ACL release lets streams authorized before a revocation finish, including long checkouts. Active session invalidation, which [Access Control](decisions/access-control.md#current-implementation-vs-planned-evolution) lists as planned, stays later work.

### RPC Permissions and Resource Checks

A call needs every permission of every operation it performs, each on the resource that operation touches.

| RPC Family | Permission | Resource |
| :--- | :--- | :--- |
| `ReadCommit`, `ReadTree`, `ReadFile`, `ReadSymlink`, `ListCommits`, `ResolveCommitPrefix`; `Workspaces.ReadTree`, `ReadBlob` | `ObjectRead` | Namespace, resolved to a Project |
| `WriteCommit`, `WriteTree`, `WriteFile`, `WriteFiles`, `WriteFileStream`, `WriteSymlink`, `BatchWrite` without `publish` | `ObjectWrite` | Project |
| `BatchWrite` with `publish` | `ObjectWrite` and `RepoStateWrite` | Project, and the Repository in `publish.repo_id` |
| `ReadOperation`, `ReadView`, `ResolveOperationPrefix`, `GetOpHeads`, `GetWorkspace`, `ListWorkspaces`, `CheckWorkingCopyChanges` | `RepoStateRead` | Repository |
| `ResolveChangePrefix` with a Repository; `Workspaces.Checkout` by revset; `Workspaces.Query` without changes | `RepoStateRead` and `ObjectRead` | Repository |
| `WriteOperation`, `WriteView`, `UpdateOpHeads`, `PublishOperation`, `ReconcileOpHeads`, `UpdateWorkspace`, `DeleteWorkspace`; `Workspaces.CloseWorkspace` | `RepoStateWrite` | Repository |
| `Workspaces.WriteChanges`, `RunActions`, `Query` with inline changes: each stores file content, and the last two also return repository content | `ObjectWrite` and `RepoStateWrite`; for `RunActions` and `Query`, also `ObjectRead` and `RepoStateRead` | Project for the object permissions, Repository for the others |
| `RegisterRepository`; `Workspaces.OpenWorkspace` | `RepoStateWrite` if the Repository exists; else `RepoCreate` on the Project; else also `ProjectCreate` on the server | As stated |
| `RegisterProject` (both services) | `ProjectCreate` | Server |
| `DeleteRepository` (both services) | `RepoDelete` | Repository |
| Grant management | `GrantManage` | Project or Repository |
| `GetProjectMain`, `GetGlobalBookmark`, `ListGlobalBookmarks`, `ListGlobalBookmarkHistory` ([Global Bookmarks](decisions/global-bookmarks.md), not yet built) | `ObjectRead` | Project |
| Fast-forward `SetGlobalBookmark` with no explicit policy; `LandCommit` | `BookmarkWrite`, held by Project contributors | Project |
| `DeleteGlobalBookmark`, `SetGlobalBookmark` with `allow_non_fast_forward` or an explicit policy, `UpdateGlobalBookmarkPolicy`, `SetProjectDefaultBookmark` | `BookmarkAdmin`, held by Project and server admins only, until per-bookmark ACLs exist | Project |
| `SyncGlobalBookmarks` | `ObjectRead` on the Project and `RepoStateWrite` on the destination Repository | Project and Repository |
| `GetStats` | `ServerStats`, but pointless while `/statz` serves the same values unauthenticated; gate both or neither | Server |
| `GetServerInfo` | Any admitted caller | Server |
| `MirrorTree` | Unimplemented on `main`. When built, it is an export: `ObjectRead` plus a separate export permission. | Project |

Other rules:

* **Workspace-to-Repository Binding:** Runs first, unchanged; the decision is made on the bound Repository.
* **Copy, Clone, and Upload Deduplication:** Check read on every source and write on the destination.
* **Actor Suffix Guard:** Stays a constraint until owners exist, then is retired as [Hierarchy](decisions/hierarchy.md) plans.
* **Existence:** On reads, a caller without Project read gets `PERMISSION_DENIED` with reason `not-authorized` for an absent Repository and for an unreadable one alike. This replaces the `NOT_FOUND` such callers get on `main`. Creation paths with caller-chosen IDs reveal that an ID is taken; that is accepted. Deleting an absent Repository or Workspace record still succeeds, so that a delete whose answer was lost can be repeated. Until the ACL tables exist, the only callers without Project read are Kubernetes ServiceAccounts confined by `--project-sa-allowlist`, and S4 applies the rule to them. Message sanitizing of Project mismatches applies in every mode.

## Storage

Grants live in non-versioned tables in `MetadataStore`, outside the op log, with no row-deletion TTL.

| Table | Key | Columns |
| :--- | :--- | :--- |
| `Projects` (existing) | `ProjectId` | Add `AccessMode`, `AclVersion` |
| `Repositories` (existing) | `RepoId` | Add owner and delegator principal columns (mutable, non-key), `AclVersion` |
| `ProjectGrants` (new) | `ProjectId, GrantId` | `Kind`, `Issuer`, `Value`, `PinnedSubject`, `Role`, granted-by principal, `GrantedAt`; unique index on `(ProjectId, Kind, Issuer, Value)` |
| `RepoGrants` (new) | `RepoId, GrantId` | Same columns, unique on `(RepoId, Kind, Issuer, Value, Role)` |

* **Cardinality:** One Project role per selector. A Repository selector may hold both `writer` and `delete`, each set and removed on its own by selector and role. Only server admins may change a delete row. Tests cover both insertion orders and both removal orders on every backend.
* **Keys:** A surrogate `GrantId` keeps emails and names out of primary keys.
* **Backends:** In Spanner, `Projects` is a root table, so `ProjectGrants` interleaves in it and `RepoGrants` in `Repositories`. PostgreSQL and SQLite use cascading foreign keys. The memory store mirrors them.
* **Migration:** Existing tables gain columns on all four backends, under SQLite's schema-compatibility checks. A `NULL` access mode means `open` only for rows that predate the migration; new rows always write the column, so a failed default cannot fail open.
* **Deletion:** Grant rows count toward Spanner's per-transaction mutation limit and join the bounded delete batches. Test: delete a Repository, re-register the same ID, and find no grants.
* **Naming:** `AclVersion` is distinct from the lifecycle version token planned in [Hierarchy](decisions/hierarchy.md).
* **Reads:** One trait method returns what a Repository decision needs: Project ID, owner, delegator, mode, versions, and the caller's matching rows. It bypasses the opt-in server project cache, which would let ownership and mode changes go stale.
* **Writes:** A grant change and its version bump are one transaction; the version is the compare-and-set token for the management API.
* **Inheritance:** Project grants apply to every Repository in the Project for reads and for grant management. They do not confer Repository write.
* **Defaults:** The creator of a Repository becomes its owner in the registration transaction. A caller with no principal creates an ownerless Repository that only Project and server admins manage.

## Access Management

Admin RPCs on the main listener: `SetGrant`, `RemoveGrant`, `ListGrants`, `TransferOwnership`, `SetProjectAccessMode`.

| Caller | May Manage |
| :--- | :--- |
| Server admin | Everything, including `delete` grants |
| Project admin | Project grants of any Project role; the mode; writers and ownership of its Repositories |
| Repository owner | That Repository's writers |

* **Legacy Mode:** Management RPCs return `FAILED_PRECONDITION` in legacy mode. There everyone is admin, agents included, and rows they wrote would take effect after a move to config mode.
* **Concurrency:** `ListGrants` returns the resource version with its rows. Every mutation requires that resource's expected version, and omitting it returns `INVALID_ARGUMENT`. One transaction checks current authority, inherited rights included, compares the version, applies the change, and bumps the version once. A stale version returns `ABORTED` without changes, and the caller re-reads before retrying.
* **Retries:** At the current version, setting the existing state or removing an absent grant succeeds without a bump. After a lost response, the caller reads back the state before resubmitting. Tests cover two concurrent updates at one version, a lost response, and a repeated removal.
* **Guards:** The owner's and delegator's write access cannot be removed. No row confers the server role. A row's kind must fit its issuer.
* **No Last-Admin Guard:** A Project may end with no Project admin; a server admin can always recover it. The removal is audited.
* **Audit:** Every change logs the actor's canonical principal, the target, the old and new value, and the new version. An audit table can follow.

## Revocation Timing

| Operation | Guarantee |
| :--- | :--- |
| Repository write or delete | Policy is read with a strong read for each authorization. An RPC authorized before revocation may finish. |
| Management change | Authority and version are checked in the mutation transaction. |
| Object read | A bounded per-Project snapshot on each replica. A positive result can last until its short TTL expires. A denial is re-checked with a strong read, so a new grant works at once. |
| Commit token | Valid for its own lifetime, up to 24 hours. Revoking one user does not cancel it. |

The write-boundary test pauses an authorized operation, revokes the grant, and resumes it. The next write must fail.

### Daemon Revocation

On `main`, a successful request to Project A can keep the caller's cached objects from Project B available with no time bound. The daemon verifies the caller per upstream and token. It serves only bytes that caller already fetched or uploaded, but neither token rotation nor a restart with disk caching guarantees an end to that access.

Admission denial evicts nothing today: `not-admitted` is `PERMISSION_DENIED`, and the entry lapses within its 30 s TTL because no successful response refreshes it.

A5 keys verification by `(upstream, fingerprint, namespace)`. The entry is refreshed only from a response authorized for that namespace, and a Repository alias counts as its own namespace. The daemon evicts on `PERMISSION_DENIED` for that namespace, and on `not-admitted` for all namespaces of the affected caller, through an index from `(upstream, fingerprint)` to its namespaces.

* **Eviction order:** A read authorized before a revocation can finish after the denial and would put the entry back. Every eviction, namespace-wide and caller-wide, advances the revocation epoch that guards `UNAUTHENTICATED` today, and a response that started before the eviction does not refresh the entry.
* **Cost:** Keying by namespace means one upstream verification per token, namespace, and 30 s instead of per token and 30 s. A5 lands with a measurement of the extra upstream checks for a caller working across several Repositories, and the 1024-entry LRU is sized from it.

The daemon can add up to 30 seconds from the last qualifying response. A server snapshot or in-flight request can delay that response. The server and daemon intervals are measured separately.

## Authentication Integration

S2 defines identity, S4 centralizes access checks, and C4 handles denials. These changes give the ACL work the same interface to build on.

| # | Change | Content | Why Now |
| :--- | :--- | :--- | :--- |
| N1 | S2 | `Principal { issuer, subject }` with one canonical encoding: versioned, length-prefixed, issuer in admission's canonical form, subject verbatim, never an email. `principal()` is none for static tokens, commit tokens, and Kubernetes accounts without a cluster identity. Used by logs, audit, and provenance. | One spelling from the first Google commit |
| N2 | S2 | The server role is `pub(in crate::auth)`. Handlers cannot read it; only `authorize` does. | A public accessor recreates scattered checks |
| N3 | S4 | The `Caller`, `Permission`, `Resource`, `AccessRequest` types and one async `authorize`, with constraints before grants and no admin bypass. It holds the read-only gate, the suffix guard, admin-only delete, and the service-account policy as a ceiling. Decision-table tests: a legacy-mode admin with a worker credential is denied write; an unlisted service account is denied. | S4 adds admin-only delete; a fourth scattered check, or an admin short-circuit, is the rework. The signature ships now. |
| N4 | S4 | `Granted` is unforgeable and typed, and every `AuthorizedStore` entry point asks for one before it reaches the raw store. The grant carries a resolved Project only when the service-account policy applies to the caller. For everyone else, Google users included, it carries the name as given, and the store resolves the Project later: harmless while members have the same rights in every Project, and a prerequisite in the [activation checklist](#activation-checklist). `composite_store()` is replaced by a `RepoContext` built from a `Granted`, with private fields. Identity-less minting becomes the named `System` capability. | Otherwise the `Workspaces` service stays outside the boundary |
| N5 | S4 | Two tests: every `AuthorizedStore` method, `pub` and `pub(crate)`, starts with `authorize`, with an explicit allowlist of non-storage getters; and `CompositeStore` is not named outside `auth/` and `store/` except in the files the test lists: `main.rs` and the service constructors, which build or wrap the store, and the file that defines `RepoContext`. The test's header names what it does not check. | ACLs are only as complete as this routing |
| N6 | S4 | All three Project-creation paths call `authorize(ProjectCreate, Server)`, granted to admins and to members whose admission rule grants creation (`create_projects` or `project_creator_subjects`) only. | Enforces the admission decision from S4 |
| N7 | S4 | Reserve the denial reason `not-authorized`, also returned for absent resources the caller cannot read. | The client hint API ships once |
| N8 | S4 | A structured audit line with the canonical principal at every Project and Repository registration. S7 adds changes to operation heads and workspaces ([Audited Events](google-sign-in-design.md#audited-events)). | Records creators at no schema cost |
| N9 | S2 | Reserve an `on_behalf_of` slot, encoded as absent, in caller key `v2`. | Avoids a `v3` bump |
| N10 | C4 | Unknown reasons get generic handling. `not-authorized` gets no login hint, no retry, and no token-cache eviction. | Avoids a second client release |

If moving the service-account policy's fused resolve-and-check code makes S4 too large, S4 may keep those calls in place and move them in A4. The function's shape, the `Caller` enum, and the evaluation order must still land in S4.

## Rollout

Each change is deployable alone. Restricted mode stays disabled until the activation checklist passes.

| Change | Content | Acceptance Criteria |
| :--- | :--- | :--- |
| A0 | Decision-page update: roles, modes, the constraint and grant split, Project creation, delete, the delegator, real revocation bounds | Maintainer approval; the Project-creation decision recorded |
| A1 | Schema and migration on four backends; trait methods; one-read Repository lookup | Cross-backend trait tests; pre-migration rows read as `open`; delete and re-register leaves no grants |
| A2 | Table grants, mode, owner, and delegator as grant sources; policy snapshot for object reads; Repository creator becomes owner, Project creator becomes admin | Decision table over every role, permission, and constraint; `open` Projects behave as before; a deny from a snapshot is re-checked |
| A3 | Management RPCs, guards, audit. Depends on S4, which removes Admin from the plaintext metrics listener. | Idempotency and compare-and-set; refused in legacy mode; owner's write cannot be removed; email row pins on first match |
| A4 | Service-account policy and suffix guard routed as constraints; Kubernetes cluster identity | Existing policy tests unchanged; an unlisted account is denied in `open` and `restricted`; a listed account without a grant is denied in `restricted` |
| A5 | Daemon: entry keyed by namespace; eviction on `PERMISSION_DENIED` for that namespace and on `not-admitted` for all of the caller's namespaces | Revoked from one Project, active on another: evict on denial or 30 s after the last qualifying response |
| A6 | Explicit `delete` grant | Holder deletes; an owner without it cannot; transfer to self then delete is denied |
| A7 | Source checks on copy, clone, and deduplication | An unreadable source digest is indistinguishable from an absent one |
| Later | Delegation, groups, path restrictions, Repository-level readers, active session invalidation | |

### Activation Checklist

1. **Staging:** Through A7, attempts to set `restricted` fail with `FAILED_PRECONDITION`. A3 can stage grants in open Projects. Isolated integration tests exercise restricted-mode behavior.
2. **Verification:** Verify A1 to A7 on every serving replica and A5 on supported daemons. Test mixed versions with activation off. Confirm Project creation, independent grants, source checks, revocation, and namespace eviction before enabling the deployment setting. Every grant must carry its resolved Project for every caller, every store call must use it, and what the source tests of N5 list as unchecked must be converted or reviewed by hand (N4, J1, J10).
3. **Enabling:** Enable restricted mode in config mode only. Review staged grants and assign initial admins before switching existing Projects one at a time with compare-and-set. Verify that new Projects receive the configured default.
4. **Rollback Safety:** Once restricted rows exist, replicas with enforcement disabled refuse to start. Enforcement stays active during rollback, with compatible builds only. Restricted rows are never reinterpreted as open.

### Acceptance Tests J1 to J13

| # | Invariant | Pinned By |
| :--- | :--- | :--- |
| J1 | Every storage access goes through `authorize`; no code outside `auth/` and `store/` uses a raw store, apart from the constructors that wrap it at startup and `RepoContext`, which holds the one its grant minted. | N5's two tests, within the limits their header states; the rest by hand before activation |
| J2 | Constraints are evaluated before grants, and no role, server admin included, lifts one. | Decision table, including legacy-mode cases |
| J3 | With authentication enabled, a missing identity is denied. | `Caller` construction test |
| J4 | Grants live outside the op log; `jj undo` and `jj op restore` cannot change them. | Restore after a revocation: still denied |
| J5 | No user-chosen name is part of a grant's primary key. | Schema test |
| J6 | Server admins exist only in configuration. | Grant API rejects it; refused in legacy mode |
| J7 | In a restricted Project, a non-admin Project member has no Repository write without a Repository grant. | Decision table |
| J8 | Owner and delegator write access is not revocable; delete is never implied by write, ownership, or transfer. | Management and decision tests |
| J9 | Every creation path requires `ProjectCreate` for a missing Project. | Three-path test |
| J10 | A store operation uses the Project and the Repository its `Granted` was checked against. The grant carries something that differs between a Repository and a later one with the same ID, such as the version token planned in [Hierarchy](decisions/hierarchy.md#planned-lifecycle-and-garbage-collection), and the write's transaction compares it. | Delete and re-register between check and use, under another Project and under the same one: refused both times |
| J11 | Revocation bounds: fresh Repository write checks see committed changes, object reads use the snapshot TTL, and daemon verification expires 30 s after the last qualifying response or earlier on denial. Commit-scoped tokens are excluded. | A2 and A5 tests |
| J12 | Denials are never cached, and on reads do not distinguish absent from unreadable. | Deny, grant, retry succeeds; both cases return the same status |
| J13 | With delegation, the result is never broader than any one of: agent grants, human grants, token scope. | Property test when delegation lands |

### Existing Code and Migration Assumptions

These facts describe `main` before S2 and S4, at commit 949c9a31, where the line numbers were checked; N1 to N10 change several of them.

| Fact | Where |
| :--- | :--- |
| Authorization on `main` is three scattered checks: read-only credentials cannot get a write handle; `check_project_access` (only for `K8sServiceAccount`, deny unless listed); the actor repository-suffix guard. | [server/src/auth/authorized_store.rs](../server/src/auth/authorized_store.rs), lines 181 to 203, 254 to 270, and 762 to 768 |
| The handle factories are `pub` and accept `None` for the identity, which on `main` means "authentication disabled, allow". | [server/src/auth/authorized_store.rs](../server/src/auth/authorized_store.rs), lines 155 to 203 |
| `AuthorizedStore::composite_store()` hands out the raw store. The whole `Workspaces` service uses it, once with `authorize_read_identity(None)`. `RepoContext` carries it in a `pub` field, so a read context can write. | [server/src/auth/authorized_store.rs](../server/src/auth/authorized_store.rs), line 421; [server/src/workspace_actions/mod.rs](../server/src/workspace_actions/mod.rs), lines 750 to 751 and uses from line 1100 to 2945; [server/src/workspace_actions/engine.rs](../server/src/workspace_actions/engine.rs), lines 977 to 985 |
| Object RPCs do not resolve the namespace to a Project unless the service-account policy applies; the store resolves it again itself. | [server/src/auth/authorized_store.rs](../server/src/auth/authorized_store.rs), lines 373 to 385 |
| `register_repo_in_project` creates the Project when it is missing (confirmed in the memory backend; other backends remain to verify). It is reached from `RegisterRepository` and `OpenWorkspace`. | [server/src/store/memorystore/metadata.rs](../server/src/store/memorystore/metadata.rs), lines 136 to 168 |
| `MetadataStore` is one trait with four backends. Repositories are keyed by opaque `RepoId` with a Project column. | [server/src/store/mod.rs](../server/src/store/mod.rs), lines 187 to 660 |
| The decision pages require: ACLs in non-versioned tables outside the op log, keyed on opaque IDs; owner and collaborators as mutable non-key attributes; individual grants before groups, with an authenticator-wide Project grant as the one exception; deletion only by admins, extended by an admin-issued `delete` grant; the owner, and the delegating human for personal-agent Repositories, as non-revocable implicit writers; Repository reads gated by Project access at first; no cached denials. | [Access Control](decisions/access-control.md); [Hierarchy](decisions/hierarchy.md), lines 70 and 106 |
| The daemon's verified-caller entry is keyed by `(upstream, auth fingerprint)` with no namespace, is refreshed by every successful upstream response, and is dropped only on `UNAUTHENTICATED`, a response with a TTL of 0, or malformed caller headers, never on `PERMISSION_DENIED`. | [daemon/src/service/mod.rs](../daemon/src/service/mod.rs), lines 99, 600 to 603, and 715 to 750 |

The Agent Substrate model stays: actors in one Project share content-addressed objects; only repository state is isolated per actor.

### Future Extensions

* **Path Restrictions:** `AccessRequest.path` is already there; the planned binding tables supply proof that a digest belongs at a path.
* **Revision-Pinned Agent Tokens:** The token's signed bounds become a scope on the identity.
* **Delegation:** The human's grants must also allow the action.
* **Groups:** A grant kind plus the resolver.
