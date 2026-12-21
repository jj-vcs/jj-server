# Access Control and Multi-Actor Governance

## Summary

JJ Server isolates immutable objects by Project even when physical bytes deduplicate across Projects in BlobStore. Codebases that need hidden commit messages, authors, graph topology, or directory structure belong in separate Projects.

* Optional within-project path restrictions layer onto deduplicated storage using path-bound file and symlink tables, canonical path normalization, and optional `path` fields on file, symlink, and tree RPCs. Concealing directory structure inside one Project (Merkle-opaque trees) is unproven.
* Server caches stay per request by default. Any optional shared read cache (unproven) checks authorization, ownership, and audit logs before every hit. Object caches never store permission-denied results, and local caches partition by verified stable caller identity.
* Planned Repository ACLs sit outside jj's operation log so `jj undo` and `jj op restore` cannot undo revocations. Copy, clone, and metadata RPCs share the same authorization middleware, and RPCs taking both a repository ID and a workspace ID verify that binding.
* jj-server and jj-server-daemon never persist raw bearer tokens or trust unverified JWT claims. A client may cache the user's own short-lived token in process memory, in a verified memory-backed owner-only file, or in the OS keychain.
* Caller authentication, described in [Authentication](authentication.md), splits verification, admission, and authorization: config mode admits only through explicit rules, so a public issuer such as Google needs them, and `DeleteRepository` requires the admin role.
* Milestone 1 stamps immutable first-writer provenance outside Git hashes. Planned governance adds dual-identity proxy checks, short-lived, least-privilege agent tokens pinned to immutable revisions, and deterministic server approval gates instead of LLM prompts.
* Planned code-review services keep review state in separate typed tables that point stable Review IDs at immutable Commit IDs atomically without copying objects.

## Context and Constraints

One JJ Server cluster hosts unrelated codebases, developers, cloud IDEs, gateways, and coding-agent swarms on shared storage. Sibling Repositories in one Project share immutable objects by digest without copying packfiles (see [Hierarchy](hierarchy.md)), yet knowing a digest from another Project or restricted path must never grant read access. Because `jj undo` and `jj op restore` reverse versioned history, permissions stored there would let history recovery undo revocations. Read caches cannot sit ahead of authorization or audit checks without leaking restricted content. Delegated agents acting for humans through proxies also need distinct human, agent, and approval identities that preserve Git hashes.

## Decision

### Project Confidentiality

Because one cluster stores physical bytes in a shared BlobStore (Cloud Storage, S3, or local disk), knowing a blob digest from another codebase must not grant read access. The Project is therefore JJ Server's confidentiality boundary for immutable VCS objects, and creating one is an admission capability (see [Authentication](authentication.md#project-creation)). The server keys commits, trees, symlinks, and ProjectBlobs records by Project ID across Cloud Spanner and sibling stores (see [Storage](storage.md)), while deduplicating physical bytes by digest. Every object read verifies both Project read permission and Project ownership of the digest, so a hash from Project Q grants no access through Project P. RPC handlers reach storage only through an authorized store boundary, never raw database or object-store handles.

Upload endpoints close cross-project existence oracles by requiring raw bytes or verified read permission on a Project already owning that digest. Copy, clone, and transplant RPCs authorize reads on every source object or workspace before referencing digests in a destination. Commit messages, authors, and parent links stay at Project scope for zero-copy handoff, because hiding commit text on a shared DAG breaks on splits, rebases, and mixed-path commits. Codebases needing hidden messages, authors, or change existence must use separate Projects.

### Within-Project Path Restrictions

ProjectBlobs ownership suffices when all Project readers share full file visibility. Under subdirectory restrictions inside one Project, bare digest lookup fails: any caller reading commits and parent trees can harvest a restricted digest and fetch its payload. Accepting an unverified path also fails unless the server proves the digest belongs at that path. Tree writes must also reject attaching an existing digest under an unrestricted path without source read access or raw byte upload.

Planned within-project path restrictions keep BlobStore deduplicated and add binding tables keyed by `(ProjectId, BlobId, FilePath)` for files and `(ProjectId, SymlinkId, FilePath)` for symlinks. Before any path ACL, binding, or path-prefix token check, the server normalizes the path and rejects leading or trailing `/`, `//`, `.` or `..` path components, `\0`, and empty paths on file and symlink RPCs (root trees use `""`). Reads check the binding table to prove path ownership, and tree writes enforce path-bound existence. Upload deduplication checks both the binding and caller read permission on that path, requiring raw bytes otherwise to close restricted-file existence oracles.

Dynamic bindings let operators tighten directory policies retroactively without backfilling history and keep per-path audits and selective obliteration exact. Path policies live in dedicated database tables, never snapshotted trees, and persist after directory deletion so historical revisions stay restricted. When planned global or selective obliteration lands, logical-to-physical blob indirection (see [Storage](storage.md)) keeps obliteration from rewriting immutable file, tree, or commit hashes.

Upstream jj's backend trait already passes repository paths into file, symlink, and tree calls. Tree, file, and symlink RPCs carry optional `path` fields on `main` so path restrictions roll out without wire breaks.

Concealing filenames, directory layout, and child hashes inside one Project (Merkle-opaque trees) is unproven. Codebases needing hidden structure or commit metadata should use separate Projects. A Merkle-opaque design would need `(ProjectId, TreeId, DirectoryPath)` bindings, path-bound tree validation against subtree smuggling, opaque diff and conflict rendering, and ACL-filtered revsets and modified-path indexes. It would also need all-or-nothing tree denial, never stripping entries under one tree ID, since clients verify digests and cache by ID. Even then, editing a restricted subtree changes its parent tree hash, so hiding change activity or commit text still requires a separate Project.

### Caching Behind Authorization

Virtual filesystems and agents rely on caches to hide object-store latency, but caching ahead of authorization leaks restricted objects and skips audit logs. Per-request server caches are the proven baseline: they drop state when an RPC ends, avoiding cross-principal leaks and invalidation bugs. Any optional shared cross-request server read cache is unproven. If enabled, the server must run authorization, ownership checks (ProjectBlobs or path-bound metadata), and audit logging before every hit, never cross-serving principals or tenants. Metadata caches speeding up ownership lookups must also sit behind authorization and audit gates.

Object caches store only successful responses and never cache permission-denied results, even for one principal, so a newly authorized caller succeeds on retry. Short-TTL quota negative caches stay separate from authorization. Authentication caches, such as Kubernetes TokenReview positive and short-TTL invalid-credential negative caches, stay bounded, short-TTL, and keyed by token digest rather than raw secrets.

Following [Process Boundaries](process-boundaries.md), multi-credential workstation caches partition lookups, authorization markers, and singleflight coalescing by upstream server, scope, and verified stable caller identity instead of raw rotating bearer tokens. Local caches never trust unverified client JWT claims. For path-restricted tenants, local caches either include canonical `path` in both L1 and L2 authorization markers or disable local caching altogether.

<!--
Diagram styling and update instructions:
- Mermaid flowchart TD with rounded nodes, curvy basis arrows, storage cylinder, and Light/Dark-adaptive translucent fills (no theme override): subtle blue (#4C7BD90F / #4C7BD9) for incoming requests, solid indigo (#4051B5 / #6C7EE1) for the active auth/ACL gate, dashed subtle blue for planned non-versioned Repository ACLs, warm amber (#E07A3824 / #D9732B) for versioned OpLog state, medium blue (#4C7BD924 / #4C7BD9) for ownership metadata, dashed soft violet (#8E6CC424 / #8E6CC4) for optional unproven read cache, sky-blue cylinder (#2F9FDF24 / #2F9FDF) for physical BlobStore, and #4C7BD9 arrows.
- To update: edit node labels or edges below; keep flowchart TD narrow for page readability.
-->
```mermaid
%%{init: {"themeVariables": {"fontSize": "13px"}, "flowchart": {"curve": "basis", "nodeSpacing": 20, "rankSpacing": 36, "padding": 10}}}%%
flowchart TD
    classDef client fill:#4C7BD90F,stroke:#4C7BD9,stroke-width:1.5px,rx:10,ry:10;
    classDef gate fill:#4051B5,stroke:#6C7EE1,stroke-width:1.5px,color:#FFFFFF,rx:10,ry:10;
    classDef planned fill:#4C7BD90A,stroke:#4C7BD9,stroke-width:1.5px,stroke-dasharray:5 4,rx:10,ry:10;
    classDef cache fill:#8E6CC424,stroke:#8E6CC4,stroke-width:1.5px,stroke-dasharray:5 4,rx:10,ry:10;
    classDef meta fill:#4C7BD924,stroke:#4C7BD9,stroke-width:1.5px,rx:10,ry:10;
    classDef oplog fill:#E07A3824,stroke:#D9732B,stroke-width:1.5px,rx:10,ry:10;
    classDef blob fill:#2F9FDF24,stroke:#2F9FDF,stroke-width:1.5px;

    Req("Incoming gRPC Request<br/>Caller Identity /<br/>Planned Scoped Token"):::client
    Gate("Auth, ACL, and Audit Gate<br/>Runs Ahead of Every Cache"):::gate

    RepoAcl("Non-Versioned Repository ACLs<br/>Planned: Outside OpLog,<br/>Immune to jj op restore"):::planned
    OpLog("Versioned OpLog and Views<br/>Reversible via<br/>jj undo / jj op restore"):::oplog

    Ownership("ProjectBlobs &<br/>Path-Bound Metadata<br/>Verify ProjectId, Id[, FilePath]"):::meta
    Cache("Optional Shared Read Cache<br/>Unproven: Authorized Per-Hit;<br/>OK-Only; No Cached Denials"):::cache
    BlobStore[("Deduplicated Physical BlobStore<br/>Cloud Storage / S3 / Local Disk")]:::blob

    Req --> Gate
    Gate -->|"Check Mutable-State ACL"| RepoAcl
    RepoAcl -.->|"Guards Access"| OpLog
    Gate -->|"Verify Ownership"| Ownership
    Ownership -->|"Lookup Verified Digest"| Cache
    Cache -->|"Cache Miss"| BlobStore

    linkStyle default stroke:#4C7BD9,stroke-width:1.5px
```

### Client Credential Stores

jj-server and jj-server-daemon never persist raw bearer tokens and never key caches by them. A caller's token lives only for the request that carries it, and authentication caches key by token digest. A process's own outbound service credential, such as the projected ServiceAccount token jj-server sends to Kubernetes TokenReview, may stay in that process's memory for a short TTL.

A client may keep a token it obtained itself, such as an ID token fetched from an identity provider, between commands, so that each short-lived CLI command does not call the provider. The store holds that one user's short-lived token, never a refresh token, and discards it at `exp`. It lives in the memory of the process using it, in the OS keychain, or in a `0600` file inside a non-symlinked per-user directory. The client opens that directory once and checks on the opened descriptor that it is owned by the caller's UID with mode `0700` (`fstat`) and sits on a memory-backed file system (`fstatfs` reporting tmpfs or ramfs on Linux); without such a file system the cache stays in memory. A memory-backed file can still reach swap or a hibernation image, the same residual risk as process memory. Token files that a user or operator provisions and the client only reads, such as `JJ_SERVER_CLIENT_AUTH_TOKEN_FILE`, jj-server-thin's `--token-file`, and projected ServiceAccount tokens, are outside this rule. So is operator tooling state, such as the owner-only `.jj-server/` files in which `cargo xtask` records the static token it configured on a server.

Reading an unverified claim differs from trusting it. jj-server reads the unverified `iss` only to route a token to its verifier, which then fails closed on anything it cannot verify. A client may read the unverified `exp` and `email` claims of its own token to schedule refresh, to check that the token belongs to the account the user configured, and to choose error hints. A mismatch only makes the client discard the token or fetch a new one. No unverified claim ever decides identity, cache partitions, or access, in jj-server, jj-server-daemon, or a client: jj-server is the only verifier.

### Non-Versioned Repository ACLs

Storing mutable repository permissions inside jj's operation log would let `jj undo` or `jj op restore` revert an access revocation. Planned Repository ACLs (not yet built or validated) therefore live in separate non-versioned tables outside the operation log and govern mutable repository state: operation logs, views, bookmarks, and workspaces. Project ACLs continue to protect immutable objects.

Owner and collaborator lists sit as mutable non-key attributes rather than inside opaque repository primary keys (see [Hierarchy](hierarchy.md)). Opaque IDs simplify keys and ownership transfer, at the cost of reading the repository row before checking access. Any RPC taking both a repository ID and a workspace ID verifies that binding before reading or mutating state. Copy, clone, and transplant endpoints check source read access alongside destination write access. Auxiliary metadata RPCs across backend, operation-store, and workspace services run through the same authorization middleware and scrub denied paths and keys, covering workspace listings, commit and change prefix lookups, and operation queries.

Gating reads on mutable repository state is unproven beyond write-only repository permissions. Initial Repository ACL rules keep the repository owner, and the delegating human for personal-agent repositories, as non-revocable implicit writers. Deletion is a separate permission that write access never implies: only admins delete (see [Authentication](authentication.md#admin-role-and-deletion)), and the ACL work extends it only through an explicit `delete` grant on one Repository that a server admin issues, never through ownership or its transfer. They should start with individual principal grants before group grants, which widen transitive blast radius. One grant kind is allowed from the start: a Project role for every principal admitted through one authenticator, because admission already bounds that set to the principals the configuration admits. Group grants that an outside directory resolves, such as Google Groups, stay later. Revoking an ACL blocks future server access, though it cannot erase local checkouts or exported commits. Isolating untrusted writers requires separate Repositories today, or independent per-workspace operation logs later.

### Delegated Identity and Approval Gates

Coding agents authenticate as machine principals through proxies while acting for human owners. Governance separates calling actor identity, controlling-human delegation, and repository ownership without breaking Git hash parity.

In Milestone 1, the server stamps immutable first-writer provenance on commit writes. The auth layer strips every client key under the reserved `actor-` prefix (including `actor-sub` and `actor-uid`), even for static-token and unauthenticated callers, and stamps verified OIDC or Kubernetes claims. The hash validator excludes commit external IDs from canonical Git hashing (SHA-1 today, planned SHA-256), preserving Git commit IDs. Because commit writes are content-addressed and first-writer-wins on `(ProjectId, CommitId)`, those IDs record who first ingested the commit and never overwrite.

Remaining multi-actor controls are planned target architecture, not yet implemented or validated:

Behind gateways, IDEs, or orchestrators, storage authorization checks the intersection of the delegated end-user (or controlling-human) principal and the calling tool's scope, never trusting proxy transport identity alone. Diagnostic and LLM intermediaries never fetch source under privileged credentials to filter on the client.

Short-lived agent tokens carry coarse capability scopes: read, write-draft, approve, and submit. They also carry cryptographically signed bounds for project, repository, workspace, canonical path prefix, and revision horizon. Coding agents receive only read or write-draft scopes, never self-approval or unreviewed submit. Horizon-capped tokens pin to immutable commit or tree IDs and reject floating head, bookmark, and unpinned history reads on upstream or shared repositories. The agent can still read its own sandbox operation log and descendants.

Policy gates run in deterministic server code, never in LLM prompts over untrusted commit text. Commit author rules, path scopes, two-party human review rules, and blocks against an agent self-approving for its owner evaluate authenticated RPC caller identities, controlling-human delegation links, and signed review records, never commit author fields or external IDs alone. For path-restricted write identities, the server checks only paths changed by the request at the RPC or action boundary before working-copy or operation-head state moves. It never scans every path at commit finalization after checkout state has advanced.

**Concrete scenario (planned):** A developer launches a coding agent in opaque repository repo-7f3c9a12 with a short-lived write-draft token pinned to upstream commit 9f3a. Floating head reads on shared repositories fail closed. The agent uses its sandbox operation log, reads under 9f3a, and writes a draft commit claiming human approval in its description. Ahead of all caches, the auth gate validates the token, checks non-versioned repository ACLs, stamps first-writer `actor-sub` and `actor-uid` outside the Git hash, and links the controlling human. Deterministic server policy ignores the description, checks authenticated caller and delegation links, and requires an independent human reviewer. Revoking the ACL survives `jj op restore`.

### Decoupled Code Review Publication

Storing review state in untyped VCS tag bags loses schema invariants and couples reviews to mutable jj change IDs. In the planned target architecture (not yet implemented or validated), code-review services store review state in separate typed relational tables outside JJ Server's VCS tables (see [Storage](storage.md)). Publishing authorizes caller read access on the target commit and Project before writing an atomic zero-copy pointer from a stable Review ID to an immutable Commit ID, pinning it against garbage collection. Decoupling Review IDs from mutable jj change IDs shields private drafts and keeps rebases, amendments, and splits from corrupting reviews.

## Considered Options and Trade-Offs

| Access Model | Authorization Unit | Physical Sharing | Metadata Cost | Confidentiality Boundary |
| :--- | :--- | :--- | :--- | :--- |
| Project-only CAS (Milestone 1 default) | ProjectBlobs `(ProjectId, BlobId)` + Project ACL (planned) | Global BlobStore deduplication | Low: one row per Project blob | Full Project isolation; shared read trust within a Project |
| File and symlink path restrictions (planned additive) | Project ACL + `(ProjectId, BlobId/SymlinkId, FilePath)` | Global BlobStore deduplication | Moderate: per-path bindings, path-checked uploads and trees | Hides restricted file and symlink contents; filenames and commit text stay visible |
| Merkle-opaque trees (planned optional, unproven) | Project ACL + `(ProjectId, TreeId, DirectoryPath)` + file/symlink bindings | Global BlobStore deduplication | High: anti-smuggling writes, all-or-nothing denial, opaque diffs, filtered revsets | Hides contents, filenames, and layout; parent churn and commit text still leak activity |

Rejected anti-patterns across these boundaries:

* **Static security-zone tags on blobs:** Retroactive tightening requires history backfills and complicates per-path audits and selective obliteration.
* **Versioned ACLs in views, op logs, or trees:** `jj op restore` reverts revocations, and staged deletes of ACL files destabilize writes.
* **Read caches ahead of auth, audit, or ownership:** Cache hits bypass permission and ownership checks and drop audit trails.
* **Caching permission-denied results in object caches:** Cached denials block newly authorized callers until eviction, even within one principal.
* **Single-identity proxy trust:** Trusting proxy transport identity drops delegated user or tool restrictions.
* **Floating-head agent tokens:** Floating heads let concurrent branch advances widen an agent's read horizon.
* **LLM-prompt approval gates:** Untrusted commit text can spoof prompt-evaluated approvals.
* **Untyped VCS-tag reviews:** Untyped tag bags lose schema invariants and couple reviews to mutable change IDs.

## Current Implementation vs. Planned Evolution

**On `main` today (Milestone 1):**

* **Multi-mode gRPC auth:** Constant-time SHA-256 static Bearer tokens, OIDC JWT verification (singleflight-refreshed JWKS), Kubernetes TokenReview, and HMAC-SHA256 commit-scoped read-only tokens (`jjscs1.*`, via `--commit-token-secret` or `--commit-token-secret-file`) run before storage handlers. `CommitTokenAuthority` and `ServerAuthLayer` authenticate `jjscs1.*` tokens and restrict them to `/jj_server.v1.Workspaces/{Checkout,ReadTree,ReadBlob}`; handler-level commit reachability enforcement ships with those `Workspaces` read handlers. Non-loopback binds fail closed unless auth or `--allow-unauthenticated` (`JJ_SERVER_ALLOW_UNAUTHENTICATED`) is set, while health probes stay open. Kubernetes TokenReview caches results by token digest in a 1,024-entry, 30-second positive LRU cache and a 4,096-entry, 5-second negative cache for invalid credentials. Verified OIDC and TokenReview RPCs emit `x-jj-server-caller-key` and `x-jj-server-caller-ttl-secs` (`<= 30s`).
* **Admission, roles and one authorization decision:** Legacy `--auth-*` flags admit every verified caller as a server admin, with a startup warning. Config mode (`--auth-config`, a strict TOML file that excludes every `--auth-*` flag) gives each authenticator an explicit admission rule (`admit = { any = true }` or `admit = { subjects = [...] }`), `admin_subjects`, and `create_projects` (default `false`; admins always hold it). A verified principal no rule admits gets `PERMISSION_DENIED` with `x-jj-server-auth-reason: not-admitted`, no caller key and no identity; admission runs again on every call. One `authorize` function evaluates constraints first (read-only credentials, commit-token scope, actor repo-suffix guard, ServiceAccount project policy as a ceiling, never a grant) and then grants, with no admin bypass of a constraint. Every store call goes through it: each `AuthorizedStore` method first obtains a typed, unforgeable grant and then reads only the repository or project the grant names, so a repository resolved to its project is checked against the ServiceAccount policy too. In-process `jj_lib` work gets the store only through a `RepoContext` built from a repository grant, typed by access level so a read grant cannot compile into a write (its `jj_lib` adapters also refuse every write), and identity-less internal lookups are a named system purpose limited to reading one repository's project binding. Structural tests in [server/src/auth/boundary_tests.rs](../../server/src/auth/boundary_tests.rs) require every new `AuthorizedStore` method to take a grant first, bound to a name it reads, and a write permission for any raw store write, and keep the raw store type out of code outside the auth and storage modules except in a reviewed list of files (the service constructors and startup, `RepoContext` and the `jj_lib` adapters it builds, which name it as a whole and are reviewed by hand). The module documentation lists what the tests do not trace. `DeleteRepository` on both services requires the admin role: deletion is a separate permission from writing, and the ACL work extends it beyond admins only through an explicit `delete` grant on one Repository that a server admin issues, never through ownership or write access. Creating a project, directly or implicitly through `RegisterRepository` or `OpenWorkspace`, requires the admin role or `create_projects`; an existing project needs no creation check. Authorization denials carry `x-jj-server-auth-reason: not-authorized`, and every project and repository registration writes an audit line with the caller's canonical principal. With auth enabled, a request without an identity is denied; only a disabled layer allows identity-less calls. Config mode can admit Google Workspace users (`[google.users]`): Google's JWKS is pinned, RS256 only, and a token is classified by the audience it matched. A user needs `email_verified`, an email and a hosted domain (`hd`), and `azp`, when present, must equal `aud`; domain rules match `hd` only, never the email suffix, and there is no `any` rule. A validly signed token that fits no class (a personal account, or a VM service account's default token) gets `not-admitted` with a hint to run `gcloud auth login`; "expired" is reported only after the signature verifies. The identity's subject is Google's stable numeric `sub`; the verified email feeds admission and the Git author. Accepted risk: the gcloud audience is shared by every service that trusts it, so a token handed to one of them can be replayed here as its user until it expires (about an hour), and email and domain rules trust the domain's current owner. A dedicated OAuth client for jj-server removes the replay (service-account impersonation does not help users: such a token authenticates as the service account); until then, keep admin lists small. Google service accounts (`[google.service_accounts]`) use their own server-specific audiences, which are not secrets (any service account can mint a token for one; only the rules admit): an OAuth client ID (`*.apps.googleusercontent.com`) is refused there, and no audience may serve both classes, so a user's gcloud token can never be read as a service account's. A service-account token needs a verified `*.gserviceaccount.com` email (`format=full`), no `hd`, and `azp` equal to `sub` (observed for metadata-server and impersonated tokens alike); members are listed by email or numeric unique ID, admins by unique ID only (`admin_subjects`). Accepted risk for membership only: a deleted service account's email can be recreated with a new unique ID, so email rules trust whoever may create service accounts in that project; the admin role never rests on an email. Static tokens beside Google need `allow_alongside_public_issuers` and are never admins. Config mode stamps `actor-iss` (the verified OIDC issuer) beside `actor-sub`; Kubernetes callers get none, because the TokenReview endpoint names no cluster. `actor-iss` on commits written before the `actor-` prefix was reserved may come from clients and is untrusted. In config mode a non-loopback listener requires TLS unless `--insecure-plaintext-listener` is set. `jj_server.v1.Admin` is served on the main listener only.
* **Per-project ServiceAccount allowlist:** Optional `--project-sa-allowlist` (`JJ_SERVER_PROJECT_SA_ALLOWLIST`) restricts `K8sServiceAccount` callers to configured project IDs (or `*` for platform accounts), enforced uniformly through `AuthorizedStore` across all gRPC services.
* **Read-only worker gate:** `worker-for-actor` credentials allow only read-only RPCs (`Read*`, `Get*`, `List*`, `Resolve*`, `CheckWorkingCopyChanges`, and `Workspaces` `Query`, `Checkout`, `ReadTree`, `ReadBlob`) and fail closed on mutating or unknown methods.
* **Authorized store boundary:** Handlers reach `CompositeStore` only through `AuthorizedStoreFactory` and `AuthorizedStore` (`ReadAccess` / `WriteAccess`), keeping raw handles private.
* **Interim actor repo-suffix guard:** Optional `--auth-enforce-actor-repo-suffix` (`<alnum>_<namespace>_<actorName>`, requiring an explicit `repo_id` on actor repo registration) restricts OIDC actor writes on repository registration and deletion, operation-store mutations, and workspace mutations. Project-scoped object writes are not actor-suffix scoped.
* **Provenance, ProjectBlobs, and path fields:** Commit writes strip every client `actor-*` key and stamp verified first-writer claims outside Git SHA-1 hashing. Storage isolates immutable object tables by project ID and enforces ProjectBlobs ownership isolation (Project and Repository ACL tables remain planned). Tree RPCs and `ReadFileRequest`, `WriteFileRequest`, `WriteFileChunk`, `ReadSymlinkRequest`, `WriteSymlinkRequest`, `ReadTreeRequest`, and `ReadBlobRequest` carry an optional canonical `path` field.
* **Server and daemon caches:** Cross-request server caches default to off (`--blob-cache-mb=0`, `--server-project-cache-entries=0`, `--workspaces-repo-cache-entries=0`, `--shared-commit-graph-cache-entries=0`), with opt-in single-tenant blob caching gated behind ProjectBlobs ownership, opt-in `Workspaces` single-head `ReadonlyRepo` caching gated behind auth, `get_op_heads_for_project`, full caller-identity partitioning, and per-request `OpWalkBudget` scoping, and opt-in shared commit-graph caching gated behind `AuthorizedStore` project ACL checks, `(project_id, caller_identity, commit_id)` partitioning, `CommitScoped` bypass, audit logging, and per-request `IndexWalkBudget` enforcement. The workstation daemon partitions lookups, auth markers, and singleflight coalescing by `(upstream_url, namespace_id, caller_isolation_key)`. OIDC and TokenReview callers use `x-jj-server-caller-key`, cached in RAM for `<= 30s` per `(upstream_url, auth fingerprint)` with no namespace, refreshed by any successful upstream response, and dropped only on `UNAUTHENTICATED`, a response with a TTL of 0, or malformed caller headers, never on `PERMISSION_DENIED`. A caller denied on one Project thus keeps reading that Project's objects it cached itself, with no time bound, while it stays authenticated on the server. Static tokens and older servers fall back to `caller_auth_fingerprint` (SHA-256 of the normalized Authorization header, never unverified local JWT claims).

**Planned evolution (not yet implemented or validated):**

* **Authoritative non-versioned ACL tables:** Project and Repository ACL tables keyed on opaque repository IDs (superseding interim actor repo-suffix scoping per [Hierarchy](hierarchy.md#keys-and-namespaces)) for content, copy/clone, and auxiliary metadata RPCs. Targets include compiled local policy snapshots, bounded group-cache TTLs, asynchronous deduplicated audits, active session invalidation, and read ACLs on mutable repository state.
* **Delegation and governance:** Dual-identity proxy checks, controlling-human links, server-side commit author validation, boundary-checked path-restricted write identities, immutable-revision agent tokens, deterministic approval gates, and decoupled typed review tables.
* **Client credential store:** Permitted for self-obtained short-lived tokens as [Client Credential Stores](#client-credential-stores) describes, not yet built.
* **Daemon revocation per Project:** Key the daemon's verified-caller entry by namespace, evict it on `PERMISSION_DENIED` for that namespace, and evict every namespace of the caller on `not-admitted`.
* **Caller authentication and admission:** The `gce_metadata` token source, the client token cache, the CA-issued TLS deployment, and strict legacy client variables, in the order listed in [Authentication](authentication.md#current-implementation-vs-planned-evolution).
* **Path restrictions and shared caching:** Canonical `path` auth markers in both L1 and L2 or full local-cache disablement for path-restricted tenants, `(ProjectId, BlobId/SymlinkId, FilePath)` bindings, logical-to-physical blob obliteration, unproven Merkle-opaque trees, and any shared cross-request server read cache behind auth, ownership, and audit checks.

## Non-Negotiable Invariants

* **DO** isolate immutable objects per Project, placing codebases needing hidden commit text, authors, or graph topology in separate Projects.
* **DO** fail closed on unauthenticated non-loopback binds unless `--allow-unauthenticated` is set, keeping unauthenticated health probes (and future metrics endpoints) free of tenant metadata.
* **DO** keep server caches per request by default. Any optional shared read cache must run authorization, ownership, and audit checks ahead of every hit and never cross-serve tenants or principals.
* **DO** (`main`) preserve `path` on tree RPCs, and verify workspace-to-repository binding before reading or mutating state on any RPC taking both a repository ID and a workspace ID.
* **DO** (Milestone 1+) route handler storage access through an authorized store boundary with no direct access to raw database or object-store handles.
* **DO** (Milestone 1+) fail closed on unknown or mutating RPCs for `worker-for-actor` credentials.
* **DO** (Milestone 1+) strip every client `actor-*` key (the prefix is reserved for server provenance) on commit writes and stamp verified first-writer claims outside Git hashes.
* **DO** (Milestone 1+) enforce ProjectBlobs ownership over deduplicated BlobStore bytes and preserve optional `path` fields on file and symlink RPCs.
* **DO** (Milestone 1+) partition local daemon caches and singleflight coalescing by verified caller isolation key.
* **DO** keep the caller authentication and admission invariants in [Authentication](authentication.md#non-negotiable-invariants).
* **DO** (Planned) store Repository ACLs in non-versioned tables keyed on opaque repository IDs outside jj's operation log so `jj undo` and `jj op restore` cannot revert revocations.
* **DO** (Planned) authorize source reads on upload deduplication, copy, clone, and transplant RPCs, and route auxiliary metadata RPCs through content-read authorization middleware.
* **DO** (Planned) normalize canonical paths before every path ACL, binding, or prefix check, and include canonical `path` in both L1 and L2 local cache auth markers (or disable local caching altogether) for path-restricted tenants.
* **DO** (Planned) enforce dual-identity proxy scope intersection, pin short-lived agent tokens to immutable revisions, evaluate policy and approval gates in deterministic server code, and store code reviews in separate typed tables pointing stable Review IDs at immutable Commit IDs.
* **DO NOT** cache permission-denied results in any object cache, or mix quota negative caches with authorization.
* **DO NOT** persist raw bearer tokens in jj-server or jj-server-daemon, or key any cache by them. A client caching a token it obtained itself keeps only the user's own short-lived token, never a refresh token, discarded at `exp`, in process memory, in the OS keychain, or in a file meeting the [Client Credential Stores](#client-credential-stores) checks.
* **DO NOT** trust unverified local JWT claims for identity, cache partitioning, or access decisions. jj-server may read the unverified `iss` only to route a token to its verifier, and a client may read its own token's `exp` and `email` only to schedule refresh, discard a token for the wrong account, and choose hints.
* **DO NOT** place any digest-keyed read cache ahead of authorization, audit, or ownership checks.
* **DO NOT** store ACLs or revocations in jj views, operation logs, or snapshotted trees, or treat bare digests as cross-Project or cross-path capabilities.
* **DO NOT** (Milestone 1+) trust client `actor-*` claims.
* **DO NOT** (Planned) trust proxy transport identity without end-user scope intersection, issue floating-head agent tokens, use LLM prompts as policy or approval gates, or store code-review state in untyped VCS tag bags.
