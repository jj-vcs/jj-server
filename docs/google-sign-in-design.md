# Google Sign-In for jj-server

## Summary

jj-server will accept Google identities: engineers sign in with their Google Workspace account through gcloud, and CI runners use their VM's service-account identity. Before this plan, every holder of the shared static token had the same access, and pointing the existing OIDC issuer flag at Google would have admitted every Google account. This page is the plan, and its changes land one by one: [Authentication](decisions/authentication.md) records the policy, ships with this design, and says which parts are current, and [Access Control Design](access-control-design.md) is a draft, not agreed yet, for project and repository permissions.

Operators make two choices, and each user makes one:

* **Server Access:** Operators list allowed accounts or Workspace domains and name administrators.
* **Project Creation:** Operators grant the right to create projects separately.
* **Credential Destination:** Each user chooses which server may receive their credentials, by binding an account to a server origin in user-level configuration.

| Decision Question | Recommended Answer |
| :--- | :--- |
| Can we trust everyone admitted to the first deployment? | Start with a small allowlist. Members can change any open repository, including its operation heads. Only admins can delete one. |
| Is gcloud acceptable on client VMs? | For the MVP demo only, with a small list of named users; wider use waits for a dedicated OAuth client with its own design. Use one person per VM inside the VPC. VM admins can access the user's Google Cloud credentials. Offer a short-lived token file as an alternative. |
| How soon must removal take effect? | Admission changes require a rolling restart. Existing tokens and cached reads have [different lifetimes](decisions/authentication.md#accepted-risks). |
| Can we deploy before per-project ACLs exist? | Yes, for a trusted group. Build the authorization interface now and keep restricted projects disabled until the [activation checklist](access-control-design.md#activation-checklist) passes. |

Planned changes carry short labels: D0 for the decision pages, S for server changes, T for TLS, C for client changes, F for changes in the jj fork, and R for the deployment. A labels refer to the access-control rollout in [Access Control Design](access-control-design.md#rollout). [Change List and Acceptance Criteria](#change-list-and-acceptance-criteria) defines each one.

## Request Walkthrough

Alice runs `jj log` in a checkout. The client looks up the server origin in her user settings. If it finds no binding, it stops before sending a credential. Otherwise it gets a token for Alice's pinned account and sends it over TLS, directly or through her daemon.

The server verifies the token, matches Alice against admission rules, and checks whether she can read the requested project. Each step has its own failure response. Signing in again can help with an expired token. It cannot grant Alice a missing permission.

## Server

### Verifier Selection

Commit tokens take a separate path. For bearer credentials, the server checks exact static tokens first, then routes JWTs by normalized issuer. TokenReview handles the remainder. Once a verifier claims a credential, its result is final. A backend outage returns `UNAVAILABLE`.

One OIDC core handles key caching and verification, with typed `Actor` and `Google` claims. Issuers are normalized for routing, and verification requires an exact accepted spelling. TokenReview accepts only `system:serviceaccount:` usernames.

### Deployment Configuration Modes

| Concern | Legacy Mode (Current `--auth-*` Flags) | Config Mode (`--auth-config <file>`) |
| :--- | :--- | :--- |
| Purpose | Existing deployments keep their flags, admission, and roles; [What Changes in Legacy Mode](decisions/authentication.md#what-changes-in-legacy-mode) lists the rest | Every new capability; the only mode for Google |
| Admission | Implicit admit-all, as on `main` | Explicit rules for every authenticator; none means a startup error |
| Roles | Implicit admin for all, as on `main`; a startup warning says so | Only from explicit rules |
| Agent Substrate actors | Admin role; still confined by the repository-suffix guard and the read-only worker gate where enabled | Whatever the rules say; recommended `member`. With the suffix guard on, a second `[[oidc]]` section is a startup error: the guard compares only `atespace` and `actorName`, so an actor from one issuer could write to the repository of another issuer's actor. No `[[oidc]]` section at all is one too: the guard confines only OIDC actors |
| TokenReview service accounts | Admin role; `--auth-k8s-allowed-service-accounts` and `--project-sa-allowlist` still confine them | `admit = { subjects = [...] }` rules replace `--auth-k8s-allowed-service-accounts`; platform accounts named as admins; `--project-sa-allowlist` still applies |
| Static tokens | Admin role, no identity | An explicit `role`; refused beside a public-issuer authenticator unless `allow_alongside_public_issuers = true`, and then never admin; creates Projects only with the admin role |
| Public issuers | Refused on the OIDC flag (I4) | Google type only; cannot use `any` |
| Plaintext non-loopback listener | Warning | Startup error without TLS or `--insecure-plaintext-listener` |
| Project creation | Every caller, as admin | Admins, `create_projects`, and `project_creator_subjects` |
| `actor-iss` stamping | Off | On |

Mixing flags and file configuration is a startup error. Configuration changes apply after a restart of every replica.

### Google Token Verification

| Topic | Decision |
| :--- | :--- |
| Issuer | Only the exact strings `https://accounts.google.com` and `accounts.google.com`. The identity records the canonical `https://` form. |
| JWKS | Pinned to `https://www.googleapis.com/oauth2/v3/certs`; no discovery; no production override. Keys are cached for 15 minutes. When a refresh fails, the last keys stay in use for at most 60 minutes after the last successful fetch, and `jj_server_auth_jwks_stale_served_total` counts the key lookups they answered after a failed refresh, whether or not a key matched, but not those answered while a refresh is still running; every failed fetch, a timeout included, adds to `jj_server_auth_jwks_refresh_failures_total` (S8), which R alerts on at its first increase. Every fetch runs in one task per issuer, with its own limit of 10 s per request, and a caller that stops waiting does not end it. While expired keys are refreshed, a call whose token those keys can verify waits at most 2 s for a refresh, and one refresh runs at a time; a token with an unknown key ID needs the new keys, so it waits for the fetch, at most 10 s or its own deadline. Such a fetch runs at most once per 10 s, whatever its result, so made-up key IDs cannot make the server ask Google over and over; in between, an unknown key ID gets `UNAUTHENTICATED` after a successful fetch and `UNAVAILABLE` after a failed one; past the 60 minutes, or with no keys at all, verification returns `UNAVAILABLE` and admits no one. A fetched key set with no usable key counts as a failed refresh and never replaces the last good keys (S8). Tests construct the authenticator in process. |
| Audiences | Two explicit lists, no defaults, no overlap: user audiences and service-account audiences. A `*.apps.googleusercontent.com` value (an OAuth client ID) is refused in the service-account list, and any other value in the user list. `aud` must be a single string. |
| Algorithms, skew | RS256 only; 60 s leeway. |
| `email_verified` | Boolean `true` or the string `"true"`. |

The matched audience and verified claims classify the caller:

| Class | Audience | Required | `azp` |
| :--- | :--- | :--- | :--- |
| Workspace user | A user audience | `hd` present; verified `email` | If present, equals `aud` |
| Service account | A service-account audience | Verified `email` ending in `gserviceaccount.com`; no `hd` | Must equal `sub` |
| None | | No identity is built | |

A token with a valid signature that fits no class, such as a personal account or a VM service account's default token under the user audience, produces a typed "not admissible" result. It gets `PERMISSION_DENIED` with reason `not-admitted` and a message that names the cause; no rule can match it. The email suffix for service accounts is a class check on a Google-controlled namespace; admission still requires an exact email or subject.

### Caller Identity Construction

Only admission constructs `CallerIdentity`. Rules match within the verified authenticator and class. A matching admin rule grants admin. Otherwise, a match grants membership. Rule order cannot affect the result.

Project creation follows [Project Creation](decisions/authentication.md#project-creation). Admins always hold it. For Workspace users, each entry in `google.users.rules` admits its domains and emails and may set `create_projects = true`; the top-level selectors form one more rule, and a selector may appear in only one rule. For OIDC, TokenReview, and Google service accounts, `create_projects = true` covers every member of the section, and `project_creator_subjects` names individual creators among the subjects the section admits. A creator the section does not admit, an admin listed as a creator, and a creator list beside `create_projects = true` are startup errors.

A static token names nobody, so the audit log could not say who created a Project: `[static_tokens]` has no `create_projects`, and setting it is a startup error. CI does not need it. A job signs in as itself, with its VM's service account through `gce_metadata` or with its Kubernetes service-account token through `token_file`. By default an admin registers the job's Project once and the job creates Repositories in it, which any member may do. A job that must create Projects is named in `project_creator_subjects`. GitHub-hosted runners would reach a Google service account through Workload Identity Federation; that path is untested and not documented for users until it is, because `token.actions.githubusercontent.com` itself is a public issuer the server refuses.

Google service accounts are admitted by email or numeric subject. A deleted account's email can be recreated for a new account, so an email rule grants membership only: admins (`admin_subjects`), creators, and later ACL grants name the subject, and `create_projects = true` is refused in a section that lists emails.

Startup validates selectors. It rejects empty or duplicate entries, wildcards, whitespace, domains containing `@`, and emails without exactly one `@`. It rejects consumer domains such as `gmail.com` as hosted domains, and consumer addresses (`gmail.com`, `googlemail.com`) in email rules, because those tokens carry no `hd` and are never admitted. Emails and domains are lowercased. Subjects are preserved verbatim, and Google service-account subjects must be numeric.

For example, admit `example.com` and give only `alice@example.com` creation rights through a `rules` entry. Tests cover both rule orders and a second engineer in the same domain. Without a match, the server returns `PERMISSION_DENIED` with reason `not-admitted`.

Commit-scoped tokens stay capabilities outside admission: the admission module builds their identity through a dedicated constructor, with the member role and no creation right.

### Identity Fields, Cache Keys, and Audit Records

```rust
/// What an authenticator returns. Not an identity; grants nothing.
pub(in crate::auth) struct Authenticated { /* authenticator id, kind, issuer, subject, audience, email, hd, actor fields */ }

pub struct CallerIdentity {
    // Read through getters. Constructed only by admission.
    kind: CallerKind,                 // + OidcServiceAccount
    issuer: Option<Arc<str>>,         // canonical
    subject: String,                  // stable, never an email
    audience: Option<Arc<str>>,
    email: Option<String>,
    hosted_domain: Option<String>,
    role: ServerRole,                 // Member | Admin
    create_projects: bool,            // effective capability, false for commit tokens
    // existing: actor_uid, actor_name, atespace, is_worker_for_actor; later: on_behalf_of
}
```

| Consumer | Behavior |
| :--- | :--- |
| Cache partition (`Hash`) | The whole identity, email included, because the Git author derives from it. |
| Caller key | `v2`: adds the role. Email, `hd`, and `create_projects` are not hashed: the daemon never serves the Admin or Workspaces services and forwards every registration upstream, so a creator right is always decided by jj-server. During a rollout with `v1` and `v2` replicas, the daemon cache alternates between two valid partitions: slower, not unsafe. |
| TokenReview cache | Stores the `Authenticated` value, before admission. |
| Provenance | `actor-sub` unchanged. `actor-iss` in config mode only, and only for a real issuer: not for TokenReview, whose "issuer" is the same endpoint URL in every cluster. |
| Git author for server-side workspace actions | Verified email when present; otherwise the fallback used on `main`. |
| Audit log | Kind, issuer, subject, email, role, on the events in [Audited Events](#audited-events). |

### Operation Authorization

Every storage request goes through `AuthorizedStore`. Credential restrictions apply first, even for admins. Missing identities are denied when authentication is enabled. With authentication disabled, behavior stays as on `main`.

* **Project Creation:** `ProjectCreate` is checked for direct registration and whenever `RegisterRepository` or `OpenWorkspace` would create a project. When the project ID is empty, the check uses the resolved default. A member without it gets `PERMISSION_DENIED` with reason `not-authorized`. Registration into an existing Project stays open to members.
* **Project Rename:** Changing the name of an existing Project requires an admin until Projects have owners, so a creator cannot rename a Project that someone else created. A creator can still name a Project in the call that creates it.
* **Deletion:** `DeleteRepository` requires an admin on both services, and a repository's owner cannot delete it. The ACL work adds deletion only as an explicit `delete` grant that a server admin issues ([Access Control Design](access-control-design.md#roles-and-permissions)). Admin gRPC is served on the main listener only.
* **Registration Record:** Registration records the principal. Until A2, that record serves audit only. Ownership is never inferred from past logs.

The [ACL integration checklist](access-control-design.md#authentication-integration) defines the types and tests needed in S2, S4, and C4.

### Audited Events

Members may change any open Repository, so the audit log is how operators learn afterwards who did it.

| Event | Recorded | Change |
| :--- | :--- | :--- |
| Admission granted or refused | The caller, the rule or the reason; at most once every 5 minutes for the same caller and result | S4 |
| Operation refused | The caller, permission, and resource; at most once every 5 minutes for the same caller and permission. A read-only credential refused a whole RPC is recorded with the RPC instead, at most once every 5 minutes for the same caller and RPC | S4 |
| Project or Repository registered; Repository deleted, or deletion refused | The caller and the resource, and whether registering a Repository created its Project; every time, with a line before and a line after the store call; a deletion refused before that has one line | S4; unknown outcomes and the created Project S7 |
| Operation heads changed | The caller, the Repository, the RPC, the heads the call replaced, the new head, and the heads after it; a line before and a line after every change the store is asked for | S7 |
| Workspace record changed or deleted | The caller, the Repository, the workspace name, and the RPC; a line before and a line after every change the store is asked for | S7 |

S7 is not part of S4: until it lands, a head change is logged with the Repository but not the caller, and the admission line names the caller but no Repository. S7 covers every RPC that moves heads, not only `UpdateOpHeads`: `PublishOperation`, `ReconcileOpHeads`, `BatchWrite` with `publish`, and the `Workspaces` RPCs that publish an operation. A mount that writes without pause adds about two lines every 2 s. These lines have no rate limit, because each stands for a request to change something: a caller who may write and repeats one request in a loop adds two INFO lines per call, or four if the call also moves a workspace record. The line names that caller. The store does not return the heads it found, so the replaced heads are the ones the call named. A replayed request, a repeat of a publish or head update that changes no heads, and a delete that found no workspace record are closed as unchanged (one in a Repository that does not exist may write no line), and a call that the store refused as failed. When the server does not learn whether the store finished a change, because the caller hung up, the deadline passed, the database connection broke, or the store failed without saying whether it had committed, the line says that the outcome is unknown, so a client cannot keep a change out of the log by disconnecting. To settle such a line, look up its new head in the Repository's operation log. An unknown outcome is logged for registrations and deletions too. A repeated registration and the deletion of a missing Repository are closed as `ok`, with `created=false` or `existed=false`. Before the server asks the store for a change, a registration or a deletion, it writes a line with `outcome="started"`, and afterwards exactly one more with the same `audit_id` and the result. A started line without a second one means that the server was killed or crashed in between: treat it as an unknown outcome. So a server process that dies cannot leave a change without any line. The lines go to standard output and are only as durable as what collects them: a lost node or collector can lose both.

### Commit Provenance Rollout

1. Strip incoming `actor-*` keys. Update readers to leave every `actor-*` key out of the 16-key client limit, because the server owns the prefix, and to cap the whole map at 19 entries (the 16 client keys plus the three [server stamp names](decisions/authentication.md#provenance)). `actor-sub` and `actor-uid` keep the actor value rules (1 to 256 bytes of non-blank UTF-8 with no control characters). `actor-iss` is checked for length only, because servers before the reservation stored client-written `actor-iss` values under the generic rule and those commits must stay readable. Other `actor-*` keys keep the generic rules.
2. Update the jj fork to use that reader.
3. Enable issuer stamps in config mode for callers with a real issuer. Earlier stamps remain untrusted.

## Client

### Binding an Account to a Server

```toml
# $XDG_CONFIG_HOME/jj-server/credentials.toml
[[origin]]
url = "https://jj.example.internal:8443"
source = "gcloud"
account = "alice@example.com"
# gcloud_path = "/usr/bin/gcloud"     optional absolute path, run with the fixed gcloud argv
# allow_plaintext = true              only for http:// to a non-loopback host; elsewhere an error

[[origin]]
url = "http://127.0.0.1:50051"        # loopback is bound like any other origin
source = "token_file"
token_file = "/run/user/1000/jj/token"
```

* **File Trust:** The file and its parent directory must be owned by the effective user or root and not be group- or world-writable, checked on the opened descriptors. The client never reads it from a repository path. On platforms where the client cannot check ownership and mode, an existing credentials file is refused.
* **Fixed Sources:** `gcloud`, `gce_metadata` (a service-account ID token for a configured `audience`), and `token_file`, plus `none` for a server without authentication, so that it can be used next to bound ones. No generic command source exists: the only program any configuration can name is `gcloud_path`, an absolute path run with the fixed gcloud argv.
* **Strict Parsing:** Unknown keys, unknown sources, keys that do not belong to the entry's source, duplicate origins, relative paths, an origin URL with a path other than empty or `/`, and an `allow_plaintext = true` that has no effect are errors. An invalid or untrusted file fails every credentialed connection closed. A process reads the file once, so a daemon needs a restart after a change, and the error says so.
* **Legacy Variables:** `JJ_SERVER_CLIENT_AUTH_TOKEN` and `JJ_SERVER_CLIENT_AUTH_TOKEN_FILE` remain, bound by `JJ_SERVER_CLIENT_AUTH_ORIGINS`. While that variable is unset they go nowhere once the credentials file has entries, since it already lists the user's servers; without entries they still go to every `https://` and loopback origin, with a warning, and are refused for a non-loopback `http://` origin, because nothing the user configured names it. A plaintext origin listed in `JJ_SERVER_CLIENT_AUTH_ORIGINS` gets a warning; `--token-file` does not lift the refusal of one that is not listed. C5 turns the remaining warnings into errors. A legacy variable and a file entry for the same origin is an error, not a precedence rule. A commit token that jj-server-thin sends is the exception: it replaces the bearer whatever else is bound, so it is sent alone and without an error.

One normalized `Origin` serves the binding, the connection, the channel pool, and the upstream header. Bearer and commit tokens pass the same checks. When a commit token is present, the client sends only the commit token; to an origin it is not bound to it sends nothing and fails, and never falls back to the bearer. The thin client's `JJ_SERVER_COMMIT_TOKEN` and `--token-file` are bound through `JJ_SERVER_CLIENT_AUTH_ORIGINS` too.

Every origin needs a binding, loopback included. Only literal addresses in `127.0.0.0/8` or `::1`, and the exact name `localhost` compared by name with no DNS lookup and dialled at `127.0.0.1`, then `::1`, with no lookup either, qualify for the plaintext exemption. Other origins require TLS or a per-origin user override. The server's listener check differs on purpose: it binds the socket, so it also requires the name to resolve only to loopback addresses.

The [accepted risks](decisions/authentication.md#accepted-risks) of this binding are loopback squatting (a bound loopback origin sends its token to whatever local process holds the port), the legacy-variable window until C5, and email rules that admit whoever holds an address later.

### Credentials Through the Daemon

The client checks the upstream server even when a local daemon forwards the request. It finds the daemon in a private per-user directory and authenticates it with the daemon secret. The operator's upstream allowlist still applies.

* **Plaintext Marker:** jj-server-lib marks each request with its per-origin decision (`x-jj-server-plaintext-credential`). The daemon refuses a non-loopback `http://` upstream that carries any credential header unless the request carries the lib's plaintext marker, and strips the marker before forwarding. No daemon-wide flag exists to drift. The daemon's own refusals carry the reason `local-daemon`, so the client never takes them for the server's.
* **Local Hop:** On Linux and macOS, a credentialed request uses the daemon only over its Unix socket. When the daemon is reachable only over loopback TCP there, a credentialed request skips it and dials jj-server directly (`connect_routed_channel_for` in [lib/src/util.rs](../lib/src/util.rs)). Windows is the exception: its daemon has only the secret-authenticated loopback TCP transport ([Process Boundaries](decisions/process-boundaries.md)), so a credential does cross that hop there. The daemon secret, readable only by the user, stops another local process from posing as the daemon, but a process that holds the daemon's port while it is down receives the credential, as with [loopback squatting](decisions/authentication.md#accepted-risks).
* **Spawn Environment:** When the lib spawns the daemon, it strips every `JJ_SERVER_CLIENT_AUTH*` variable.

### Token Fetching and Caching

#### Running gcloud

* **Arguments:** Fixed argv: `gcloud auth print-identity-token --account <pinned account>`. With a pinned account, a VM with no user login fails rather than returning the VM's service-account token without an error. The client also checks the returned token's `email` against the pin.
* **Process:** No shell. Working directory `/`. stdin null. `CLOUDSDK_CORE_DISABLE_PROMPTS=1`. Own process group, killed as a group once gcloud exits or on a 10 s timeout, so no helper it started outlives the fetch unless the client exits first (Ctrl-C, `SIGTERM`, `SIGKILL`, or a normal exit during a background refresh); the group then runs until it ends by itself. stdout and stderr both drained and bounded; stdout never logged.
* **Path:** gcloud is the configured absolute path, or resolved once from the absolute entries of `PATH`; relative entries are skipped.
* **Environment:** No client credential variable reaches gcloud.
* **Hint:** The hint is the first stderr line starting with `ERROR:`.

#### Off the Request Path

The synchronous interceptor only reads a warm, per-origin value. The lib's async client-construction path awaits the token: from the cache, else from gcloud on a blocking thread. One fetch runs at a time per origin. A refresh task renews five minutes before `exp`; a token with five minutes or less left is renewed at half its remaining lifetime, at least five seconds later, so callers share one renewal deadline. On failure it retries with backoff (5 s doubling to 5 minutes), keeps a token that is still usable, and re-reads the cache file, so a long-lived process recovers after the user logs in again.

* **Cache Directory:** `gcloud` tokens are shared through `$XDG_RUNTIME_DIR/jj-server-tokens`. The client opens the directory once and checks owner, mode `0700`, and file-system type on that descriptor (`fstat`, `fstatfs`), then opens files relative to it without following links. If the directory is not on a memory-backed file system, or `XDG_RUNTIME_DIR` is unset or relative, the cache stays in memory. It never falls back to `~/.cache`. macOS sets no `XDG_RUNTIME_DIR`, so there each jj command starts gcloud and waits about 0.7 s for it, until a keychain cache exists; jj-daemon and other long-lived processes keep their token in memory and are not affected.
* **Cache Key:** Entries are keyed by source and pinned account. On read, the token's `email` must equal the pinned account, or the client discards the entry.
* **Concurrency:** An entry that passes the local checks is read without a lock. Without such an entry, a process takes the entry's advisory lock, reads again, and otherwise fetches and writes by atomic rename, so parallel processes start gcloud once. Entries are written and deleted only with the lock held. A process that cannot take the lock within 15 s fetches without the cache. One that has to delete a rejected entry waits at most 10 ms for the lock and otherwise leaves the entry to the holder, which replaces it; if the holder's fetch fails, the next process sends the rejected token once more, is refused, and deletes it.
* **Eviction:** On `UNAUTHENTICATED` the client marks the token it sent as rejected and fetches one replacement. It keeps sending the rejected token until the replacement arrives, so no call fails locally for want of one. The cached entry is deleted only while it still holds the rejected token, so a newer token another process stored is kept. A renewal that was already running is kept if it brings another token. A call whose body the client holds in full (ready at once, at most 4 MiB) waits for the replacement and is sent once more. Any other call is not retried and reports the refusal; running the command again uses the replacement. The origin stops fetching for 30 s when the fresh token is rejected too, when the source hands back the rejected token, or after a refusal that could not be retried, because nothing then shows whether the replacement is accepted; a call that can be retried still uses a replacement that is there or on its way. On `not-admitted` the client also fetches one replacement, but without a retry and only for this process: a claim that admission reads, such as the hosted domain, may have changed since the token was issued. The cached entry stays until that fetch replaces it, because the token is still good for the user's other servers. That fetch starts the same 30 s stop. The stop is one per origin, so until it ends a refusal of either kind starts no fetch.
* **Policy:** The cache follows [Client Credential Stores](decisions/access-control.md#client-credential-stores), which ships with this design.

### Failure Messages

| Failure | Detected | Message |
| :--- | :--- | :--- |
| gcloud reports an error: account not logged in, re-authentication forced | Client | "Could not get a Google identity token for alice@example.com: \<ERROR line>. Run `gcloud auth login alice@example.com`." |
| gcloud not found on `PATH` | Client | The same start, then to install it or set `gcloud_path`. No login hint: logging in cannot fix it, and a daemon may run with another `PATH` than the user's shell. |
| gcloud cannot be started, does not finish within 10 s, or prints something that is not a token | Client | The same start, then the cause; no login hint |
| Token is for a different account | Client | Names both accounts |
| Origin not bound; plaintext; legacy variable conflicts with the file | Client | Names the origin and the setting |
| Token rejected after one retry | Server, `UNAUTHENTICATED` | "jj-server rejected the credential" plus the source's hint |
| Not admitted | Server, reason `not-admitted` | The server's message; no login hint |
| Action denied | Server, reason `not-authorized`, or a reason the client does not know | Keep the cached token. Do not retry or suggest logging in. |
| Refused by the user's own daemon | jj-server-daemon, reason `local-daemon` | The daemon's message; the token is kept |

#### Background Callers

The fork's jj-daemon calls jj-server with no command running: a snapshot about every 2 s while a program writes in a mount, and an operation-heads poll every 5 s per attached workspace. When the Google session ends (forced re-authentication, a disabled account, a removed rule), these calls fail with nobody to show a hint to, and the mount's writes stay in jjfsd's local staging files until a snapshot succeeds.

* **Fetches:** They share the origin's one credential and its rules: one fetch at a time, the refresh backoff (5 s doubling to 5 minutes), and the 30 s stop described under Eviction in [Off the Request Path](#off-the-request-path). A poll every 5 s does not start gcloud every 5 s.
* **What the user sees:** The next command prints the hint from the table above. Until then jj-daemon only logs the failure to its stderr. F2 adds a visible sign: jj-daemon keeps, for each attached workspace, the time of its last successful snapshot and the reason the current one fails, reports both in its status output, and notifies the user once when a workspace with unsaved writes has failed for 5 minutes. A client VM is reached over SSH, so it has no desktop, and jj-daemon has no terminal of its own. The notification is therefore one line written to every `/dev/pts` device that the user owns and has not closed with `mesg n` (jj-daemon checks the group-write bit itself, since an owner can always write), and a desktop notification as well where a desktop session exists. Login records are not used, because terminal multiplexers and some systems leave sessions out of them; the cost is that the line also reaches terminals that programs drive. The line is fixed text with the workspace path and the time of the last successful snapshot, control characters removed; the server's or gcloud's own message appears only in the status output. If no such terminal exists, jj-daemon writes the line to the first one that appears while the failure lasts, and the next jj command prints it too. A signal inside the mount stays outside this plan. The deployment waits for F2; [Accepted Risks](decisions/authentication.md#accepted-risks) states what remains after it.
* **Recovery:** After `gcloud auth login`, the next fetch (at most 5 minutes later, or at once for a command, which re-reads the cache) succeeds, and the background snapshot catches up without a restart. I24 covers it: a token expires with a dirty mount, the user logs in again, and the writes are snapshotted without restarting jj-daemon.
* **Before a client VM is deleted:** The user logs in and runs `jj status` in each mount. In a mount, a jj command first snapshots the writes and publishes them, so a command that succeeds has saved them. Files that jj ignores are never saved to the server and need their own copy.

One lib function (`diagnose_status`, with `find_auth_diagnosis` for error chains) turns a `Status` into a reason and a hint. It switches on the `x-jj-server-auth-reason` trailer and on a marker for local failures (`x-jj-server-client-auth-failure`, tagged so a server cannot forge it), never on message text. The jj fork's jj-daemon calls it for both status codes.

## TLS and Deployment

jj-server serves TLS through tonic's built-in support when given `--tls-cert` and `--tls-key`, so every client connects to the server over an encrypted channel with no intermediate hop. A private CA covers internal names without putting a proxy in the request path. The metrics listener stays plaintext and carries no credentials.

* **Startup and Rotation:** Before it opens a store or binds a port, startup validates the chain, the key pair, and expiry, and refuses an expired or not-yet-valid certificate. `jj_server_tls_certificate_expiry_days` feeds an alert, startup warns below 14 days, and rotation is a rolling restart.
* **Handshake Limits:** `--tls-handshake-timeout-secs` (default 10) bounds each handshake and `--tls-max-pending-handshakes` (default 256) caps concurrent ones, with one extra slot for local peers so the readiness handshake still runs. Refused and timed-out handshakes are counted in `jj_server_tls_handshakes_dropped_total` and `jj_server_tls_handshake_timeouts_total`.
* **CA:** Created in [Certificate Authority Service](https://cloud.google.com/certificate-authority-service), so its key never enters OpenTofu state. Name-constrained (critical) to the server's DNS name and IP, so installing it in a client's system store grants trust for jj-server only. Certificate Authority Service and rustls handling of IP constraints remain to verify. The server's key is generated at issuance and kept in [Secret Manager](https://cloud.google.com/secret-manager), not in state.
* **Client Trust:** The CA goes into the system store on client VMs, and into `SSL_CERT_FILE` elsewhere; the client's rustls-native-certs already honors that variable. Rotation ships a two-CA bundle first, then the new server certificate. Long-lived daemons read the store at start and need a restart after a CA change.
* **Probes:** Built-in `grpc` probes cannot speak TLS. Liveness becomes `tcpSocket` on the TLS port. Readiness is `/readyz` on the metrics port, which also completes a local TLS handshake with the main listener within 2 s, so a wedged TLS port makes the pod unready. An expired certificate and full handshake slots keep the pod ready on purpose: failing readiness would take every replica out at once, so the expiry metric and the handshake metrics are the controls.
* **Readiness and Issuer Keys (S8):** At startup the server fetches the keys of every configured issuer, retrying until it succeeds, and `/readyz` fails until each issuer has delivered a usable key set once. The gRPC health service does not wait, so the manifests that configure an issuer probe readiness on `/readyz`; liveness never depends on the keys. A rolling update that adds a replica before it removes one (`maxUnavailable: 0`) then keeps the old replicas during an issuer outage, and they still hold keys; a deployment that replaces its only replica (`Recreate`) has no such protection. Offboarding cannot finish during such an outage either: old replicas keep admitting a removed user until their keys are 60 minutes old. After that, a key outage never makes a replica unready, because it would take every replica out at once. The cost is that a replica started during an outage also serves no static-token, commit-token, or Kubernetes caller. That is accepted: a key outage is repaired at its cause, with no other way in ([runbook](#rollout-rehearsal), step 9).
* **Listener Rule:** I14 applies as the configuration-mode table states, keyed on `ServerAuthLayer::is_enabled`. `--insecure-plaintext-listener` is accepted only with `--auth-config`, and never with `--tls-cert`.
* **IAP Tunnel:** A tunnel ends on `localhost`, which the certificate does not name, and clients have no server-name setting. Laptops connecting through IAP are out of scope until a per-origin `tls_server_name` exists.
* **mTLS:** Deferred.

### Automation

CI uses `gce_metadata` with a separate audience and `format=full`, so the token includes the verified email. An exact service-account rule is required, because any Google service account can request that audience. The class stays disabled until configured. ADC user credentials are out of scope.

### Rollout Rehearsal

gcloud sign-in is for the MVP demo, with a small list of users named by email. Client VMs stay in the VPC; no public endpoint and no wider group of users before a dedicated OAuth client, which needs its own design. The runbook covers:

1. **Prerequisites:** CA and certificate issued, client trust installed, server egress to Google's JWKS endpoint, NTP. Config mode starts the `actor-iss` stamp, and a jj binary from before S0 counts that key toward its 16-key limit, so it cannot read a commit that carries 16 client keys and the stamp. It also limits the stamp to 64 bytes, so with a longer issuer, such as a GKE cluster's URL, it can read no commit written after the switch. So every client must be at or after the F3 fork revision, which includes S0's validator and the strict legacy variables, before the server switches. This step only prepares that revision, for the client VMs and the CI images; step 2 installs it on the VMs, after the mounts are saved. A CI job that uses this server needs its own identity ([Automation](#automation)) before the switch, because the static token stops working then.
2. **Save Every Mount:** The switch in the next step ends the old address and the old token, and a checkout can move only without unsaved writes (step 10), so a mount that still has some could neither save nor move. Shortly before the switch, in this order:
   1. Every user stops all programs that write in their mounts and runs `jj status` in each mount, with the client and daemons already running. Files that jj ignores need their own copy ([Background Callers](#background-callers)). No daemon is upgraded or restarted before this: a restarted jjfsd moves unsaved writes out of the workspace into `<state dir>/lost-<time>/`, and an F3 client no longer sends the legacy token to a plaintext address, so it could not save to the old server.
   2. When each `jj status` has succeeded, the user runs it once more in each mount, stops that mount directly after, stops the daemons, installs the F3 revision, and tells the operator. The mounts stay stopped until step 4.
   3. The operator checks `jj --version` on every client VM and in every CI image, and switches the server only after every user has answered.

   If a mount with unsaved writes is found after the switch, its files are still on that VM. If the mount runs, the user copies the changed files out before stopping it. If it is stopped, they are in `<state dir>/staging`, and after the next start in `<state dir>/lost-<time>/`, where the `manifest` file names their paths. The user moves the checkout and puts them back. The rehearsal tries both.
3. **Server:** Config mode with Google users listed by email, no domain rule, at least two admins who enroll independently (each on their own VM, before traffic moves), and TLS. A typo in one admin entry or one suspended account then leaves a working admin, so neither the legacy implicit admin nor a plaintext listener is the only recovery route. The configuration has no account for the case that Google's keys cannot be fetched (step 9). Exported token variables are removed from user shells. The static-token Secret, its IAM binding, and the `jj-demo-token` helper stay, unused by the server, until step 5 passes, and are deleted then.
4. **Per User, One User per VM:** Read the [VM credential notice](decisions/authentication.md#accepted-risks); run `gcloud auth login --no-browser`; write the credentials file with the pinned account and `gcloud_path` set to the absolute path that `command -v gcloud` prints in the user's login shell, because jj-daemon is long-lived, may start outside that shell with another `PATH`, and would otherwise report gcloud as missing; then move each existing checkout to the new address (step 10), which starts the daemons again, so they read the finished file; run a read command; the operator confirms the identity in the server log.
5. **Verification:**
   1. Two users at once, and both admins can delete a scratch Repository.
   2. Another domain denied by name; a personal account denied; a colleague in the users' own domain who is not on the email list denied.
   3. A VM with no login gets the gcloud error, not the service account.
   4. A non-admin cannot delete.
   5. A repository whose configuration points at another host, or at `http://127.0.0.1:<port>`, gets nothing, from jj and from jj-daemon.
   6. The old static token is rejected.
6. **Troubleshooting:** The failure-message table, clock skew, JWKS unreachable, daemon restart after a CA change.
7. **Lifecycle:** Offboarding with the [revocation limits](decisions/authentication.md#accepted-risks): a removed rule takes effect after a rolling restart plus up to 30 s of the user's daemon entry, which admission denial does not evict until [A5](access-control-design.md#daemon-revocation) adds eviction on `not-admitted`; an account disabled at Google works until `exp` plus 60 s leeway, about an hour; a deleted Kubernetes ServiceAccount token, up to the 30 s TokenReview positive cache. Before a client VM is deleted, check it for unsaved writes ([Background Callers](#background-callers)). Then CA and certificate rotation.
8. **Rollback:** Only for a rollout that fails before step 5 passes, and never as a way around a key outage (step 9). Until the static-token Secret is deleted, going back is a configuration change: restart the same build with the legacy static-token flag in place of `--auth-config`, and keep `--tls-cert`, so checkouts keep their address; one that has not moved yet is moved first (step 10). Each user removes the origin's entry from the credentials file, since an entry and a legacy variable for one origin are an error, and exports the token with `JJ_SERVER_CLIENT_AUTH_ORIGINS` set to the `https://` origin, then restarts the daemons, with the mounts saved first where they still can be. Everyone is an admin again while it lasts. Commits stamped with `actor-iss` keep the stamp, so do not go back to a build from before S0, which counts that key toward its 16-key limit.
9. **Outage of Google's keys:** A server that cannot fetch Google's signing keys is a fatal outage, repaired at its cause: egress, DNS, proxy or firewall rules, trusted roots, or Google's endpoint itself. No fallback exists on purpose. The operator creates no static token, raises no time limit, and keeps no standby admin account, because each of them would let someone in on weaker proof than the Google identity that the outage cannot check. Removing the `[google]` section does not help either: it lets nobody in, and refuses users as if their tokens were bad.
   * **Alert:** `jj_server_auth_jwks_refresh_failures_total` counts failed key fetches, one that hangs until its timeout included, and R pages the operator on any increase. The keys a running server holds stay in use until 60 minutes after their last successful fetch, so the page comes up to 45 minutes before Google users get `UNAVAILABLE`. Keys are fetched when a request needs them, not on a timer. A server with no callers for 60 minutes therefore gives no warning: the first request after the pause raises the page and already gets `UNAVAILABLE`. With a mount attached, jj-daemon's polls every 5 s are enough.
   * **Meanwhile:** Do not restart replicas: a new process has no keys and does not become ready (S8). Users do not log in again, which cannot help. Writes in mounts stay in jjfsd's staging files, so nobody restarts jjfsd or deletes a client VM until the server answers again.
   * **After the repair:** The server fetches the keys by itself, with no restart or configuration change, and the background snapshots catch up.

   The 60-minute limit is the one the OIDC validator on `main` uses: long enough to repair egress, while a key that Google withdraws stops working within the hour.
10. **Existing checkouts:** Each checkout stores its `server_url` in `.jj/repo/store/config.toml`, and jj-server has no command that changes it. With no unsaved writes, stop the mount and the daemons, edit `server_url` to the new address, and start them again; cloning again also works. The rehearsal tries this on one plain checkout and one mount before other users move.

## Delivery Plan

S0 closes the public-issuer configuration gap first. S4 introduces explicit admission, T1 adds server TLS, and S5 depends on both. C5 enforces the legacy client settings after deployment manifests and harnesses have migrated. The final rollout waits for the server and the jj fork.

The [landing order](decisions/authentication.md#current-implementation-vs-planned-evolution) in the decision page lists the same server and client steps: S0, S2, S3, S4, then T1, S5, and S6, then C1 to C5, then S7, S8, and F2. T1 may land beside S2 to S4, since only S5 needs it, S7 any time after S4, S8 any time after S5, and F2 any time after F1. R waits for all of them, for S6 only where a CI job signs in with its VM's service account, and for F3. D0, F0, F1, F3, T2, and R are delivery steps the decision page does not track. Each change moves its items from planned to current in [Authentication](decisions/authentication.md) in the PR that ships it.

Paths below refer to jj-server unless they name the jj fork.

### Change Dependencies

<!--
Diagram styling and update instructions:
- Mermaid flowchart TD with rounded nodes, curvy basis arrows, and Light/Dark-adaptive translucent fills (no theme override): dashed subtle blue (#4C7BD90F / #4C7BD9) for planned changes, dashed indigo (#4051B5 / #6C7EE1, white text) for the deployment step, and #4C7BD9 arrows. Every node is a change of this plan, landed or not; arrows mean "lands before".
- To update: edit node labels or edges below; keep labels short so the chart stays under 850px wide.
-->
```mermaid
%%{init: {"themeVariables": {"fontSize": "13px"}, "flowchart": {"curve": "basis", "nodeSpacing": 18, "rankSpacing": 34, "padding": 10}}}%%
flowchart TD
    classDef planned fill:#4C7BD90F,stroke:#4C7BD9,stroke-width:1.5px,stroke-dasharray:5 4,rx:10,ry:10;
    classDef gate fill:#4051B5,stroke:#6C7EE1,stroke-width:1.5px,stroke-dasharray:5 4,color:#FFFFFF,rx:10,ry:10;

    D0("D0<br/>Decision Pages"):::planned
    S0("S0<br/>Reserve actor- Prefix,<br/>Refuse Public Issuers"):::planned
    F0("F0<br/>Fork Pin: Validator"):::planned
    S2("S2<br/>Identity Types"):::planned
    S3("S3<br/>Registry"):::planned
    S4("S4<br/>Admission, Roles,<br/>Config Mode"):::planned
    S5("S5<br/>Google Users"):::planned
    S6("S6<br/>Google Service Accounts"):::planned
    S7("S7<br/>Audit Head and<br/>Workspace Changes"):::planned
    S8("S8<br/>Issuer Key Outages"):::planned
    T1("T1<br/>Server TLS"):::planned
    T2("T2<br/>CA, Client Trust"):::planned
    C1("C1<br/>Origin, Credentials File"):::planned
    C2("C2<br/>gcloud and Metadata Sources"):::planned
    C3("C3<br/>Token Cache"):::planned
    C4("C4<br/>Reason and Hint API"):::planned
    F1("F1<br/>Fork Pin: C1 to C4"):::planned
    F2("F2<br/>Fork: Warn When<br/>a Mount Stops Saving"):::planned
    C5("C5<br/>Strict Legacy Variables"):::planned
    F3("F3<br/>Fork Pin: C5"):::planned
    R("R<br/>Deployment and Runbook"):::gate

    D0 --> S2 & C3
    S0 --> F0 --> S4
    S2 --> S3 --> S4
    S4 --> S5 --> S6
    S4 --> S7
    S5 --> S8
    T1 --> S5
    T1 --> T2
    C1 --> C2 --> C3
    C2 --> C4
    S4 --> C4
    C3 & C4 --> F1 --> F2
    T2 & F1 --> C5 --> F3
    S7 & S8 & F2 & F3 --> R

    linkStyle default stroke:#4C7BD9,stroke-width:1.5px
```

### Change List and Acceptance Criteria

| Change | Content | Acceptance Criteria |
| :--- | :--- | :--- |
| Spike | Real gcloud tokens against a loopback-bound server | Record results and outstanding checks in the evidence table; no shared server touched |
| D0 | The decision-page updates that ship with this design, listed in [Decision-Page Updates in This Change](#decision-page-updates-in-this-change) | Maintainer approval with this design, before S2 and C3 |
| S0 | Server strips all client `actor-*` keys; shared validator exempts the prefix; legacy OIDC flag refuses public issuers | I4, I13 tests; older clients still read every existing commit |
| F0 | jj fork pin moves to a revision with S0's validator | Cross-repository version check clean; the fork reads a commit carrying `actor-iss` |
| S2 | `Authenticated`, private `CallerIdentity` construction, new fields, caller key `v2` | I9, I12 tests; literals converted; no behavior change |
| S3 | Registry, shape-first routing, OIDC core with claims variants, TokenReview prefix rule | Existing auth tests unchanged; I1, I2, I5 tests |
| S4 | Admission, roles, `ProjectCreate` on all creation paths, admin-only delete and Project rename; config mode with its strict rules, including exactly one `[[oidc]]` issuer with the repository-suffix guard; static-token rule; Admin route removed from the metrics listener; `not-admitted` and `not-authorized` reasons; `auth_rejections_total` reason `not_admitted`; `actor-iss` stamping in config mode | I3, I10, I11, I15 tests; overlapping rules in both orders; missing and existing projects on every path, including empty project IDs; a Project creator cannot rename an existing Project; two `[[oidc]]` sections, or none, with the guard on: startup error; legacy-mode deployments start with warnings and behave as before, apart from [the listed changes](decisions/authentication.md#what-changes-in-legacy-mode) |
| T1 | tonic TLS (`--tls-cert`, `--tls-key`); startup chain and pair validation; expiry and handshake metrics; handshake timeout and cap; I14 in config mode, warning in legacy mode; `/readyz` handshake with the TLS listener | I14 tests; every existing manifest starts unchanged; a wedged TLS port makes `/readyz` fail |
| S5 | Google authenticator, Workspace-user class; typed not-admissible result | I6, I7, I8, I23 tests |
| S6 | Google service-account class | I5, I8 tests |
| S7 | An audit line before and after each change to operation heads or a workspace record, as [Audited Events](#audited-events) lists | A test per RPC that moves heads or changes a workspace record: one successful line with the caller, the RPC, the Repository, and the replaced and new heads; none for a refused or replayed call, or one that proves nothing was written; the started line is written before the store is called, and each has exactly one closing line with its `audit_id`; a call with an unknown outcome is logged as such |
| S8 | A fetched key set with no usable key counts as a failed refresh; `jj_server_auth_jwks_refresh_failures_total` counts every failed key fetch, and no caller's deadline cuts one short; at startup the server fetches every configured issuer's keys, and `/readyz` fails until each issuer has delivered a usable key set once | An empty key set and one with only unusable keys, at first load, after the cache expires, and on an unknown key ID: `UNAVAILABLE` for the token that needs a new key, while tokens signed with the last good keys pass within their limit; a server started during an issuer outage becomes ready once the issuer returns, and one that was ready stays ready through a later outage; tokens with made-up key IDs cause one fetch per 10 s; an endpoint that refuses and one that hangs each increase the failure counter, at startup and later, even if no other call follows |
| T2 | Certificate Authority Service CA and issuance; client trust; rotation procedure | A client VM connects with no per-user TLS setup; CA key absent from state; a certificate for another name is rejected |
| C1 | Shared client crate: `Origin`, credentials file with trust checks, binding and plaintext rules for all credential headers, per-origin decisions, daemon marker. Strict for file entries. Legacy variables are refused for an unbound non-loopback `http://` origin and warn elsewhere. | I16, I17, I18, I19 tests for file entries; unbound plaintext refused for legacy variables; existing `https://` and loopback setups keep working with a warning. `deploy/gcp/tofu/client-startup.sh.tftpl` and its README set `JJ_SERVER_CLIENT_AUTH_ORIGINS`; a shell or image that already exports `JJ_SERVER_CLIENT_AUTH_TOKEN` for a plaintext `http://` server must add `JJ_SERVER_CLIENT_AUTH_ORIGINS=<that origin>` before F1, which does not wait for T2 |
| C2 | `gcloud` source with pinned account and safe execution; `gce_metadata` source; async resolution; refresh with backoff | I21, I22 tests; fake-gcloud suite; current-thread runtime test |
| C3 | Per-user cache for `gcloud` tokens | I20 tests; parallel processes start gcloud once; `not-admitted` keeps the entry for other processes |
| C4 | Reason-and-hint API | Each failure-message row reproduced end to end |
| F1 | jj fork pin moves to a revision with C1 to C4; new constructors; jj-daemon uses the hint API | I24: I16 and I17 hold through jj-daemon; cross-repository version check clean |
| F2 | jj-daemon records the last successful snapshot and the current failure for each workspace, reports them in its status output, and notifies the user once a workspace with unsaved writes has failed for 5 minutes: on the user's open terminals, or the first one that opens later, and on the desktop if there is one | A token expires with a dirty mount and no command running, on a VM reached over SSH: one line on each open terminal, or on the first one opened later if none is; a control character in the workspace path is not written; and the status output names the workspace and the last successful snapshot; both clear after a new login |
| C5 | Legacy variables become strict: the remaining warnings (an unbound `https://` or loopback origin, a listed plaintext origin) become errors. Lands after in-repository manifests, xtask, and harnesses set origins and use `https://`. | I16, I17 for every source; no warning-only path left |
| F3 | jj fork pin moves to a revision with C5, so the installed jj and jj-daemon refuse an unbound legacy variable too | I16, I17, and I24 in the fork; with `JJ_SERVER_CLIENT_AUTH_TOKEN` set and no bound origin, a checkout that names another `https://` host gets no token from jj or jj-daemon; cross-repository version check clean |
| R | Deployment; manifests with TLS probes, the certificate-expiry alert, and a page on any increase of `jj_server_auth_jwks_refresh_failures_total` (Google users get `UNAVAILABLE` once the keys are 60 minutes old); static-token path removed once runbook step 5 passes; runbook with rollback, the key-outage procedure, and moving checkouts; rehearsal | Server ready under TLS (`/readyz`), on the platform it is deployed to; runbook step 5 passes |

Outside this plan: a dedicated OAuth client, ACL tables ([Access Control Design](access-control-design.md)), groups, a keychain cache, `tls_server_name`, a whoami call, and mTLS.

## Evidence and Open Questions

A spike confirmed that the existing validator accepts a gcloud token without checking membership. It also showed why clients must pin an account: on a VM with no user login, gcloud returned the VM identity without an error, and pinning the user made the command fail with a clear message. Calls took about 0.7 seconds each and returned fresh tokens, which motivates the cache.

| Before | Check |
| :--- | :--- |
| S2 | Agree the identity fields with the authorization owner. C3 needs no separate approval: its policy, [Client Credential Stores](decisions/access-control.md#client-credential-stores), ships with this design. |
| S3 and S4 | Check for TokenReview users outside service accounts and external clients of Admin on the metrics port. |
| S5 | Confirm secondary-domain `hd`, forced re-authentication messages, Workspace session settings, and key access from the actual pod and restricted VIP. The VM test covered a different network path. |
| T2 and client rollout | Verify CA name constraints in Certificate Authority Service and rustls, including IPs. Check whether credentialed local connections still require loopback TCP. |
| Deployment | Confirm shared-audience behavior with other services. If considering Cloud Run, verify header forwarding. F0 to F3 target the jj fork's daemon branch until it merges. |

### Laptop Spike Results

The spike ran with a real gcloud user login on a laptop and a jj-server built from `main`, bound to 127.0.0.1 only. No token values were recorded. It confirmed the design's assumptions about gcloud user tokens and showed that today's configuration-only setup admits any Google account.

| Question | Result | Effect on the Design |
| :--- | :--- | :--- |
| Does a gcloud token pass today's OIDC check with configuration only? | Yes: `--auth-oidc-issuer https://accounts.google.com` plus the gcloud audience accepts it (`GetServerInfo` succeeds). Missing and tampered tokens get `UNAUTHENTICATED`. | Confirms the hole S0 closes: with the shared audience this admits every Google account. |
| Header | `RS256`, `kid` present | RS256-only rule holds |
| `iss` form | `https://accounts.google.com` | Canonical form confirmed; the scheme-less alias stays accepted |
| `aud`, `azp` | Both `32555940559.apps.googleusercontent.com` | User-class rule "`azp` equals `aud`" confirmed |
| `email_verified` | JSON boolean `true` | Confirmed; the string form stays accepted |
| `hd` | Present, the Workspace domain | Confirmed |
| `sub` | 21-digit numeric string | Confirmed |
| `name` claim | Absent | Git author falls back to the email's local part |
| Lifetime | 3,600 s | Refresh at five minutes before `exp` holds |
| gcloud caching and latency | 0.65 to 0.77 s per call; a new token on every call, `--account` pinned or not | gcloud caches nothing: the per-user client cache (C3) is needed |
| Account not logged in (`--account`) | Exit code 1, empty stdout, stderr `ERROR: (gcloud.auth.print-identity-token) Your current active account [<account>] does not have any valid credentials` then "Please run: gcloud auth login" | The first `ERROR:` line makes a usable hint; no fallback to another account |
| JWKS | Discovery's `jwks_uri` equals the pinned `https://www.googleapis.com/oauth2/v3/certs`; it serves the token's `kid` with `max-age` about 6.5 h | Pinning holds; the 15-minute cache TTL is conservative |

### VM Spike Results

A second run used a temporary VM (e2-small, in a private subnet with Private Google Access, no external IP, IAP SSH, running as a test service account), deleted right after; the SSH key gcloud added to project metadata was removed. It confirmed the VM service-account trap and that a pinned account closes it.

| Question | Result | Effect on the Design |
| :--- | :--- | :--- |
| `gcloud auth print-identity-token` on a VM with no user login | Succeeds without an error, returning the VM service account's token under gcloud's user audience: `aud` = `32555940559.apps.googleusercontent.com`, no `email`, no `hd` | Confirms the trap. Under the user audience this token has no class, so the server answers with the "not for a Workspace user" message |
| Same, with `--account <user>` pinned | Exit 1 after about 0.7 s, empty stdout, the same `does not have any valid credentials` error | The pinned account closes the trap on the client |
| Service-account token from the metadata server, private audience, `format=full` | `aud` = the private audience; `azp` = `sub`, a 21-digit number; `email` = the account; `email_verified` boolean `true`; no `hd`; a `google.compute_engine` claim; 3,600 s | Service-account class rules confirmed, including "`azp` equals `sub`" |
| Same, standard format | No `email`, no `email_verified` | The `gce_metadata` source must request `format=full`, or the email rule cannot match |
| `gcloud ... --audiences ... --include-email` on the VM's own account | Refused: needs an impersonated service account | Runners use the metadata source, not gcloud flags |
| JWKS from inside the VPC, no external IP | `www.googleapis.com/oauth2/v3/certs` HTTP 200 in 65 ms, serving the current keys; `accounts.google.com` discovery also reachable (Private Google Access on the subnet, plus a Cloud NAT gateway) | Pinned JWKS reachable from the server's network |

### Impersonation Spike Results

A third run used service-account impersonation (`roles/iam.serviceAccountTokenCreator` on the test service account, granted for the test and removed after).

| Shape | Claims | Effect on the Design |
| :--- | :--- | :--- |
| `--audiences=<private> --include-email` | `aud` = private audience, `azp` = `sub`, `email`, `email_verified` `true`, no `hd` | Service-account class: `azp` must equal `sub`; `azp` equal to the email is never seen and is refused |
| `--audiences=<private>` | No `email` | Missing verified email fails the service-account class check |
| `--include-email`, no audience | Service-account email under gcloud's user audience, no `hd` | Must be refused by the user class: a test pins this shape |

## Implementation Reference

Review uses the numbered checks below. Each change demonstrates that its tests fail when the corresponding guard is removed.

### Invariants I1 to I24

| # | Invariant | Pinned By |
| :--- | :--- | :--- |
| I1 | A credential claimed by an authenticator never falls through. Routing uses one issuer normalization function. | Generated issuer spellings (case, trailing slash and dot, default port, whitespace) against a TokenReview mock that accepts anything: zero calls |
| I2 | Backend failure is `UNAVAILABLE`, never `UNAUTHENTICATED`. | Outage tests per authenticator through the registry; an issuer whose key set holds no usable key (S8) |
| I3 | In config mode every authenticator has explicit admission rules, and no role is implicit. A public-issuer type cannot use the `any` rule. | Startup tests per type, including "Google with `any`" |
| I4 | The legacy OIDC flag refuses known public issuers. A second check, not the guarantee. | Startup table test |
| I5 | No two authenticators claim the same normalized issuer; audience lists of different classes do not overlap. | Startup tests |
| I6 | Domain membership is decided by `hd` only. | Email ending in the allowed domain with a different or absent `hd`: denied |
| I7 | An email is used only when `email_verified` is true (boolean or `"true"`); a user rule also needs `hd`. | Claims table test |
| I8 | A token is classified by the audience it matched. A token that fits no class yields no identity. | Cross-class table; a subject rule against a token with no `hd` |
| I9 | Only admission constructs a `CallerIdentity`; its role cannot be set elsewhere. | Compile-time (private constructor and field); a compile-fail test |
| I10 | Admission denial is `PERMISSION_DENIED` with a stable reason, emits no caller-key header, and is never cached. | End-to-end test through jj-server-daemon |
| I11 | `DeleteRepository` on both services requires the admin role. With the auth layer disabled there is no identity and the call is allowed; with it enabled, a missing identity is denied. | Non-admin denied on both paths; disabled-layer test; enabled-layer-without-identity test |
| I12 | Two principals with the same `sub` from different issuers never share an identity, a cache partition, a caller key, or a provenance stamp. Identities differing only in email do not share a cached repository. | Identity, caller-key, `actor-iss`, and repository-cache tests |
| I13 | Every client-supplied `actor-*` external ID is stripped. | Provenance test over the prefix |
| I14 | In config mode a non-loopback listener serves TLS whenever the auth layer is enabled (commit tokens included), unless the operator passed `--insecure-plaintext-listener`. Admin gRPC is served only on the main listener. | Startup tests; config mode refuses a file with no authenticator, so commit tokens alone never count as authentication; route-absence test on the metrics listener |
| I15 | Static tokens cannot coexist with a public-issuer authenticator without `allow_alongside_public_issuers = true`, and then never carry the admin role. | Startup test; role test |
| I16 | A client attaches a credential, of any kind, only to an origin the user bound at user level. Loopback is not exempt. Decisions are per origin, not per process. | Repository configuration with `http://127.0.0.1:<port>` and with an unlisted host: local failure, nothing sent, for bearer and commit-token headers; two repositories in one process, one bound and one not |
| I17 | A client never sends a credential in clear to a non-loopback host without a user-level, per-origin override. Through the daemon the same decision applies. | Direct, daemon-path, and thin tests per source |
| I18 | Every origin decision and every dial use one `Origin` value from one normalizer; the raw URL is never dialled. | Table of hostile spellings (userinfo, backslash, `127.1`, bracketed IPv6, trailing dot, default port) |
| I19 | Nothing from the repository can make the client run a program: the credentials file is user-level with verified ownership, sources are a fixed set, and gcloud runs with working directory `/`. | Repository-configuration injection test; group-writable file refused; working-directory test |
| I20 | The client keeps tokens only in memory or in a per-user file verified not to be on a persistent file system. | `fstatfs`, owner, mode, and symlink tests on the opened directory |
| I21 | A cached token is used only for the account the origin is pinned to. | Switch account by every listed means; a token for another account is discarded |
| I22 | The server is the only verifier. Client reads of unverified claims schedule refresh, check the pinned account, and choose hints. | A forged `exp` cannot extend server acceptance |
| I23 | Expiry is reported as its own error only after a successful signature check. | A forged expired token gets the generic message |
| I24 | I16 and I17 hold for the jj fork's jj-daemon, and its background callers recover after a new login. | Fork test suite after each pin update (F1, F3); a token expires with a dirty mount, the user logs in again, and the writes are snapshotted without a restart |

* **Review Checklist:** The invariant table is the review checklist; every row has its test and a mutation check.
* **Refactors:** S2 and S3 land with existing auth tests unchanged apart from construction.
* **Google Issuer:** The exact Google issuer string is tested in process: the Google authenticator's JWKS points at `MockOidcServer`, signed with `TestSigningKey`. No production override exists.
* **Client Tests:** Client tests use a fake gcloud at a configured absolute path.
* **End to End:** Tests run on a real jj-server stack in config mode with TLS from a test CA through `SSL_CERT_FILE`, including the daemon path.
* **jj Fork:** The fork runs its own I16 and I17 tests after F1 and again after F3.
* **Manual Check:** The runbook holds one manual check with a real gcloud token and Google's JWKS.

### Extension Interfaces

New authentication methods plug in as authenticators and claims variants on the server, and as token sources on the client. The registry holds the static tokens, the JWT authenticators routed by normalized issuer, and at most one catch-all, each paired with its admission rules.

```rust
struct AuthenticatorRegistry {
    static_tokens: BearerAuthInterceptor, static_admission: Admission,
    jwt: Vec<RegisteredJwt>,                 // { normalized issuers, JwtAuthenticator, Admission }
    catch_all: Option<RegisteredCatchAll>,   // Kubernetes TokenReview and its Admission
}
enum JwtAuthenticator { Oidc(OidcValidator) }       // a new JWT method is a new variant
enum ClaimsVariant { Actor, Google(GoogleClasses) }
enum VerifyError { InvalidCredential, Backend, DeadlineExceeded, NotAdmissible, Expired }
```

`InvalidCredential` and `Expired` map to `UNAUTHENTICATED`, `Backend` to `UNAVAILABLE`, `DeadlineExceeded` to `DEADLINE_EXCEEDED`, and `NotAdmissible` to `PERMISSION_DENIED` with reason `not-admitted`. Only the Google variant reports `Expired` or `NotAdmissible`.

```toml
enforce_actor_repo_suffix = true          # server-wide; needs exactly one [[oidc]] section

[static_tokens]                           # optional
token_file = "/etc/jj-server/tokens"
role = "member"                           # required; never "admin" beside [google]
allow_alongside_public_issuers = true     # required when [google] is set

[google.users]
audiences = ["32555940559.apps.googleusercontent.com"]
domains = ["example.com"]                 # matched against hd only
emails = ["contractor@partner.example"]
admin_emails = ["lead@example.com"]
rules = [{ emails = ["alice@example.com"], create_projects = true }]

[google.service_accounts]
audiences = ["https://jj.example.internal"]
emails = ["ci-runner@example-project.iam.gserviceaccount.com"]   # membership only
subjects = ["100000000000000000001"]      # numeric unique IDs
admin_subjects = ["100000000000000000002"]
project_creator_subjects = ["100000000000000000001"]

[[oidc]]
id = "substrate"
issuer = "https://idp.ate-system.svc"
audience = "jj-server"
claims = "actor"
admit = { any = true }                    # refused for public-issuer types
admin_subjects = []
project_creator_subjects = []

[tokenreview]                             # replaces --auth-k8s-allowed-service-accounts
url = "https://kubernetes.default.svc"
audience = "jj-server"
admit = { subjects = ["system:serviceaccount:ci:runner"] }
admin_subjects = ["system:serviceaccount:platform:cleanup"]
```

| Later Method | What It Needs |
| :--- | :--- |
| Dedicated OAuth client | Server: one more user audience. Client: a login command and a refresh token with `openid email` scope only. [Client Credential Stores](decisions/access-control.md#client-credential-stores) forbids storing a refresh token, so this method needs its own design and a separate decision that amends that rule. |
| Google access tokens | Not recommended: a gcloud access token carries `cloud-platform` scope, so sending it hands the server the user's whole Google Cloud access. |
| Second OIDC issuer | Configuration only, except with `enforce_actor_repo_suffix`, which needs exactly one. |
| mTLS, edge-asserted headers | `Presented` built from the whole request and connection; a request with two credentials is rejected; an edge authenticator is bound to a listener that cannot be reached around the edge. |
| Delegated agents | `on_behalf_of` in `CallerIdentity` and the caller key. |

### Code Locations Checked During Design

Line numbers refer to `main` at commit 949c9a31, where they were checked.

| Fact | Where |
| :--- | :--- |
| Chain: static tokens, then OIDC if the unverified `iss` matches (authoritative), then TokenReview; backend failure is `UNAVAILABLE` | [server/src/auth/mod.rs](../server/src/auth/mod.rs), lines 740 to 812 |
| One issuer, one audience; claims parsed are `sub`, `exp`, `actor.ate.dev`, `worker-for-actor` | [server/src/auth/oidc.rs](../server/src/auth/oidc.rs), lines 52 to 64 and 228 to 236 |
| Scheme-less `iss` fails `Url::parse` and is not routed to OIDC | [server/src/auth/oidc.rs](../server/src/auth/oidc.rs), lines 217 to 225 and 666 to 674 |
| Before S0, a gcloud token would pass with issuer `https://accounts.google.com` and the gcloud audience, as `OidcUser` with full access; the flag's help text forbids a public issuer with a shared audience | [server/src/auth/oidc.rs](../server/src/auth/oidc.rs); [server/src/main.rs](../server/src/main.rs), lines 463 to 466 |
| `project_access_check` applies only to `K8sServiceAccount` | [server/src/auth/authorized_store.rs](../server/src/auth/authorized_store.rs), lines 254 to 258 |
| 74 `CallerIdentity { .. }` literals, 4 in production code | [server/src/](../server/src/), [server/tests/](../server/tests/) |
| Commit-scoped tokens are verified before, and outside, the bearer chain; only a holder of the HMAC secret can mint them | [server/src/auth/mod.rs](../server/src/auth/mod.rs), lines 936 to 978; [server/src/auth/commit_token.rs](../server/src/auth/commit_token.rs), line 247 |
| `ServerAuthConfig::is_enabled` excludes commit tokens; `ServerAuthLayer::is_enabled` includes them | [server/src/auth/mod.rs](../server/src/auth/mod.rs), lines 302 to 312 and 878 |
| With authentication off there is no identity on the request | [server/src/auth/mod.rs](../server/src/auth/mod.rs), lines 980 to 983 |
| The metrics listener also serves Admin gRPC in h2c | [server/src/main.rs](../server/src/main.rs), lines 2208 to 2224 |
| The server has no TLS listener; tonic 0.12.3 `tls_config` works with `serve_with_incoming_shutdown` | [server/Cargo.toml](../server/Cargo.toml), line 18; tonic source |
| Clients trust the OS store and honor `SSL_CERT_FILE` (rustls-native-certs 0.8.4); no server-name setting | [lib/Cargo.toml](../lib/Cargo.toml), line 17; [lib/src/util.rs](../lib/src/util.rs), lines 427 to 437 |
| Clients re-read `JJ_SERVER_CLIENT_AUTH_TOKEN_FILE` every 5 s; the thin client reads its token once at startup | [lib/src/util.rs](../lib/src/util.rs), line 161; [thin/src/auth.rs](../thin/src/auth.rs) |
| `server_url` comes from `.jj/repo/store/config.toml` in the repository | [lib/src/util.rs](../lib/src/util.rs), lines 521 to 526 |
| Three separate URL normalizers | [lib/src/util.rs](../lib/src/util.rs), line 452; [daemon/src/upstream.rs](../daemon/src/upstream.rs), lines 151 to 227; [thin/src/rpc.rs](../thin/src/rpc.rs), lines 80 to 115 |
| jj-server-daemon holds no credentials and forwards the caller's header | [daemon/src/upstream.rs](../daemon/src/upstream.rs) |
| The external-ID validator exempts only `actor-sub` and `actor-uid` from the 16-key and 64-byte limits, and clients run it on read | [common/src/external_ids.rs](../common/src/external_ids.rs), lines 36 to 103; [lib/src/backend/codec.rs](../lib/src/backend/codec.rs), lines 457 to 461 |
| The jj fork pins jj-server-lib to git revision `d8a18711` | The fork's `Cargo.toml`, line 98 |
| The jj fork's jj-daemon maps `UNAUTHENTICATED` and `PERMISSION_DENIED` to a "set JJ\_SERVER\_CLIENT\_AUTH\_TOKEN" hint | The fork's `daemon/src/error.rs`, lines 112 to 137 |
| jjfsd talks only to jj-daemon over a Unix socket, never to jj-server | [jj-vfs](https://github.com/jj-vcs/jj-vfs) `crates/jjfsd/src/cas_grpc.rs` |
| The demo deployment keeps the static token in Secret Manager with a helper on every client VM, and users export it | [deploy/gcp/tofu/client-startup.sh.tftpl](../deploy/gcp/tofu/client-startup.sh.tftpl), lines 21 to 37; [deploy/gcp/tofu/README.md](../deploy/gcp/tofu/README.md), lines 125 and 146 |
| All authenticated deployments bind `0.0.0.0` in plaintext; probes are `grpc` on 8080 | [deploy/k8s/gcp/](../deploy/k8s/gcp/); [deploy/gcp/tofu/k8s.yaml.tmpl](../deploy/gcp/tofu/k8s.yaml.tmpl), lines 147 to 198 |
| gcloud refreshes over the network on every `print-identity-token` call for a user; on a GCE VM with no user login it returns the VM service account's token | gcloud SDK 594 source (read, not run) |

### Decision-Page Updates in This Change

The decision pages change in the same PR as this design, ahead of the code, and record every item as planned. Each implementation change moves its items from planned to current in the PR that ships it: S4, for example, moves the admin role and admin-only `DeleteRepository`.

| File | Update |
| :--- | :--- |
| [docs/decisions/authentication.md](decisions/authentication.md) | New page: the authentication, admission, and authorization split; shape-first routing; Google classes; admission rules and selector validation; commit tokens as capabilities outside admission; the two configuration modes with their named overrides; the admin role and deletion, extended later only by an explicit `delete` grant that a server admin issues; Project creation; provenance and the reserved `actor-` prefix; client credentials and transport; accepted risks, including revocation bounds and daemon eviction; trade-offs; landing order; invariants |
| [docs/decisions/access-control.md](decisions/access-control.md) | New Client Credential Stores section: jj-server and jj-server-daemon never persist raw bearer tokens; a client may keep its own short-lived token in memory, the OS keychain, or a verified memory-backed per-user file; reading an unverified claim is limited to server routing and to the client's refresh, account check, and hints. These replace "DO NOT store raw bearer tokens on disk, trust unverified local JWT claims". Also: Project creation as an admission capability; deletion as a separate permission, extended only by an admin-issued `delete` grant; an authenticator-wide Project grant as the one exception to individual grants first; the planned `actor-` reservation; the daemon's verified-caller entry on `main`; planned client credential store, per-Project daemon revocation, and caller authentication |
| [docs/decisions/hierarchy.md](decisions/hierarchy.md) | Project creation as an admission capability; deletion needs a permission separate from write access |
| [docs/decisions/process-boundaries.md](decisions/process-boundaries.md) | Credential refresh moves to the client process that owns the credential, so jj-server-daemon stays credential-free; a credential agent in the daemon is rejected; per-namespace daemon caller revocation joins the planned hardening; the raw-token rule points at Client Credential Stores; a planned rule against credentials outside user-bound origins and against daemon-held credentials |
| [docs/decisions/README.md](decisions/README.md), [AGENTS.md](../AGENTS.md), [server/AGENTS.md](../server/AGENTS.md), [daemon/AGENTS.md](../daemon/AGENTS.md), [the self-review skill](../.agents/skills/self-review/SKILL.md) | Index row and summaries kept in step |

Flag help, operator and user docs, and [deploy/gcp/tofu/README.md](../deploy/gcp/tofu/README.md) change with each implementation change: modes, configuration file, TLS, credentials file, runbook, and removal of static-token instructions for multi-user deployments.

### Deferred Work and Alternatives

[Considered Options and Trade-Offs](decisions/authentication.md#considered-options-and-trade-offs) records the rejected options and their reasons for server verification, identity, Project creation, deletion, client token storage, token destination, TLS, and migration. This design also defers or rejects:

| Deferred or Rejected | Replaced By |
| :--- | :--- |
| Certificate hot reload and a custom accept loop | Rolling restart, expiry metric, and alert |
| Admission configuration reload | Rolling restart |
| `private = true` on authenticators | Two modes; explicit `any` rule |
| Admin gRPC on the metrics listener | The main listener only |
| A daemon-wide plaintext flag | A per-request marker from the lib |
| An optional audience on generic rules | Rule sets per class |
| A generic command source and `JJ_SERVER_CLIENT_AUTH_COMMAND` | Fixed sources |
| `token_env` in the file; caching non-JWT output; the origin in the cache key | Not needed by the plan |
| Implicit loopback binding | Explicit binding |
| A custom-CA variable and per-origin CA files | Name-constrained CA in the system store, `SSL_CERT_FILE` |
