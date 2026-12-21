# Caller Authentication and Admission

## Summary

JJ Server is moving from "any verified caller may do anything" to three separate steps: an authenticator verifies a credential, one admission function turns it into a caller identity with a member or admin role, and `AuthorizedStore` authorizes the action. Everything except the "On `main` today" list is planned design, not yet implemented.

* An ordered authenticator registry routes each bearer credential by shape, then by normalized issuer, with no fall-through. One shared OIDC core carries typed claims variants, and Google ID tokens from `gcloud auth login` are one variant.
* Admission is the only constructor of `CallerIdentity`. A public issuer such as Google, whose audience any account can mint, is accepted only in a strict configuration-file mode with explicit admission rules and roles. Legacy `--auth-*` flags keep today's admission and roles, with warnings; [What Changes in Legacy Mode](#what-changes-in-legacy-mode) lists what an existing deployment must check before it upgrades.
* `DeleteRepository` requires the admin role. Every other member right stays as on `main` until the Repository ACL tables in [Access Control](access-control.md) land.
* Clients attach a credential only to a server origin the user bound in user-level configuration, never because a repository names a URL, and never in clear to a non-loopback host without a per-origin override. jj-server serves TLS itself from a private, name-constrained CA.
* Accepted risks: replay through gcloud's shared audience, user refresh tokens on client machines, a domain rule admitting a whole domain, and revocation bounds: a removed rule needs a rolling restart plus up to 30 s of the daemon's verified-caller entry, a caller denied on one Project keeps reading its own daemon-cached objects of that Project while other Projects still answer it, and an account disabled at Google works until its last token expires, about an hour.

## Context and Constraints

A deployment authenticates callers with static tokens, one OIDC issuer, or Kubernetes TokenReview, and then admits every verified caller. Outside the interim actor repo-suffix guard, the read-only worker gate, and the two ServiceAccount allowlists (`--auth-k8s-allowed-service-accounts` and `--project-sa-allowlist`), any verified caller can read, write, and delete every Repository. Several people now need to share one server, each as themselves, with the identity they already have from `gcloud auth login`. Four constraints follow:

* **Shared audience:** A gcloud user ID token always carries gcloud's public OAuth client ID as its audience, so any Google account can mint a token that passes signature, issuer, audience, and expiry checks. The allowlist is the only gate, and pointing today's single OIDC slot at Google admits everyone.
* **Repository-chosen URL:** The client reads the server URL from the repository's own store configuration, including `http://127.0.0.1:<port>`. A prepared directory on a shared machine could collect a live token on a port an attacker listens on.
* **Short-lived CLI processes:** Every jj command is a new process, and gcloud mints a new token over the network on every `print-identity-token` call, at about 0.7 s each.
* **No TLS:** jj-server listens in plaintext HTTP/2, and bearer tokens cross the network in clear.

## Decision

### Authentication, Admission, and Authorization

| Step | Question | Owner |
| :--- | :--- | :--- |
| Authentication | Is the credential genuine, and what does it assert? | An ordered authenticator registry |
| Admission | May this principal use this server, and with which role? | One function, the only constructor of `CallerIdentity` |
| Authorization | May it do this to this Project or Repository? | `AuthorizedStore` |

<!--
Diagram styling and update instructions:
- Mermaid flowchart TD with rounded nodes, curvy basis arrows, and Light/Dark-adaptive translucent fills (no theme override): subtle blue (#4C7BD90F / #4C7BD9) for the request, the commit-token path, bearer routing, and AuthorizedStore, which exist on main, dashed subtle blue (#4C7BD90A / #4C7BD9) for planned steps and outcomes, dashed indigo (#4051B5 / #6C7EE1) for the planned admission gate, and #4C7BD9 arrows. Solid arrows mark paths on main; dotted arrows mark the planned bearer path through admission rules.
- To update: edit node labels or edges below; keep flowchart TD narrow for page readability.
-->
```mermaid
%%{init: {"themeVariables": {"fontSize": "13px"}, "flowchart": {"curve": "basis", "nodeSpacing": 20, "rankSpacing": 36, "padding": 10}}}%%
flowchart TD
    classDef client fill:#4C7BD90F,stroke:#4C7BD9,stroke-width:1.5px,rx:10,ry:10;
    classDef gate fill:#4051B5,stroke:#6C7EE1,stroke-width:1.5px,stroke-dasharray:5 4,color:#FFFFFF,rx:10,ry:10;
    classDef planned fill:#4C7BD90A,stroke:#4C7BD9,stroke-width:1.5px,stroke-dasharray:5 4,rx:10,ry:10;

    Req("gRPC Request<br/>Bearer or Commit Token"):::client
    Commit("Commit-Scoped Token<br/>HMAC Capability, Read-Only"):::client
    Route("Route by Shape, then<br/>Normalized Issuer<br/>No Fall-Through"):::client
    Auth("Authenticator Verdict<br/>Invalid: UNAUTHENTICATED<br/>Backend Down: UNAVAILABLE"):::client
    Admit("Admission<br/>Explicit Rules, Role"):::gate
    Deny("PERMISSION_DENIED<br/>Reason not-admitted<br/>No Caller Key, Not Cached"):::planned
    Store("AuthorizedStore<br/>Planned: Admin-Only<br/>DeleteRepository"):::client

    Req -->|"Bearer"| Route --> Auth
    Req -->|"Commit Token"| Commit
    Auth -.->|"Authenticated"| Admit
    Admit -.->|"No Rule Matches"| Deny
    Admit -.->|"CallerIdentity"| Store
    Commit -->|"Read-Only, One Commit"| Store

    linkStyle default stroke:#4C7BD9,stroke-width:1.5px
```

* **Routing:** A `jjscs1.` commit-scoped token, in the bearer or the `x-jj-server-commit-token` header, goes to the commit-token verifier. Otherwise an exact static token goes to the static authenticator, a compact JWT whose normalized unverified `iss` is in the issuer table goes to that issuer's authenticator, a JWT whose `iss` cannot be normalized is refused while any JWT authenticator is configured, and any other bearer goes to the one catch-all, Kubernetes TokenReview, which then accepts only `system:serviceaccount:` usernames. One normalization function serves all routing, while verification still accepts exact issuer strings, so a variant spelling reaches its authenticator and fails there. A credential an authenticator claims never falls through to another, and a backend outage returns `UNAVAILABLE`, never `UNAUTHENTICATED`.
* **Identity:** An authenticator returns an `Authenticated` value that grants nothing. Only admission builds a `CallerIdentity`, which carries the verifying issuer (the exact issuer string the token was verified against, which is also the token's own `iss`), subject, matched audience, verified email, hosted domain, and role. Cache partitions, the caller key, the audit log, and provenance derive from it, so equal subjects from different issuers never share any of them. Email stays in the cache partition because the Git author of server-side workspace actions derives from it.
* **Google classes:** Google verification is a claims variant of the shared OIDC core, with a pinned JWKS endpoint, RS256 only, and 60 s leeway. The JWKS endpoint is reachable from the VPC through [Private Google Access](https://cloud.google.com/vpc/docs/private-google-access). The matched audience selects the class: a Workspace user (a user audience, `hd` present, verified email) or a service account (a separate audience, a verified `gserviceaccount.com` email, no `hd`). gcloud user tokens carry `azp` equal to `aud`, and service-account tokens carry `azp` equal to `sub`, so `azp` is compared with the audience for users only. A token with a valid signature that fits no class, such as a personal account, builds no identity and gets `PERMISSION_DENIED` with a hint. Domain membership is decided by `hd` alone, never by email suffix.
* **Admission rules:** Rules exist per authenticator and per class: domains, emails, and admin emails for Google users; emails and subjects for service accounts with admins identified by numeric subject; `any` or subjects, plus admin subjects, for other authenticators. A deleted service account's email can be recreated for a new account, so a service-account email rule grants membership only: admins, Project creators, and later ACL grants name the numeric subject, which is never reused. Startup refuses empty, duplicate, wildcard, or whitespace selectors, emails without exactly one `@`, and consumer domains such as `gmail.com` as hosted domains. Emails and domains are lowercased, and subjects are kept verbatim. A denial returns `PERMISSION_DENIED` with `x-jj-server-auth-reason: not-admitted`, emits no caller key, and is never cached. A token is reported as expired only after its signature verifies.
* **Commit-scoped tokens:** These remain capabilities outside admission. Only a holder of the server's HMAC secret can mint one, and each is read-only, bound to one commit, and valid for at most 24 hours. The admission module builds their identity through a dedicated constructor with the member role.

### Two Configuration Modes

Existing deployments keep their flags, their implicit admission, and their admin role, apart from [the changes below](#what-changes-in-legacy-mode), while every new capability starts strict. An opt-out such as `private = true` on an authenticator sits one line away from admitting every Google account as admin, so neither mode has one. Setting both modes is a startup error, and configuration changes take effect by rolling restart.

| Concern | Legacy mode (`--auth-*` flags) | Config mode (`--auth-config <file>`) |
| :--- | :--- | :--- |
| Admission | Implicit admit-all, as on `main` | Explicit rules for every authenticator, or a startup error |
| Roles | Implicit admin for every caller, with a startup warning | Only from explicit rules |
| Public issuers | Refused on `--auth-oidc-issuer` | Google type only, never with the `any` rule |
| Static tokens | Admin, as on `main` | An explicit `role`; refused beside a public issuer unless `allow_alongside_public_issuers = true`, and then never admin; creates Projects only with the admin role |
| Plaintext non-loopback listener | Warning | Startup error without TLS or `--insecure-plaintext-listener` |
| `actor-iss` provenance stamp | Off | On |

### What Changes in Legacy Mode

Admission and roles stay as they are, but these changes reach deployments that keep the `--auth-*` flags. Check each one before upgrading:

| Change | Who Notices | What to Do |
| :--- | :--- | :--- |
| `--auth-oidc-issuer` refuses known public issuers at startup | A server that points it at Google, GitHub Actions, or a similar provider | Use a deployment-private issuer, or config mode for Google |
| TokenReview accepts only `system:serviceaccount:<namespace>:<name>` users | Node or human credentials that the Kubernetes API server accepts | Give the caller a ServiceAccount |
| With an OIDC issuer configured, a JWT whose issuer is not a URL is refused before TokenReview | A cluster whose `--service-account-issuer` is a URN | Set a URL issuer on the cluster |
| `Admin` gRPC leaves the metrics listener | Tools that call `jj_server.v1.Admin` through `--metrics-listen` | Call the main listener, with a credential |
| With an OIDC issuer configured, a new replica is not ready until it has fetched the issuer's keys once | A server that starts while its issuer is unreachable, other sign-in methods included | Restore the issuer |
| Every client-supplied `actor-*` external ID is stripped, not only `actor-sub` and `actor-uid` | Tools that write their own `actor-*` keys | Use another prefix |
| Clients refuse to send legacy token variables to a non-loopback `http://` origin that nothing binds | Shells and images that export `JJ_SERVER_CLIENT_AUTH_TOKEN` for a plaintext server | Set `JJ_SERVER_CLIENT_AUTH_ORIGINS` to that origin; see [Client Credentials and Transport](#client-credentials-and-transport) |
| With `--project-sa-allowlist`, a ServiceAccount that the list confines to some Projects gets `PERMISSION_DENIED` for a Repository that does not exist, no longer `NOT_FOUND` | Clients of such accounts that test for `NOT_FOUND`: importing a Git repository into an unregistered Repository no longer suggests `--create` | Treat `PERMISSION_DENIED` as "absent or not yours" |
| `--auth-token-file` must name a regular file | A server that reads its tokens from a named pipe or `/dev/stdin` | Write the tokens to a file |
| The protocol between client and jj-server-daemon gets a new version | A user whose old daemon still runs after the client upgrade | Run `jj server daemon stop`; the client's error says so |

### Admin Role and Deletion

`DeleteRepository` on both `BackendService` and `jj_server.v1.Admin` requires the admin role, checked in `AuthorizedStore`. With the auth layer disabled there is no identity and deletion stays open, as on `main`; with it enabled, a missing identity is denied. Repository registration into an existing Project stays open to members. Deletion is a permission of its own, separate from write access: only admins delete, and a repository's owner cannot delete it. The Repository ACL work extends deletion only through an explicit `delete` grant on one Repository, which only a server admin issues; neither ownership, its transfer, nor the non-revocable owner write access it plans (see [Access Control](access-control.md#non-versioned-repository-acls)) implies it. The admin gate covers deletion only: a member can still make a Repository unusable through operation-head or workspace RPCs, so it does not protect against a hostile member. `Admin` gRPC is served on the main listener only, so no second listener carries credentials or skips the main listener's transport rules.

### Project Creation

Creating a Project is a server-level capability, `ProjectCreate`, granted per admission rule (`create_projects`, default false); server admins always hold it. Static tokens cannot be granted it, because they name nobody. Workspace user rules combine in any order. A match in `google.users.rules` can grant creation to a single engineer while a domain rule admits their colleagues as members. For OIDC, TokenReview and Google service accounts, `project_creator_subjects` selects individual creators from already admitted subjects.

All creation paths check it: `RegisterProject` on `BackendService` and `jj_server.v1.Admin`, and the implicit creation in `RegisterRepository` (including an empty `project_id` that defaults to a missing Project) and `OpenWorkspace`. A member without it who names a missing Project gets `PERMISSION_DENIED` with reason `not-authorized`, while existing Projects stay unaffected. Changing the name of an existing Project requires the admin role until Projects have owners; `ProjectCreate` covers naming a Project only when creating it. A repeat without a name stays open to members. Legacy mode is unchanged, since every caller is admin there. Once Project roles exist with the ACL work, the creator becomes the Project's admin.

### Provenance

The server reserves the whole `actor-` prefix: on ingest it strips every client-supplied `actor-*` key, for every caller kind and on both commit write paths. The shared external-ID validator, which clients run when they read commits, leaves every `actor-*` key out of its 16-key client limit, because the server owns the prefix, and caps the whole map at 19 entries, the 16 client keys plus the three server stamps (`actor-sub`, `actor-uid`, and `actor-iss`), so the map stays bounded. `actor-sub` and `actor-uid` keep the actor value rules (1 to 256 bytes of non-blank UTF-8 with no control characters). `actor-iss` is checked for length only (1 to 256 bytes): servers before the reservation stored client-written `actor-iss` values under the generic rule, and readers must keep reading those commits. Other `actor-*` keys keep the generic rules. Once clients ship that validator, config mode also stamps `actor-iss`, the issuer that verified the writer, for real issuers only; TokenReview's endpoint URL is the same in every cluster, so it gets none. Before the prefix was reserved, a client could write `actor-iss` itself, so `actor-iss` on commits ingested earlier is untrusted, and operators check for existing `actor-*` keys before relying on the stamp.

### Client Credentials and Transport

* **Origin binding:** One user-level file, `$XDG_CONFIG_HOME/jj-server/credentials.toml`, binds each credential source to a server origin. Loopback origins need a binding like any other. The file and its directory must belong to the user or root and not be group- or world-writable, checked on the opened descriptors, and the client never reads it from a repository path. The same rule covers every credential header: the bearer and jj-server-thin's commit-token header. When a commit token is present, the client sends only the commit token.
* **One normalizer:** A single `Origin` type, shared by jj-server-lib, jj-server-thin, and jj-server-daemon, feeds the binding check, the dialled endpoint, the channel-pool key, and the upstream header, so the raw URL is never dialled.
* **Plaintext:** No credential goes in clear to a non-loopback host without a per-origin user override. Loopback means a literal address in `127.0.0.0/8` or `::1`, or the exact name `localhost`, compared by name with no DNS lookup, so no resolver answer or hosts-file entry can make another name count as loopback, and dialled at `127.0.0.1`, then `::1`, with no lookup either, so no resolver answer can send its credential elsewhere; `localhost` is reserved for loopback ([RFC 6761](https://www.rfc-editor.org/rfc/rfc6761#section-6.3)). The `Origin` normalizer enforces this, and loopback is exempt only from this rule. The server's listener check differs on purpose: it binds the socket, so it also requires the name to resolve only to loopback addresses.
* **Fixed sources:** `gcloud` (a pinned account), `gce_metadata` (a service-account ID token for a configured audience, requested with `format=full`, without which the token carries no email), and `token_file`; `none` names a server without authentication. The account pin matters: on a VM with no user login, unpinned gcloud returns the VM service account's token under the user audience, while a pinned `--account` fails with a clear error. No configuration can name another program. gcloud runs from an absolute path with fixed arguments, no shell, working directory `/`, null stdin, prompts disabled, and a 10 s process-group timeout, off the request path; a refresh task normally renews five minutes before `exp`. For shorter-lived tokens, callers share one renewal deadline at half the remaining lifetime, with a five-second minimum delay.
* **Token cache:** Follows [Client Credential Stores](access-control.md#client-credential-stores). The cache directory is opened once and checked for owner, mode, and a memory-backed file system on that descriptor; otherwise the cache stays in memory. Entries are keyed by source and pinned account, and a token whose `email` differs from the pin is discarded. `UNAUTHENTICATED` deletes the entry and retries once; `not-admitted` deletes it without a retry.
* **Daemon hop:** jj-server-daemon stays credential-free. jj-server-lib decides per origin on the upstream it asks the daemon to reach and marks plaintext permission on each request, and the daemon refuses a credentialed non-loopback `http://` upstream without that marker. The lib strips `JJ_SERVER_CLIENT_AUTH*` variables when it spawns the daemon. The daemon's operator-side upstream allowlist stays as an outer limit on where it connects, while the user's origin binding decides where credentials go; both use the shared `Origin` normalizer. Other daemons built on jj-server-lib inherit the same rules.
* **Legacy variables:** `JJ_SERVER_CLIENT_AUTH_TOKEN`, `JJ_SERVER_CLIENT_AUTH_TOKEN_FILE`, jj-server-thin's `JJ_SERVER_COMMIT_TOKEN`, and its `--token-file` stay, bound by `JJ_SERVER_CLIENT_AUTH_ORIGINS`. While `JJ_SERVER_CLIENT_AUTH_ORIGINS` is unset they go nowhere once the credentials file has entries, because that file already lists the user's servers; without entries they still go to every `https://` and loopback origin, with a warning, but are refused for a non-loopback `http://` origin, because nothing the user configured names it and a repository naming one would otherwise collect the token in clear. A plaintext origin listed in `JJ_SERVER_CLIENT_AUTH_ORIGINS` gets a warning; `--token-file` does not lift the refusal of one that is not listed. The remaining warnings become errors as the last step of the landing order, once in-repository manifests and harnesses set origins. A variable and a file entry for one origin is an error.
* **Errors:** One lib function maps a status to a reason and a hint from the reason trailer and a local-failure marker, never from message text.
* **TLS:** jj-server serves TLS through tonic, end to end with no plaintext hop. A private CA in [Certificate Authority Service](https://cloud.google.com/certificate-authority-service), name-constrained to the server's DNS name and IP, keeps its key out of OpenTofu state, and the server key lives in [Secret Manager](https://cloud.google.com/secret-manager). Clients trust the system store or `SSL_CERT_FILE`. Startup validates the key pair, a metric reports days to expiry, and rotation is a rolling restart. Liveness probes use `tcpSocket`, and `/readyz` reports a periodic local TLS handshake. IAP tunnels stay out of scope until a per-origin server-name setting exists, and mTLS is deferred.

### Accepted Risks

* **Shared-audience replay:** Any service that receives a user's gcloud ID token can replay it to jj-server until it expires, about an hour, and jj-server's operators, or anyone who reads a token from jj-server's side, can replay it to other services that accept gcloud's audience. That includes the user's own private Cloud Run services and Cloud Functions, for which Google documents the same gcloud ID token as the way to call them. A dedicated OAuth client with its own audience removes both, so gcloud sign-in is for the MVP demo only, with a small list of users named by email, and wider use waits for that client's own design; until then, keep the set of people who can read the server's requests as small as its admin set. A private service-account audience stops cross-service replay but is no secret: any service account can mint a token for it, so the exact identity rule is the gate.
* **User credentials on client machines:** After `gcloud auth login` on a shared client VM, the user's refresh token with `cloud-platform` scope sits in their gcloud configuration, and anyone with instance or OS admin rights there can act as that user across Google Cloud. Deployments run one user per client VM, keep that admin set small and named, rely on Workspace session control for periodic re-authentication, and revoke the login when the user leaves the VM. Users who decline can feed a `token_file` source with only the one-hour ID token. A dedicated OAuth client with `openid email` scope removes this risk.
* **Legacy-variable window:** Until legacy variables become strict in the jj that people have installed, which takes a second update of the jj fork's pin and which the deployment waits for, and while `JJ_SERVER_CLIENT_AUTH_ORIGINS` is unset, a repository naming an `https://` origin or `http://127.0.0.1:<port>` can still collect a token set through them; only a warning marks it. A non-loopback `http://` origin is already refused.
* **Loopback squatting:** A bound loopback origin sends its token to whatever local process holds that port, for example while the intended server is down. Bind loopback origins only on single-user machines.
* **Wide gate:** A domain rule admits everyone in that domain to read and write every Repository, so the MVP lists users by email and has no domain rule.
* **Revocation bounds:** Admission runs on every request and caches no positive result, so removing a user's rule takes effect after a rolling restart of every replica with the new rules (old replicas keep admitting meanwhile), plus up to the 30 s TTL of the verified-caller entry in the user's own jj-server-daemon, since a de-admitted caller gets no successful response to refresh it. A denial scoped to one Project has no time bound in the daemon: on `main` it keys its verified-caller entry by upstream and auth fingerprint with no namespace, any successful upstream response refreshes it, and only `UNAUTHENTICATED`, a response with a TTL of 0, or malformed caller headers drop it, never `PERMISSION_DENIED`. A caller denied on one Project, today by `--project-sa-allowlist` and later by Repository ACLs, keeps reading that Project's objects from its own daemon cache while it stays authenticated for any other request to the same server; token rotation does not end this, nor does a daemon restart with the L2 disk cache enabled. It only ever reaches bytes that caller fetched itself, never a new party. Admission denial evicts nothing in the daemon today; the entry lapses within its TTL. The planned fix keys the entry by namespace, evicts it on `PERMISSION_DENIED` for that namespace, and evicts every namespace of the caller on `not-admitted`. Revocation at the identity provider takes effect when the last token expires: `exp` plus 60 s leeway for Google, about an hour, and up to the 30 s TokenReview positive cache for a deleted ServiceAccount token. An email rule admits whoever holds that address later, so the server logs the subject with each admission decision.
* **Admins and creators named by email:** Workspace users are named by email in `admin_emails` and in `create_projects` rules. A Workspace address that is deleted and later given to another person passes repository deletion and Project creation to that person. Offboarding therefore removes the address from the rules in the same change that deletes the account. Kubernetes accounts have the same problem: `[tokenreview]` `admin_subjects` and `project_creator_subjects` name an account such as `system:serviceaccount:platform:cleanup`, and an account deleted and created again under that name gets the same rights, so the cluster admins who can create it are trusted with them. This is accepted for now and to be fixed later: bind admin and creator rights to the numeric Google subject, as Google service accounts already are, and to the Kubernetes UID that TokenReview returns. The Repository ACL work does not fix it, because server admins stay in the admission configuration.
* **No way in during a key outage:** When Google's signing keys cannot be fetched for 60 minutes, no Google user can sign in, admins included, and a server started meanwhile admits no one. A deployment whose configuration admits only Google users, as the MVP's does, then admits nobody at all. This is a fatal outage to repair at its cause. No static token, standby admin account, or longer limit stands in for it, because each would admit callers on weaker proof.
* **Unsaved writes after a login expires:** A mount's new writes stay on that VM in jjfsd's staging files until the user logs in again. The planned warning, which the deployment waits for, notifies the user after 5 minutes, but a user who is away may miss it, and deleting the VM before the next login loses those writes. The runbook checks for them before a client VM is deleted ([Background Callers](../google-sign-in-design.md#background-callers)).

**Concrete scenario (planned):** Alice and Bob each log in with gcloud on their own client VM and bind `https://jj.example.internal:8443` to the `gcloud` source. A server in config mode admits the `example.com` domain and names Alice an admin. Bob's `jj log` reaches the server with his token; admission builds his member identity. Bob's `DeleteRepository` fails with `PERMISSION_DENIED`, and Alice's succeeds. Carol signs in with a personal account and is denied with a hint to use her work account. A repository whose configuration points at `http://127.0.0.1:9000` gets no token from either client.

## Considered Options and Trade-Offs

| Decision | Chosen | Rejected | Why |
| :--- | :--- | :--- | :--- |
| Server verification | Registry; one OIDC core with typed claims variants | Configuring today's validator; a second hard-coded slot; a dedicated Google verifier | Configuration alone admits every Google account; a second slot repeats error mapping and gives startup rules no single home; a dedicated verifier duplicates JWKS caching |
| Allowlist location | Admission step that constructs the identity | Inside the Google claims code; only in `AuthorizedStore` | Enforced by types for every authenticator, before any handler or cache |
| Identity | Issuer, audience, attributes, and role inside `CallerIdentity` | A side request extension; one `CallerKind` per provider | Everything that affects authorization lands in the cache partition and caller key |
| Project creation | `ProjectCreate` per admission rule; admins always | Any member creates; admins only | Any member could squat names, and the first agent would become admin; admins-only needs an operator for every Project |
| Deletion | Admin role in `AuthorizedStore` | Waiting for ACL tables; a URL-path gate | Uses the authorization boundary and covers both services |
| Client token storage | In-process source with a per-user, memory-backed cache | Memory only; a helper writing a file; a credential agent | Memory only runs gcloud on every command, so users export tokens; a helper is unsupervised; an agent makes the daemon a credential holder |
| Token destination | Explicit user-level origin binding, loopback included | The repository's URL; implicit loopback | The repository chooses the URL |
| TLS | Built into jj-server, private CA | Load balancer, sidecar, Cloud Run, public certificate | No plaintext hop and no public DNS zone; proxies add gRPC limits and a 30 s stream timeout |
| Migration | Legacy mode keeps its admission and roles, config mode strict | One mode with opt-outs such as `private = true` | An opt-out sits one line from "every Google account is admin" |

Rejected anti-patterns:

* **Public issuers without admission rules:** Every account at the identity provider would pass.
* **A generic command credential source:** Repository or environment content could make the client run a program.
* **Google access tokens:** A gcloud access token carries `cloud-platform` scope and would hand the server the user's whole Google Cloud access.

## Current Implementation vs. Planned Evolution

**On `main` today (Milestone 1):**

* **Authenticator registry:** Commit-scoped tokens take their own path first. A registry routes every other bearer by shape, then by normalized issuer: an exact static token goes to the static authenticator, a compact JWT whose normalized unverified `iss` is in the issuer table goes to the authenticator that registered it, a JWT whose issuer cannot be normalized is refused as `UNAUTHENTICATED` because it could spell a configured issuer, and any other bearer goes to TokenReview. The authenticator that claims a credential gives the final verdict, and its verifier still checks the exact configured issuer. One function maps verdicts to statuses: an invalid credential is `UNAUTHENTICATED`, a backend outage `UNAVAILABLE`, and an expired deadline `DEADLINE_EXCEEDED`. The registry refuses two authenticators that claim one normalized issuer. TokenReview accepts only `system:serviceaccount:<namespace>:<name>` users. The legacy flags configure one issuer and one audience, and legacy admission admits every verified caller as an admin. `--auth-k8s-allowed-service-accounts` rejects unlisted ServiceAccounts inside TokenReview as `UNAUTHENTICATED`, cached for 5 s.
* **Public issuers and the `actor-` prefix:** `--auth-oidc-issuer` refuses at startup every issuer on the host of a known public multi-tenant provider (Google, Microsoft Entra ID and Microsoft consumer accounts, GitHub Actions, GitLab.com, Sign in with Apple, Facebook), tenant paths and every spelling included, through the one issuer normalizer. The list is a denylist and cannot be complete, so the flag still needs a deployment-private issuer. Commit writes strip every client `actor-*` key, and the external-ID validator follows [Provenance](#provenance).
* **Admission-only identities:** Authenticators return an `Authenticated` value that grants nothing, and only the admission module builds a `CallerIdentity`, whose fields are private to it. The identity carries the verifying issuer (the exact configured OIDC issuer, or the TokenReview endpoint), the matched audience, a verified email and hosted domain, and the role, and its hash covers all of them. Legacy admission makes every caller an admin, and commit-scoped tokens get a member identity from the same module. The caller key (`x-jj-server-caller-key`, `v2`) hashes the kind, issuer, audience, subject, actor UID, actor name, `atespace`, whether the caller is a worker acting for the actor, and role, but not the email or hosted domain. `Principal`, the issuer-qualified subject that logs and audit lines record, exists for OIDC callers only.
* **Daemon upstream allowlist:** jj-server-daemon can restrict the upstreams it reaches to an operator-configured list (`JJ_SERVER_DAEMON_ALLOW_UPSTREAM`), normalized by its own origin parser.
* **Listeners and clients:** jj-server listens in plaintext. `Admin` gRPC is served on the main listener only; the metrics listener answers every `jj_server.v1.Admin` path with 404 or `UNIMPLEMENTED`, with or without a credential. Clients send `JJ_SERVER_CLIENT_AUTH_TOKEN` or `JJ_SERVER_CLIENT_AUTH_TOKEN_FILE` to the server URL in the repository's configuration, with three separate URL normalizers in jj-server-lib, jj-server-daemon, and jj-server-thin.

**Planned evolution (not yet implemented or validated):** Lands in this order. Each step moves its items into the list above, and its invariants below from Planned to current, in the PR that ships it:

1. Add admission, roles, admin-only `DeleteRepository` and Project rename, the `ProjectCreate` capability, config mode, the `not-admitted` reason, and `actor-iss` stamping.
2. Serve TLS from jj-server, then add Google Workspace users, then Google service accounts. Count a key set with no usable key as a failed refresh, and hold readiness at startup until every issuer's keys were fetched once.
3. On the client, add bound origins, the fixed sources, the token cache, and machine-readable denial reasons, then make legacy token variables strict.
4. Write one audit line for each change to operation heads or a workspace.
5. In the jj fork, warn the user when a mount's background snapshots stop reaching the server.


## Non-Negotiable Invariants

* **DO** (`main`) return `UNAVAILABLE`, never `UNAUTHENTICATED`, when an authentication backend fails.
* **DO** (`main`) strip every client-supplied `actor-*` external ID on commit writes, and refuse known public issuers on the legacy OIDC flag as a second check behind admission rules.
* **DO** (`main`) route credentials by shape, then by issuer through one normalization function, and never let a credential that an authenticator claimed fall through to another.
* **DO** (`main`) construct `CallerIdentity` only in admission.
* **DO** (Planned) in config mode require explicit admission rules and roles for every authenticator. Refuse the `any` rule for public-issuer types, and refuse two authenticators claiming one normalized issuer or overlapping audience classes.
* **DO** (Planned) decide Google domain membership by `hd` alone, use an email only when `email_verified` is true (requiring `hd` for user rules), classify a token by the audience it matched, and build no identity for a token that fits no class.
* **DO** (Planned) answer admission denial with `PERMISSION_DENIED` and a stable reason, emitting no caller key and caching nothing, and report a token as expired only after its signature verifies.
* **DO** (Planned) require the admin role for `DeleteRepository` on `BackendService` and `jj_server.v1.Admin`, repository owners included, or, once the Repository ACL tables land, an explicit `delete` grant that only a server admin issues, and deny a missing identity whenever the auth layer is enabled.
* **DO** (Planned) check `ProjectCreate` on `RegisterProject` and on implicit Project creation in `RegisterRepository` and `OpenWorkspace`, granting it only through `create_projects` rules or the admin role, and require the admin role to change an existing Project's name.
* **DO** (`main`) carry the verifying issuer in every caller identity an issuer verified (OIDC, and the TokenReview endpoint), and in its cache partition and caller key, and keep email in the cache partition. Static-token and commit-scoped identities have no issuer.
* **DO** (Planned) carry the issuer in every provenance stamp.
* **DO** (`main`) serve `Admin` gRPC on the main listener only, so the metrics listener carries no credentials.
* **DO** (Planned) serve TLS on the main gRPC listener in config mode whenever it binds a non-loopback address and the auth layer is enabled (commit tokens included), unless the operator passes `--insecure-plaintext-listener`.
* **DO** (Planned) attach client credentials of any kind, loopback included, only to origins the user bound in user-level configuration, decided per origin from one normalized `Origin` that is also the address dialled, in jj-server-lib, jj-server-thin, and every daemon built on them.
* **DO** (Planned) keep client tokens in memory or in a per-user file verified to sit on a memory-backed file system, and use a cached token only for the account its origin is pinned to.
* **DO NOT** (Planned) send a credential in clear to a non-loopback host without a per-origin user override, directly or through a daemon.
* **DO NOT** (Planned) accept a public issuer without explicit admission rules, add opt-outs that relax admission (such as `private = true`, or an `any` rule for a public issuer) beyond the two named overrides, `allow_alongside_public_issuers` for static tokens and `--insecure-plaintext-listener` for plaintext listeners, or let static tokens sit beside a public-issuer authenticator without an explicit override, or carry the admin role there.
* **DO NOT** (Planned) let repository content choose where a credential goes or make the client run a program: read the credentials file from user-level configuration with verified ownership, use only the fixed sources, and run gcloud from working directory `/`.
